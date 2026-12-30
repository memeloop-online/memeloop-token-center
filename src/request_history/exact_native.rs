//! One already-journaled native head through ordinary delivery and readback.
//! This never backfills, changes mode, allocates a revision or authorizes GC.

use super::{ClickHouse, ExactHistoryExport, HistoryError, HistoryIdentity, HistorySnapshot};
use crate::db::Database;

const RECEIPT_BATCH: usize = 16;

pub(crate) fn parse_page(
    input: impl std::io::Read,
    page_size: i64,
) -> Result<Vec<ExactHistoryExport>, HistoryError> {
    let mut scopes: Vec<ExactHistoryExport> = serde_json::from_reader(input)?;
    let mut requests = std::collections::HashSet::new();
    if scopes.is_empty()
        || scopes.len() as i64 > page_size
        || scopes.iter().any(|scope| {
            scope.identity.source != "native"
                || scope.revision <= 0
                || !requests.insert(scope.identity.request_id)
        })
    {
        return Err(HistoryError::Invalid("invalid native history page"));
    }
    scopes.sort_by_key(|scope| scope.revision);
    Ok(scopes)
}

pub(crate) async fn deliver_page(
    database: &Database,
    writer: &ClickHouse,
    reader: &ClickHouse,
    scopes: &[ExactHistoryExport],
) -> Result<serde_json::Value, HistoryError> {
    if scopes.is_empty() || database.history_mode().await? == "off" {
        return Err(HistoryError::Changed);
    }
    let (write_target, read_target) =
        tokio::try_join!(writer.target_identity(), reader.target_identity())?;
    if write_target != read_target {
        return Err(HistoryError::Mismatch);
    }
    let lease = database.history_delivery_pool();
    let report = super::migration::export_batch_scoped(
        database,
        &lease,
        writer,
        scopes.len() as i64,
        scopes,
        None,
    )
    .await
    .map_err(|failure| {
        tracing::warn!(stage=failure.stage, attempted=failure.attempted, acked=?failure.acked,
            diagnostic=%failure.error.safe_diagnostic(), "native page delivery failed");
        failure.error
    })?;
    // Replays may have no pending rows. Count only durable receipts that
    // independently match the exact FINAL snapshot, including its statistics.
    for chunk in scopes.chunks(RECEIPT_BATCH) {
        let identities: Vec<_> = chunk.iter().map(|scope| scope.identity.clone()).collect();
        let stored = reader.baseline_snapshots(&identities).await?;
        if stored.len() != chunk.len() {
            return Err(HistoryError::Mismatch);
        }
        let receipts = database.history_native_heads(&identities).await?;
        for ((scope, snapshot), receipt) in chunk.iter().zip(stored).zip(receipts) {
            let snapshot = snapshot.ok_or(HistoryError::Mismatch)?;
            if !scope.matches(&snapshot)
                || snapshot.statistics.is_none()
                || receipt.revision != scope.revision
                || receipt.acknowledged_revision != Some(scope.revision)
                || receipt.acknowledged_hash != Some(super::canonical_hash(&snapshot)?)
            {
                return Err(HistoryError::Mismatch);
            }
        }
    }
    Ok(
        serde_json::json!({"status":"completed","attempted":report.attempted,
        "acked":report.acked,"verified":scopes.len(),"operation_failed":false}),
    )
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct NativeHead {
    pub(crate) revision: i64,
    pub(crate) acknowledged_revision: Option<i64>,
    pub(crate) acknowledged_hash: Option<String>,
}

async fn head(database: &Database, identity: &HistoryIdentity) -> Result<NativeHead, HistoryError> {
    database
        .history_native_heads(std::slice::from_ref(identity))
        .await?
        .pop()
        .ok_or(HistoryError::Changed)
}

pub(super) async fn validate_prepared(
    database: &Database,
    native: &[(&ExactHistoryExport, bool)],
) -> Result<(), HistoryError> {
    for chunk in native.chunks(RECEIPT_BATCH) {
        let identities: Vec<_> = chunk
            .iter()
            .map(|(scope, _)| scope.identity.clone())
            .collect();
        let heads = database.history_native_heads(&identities).await?;
        for (&(scope, pending), current) in chunk.iter().zip(heads) {
            let acknowledged = current.acknowledged_revision == Some(scope.revision);
            if current.revision != scope.revision || pending == acknowledged {
                return Err(HistoryError::Changed);
            }
        }
    }
    Ok(())
}

#[derive(Clone, Copy)]
pub(crate) struct ArchivePin<'a> {
    pub revision: i64,
    pub request: &'a str,
    pub response: Option<&'a str>,
}

/// A pin can only narrow the current native head, never select an older
/// snapshot. The delivery ceiling and ACK authority remain product-owned.
/// A returned snapshot proves independent CH content readback, not retirement.
pub(crate) async fn deliver(
    database: &Database,
    writer: &ClickHouse,
    reader: &ClickHouse,
    identity: &HistoryIdentity,
    expected: Option<&super::HistoryTargetIdentity>,
    pin: Option<ArchivePin<'_>>,
) -> Result<HistorySnapshot, HistoryError> {
    if identity.source != "native" {
        return Err(HistoryError::Invalid("exact native identity required"));
    }
    if database.history_mode().await? == "off" {
        return Err(HistoryError::Changed);
    }
    // Compare table authority before append/ACK. Credentials may differ,
    // but the reviewed reader must see the writer's actual target.
    let (write_target, read_target) =
        tokio::try_join!(writer.target_identity(), reader.target_identity())?;
    if expected.is_some_and(|target| target != &write_target || target != &read_target) {
        return Err(crate::error::AppError::storage("historical_retirement_target_invalid").into());
    }
    if write_target != read_target {
        return Err(HistoryError::Mismatch);
    }
    let before = head(database, identity).await?;
    if pin.is_some_and(|pin| expected.is_none() || before.revision != pin.revision) {
        return Err(HistoryError::Changed);
    }
    let delivery = database.history_delivery_pool();
    if before.acknowledged_revision != Some(before.revision) {
        let scope = ExactHistoryExport {
            identity: identity.clone(),
            revision: before.revision,
        };
        let lease_database = database.history_delivery_pool();
        let report = super::migration::export_batch_scoped(
            &delivery,
            &lease_database,
            writer,
            1,
            std::slice::from_ref(&scope),
            pin,
        )
        .await
        .map_err(|failure| failure.error)?;
        // A concurrent identical exporter may have ACKed the same frozen head.
        // Only the following persisted receipt and readback decide success.
        if report.attempted > 1 || report.acked > report.attempted {
            return Err(HistoryError::Mismatch);
        }
    } else {
        // Retries still prove the installed CH target; a prior ACK alone is
        // never permission to read a different endpoint or delete a source.
        delivery.history_check_export_target(writer).await?;
    }
    let acknowledged = head(database, identity).await?;
    if acknowledged.revision != before.revision
        || acknowledged.acknowledged_revision != Some(before.revision)
    {
        return Err(HistoryError::Changed);
    }
    let hash = acknowledged
        .acknowledged_hash
        .as_deref()
        .ok_or(HistoryError::Changed)?;
    let snapshot = reader
        .read_retirement_statistics(identity, before.revision, hash)
        .await?
        .ok_or(HistoryError::Mismatch)?;
    if head(database, identity).await? != acknowledged {
        return Err(HistoryError::Changed);
    }
    Ok(snapshot)
}

#[cfg(test)]
pub(crate) async fn fixture_roles(endpoint: &str, database: &str) -> (ClickHouse, ClickHouse) {
    assert!(
        database
            .bytes()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'_')
    );
    let suffix = uuid::Uuid::now_v7().simple().to_string();
    let writer = format!("exact_writer_{suffix}");
    let reader = format!("exact_reader_{suffix}");
    let admin = reqwest::Client::new();
    for query in [
        format!("CREATE USER {writer} IDENTIFIED WITH no_password"),
        format!("CREATE USER {reader} IDENTIFIED WITH no_password"),
        format!("GRANT INSERT ON {database}.* TO {writer}"),
        format!("GRANT SELECT ON {database}.* TO {reader}"),
    ] {
        admin
            .post(endpoint)
            .body(query)
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap();
    }
    let pair = |user| {
        ClickHouse::new(
            admin.clone(),
            endpoint,
            database.to_string(),
            user,
            String::new(),
        )
        .unwrap()
    };
    (pair(writer), pair(reader))
}
