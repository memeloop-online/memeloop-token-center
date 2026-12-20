//! One already-journaled native head through ordinary delivery and readback.
//! This never backfills, changes mode, allocates a revision or authorizes GC.

use sqlx::Row;

use super::{ClickHouse, ExactHistoryExport, HistoryError, HistoryIdentity, HistorySnapshot};
use crate::db::Database;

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
    )
    .await
    .map_err(|failure| {
        tracing::warn!(stage=failure.stage, attempted=failure.attempted, acked=?failure.acked,
            diagnostic=%failure.error.safe_diagnostic(), "native page delivery failed");
        failure.error
    })?;
    // Replays may have no pending rows. Count only durable receipts that
    // independently match the exact FINAL snapshot, including its statistics.
    for chunk in scopes.chunks(16) {
        let identities: Vec<_> = chunk.iter().map(|scope| scope.identity.clone()).collect();
        let stored = reader.baseline_verified_snapshots(&identities).await?;
        for (scope, stored) in chunk.iter().zip(stored) {
            let stored = stored.ok_or(HistoryError::Mismatch)?;
            let snapshot = stored.snapshot;
            let hash = stored.hash;
            let receipt = head(database, &scope.identity).await?;
            if !scope.matches(&snapshot)
                || snapshot.statistics.is_none()
                || receipt.revision != scope.revision
                || receipt.acknowledged_revision != Some(scope.revision)
                || receipt.acknowledged_hash.as_deref() != Some(hash.as_str())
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
struct NativeHead {
    revision: i64,
    acknowledged_revision: Option<i64>,
    acknowledged_hash: Option<String>,
}

async fn head(database: &Database, identity: &HistoryIdentity) -> Result<NativeHead, HistoryError> {
    let mut tx = database.begin_write_transaction().await?;
    let row = sqlx::query("SELECT head_revision,acknowledged_revision,acknowledged_hash FROM request_history_identities WHERE source='native' AND request_id=$1 AND tenant_id=$2 AND key_id=$3 AND created_at=$4")
        .bind(identity.request_id.to_string())
        .bind(identity.tenant_id.to_string())
        .bind(identity.key_id.to_string())
        .bind(identity.created_at)
        .fetch_optional(&mut *tx).await?;
    tx.rollback().await?;
    let row = row.ok_or(HistoryError::Changed)?;
    let revision: i64 = row.try_get("head_revision")?;
    if revision <= 0 {
        return Err(HistoryError::Changed);
    }
    Ok(NativeHead {
        revision,
        acknowledged_revision: row.try_get("acknowledged_revision")?,
        acknowledged_hash: row.try_get("acknowledged_hash")?,
    })
}

pub(super) async fn validate_prepared(
    database: &Database,
    scope: &ExactHistoryExport,
    prepared: Option<&HistorySnapshot>,
) -> Result<(), HistoryError> {
    let current = head(database, &scope.identity).await?;
    if current.revision != scope.revision
        || match prepared {
            Some(row) => {
                row.statistics.is_none() || current.acknowledged_revision == Some(scope.revision)
            }
            None => current.acknowledged_revision != Some(scope.revision),
        }
    {
        return Err(HistoryError::Changed);
    }
    Ok(())
}

/// The exact recovery caller supplies only the reviewed identity. Its current
/// durable head, delivery ceiling and ACK authority remain product-owned.
/// A returned snapshot proves independent CH content readback, not retirement.
pub(crate) async fn deliver(
    database: &Database,
    writer: &ClickHouse,
    reader: &ClickHouse,
    identity: &HistoryIdentity,
    expected: Option<&super::HistoryTargetIdentity>,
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
