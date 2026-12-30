//! SQL-only capture at the terminal statistics write commit boundary.
//! No ClickHouse or object-store operation belongs in this transaction.
use super::*;
use crate::request_history::migration::PageOrder;
use sqlx::{Column, ValueRef};

mod event_capture;
mod summary_batch;
pub(crate) use event_capture::{
    ArchiveEventAcceptance, ArchiveEventTransition, EventDraft, FrozenArchiveEvents,
    FrozenGenerationEvents, FrozenOperationalEvents, PreparedEventCapture, TerminalEventAuthority,
};
pub(super) use summary_batch::SummaryBatch;

const PREPARATION_WINDOW_SIZE: usize = 4;
// Bound in-flight readers separately from completed rows sharing a SQL write.
const POSTGRES_WRITE_ROWS: usize = 64;
const FREEZE_TARGET_BYTES: usize = 1024 * 1024;

// Run bounded preparation windows and finish every future in a window before
// yielding results. A buffered successor can otherwise hold the last pool slot
// while the consumer awaits work outside the polled stream.
fn preparation_windows<F: std::future::Future>(
    pending: impl futures_util::Stream<Item = F>,
) -> impl futures_util::Stream<Item = F::Output> {
    use futures_util::{StreamExt, stream};
    pending
        .chunks(PREPARATION_WINDOW_SIZE)
        .then(futures_util::future::join_all)
        .flat_map(stream::iter)
}

struct PreparedHistoryDelivery {
    identity: crate::request_history::HistoryIdentity,
    revision: i64,
    original: Option<String>,
    delivery: String,
}

struct PendingHistoryCapture {
    revision: i64,
    identity: crate::request_history::HistoryIdentity,
    captured: Option<String>,
}

// The journal is unique by (source, request_id), so one page normally has one
// row per identity. Grouping still keeps any future multi-revision page in
// ascending revision order and prevents same-identity transactions from
// overlapping while distinct identities run concurrently.
fn group_pending_history_captures(
    rows: Vec<PendingHistoryCapture>,
) -> Vec<Vec<PendingHistoryCapture>> {
    let mut groups: Vec<Vec<PendingHistoryCapture>> = Vec::new();
    let mut group_by_identity = std::collections::BTreeMap::new();
    for row in rows {
        let index = *group_by_identity
            .entry((row.identity.source.clone(), row.identity.request_id))
            .or_insert_with(|| {
                groups.push(Vec::new());
                groups.len() - 1
            });
        groups[index].push(row);
    }
    for group in &mut groups {
        group.sort_by_key(|row| row.revision);
    }
    groups
}

/// Preserve the original scalar types rather than coercing unknown money to zero.
fn original_row(row: &AnyRow) -> Result<Value, AppError> {
    let mut result = serde_json::Map::new();
    for column in row.columns() {
        let name = column.name();
        let value = if row.try_get_raw(name)?.is_null() {
            Value::Null
        } else if let Ok(value) = row.try_get::<i64, _>(name) {
            Value::from(value)
        } else if let Ok(value) = row.try_get::<String, _>(name) {
            Value::from(value)
        } else {
            return Err(AppError::storage("history_envelope_unsupported_scalar"));
        };
        result.insert(name.to_owned(), value);
    }
    Ok(Value::Object(result))
}

// Each event owns its original row under its own revision fence. Parent
// envelopes must not include the append-only collection of sibling events.
pub(super) async fn original_event_in_transaction(
    transaction: &mut Transaction<'_, Any>,
    identity: &crate::request_history::HistoryIdentity,
) -> Result<Value, AppError> {
    let row = sqlx::query("SELECT * FROM request_events WHERE event_id=$1 AND tenant_id=$2 AND key_id=$3 AND event_at=$4")
        .bind(identity.request_id.to_string())
        .bind(identity.tenant_id.to_string()).bind(identity.key_id.to_string()).bind(identity.created_at)
        .fetch_optional(&mut **transaction)
        .await?;
    Ok(row
        .as_ref()
        .map(original_row)
        .transpose()?
        .unwrap_or(Value::Null))
}

pub(super) async fn source_native_envelope_in_transaction(
    transaction: &mut Transaction<'_, Any>,
    request_id: &str,
    identity: &AnyRow,
) -> Result<(crate::request_history::HistoryIdentity, Value), AppError> {
    optional_native_envelope(transaction, request_id, identity)
        .await?
        .ok_or_else(|| sqlx::Error::RowNotFound.into())
}

async fn optional_native_envelope(
    transaction: &mut Transaction<'_, Any>,
    request_id: &str,
    identity: &AnyRow,
) -> Result<Option<(crate::request_history::HistoryIdentity, Value)>, AppError> {
    let revision: i64 = identity.try_get("revision")?;
    let created_at: i64 = identity.try_get("created_at")?;
    let postgres = transaction.as_mut().backend_name() == "PostgreSQL";
    let mut sql = String::from(
        "SELECT r.* FROM request_records r WHERE r.id=$1 AND r.tenant_id=$2 AND r.key_id=$3 AND r.created_at=$4",
    );
    if postgres {
        sql.push_str(&Database::native_day_guard(created_at));
    }
    let Some(request) = sqlx::query(sqlx::AssertSqlSafe(sql))
        .persistent(postgres)
        .bind(request_id)
        .bind(identity.try_get::<String, _>("tenant_id")?)
        .bind(identity.try_get::<String, _>("key_id")?)
        .bind(created_at)
        .fetch_optional(&mut **transaction)
        .await?
    else {
        return Ok(None);
    };
    let terminal = sqlx::query("SELECT * FROM terminal_projection_outbox WHERE request_id=$1")
        .bind(request_id)
        .fetch_optional(&mut **transaction)
        .await?;
    let mut originals = serde_json::Map::new();
    originals.insert("request".into(), original_row(&request)?);
    let mut terminal_original = terminal
        .as_ref()
        .map(original_row)
        .transpose()?
        .unwrap_or(Value::Null);
    // Check delivery state before stripping it from the immutable original.
    // Both lookups used the same request ID; also require the full owner tuple.
    let facts_first = terminal_original["statistics_outcome"] == "applied"
        && terminal_original.get("projected_at") == Some(&Value::Null)
        && terminal_original["account_projected_at"].is_i64()
        && ["tenant_id", "key_id", "created_at", "reservation_id"]
            .into_iter()
            .all(|name| terminal_original[name] == originals["request"][name]);
    if let Some(fields) = terminal_original.as_object_mut() {
        for delivery_field in [
            "lease_owner",
            "lease_expires_at",
            "attempts",
            "projected_at",
            "statistics_outcome",
        ] {
            fields.remove(delivery_field);
        }
    }
    originals.insert("terminal".into(), terminal_original);
    let mut captured_rows = std::collections::BTreeMap::new();
    for (name, sql) in [
        (
            "statistics",
            "SELECT * FROM request_stats_facts WHERE request_id=$1",
        ),
        (
            "egress",
            "SELECT * FROM request_egress_attempts WHERE request_id=$1 ORDER BY observed_at,attempt_id",
        ),
        (
            "transport",
            "SELECT * FROM request_upstream_transport_diagnostics WHERE request_id=$1 ORDER BY observed_at,route_id,upstream_account_id",
        ),
        (
            "observations",
            "SELECT * FROM conversation_observations WHERE request_id=$1 ORDER BY cluster_id,key_id",
        ),
    ] {
        let rows = sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(request_id)
            .fetch_all(&mut **transaction)
            .await?;
        originals.insert(
            name.into(),
            Value::Array(rows.iter().map(original_row).collect::<Result<_, _>>()?),
        );
        captured_rows.insert(name, rows);
    }
    let tenant: String = identity.try_get("tenant_id")?;
    let key: String = identity.try_get("key_id")?;
    let history_identity = crate::request_history::HistoryIdentity {
        source: "native".into(),
        request_id: parse_uuid(request_id.to_owned())?,
        tenant_id: parse_uuid(tenant.clone())?,
        key_id: parse_uuid(key.clone())?,
        created_at,
    };
    let egress =
        Database::history_egress_from_rows(history_identity.request_id, &captured_rows["egress"])?;
    let (payload, archive, failed_unknown) =
        Database::history_native_views_in_transaction(transaction, &history_identity, &egress)
            .await?;
    let payload_json = serde_json::to_value(&payload)
        .map_err(|_| AppError::storage("history_envelope_serialization"))?;
    // A facts-first ACK still excludes this fact from history statistics until
    // projected. The revision already contains the exact scoped request row;
    // use its fallback rather than probing an ineligible fact and rereading it.
    let statistics = if facts_first {
        Some(Database::native_request_statistics(
            &request,
            &payload_json,
        )?)
    } else {
        Database::history_statistics_in_transaction(transaction, &history_identity, &payload_json)
            .await?
    };
    let fact =
        Database::captured_native_analysis_fact(&history_identity, &captured_rows["statistics"])?;
    let transport = Database::history_transport_from_rows(&captured_rows["transport"])?;
    let mut observation = None;
    for row in &captured_rows["observations"] {
        if row.try_get::<String, _>("key_id")? == key
            && Some(row.try_get::<String, _>("cluster_id")?.as_str())
                == payload_json["session_context"]["session_id"].as_str()
        {
            observation = Some(row);
            break;
        }
    }
    let execution = observation
        .map(super::requests::conversations::execution_metadata_from_row)
        .transpose()?
        .flatten();
    let structure = observation
        .map(super::requests::conversations::execution_structure_from_row)
        .transpose()?
        .flatten();
    let upstream_name: Option<String> = if let Some(upstream) = fact
        .get("upstream_account_id")
        .unwrap_or(&payload_json["upstream_account_id"])
        .as_str()
        .filter(|value| !value.is_empty())
    {
        sqlx::query_scalar("SELECT name FROM upstream_accounts WHERE id=$1")
            .bind(upstream)
            .fetch_optional(&mut **transaction)
            .await?
    } else {
        None
    };
    let filter_cost_micros: Option<i64> =
        if request.try_get::<Option<i64>, _>("completed_at")?.is_some() {
            request.try_get("cost_micros")?
        } else {
            None
        };
    let mut read_model = serde_json::json!({"archive":archive,"fact":fact,"upstream_name":upstream_name,"execution":execution,"structure":structure,"egress_attempts":egress,"transport_diagnostics":transport});
    if failed_unknown {
        read_model["failed_unknown"] = Value::Bool(true);
    }
    let envelope = serde_json::json!({
        "version": 1, "source": "native", "revision": revision,
        "tenant_id": tenant, "key_id": key, "request_id": request_id,
        "created_at": identity.try_get::<i64,_>("created_at")?,
        // This exact immutable archive identity survives source-table retirement.
        "archive_identity": {"tenant_id": tenant, "request_id": request_id},
        "payload": payload, "filter_cost_micros": filter_cost_micros, "statistics": statistics, "read_model": read_model, "originals": originals,
    });
    Ok(Some((history_identity, envelope)))
}

pub(super) async fn source_generation_envelope_in_transaction(
    transaction: &mut Transaction<'_, Any>,
    request_id: &str,
    identity: &AnyRow,
) -> Result<(crate::request_history::HistoryIdentity, Value), AppError> {
    let revision: i64 = identity.try_get("revision")?;
    let request =
        sqlx::query("SELECT * FROM generation_jobs WHERE id=$1 AND tenant_id=$2 AND key_id=$3")
            .bind(request_id)
            .bind(identity.try_get::<String, _>("tenant_id")?)
            .bind(identity.try_get::<String, _>("key_id")?)
            .fetch_one(&mut **transaction)
            .await?;
    let mut originals = serde_json::Map::new();
    let mut request = original_row(&request)?;
    // A publisher receipt is transient machinery, not part of the job's
    // canonical history payload, even when a real business update races it.
    if let Some(row) = request.as_object_mut() {
        row.remove("request_event_envelope_json");
    }
    originals.insert("request".into(), request);
    for (name, sql) in [
        (
            "statistics",
            "SELECT * FROM generation_stats_facts WHERE job_id=$1",
        ),
        (
            "assets",
            "SELECT * FROM generation_assets WHERE job_id=$1 ORDER BY asset_index,id",
        ),
        (
            "egress",
            "SELECT * FROM request_egress_attempts WHERE request_id=$1 ORDER BY observed_at,attempt_id",
        ),
        (
            "transport",
            "SELECT * FROM request_upstream_transport_diagnostics WHERE request_id=$1 ORDER BY observed_at,route_id,upstream_account_id",
        ),
        (
            "observations",
            "SELECT * FROM conversation_observations WHERE request_id=$1 ORDER BY cluster_id,key_id",
        ),
    ] {
        let rows = sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(request_id)
            .fetch_all(&mut **transaction)
            .await?;
        originals.insert(
            name.into(),
            Value::Array(rows.iter().map(original_row).collect::<Result<_, _>>()?),
        );
    }
    let tenant: String = identity.try_get("tenant_id")?;
    let key: String = identity.try_get("key_id")?;
    let history_identity = crate::request_history::HistoryIdentity {
        source: "generation".into(),
        request_id: parse_uuid(request_id.to_owned())?,
        tenant_id: parse_uuid(tenant.clone())?,
        key_id: parse_uuid(key.clone())?,
        created_at: identity.try_get("created_at")?,
    };
    let payload =
        Database::history_original_view_in_transaction(transaction, &history_identity).await?;
    let archive = Database::history_generation_archive_in_transaction(
        transaction,
        history_identity.key_id,
        history_identity.request_id,
    )
    .await?;
    let payload_json = serde_json::to_value(&payload)
        .map_err(|_| AppError::storage("history_envelope_serialization"))?;
    let statistics =
        Database::history_statistics_in_transaction(transaction, &history_identity, &payload_json)
            .await?;
    let fact =
        Database::history_analysis_fact_in_transaction(transaction, &history_identity).await?;
    let egress =
        Database::history_egress_in_transaction(transaction, history_identity.request_id).await?;
    let transport =
        Database::history_transport_in_transaction(transaction, history_identity.request_id)
            .await?;
    let observation = sqlx::query("SELECT * FROM conversation_observations WHERE request_id=$1 AND key_id=$2 AND cluster_id=$3")
        .bind(request_id).bind(&key).bind(payload_json["session_context"]["session_id"].as_str())
        .fetch_optional(&mut **transaction).await?;
    let execution = observation
        .as_ref()
        .map(super::requests::conversations::execution_metadata_from_row)
        .transpose()?
        .flatten();
    let structure = observation
        .as_ref()
        .map(super::requests::conversations::execution_structure_from_row)
        .transpose()?
        .flatten();
    let upstream_name: Option<String> = if let Some(upstream) = fact
        .get("upstream_account_id")
        .unwrap_or(&payload_json["upstream_account_id"])
        .as_str()
        .filter(|value| !value.is_empty())
    {
        sqlx::query_scalar("SELECT name FROM upstream_accounts WHERE id=$1")
            .bind(upstream)
            .fetch_optional(&mut **transaction)
            .await?
    } else {
        None
    };
    let filter_cost_micros: Option<i64> =
        sqlx::query_scalar("SELECT cost_micros FROM generation_stats_facts WHERE job_id=$1")
            .bind(request_id)
            .fetch_optional(&mut **transaction)
            .await?
            .flatten();
    let read_model = serde_json::json!({"archive":archive,"fact":fact,"upstream_name":upstream_name,"execution":execution,"structure":structure,"egress_attempts":egress,"transport_diagnostics":transport});
    let envelope = serde_json::json!({
        "version": 1, "source": "generation", "revision": revision,
        "tenant_id": tenant, "key_id": key, "request_id": request_id,
        "created_at": identity.try_get::<i64,_>("created_at")?,
        // This exact immutable archive identity survives source-table retirement.
        "archive_identity": {"tenant_id": tenant, "request_id": request_id},
        "payload": payload, "filter_cost_micros": filter_cost_micros, "statistics": statistics, "read_model": read_model, "originals": originals,
    });
    Ok((history_identity, envelope))
}

pub(super) async fn source_archive_envelope_in_transaction(
    transaction: &mut Transaction<'_, Any>,
    request_id: &str,
    identity: &AnyRow,
) -> Result<(crate::request_history::HistoryIdentity, Value), AppError> {
    let revision: i64 = identity.try_get("revision")?;
    let request =
        sqlx::query("SELECT * FROM session_archive_unlinked_requests WHERE archive_request_id=$1 AND tenant_id=$2 AND key_id=$3")
            .bind(request_id)
            .bind(identity.try_get::<String, _>("tenant_id")?)
            .bind(identity.try_get::<String, _>("key_id")?)
            .fetch_one(&mut **transaction)
            .await?;
    let mut originals = serde_json::Map::new();
    originals.insert("request".into(), original_row(&request)?);
    let tenant: String = identity.try_get("tenant_id")?;
    let key: String = identity.try_get("key_id")?;
    let history_identity = crate::request_history::HistoryIdentity {
        source: "archive".into(),
        request_id: parse_uuid(request_id.to_owned())?,
        tenant_id: parse_uuid(tenant.clone())?,
        key_id: parse_uuid(key.clone())?,
        created_at: identity.try_get("created_at")?,
    };
    let payload =
        Database::history_original_view_in_transaction(transaction, &history_identity).await?;
    let archive = Database::history_archive_source_in_transaction(
        transaction,
        history_identity.key_id,
        request_id,
    )
    .await?;
    let payload_json = serde_json::to_value(&payload)
        .map_err(|_| AppError::storage("history_envelope_serialization"))?;
    let statistics =
        Database::history_statistics_in_transaction(transaction, &history_identity, &payload_json)
            .await?;
    let fact =
        Database::history_analysis_fact_in_transaction(transaction, &history_identity).await?;
    let egress =
        Database::history_egress_in_transaction(transaction, history_identity.request_id).await?;
    let transport =
        Database::history_transport_in_transaction(transaction, history_identity.request_id)
            .await?;
    let observation = sqlx::query("SELECT * FROM conversation_observations WHERE request_id=$1 AND key_id=$2 AND cluster_id=$3")
        .bind(request_id).bind(&key).bind(payload_json["session_context"]["session_id"].as_str())
        .fetch_optional(&mut **transaction).await?;
    let execution = observation
        .as_ref()
        .map(super::requests::conversations::execution_metadata_from_row)
        .transpose()?
        .flatten();
    let structure = observation
        .as_ref()
        .map(super::requests::conversations::execution_structure_from_row)
        .transpose()?
        .flatten();
    let upstream_name: Option<String> = if let Some(upstream) = fact
        .get("upstream_account_id")
        .unwrap_or(&payload_json["upstream_account_id"])
        .as_str()
        .filter(|value| !value.is_empty())
    {
        sqlx::query_scalar("SELECT name FROM upstream_accounts WHERE id=$1")
            .bind(upstream)
            .fetch_optional(&mut **transaction)
            .await?
    } else {
        None
    };
    let filter_cost_micros: Option<i64> = None;
    let read_model = serde_json::json!({"archive":archive,"fact":fact,"upstream_name":upstream_name,"execution":execution,"structure":structure,"egress_attempts":egress,"transport_diagnostics":transport});
    let envelope = serde_json::json!({
        "version": 1, "source": "archive", "revision": revision,
        "tenant_id": tenant, "key_id": key, "request_id": request_id,
        "created_at": identity.try_get::<i64,_>("created_at")?,
        // This exact immutable archive identity survives source-table retirement.
        "archive_identity": {"tenant_id": tenant, "request_id": request_id},
        "payload": payload, "filter_cost_micros": filter_cost_micros, "statistics": statistics, "read_model": read_model, "originals": originals,
    });
    Ok((history_identity, envelope))
}

#[cfg(test)]
pub(super) async fn capture_event_in_transaction(
    transaction: &mut Transaction<'_, Any>,
    event_id: &str,
    event_at: i64,
) -> Result<(), AppError> {
    let row = sqlx::query("SELECT revision,tenant_id,key_id,created_at FROM request_history_export WHERE source='event' AND request_id=$1 AND created_at=$2 AND EXISTS(SELECT 1 FROM request_history_state WHERE id=1 AND mode<>'off')")
        .bind(event_id).bind(event_at).fetch_optional(&mut **transaction).await?;
    let Some(row) = row else {
        return Ok(());
    };
    let identity = crate::request_history::HistoryIdentity {
        source: "event".into(),
        request_id: parse_uuid(event_id.to_owned())?,
        tenant_id: parse_uuid(row.try_get("tenant_id")?)?,
        key_id: parse_uuid(row.try_get("key_id")?)?,
        created_at: event_at,
    };
    capture_event_envelope_in_transaction(transaction, &identity, row.try_get("revision")?).await
}

async fn capture_event_envelope_in_transaction(
    transaction: &mut Transaction<'_, Any>,
    identity: &crate::request_history::HistoryIdentity,
    revision: i64,
) -> Result<(), AppError> {
    capture_event_envelopes_in_transaction(transaction, &[(revision, identity.clone())]).await
}

struct LoadedEventCapture {
    revision: i64,
    identity: crate::request_history::HistoryIdentity,
    event: Option<(EventDraft, String, Option<i64>, Value)>,
}

async fn capture_event_envelopes_in_transaction(
    transaction: &mut Transaction<'_, Any>,
    rows: &[(i64, crate::request_history::HistoryIdentity)],
) -> Result<(), AppError> {
    use std::collections::{BTreeMap, HashMap};

    if rows.is_empty() {
        return Ok(());
    }
    const DAY_MS: i64 = 86_400_000;
    let mut days: BTreeMap<i64, Vec<usize>> = BTreeMap::new();
    for (index, (_, identity)) in rows.iter().enumerate() {
        days.entry(identity.created_at.div_euclid(DAY_MS))
            .or_default()
            .push(index);
    }
    let mut loaded = rows
        .iter()
        .map(|(revision, identity)| LoadedEventCapture {
            revision: *revision,
            identity: identity.clone(),
            event: None,
        })
        .collect::<Vec<_>>();

    for (day, indexes) in days {
        let mut wanted = HashMap::with_capacity(indexes.len());
        for index in &indexes {
            let identity = &rows[*index].1;
            wanted.insert(
                (
                    identity.request_id.to_string(),
                    identity.tenant_id.to_string(),
                    identity.key_id.to_string(),
                    identity.created_at,
                ),
                *index,
            );
        }
        let mut sql = format!(
            "SELECT e.*,locator.created_at AS capture_parent_created_at,CASE WHEN EXISTS(SELECT 1 FROM generation_jobs g WHERE g.id=e.request_id AND g.tenant_id=e.tenant_id AND g.key_id=e.key_id) THEN 'generation' ELSE 'native' END AS capture_archive_source FROM request_events e LEFT JOIN request_record_locators locator ON locator.id=e.request_id AND locator.tenant_id=e.tenant_id AND locator.key_id=e.key_id WHERE e.event_at >= {} AND e.event_at < {} AND e.event_id IN (",
            day * DAY_MS,
            (day + 1) * DAY_MS
        );
        for offset in 0..indexes.len() {
            if offset > 0 {
                sql.push(',');
            }
            sql.push_str(&format!("${}", offset + 1));
        }
        sql.push(')');
        let mut query = sqlx::query(sqlx::AssertSqlSafe(sql));
        for index in indexes {
            query = query.bind(rows[index].1.request_id.to_string());
        }
        let source_rows = query.fetch_all(&mut **transaction).await?;
        for row in source_rows {
            let key = (
                row.try_get::<String, _>("event_id")?,
                row.try_get::<String, _>("tenant_id")?,
                row.try_get::<String, _>("key_id")?,
                row.try_get::<i64, _>("event_at")?,
            );
            let Some(index) = wanted.get(&key).copied() else {
                continue;
            };
            let draft = EventDraft::from_row(&row)?;
            let archive_source: String = row.try_get("capture_archive_source")?;
            let parent_created_at: Option<i64> = row.try_get("capture_parent_created_at")?;
            let mut original = original_row(&row)?;
            if let Some(fields) = original.as_object_mut() {
                fields.remove("capture_parent_created_at");
                fields.remove("capture_archive_source");
            }
            loaded[index].event = Some((draft, archive_source, parent_created_at, original));
        }
    }

    let drafts = loaded
        .iter()
        .filter_map(|row| {
            row.event
                .as_ref()
                .map(|(draft, _, parent_created_at, _)| (draft.clone(), *parent_created_at))
        })
        .collect::<Vec<_>>();
    let payloads = Database::history_draft_events_in_transaction(transaction, &drafts).await?;
    let mut payloads = payloads.into_iter();
    let mut envelopes = Vec::with_capacity(loaded.len());
    for row in loaded {
        let (payload, archive_identity, original_event) =
            if let Some((draft, archive_source, _, original_event)) = row.event {
                let payload = payloads.next().flatten();
                (
                    payload,
                    Some(serde_json::json!({
                        "tenant_id": row.identity.tenant_id,
                        "request_id": draft.request_id,
                        "source": archive_source,
                    })),
                    original_event,
                )
            } else {
                (None, None, Value::Null)
            };
        let envelope = serde_json::json!({
            "originals": {"event": original_event},
            "version": 1,
            "source": "event",
            "revision": row.revision,
            "request_id": row.identity.request_id,
            "tenant_id": row.identity.tenant_id,
            "key_id": row.identity.key_id,
            "created_at": row.identity.created_at,
            "payload": payload,
            "read_model": null,
            "statistics": null,
            "filter_cost_micros": null,
            "archive_identity": archive_identity,
        });
        envelopes.push((row.identity, row.revision, envelope));
    }
    if envelopes.len() == 1 {
        let (identity, revision, envelope) = &envelopes[0];
        return insert_envelope_in_transaction(transaction, identity, *revision, envelope).await;
    }
    insert_envelopes_in_transaction(transaction, &envelopes).await
}

async fn insert_envelopes_in_transaction(
    transaction: &mut Transaction<'_, Any>,
    envelopes: &[(crate::request_history::HistoryIdentity, i64, Value)],
) -> Result<(), AppError> {
    use std::collections::HashSet;

    let mut identity_rows = String::from("VALUES ");
    for index in 0..envelopes.len() {
        if index > 0 {
            identity_rows.push(',');
        }
        let offset = index * 6;
        identity_rows.push_str(&format!(
            "(${0},${1},${2},${3},${4},${5})",
            offset + 1,
            offset + 2,
            offset + 3,
            offset + 4,
            offset + 5,
            offset + 6
        ));
    }
    let mut identity_query = sqlx::query(sqlx::AssertSqlSafe(identity_upsert_sql(&identity_rows)));
    for (identity, revision, _) in envelopes {
        identity_query = identity_query
            .bind(&identity.source)
            .bind(identity.request_id.to_string())
            .bind(identity.tenant_id.to_string())
            .bind(identity.key_id.to_string())
            .bind(identity.created_at)
            .bind(*revision);
    }
    let changed = identity_query.execute(&mut **transaction).await?;
    if changed.rows_affected() != envelopes.len() as u64 {
        return Err(AppError::storage("history_identity_changed"));
    }

    let frozen = envelopes
        .iter()
        .map(|(_, _, envelope)| {
            serde_json::to_string(envelope)
                .map_err(|_| AppError::storage("history_envelope_serialization"))
        })
        .collect::<Result<Vec<_>, _>>()?;
    let mut envelope_rows = String::from("VALUES ");
    for index in 0..envelopes.len() {
        if index > 0 {
            envelope_rows.push(',');
        }
        let offset = index * 7;
        envelope_rows.push_str(&format!(
            "(${},${},${},${},${},${},${})",
            offset + 1,
            offset + 2,
            offset + 3,
            offset + 4,
            offset + 5,
            offset + 6,
            offset + 7
        ));
    }
    let sql = format!(
        "{} RETURNING revision",
        immutable_envelope_insert_from(&envelope_rows)
    );
    let mut insert = sqlx::query(sqlx::AssertSqlSafe(sql));
    for ((identity, revision, _), snapshot) in envelopes.iter().zip(&frozen) {
        insert = insert
            .bind(revision)
            .bind(&identity.source)
            .bind(identity.request_id.to_string())
            .bind(identity.tenant_id.to_string())
            .bind(identity.key_id.to_string())
            .bind(identity.created_at)
            .bind(snapshot);
    }
    let inserted = insert
        .fetch_all(&mut **transaction)
        .await?
        .into_iter()
        .map(|row| row.try_get::<i64, _>("revision"))
        .collect::<Result<HashSet<_>, _>>()?;
    for ((identity, revision, _), snapshot) in envelopes.iter().zip(&frozen) {
        if !inserted.contains(revision) {
            verify_envelope_retry(transaction, identity, *revision, snapshot).await?;
        }
    }
    Ok(())
}

pub(super) async fn capture_native_in_transaction(
    transaction: &mut Transaction<'_, Any>,
    request_id: &str,
) -> Result<(), AppError> {
    // An off/shadow deployment keeps the existing capture contract. The durable
    // revision already allocated by its triggers also fences these fields.
    let identity = sqlx::query("SELECT revision, tenant_id, key_id, created_at FROM request_history_export WHERE source='native' AND request_id=$1 AND EXISTS (SELECT 1 FROM request_history_state WHERE id=1 AND mode <> 'off')")
        .bind(request_id).fetch_optional(&mut **transaction).await?;
    let Some(identity) = identity else {
        return Ok(());
    };
    let revision: i64 = identity.try_get("revision")?;
    let (history_identity, envelope) =
        source_native_envelope_in_transaction(transaction, request_id, &identity).await?;
    insert_envelope_in_transaction(transaction, &history_identity, revision, &envelope).await?;
    // Parent changes enqueue dependent event revisions durably through the
    // source journal. Capture those identities independently in the exporter;
    // never enumerate sibling events while holding this writer transaction.
    Ok(())
}

pub(super) async fn capture_generation_in_transaction(
    transaction: &mut Transaction<'_, Any>,
    request_id: &str,
) -> Result<(), AppError> {
    // An off/shadow deployment keeps the existing capture contract. The durable
    // revision already allocated by its triggers also fences these fields.
    let identity = sqlx::query("SELECT revision, tenant_id, key_id, created_at FROM request_history_export WHERE source='generation' AND request_id=$1 AND EXISTS (SELECT 1 FROM request_history_state WHERE id=1 AND mode <> 'off')")
        .bind(request_id).fetch_optional(&mut **transaction).await?;
    let Some(identity) = identity else {
        return Ok(());
    };
    let revision: i64 = identity.try_get("revision")?;
    let (history_identity, envelope) =
        source_generation_envelope_in_transaction(transaction, request_id, &identity).await?;
    insert_envelope_in_transaction(transaction, &history_identity, revision, &envelope).await?;
    // Parent changes enqueue dependent event revisions durably through the
    // source journal. Capture those identities independently in the exporter;
    // never enumerate sibling events while holding this writer transaction.
    Ok(())
}

pub(super) async fn capture_archive_in_transaction(
    transaction: &mut Transaction<'_, Any>,
    request_id: &str,
) -> Result<(), AppError> {
    // An off/shadow deployment keeps the existing capture contract. The durable
    // revision already allocated by its triggers also fences these fields.
    let identity = sqlx::query("SELECT revision, tenant_id, key_id, created_at FROM request_history_export WHERE source='archive' AND request_id=$1 AND EXISTS (SELECT 1 FROM request_history_state WHERE id=1 AND mode <> 'off')")
        .bind(request_id).fetch_optional(&mut **transaction).await?;
    let Some(identity) = identity else {
        return Ok(());
    };
    let revision: i64 = identity.try_get("revision")?;
    let (history_identity, envelope) =
        source_archive_envelope_in_transaction(transaction, request_id, &identity).await?;
    insert_envelope_in_transaction(transaction, &history_identity, revision, &envelope).await?;
    Ok(())
}

pub(super) async fn capture_request_in_transaction(
    transaction: &mut Transaction<'_, Any>,
    request_id: &str,
) -> Result<(), AppError> {
    let sources:Vec<String>=sqlx::query_scalar("SELECT source FROM request_history_export WHERE request_id=$1 AND source IN ('native','generation','archive') AND EXISTS (SELECT 1 FROM request_history_state WHERE id=1 AND mode<>'off')")
        .bind(request_id).fetch_all(&mut **transaction).await?;
    for source in sources {
        match source.as_str() {
            "native" => capture_native_in_transaction(transaction, request_id).await?,
            "generation" => capture_generation_in_transaction(transaction, request_id).await?,
            "archive" => capture_archive_in_transaction(transaction, request_id).await?,
            _ => unreachable!("bounded source SQL"),
        }
    }
    Ok(())
}

/// Ownership is immutable; revisions share the existing export sequence domain.
/// Keeping only the head and last receipt does not duplicate historical payloads.
pub(super) async fn capture_identity_in_transaction(
    transaction: &mut Transaction<'_, Any>,
    identity: &crate::request_history::HistoryIdentity,
    revision: i64,
) -> Result<(), AppError> {
    let changed = sqlx::query(sqlx::AssertSqlSafe(identity_upsert_sql(
        "VALUES ($1,$2,$3,$4,$5,$6)",
    )))
    .bind(&identity.source)
    .bind(identity.request_id.to_string())
    .bind(identity.tenant_id.to_string())
    .bind(identity.key_id.to_string())
    .bind(identity.created_at)
    .bind(revision)
    .execute(&mut **transaction)
    .await?;
    if changed.rows_affected() != 1 {
        return Err(AppError::storage("history_identity_changed"));
    }
    Ok(())
}

fn identity_upsert_sql(rows: &str) -> String {
    format!(
        "INSERT INTO request_history_identities (source,request_id,tenant_id,key_id,created_at,head_revision) {rows} ON CONFLICT(source,request_id) DO UPDATE SET head_revision=CASE WHEN excluded.head_revision>request_history_identities.head_revision THEN excluded.head_revision ELSE request_history_identities.head_revision END WHERE request_history_identities.tenant_id=excluded.tenant_id AND request_history_identities.key_id=excluded.key_id AND request_history_identities.created_at=excluded.created_at"
    )
}

async fn insert_envelope_in_transaction(
    transaction: &mut Transaction<'_, Any>,
    identity: &crate::request_history::HistoryIdentity,
    revision: i64,
    envelope: &Value,
) -> Result<(), AppError> {
    let postgres = transaction.as_mut().backend_name() == "PostgreSQL";
    if !postgres {
        capture_identity_in_transaction(transaction, identity, revision).await?;
    }
    // Native writers can already hold the request row. Freeze before taking
    // the identity lock and submit both writes in one PostgreSQL command.
    let frozen = serde_json::to_string(envelope)
        .map_err(|_| AppError::storage("history_envelope_serialization"))?;
    let changed = sqlx::query(sqlx::AssertSqlSafe(immutable_envelope_insert_sql(postgres)))
        .bind(revision)
        .bind(&identity.source)
        .bind(identity.request_id.to_string())
        .bind(identity.tenant_id.to_string())
        .bind(identity.key_id.to_string())
        .bind(identity.created_at)
        .bind(&frozen)
        .execute(&mut **transaction)
        .await?;
    if changed.rows_affected() == 0 {
        // Zero can also mean the UPSERT rejected a different owner. Its
        // conflict row stays locked even when the WHERE predicate was false.
        // Check that owner before looking up (or locking) any revision.
        if postgres
            && sqlx::query(
                "SELECT 1 FROM request_history_identities WHERE source=$1 AND request_id=$2
                 AND tenant_id=$3 AND key_id=$4 AND created_at=$5 AND head_revision >= $6",
            )
            .bind(&identity.source)
            .bind(identity.request_id.to_string())
            .bind(identity.tenant_id.to_string())
            .bind(identity.key_id.to_string())
            .bind(identity.created_at)
            .bind(revision)
            .fetch_optional(&mut **transaction)
            .await?
            .is_none()
        {
            return Err(AppError::storage("history_identity_changed"));
        }
        verify_envelope_retry(transaction, identity, revision, &frozen).await?;
    }
    Ok(())
}

fn immutable_envelope_insert_sql(postgres: bool) -> &'static str {
    use std::sync::LazyLock;
    static POSTGRES: LazyLock<String> = LazyLock::new(|| {
        let owner = identity_upsert_sql("VALUES ($2,$3,$4,$5,$6,$1)");
        // The head may already be newer. Freeze the input revision, never
        // the head, and keep RETURNING internal (no snapshot DataRow).
        let insert = immutable_envelope_insert_from(
            "SELECT $1,$2,$3,$4,$5,$6,$7 WHERE EXISTS (SELECT FROM owned)",
        );
        format!("WITH owned AS ( {owner} RETURNING 1 ) {insert}")
    });
    static SQLITE: LazyLock<String> =
        LazyLock::new(|| immutable_envelope_insert_from("VALUES ($1,$2,$3,$4,$5,$6,$7)"));
    if postgres { &POSTGRES } else { &SQLITE }
}

fn immutable_envelope_insert_from(rows: &str) -> String {
    format!(
        "INSERT INTO request_history_immutable_outbox (revision,source,request_id,tenant_id,key_id,created_at,snapshot) {rows} ON CONFLICT(revision) DO NOTHING"
    )
}

// A concurrent insert can win after the INSERT statement snapshot. Verify in
// a fresh statement and lock the winner through commit, without rewriting it
// or returning its potentially large snapshot to the application.
async fn verify_envelope_retry(
    transaction: &mut Transaction<'_, Any>,
    identity: &crate::request_history::HistoryIdentity,
    revision: i64,
    frozen: &str,
) -> Result<(), AppError> {
    let (collation, lock) = if transaction.as_mut().backend_name() == "PostgreSQL" {
        ("\"C\"", "FOR UPDATE")
    } else {
        ("BINARY", "")
    };
    let sql = format!(
        "SELECT 1 FROM request_history_immutable_outbox WHERE revision=$1
         AND source COLLATE {collation}=$2 AND request_id COLLATE {collation}=$3
         AND tenant_id COLLATE {collation}=$4 AND key_id COLLATE {collation}=$5
         AND created_at=$6 AND snapshot COLLATE {collation}=$7 {lock}"
    );
    let matched = sqlx::query(sqlx::AssertSqlSafe(sql))
        .bind(revision)
        .bind(&identity.source)
        .bind(identity.request_id.to_string())
        .bind(identity.tenant_id.to_string())
        .bind(identity.key_id.to_string())
        .bind(identity.created_at)
        .bind(frozen)
        .fetch_optional(&mut **transaction)
        .await?;
    if matched.is_none() {
        return Err(AppError::storage("history_envelope_revision_conflict"));
    }
    Ok(())
}

/// Decode the frozen capture without rebuilding its source at a newer schema.
pub(super) fn decode_captured_envelope(
    frozen: &str,
    identity: &crate::request_history::HistoryIdentity,
    revision: i64,
) -> Result<Value, crate::request_history::HistoryError> {
    use crate::request_history::{HistoryError, HistoryIdentity};
    let envelope: Value = serde_json::from_str(frozen)?;
    if envelope["version"].as_i64() != Some(1)
        || !matches!(
            envelope["source"].as_str(),
            Some("native" | "generation" | "archive" | "event")
        )
    {
        return Err(HistoryError::Invalid(
            "immutable history envelope version or source",
        ));
    }
    // Borrow the five identity fields without copying originals or the read model.
    let captured: HistoryIdentity = serde::Deserialize::deserialize(&envelope)?;
    if captured != *identity || envelope["revision"].as_i64() != Some(revision) {
        return Err(HistoryError::Invalid("immutable history envelope revision"));
    }
    Ok(envelope)
}

fn delivery_views(
    envelope: &Value,
) -> Result<(crate::model::RequestArchiveRefs, crate::model::RequestView), serde_json::Error> {
    let mut archive: crate::model::RequestArchiveRefs =
        serde::Deserialize::deserialize(&envelope["read_model"]["archive"])?;
    let canonical: crate::model::RequestView =
        serde::Deserialize::deserialize(&envelope["payload"])?;
    // Resolution may enrich the private view. Keep the decoded public view
    // independent so only the existing supplier-error rule can change it.
    archive.view = canonical.clone();
    Ok((archive, canonical))
}

impl Database {
    pub(crate) fn exact_history_window(&self) -> usize {
        if matches!(self.backend, DatabaseBackend::PostgreSql) {
            PREPARATION_WINDOW_SIZE
        } else {
            // Preparing a missing snapshot can take SQLite's writer slot.
            1
        }
    }

    pub(crate) async fn history_native_business_originals(
        &self,
        identity: &crate::request_history::HistoryIdentity,
    ) -> Result<Value, AppError> {
        let mut transaction = self.pool.begin().await?;
        let request = sqlx::query("SELECT * FROM request_records WHERE id=$1 AND tenant_id=$2 AND key_id=$3 AND created_at=$4")
            .bind(identity.request_id.to_string()).bind(identity.tenant_id.to_string()).bind(identity.key_id.to_string()).bind(identity.created_at)
            .fetch_one(&mut *transaction).await?;
        let terminal = sqlx::query("SELECT * FROM terminal_projection_outbox WHERE request_id=$1 AND tenant_id=$2 AND key_id=$3 AND created_at=$4")
            .bind(identity.request_id.to_string()).bind(identity.tenant_id.to_string()).bind(identity.key_id.to_string()).bind(identity.created_at)
            .fetch_optional(&mut *transaction).await?;
        let mut originals = serde_json::json!({"request": original_row(&request)?, "terminal":terminal.as_ref().map(original_row).transpose()?.unwrap_or(Value::Null)});
        for (name, sql) in [
            (
                "statistics",
                "SELECT * FROM request_stats_facts WHERE request_id=$1",
            ),
            (
                "egress",
                "SELECT * FROM request_egress_attempts WHERE request_id=$1 ORDER BY observed_at,attempt_id",
            ),
            (
                "transport",
                "SELECT * FROM request_upstream_transport_diagnostics WHERE request_id=$1 ORDER BY observed_at,route_id,upstream_account_id",
            ),
            (
                "observations",
                "SELECT * FROM conversation_observations WHERE request_id=$1 ORDER BY cluster_id,key_id",
            ),
        ] {
            let rows = sqlx::query(sqlx::AssertSqlSafe(sql))
                .bind(identity.request_id.to_string())
                .fetch_all(&mut *transaction)
                .await?;
            originals[name] =
                Value::Array(rows.iter().map(original_row).collect::<Result<_, _>>()?);
        }
        transaction.rollback().await?;
        Ok(originals)
    }

    /// Build stable archive metadata after SQL snapshot capture. This
    /// shared path keeps baseline and ordinary delivery byte/hash compatible.
    pub(crate) async fn history_build_envelope_with_batch(
        &self,
        envelope: &Value,
        identity: crate::request_history::HistoryIdentity,
        revision: i64,
        summaries: &SummaryBatch,
    ) -> Result<crate::request_history::HistorySnapshot, crate::request_history::HistoryError> {
        use crate::request_history::{HistoryError, HistorySnapshot};
        let event = identity.source == "event";
        let mut payload =
            (event && !envelope["payload"].is_null()).then(|| envelope["payload"].clone());
        let mut read_model = if event {
            Value::Null // Rebuilt below from the resolved event and its original.
        } else {
            envelope["read_model"].clone()
        };
        let statistics: Option<crate::request_history::HistoryStatistics> =
            serde::Deserialize::deserialize(&envelope["statistics"])?;
        if !event && !envelope["payload"].is_null() {
            let (archive, mut canonical) = delivery_views(envelope)?;
            // A successful frozen pair already carries both raw roots. Resolve
            // only committed retirement metadata, as on historical reads.
            let mut archive = if archive
                .view
                .status_code
                .is_some_and(|s| (200..300).contains(&s))
                && archive.request_archive_state == crate::model::RequestArchiveState::Bound
                && archive.response_archive_state == crate::model::RequestArchiveState::Bound
                && archive.response_object.is_some()
            {
                self.resolve_history_snapshot_archive(&identity, archive)
                    .await?
            } else if identity.source == "native" {
                self.resolve_raw_archive_roots(identity.tenant_id, archive)
                    .await?
            } else {
                archive
            };
            // Match source history_snapshot: raw-root availability
            // enriches private archive refs, not the SQL canonical
            // archive_state. Public list enrichment adds only a
            // supplier summary for errors.
            if identity.source == "native"
                && canonical.status_code.is_some_and(|status| status >= 400)
            {
                canonical.supplier_error = archive.view.supplier_error.clone();
            }
            archive.view = canonical;
            payload = Some(serde_json::to_value(&archive.view)?);
            read_model["archive"] = serde_json::to_value(archive)?;
        } else if let Some(payload) = &mut payload
            && envelope["archive_identity"]["source"].as_str() != Some("generation")
        {
            let native_request = envelope["archive_identity"]["request_id"]
                .as_str()
                .ok_or(HistoryError::Invalid("immutable event archive identity"))?;
            let request = parse_uuid(native_request.to_owned())?;
            if let Some(summary) = summaries
                .get_or_load(identity.tenant_id, request, || async {
                    self.body_archive()?
                        .supplier_summary(identity.tenant_id, request)
                        .await
                })
                .await?
            {
                payload["supplier_error"] = serde_json::to_value(summary)?;
            }
        }
        if event {
            read_model = crate::request_history::event_original::read_model(
                &identity,
                payload.as_ref().unwrap_or(&Value::Null),
                &envelope["originals"]["event"],
            )?;
        }
        if identity.source == "native"
            && let Some(payload) = &payload
        {
            let fidelity = crate::request_history::native_original::read_model_with_archive(
                (&identity, revision),
                payload,
                statistics.as_ref(),
                &read_model,
                &envelope["originals"],
                self.archive.as_deref(),
            )
            .await?;
            read_model["native_original"] = fidelity;
        }
        Ok(HistorySnapshot {
            identity,
            revision,
            payload,
            read_model,
            filter_cost_micros: serde_json::from_value(envelope["filter_cost_micros"].clone())?,
            statistics,
        })
    }

    /// Transfer a bounded journal page to immutable envelopes while locking the
    /// existing revision fence. Revisions of one identity stay ordered with one
    /// transaction each; distinct identities run in bounded preparation windows.
    /// Source triggers cannot commit a newer revision halfway through a capture.
    #[cfg(test)]
    pub(crate) async fn history_capture_pending(&self, page_size: i64) -> Result<(), AppError> {
        self.history_capture_pending_scoped(page_size, None, None, PageOrder::Oldest)
            .await?;
        Ok(())
    }
    pub(super) async fn history_capture_pending_scoped(
        &self,
        page_size: i64,
        ceiling: Option<i64>,
        scope: Option<&crate::request_history::ExactEventExport>,
        order: PageOrder,
    ) -> Result<Option<Vec<AnyRow>>, AppError> {
        if self.history_mode().await.map_err(AppError::from)? == "off" {
            return Ok(None);
        }
        let lock = if matches!(self.backend, DatabaseBackend::PostgreSql) {
            " FOR UPDATE SKIP LOCKED"
        } else {
            ""
        };
        // Source writers update their source row before their AFTER trigger
        // advances this journal. Hold its revision fence while reading source
        // rows with plain MVCC SELECTs; never reverse it with source FOR UPDATE.
        // A committed envelope needs no source read or journal lock. Probe only
        // the bounded page; misses still recheck under the writer fence below.
        // The two queues can have different heads (retired sources, older
        // revisions, or an in-flight ACK). Only reuse a full page of matching
        // primary keys, selected under the same snapshot and ceiling. Never
        // substitute a capture for an already frozen delivery.
        let reuse = if scope.is_none() && matches!(self.backend, DatabaseBackend::PostgreSql) {
            format!(
                "CASE WHEN i.delivery_snapshot IS NULL AND i.revision IN (
                SELECT revision FROM request_history_immutable_outbox
                WHERE revision<=COALESCE($7,9223372036854775807)
                ORDER BY revision {} LIMIT $1) THEN 1 ELSE 0 END",
                order.sql()
            )
        } else {
            "0".to_owned()
        };
        let rows=sqlx::query(sqlx::AssertSqlSafe(format!("WITH page AS MATERIALIZED (
            SELECT revision,source,request_id,tenant_id,key_id,created_at FROM request_history_export
            WHERE snapshot IS NULL AND revision<=COALESCE($7,9223372036854775807)
              AND ($2 IS NULL OR (revision=$2 AND source=$8 AND request_id=$3 AND tenant_id=$4 AND key_id=$5 AND created_at=$6))
            ORDER BY revision {} LIMIT $1)
            SELECT p.*,i.snapshot AS snapshot,CAST(NULL AS TEXT) AS legacy_snapshot,
                CAST(NULL AS TEXT) AS delivery_snapshot, {reuse} AS reusable FROM page p
            LEFT JOIN request_history_immutable_outbox i
              ON i.revision=p.revision AND i.source=p.source AND i.request_id=p.request_id
              AND i.tenant_id=p.tenant_id AND i.key_id=p.key_id AND i.created_at=p.created_at
            ORDER BY p.revision", order.sql())))
            .bind(page_size).bind(scope.map(|s|s.revision)).bind(scope.map(|s|s.identity.request_id.to_string())).bind(scope.map(|s|s.identity.tenant_id.to_string())).bind(scope.map(|s|s.identity.key_id.to_string())).bind(scope.map(|s|s.identity.created_at)).bind(ceiling).bind(scope.map(|s|s.identity.source.as_str())).fetch_all(&self.pool).await?;
        if !rows.is_empty()
            && rows.len() as i64 == page_size
            && rows
                .iter()
                .all(|row| row.try_get::<i32, _>("reusable").ok() == Some(1))
        {
            // Validate every capture before any delivery can be frozen. Keep
            // the raw bytes for the normal conditional freeze, not a new DTO.
            for row in &rows {
                let identity =
                    super::request_history::history_identity(row).map_err(AppError::from)?;
                let frozen: String = row.try_get("snapshot")?;
                decode_captured_envelope(&frozen, &identity, row.try_get("revision")?)
                    .map_err(AppError::from)?;
            }
            return Ok(Some(rows));
        }
        let pending = rows
            .into_iter()
            .map(|row| {
                let revision: i64 = row.try_get("revision")?;
                let identity = crate::request_history::HistoryIdentity {
                    source: row.try_get("source")?,
                    request_id: parse_uuid(row.try_get("request_id")?)?,
                    tenant_id: parse_uuid(row.try_get("tenant_id")?)?,
                    key_id: parse_uuid(row.try_get("key_id")?)?,
                    created_at: row.try_get("created_at")?,
                };
                let captured: Option<String> = row.try_get("snapshot")?;
                Ok::<_, AppError>(PendingHistoryCapture {
                    revision,
                    identity,
                    captured,
                })
            })
            .collect::<Result<Vec<_>, _>>()?;
        let groups = group_pending_history_captures(pending);
        if matches!(self.backend, DatabaseBackend::PostgreSql) {
            use futures_util::{StreamExt, stream};
            enum CaptureTask {
                Event(Vec<PendingHistoryCapture>),
                Group(Vec<PendingHistoryCapture>),
            }
            let database = self;
            let mut event_rows = Vec::new();
            let mut sequential_groups = Vec::new();
            for group in groups {
                if group.len() == 1 && group[0].identity.source == "event" {
                    event_rows.push(group.into_iter().next().expect("single row"));
                } else {
                    sequential_groups.push(group);
                }
            }
            let mut event_batches: Vec<Vec<PendingHistoryCapture>> = Vec::new();
            for row in event_rows {
                if event_batches
                    .last()
                    .is_none_or(|batch| batch.len() == POSTGRES_WRITE_ROWS)
                {
                    event_batches.push(Vec::with_capacity(POSTGRES_WRITE_ROWS));
                }
                event_batches
                    .last_mut()
                    .expect("event batch was just allocated")
                    .push(row);
            }
            let tasks = event_batches
                .into_iter()
                .map(CaptureTask::Event)
                .chain(sequential_groups.into_iter().map(CaptureTask::Group));
            let capture = preparation_windows(stream::iter(tasks).map(move |task| {
                let database = database;
                async move {
                    match task {
                        CaptureTask::Event(batch) => {
                            database.capture_event_batch(batch, lock).await
                        }
                        CaptureTask::Group(group) => {
                            database.capture_history_group(group, lock).await
                        }
                    }
                }
            }));
            futures_util::pin_mut!(capture);
            while let Some(result) = capture.next().await {
                result?;
            }
            return Ok(None);
        }
        // SQLite has one writer; serializing avoids deferred read-to-write
        // upgrade races while PostgreSQL overlaps independent transactions.
        for group in groups {
            self.capture_history_group(group, lock).await?;
        }
        Ok(None)
    }

    async fn capture_event_batch(
        &self,
        rows: Vec<PendingHistoryCapture>,
        lock: &str,
    ) -> Result<(), AppError> {
        use std::collections::HashMap;

        let mut identities = HashMap::with_capacity(rows.len());
        for row in rows {
            if let Some(frozen) = &row.captured {
                decode_captured_envelope(frozen, &row.identity, row.revision)
                    .map_err(AppError::from)?;
                continue;
            }
            identities.insert(row.revision, row.identity);
        }
        if identities.is_empty() {
            return Ok(());
        }
        let mut revisions = identities.keys().copied().collect::<Vec<_>>();
        revisions.sort_unstable();
        let placeholders = (1..=revisions.len())
            .map(|index| format!("${index}"))
            .collect::<Vec<_>>()
            .join(",");
        let mut transaction = self.pool.begin().await?;
        let lock_sql = format!(
            "SELECT revision,source,request_id,tenant_id,key_id,created_at FROM request_history_export WHERE source='event' AND snapshot IS NULL AND revision IN ({placeholders}) ORDER BY revision{lock}"
        );
        let mut lock_query = sqlx::query(sqlx::AssertSqlSafe(lock_sql));
        for revision in &revisions {
            lock_query = lock_query.bind(revision);
        }
        let locked_rows = lock_query.fetch_all(&mut *transaction).await?;
        let mut locked = Vec::with_capacity(locked_rows.len());
        for row in locked_rows {
            let revision: i64 = row.try_get("revision")?;
            let identity = crate::request_history::HistoryIdentity {
                source: row.try_get("source")?,
                request_id: parse_uuid(row.try_get("request_id")?)?,
                tenant_id: parse_uuid(row.try_get("tenant_id")?)?,
                key_id: parse_uuid(row.try_get("key_id")?)?,
                created_at: row.try_get("created_at")?,
            };
            if identities.get(&revision) == Some(&identity) {
                locked.push((revision, identity));
            }
        }
        if locked.is_empty() {
            transaction.commit().await?;
            return Ok(());
        }

        let revisions = locked
            .iter()
            .map(|(revision, _)| *revision)
            .collect::<Vec<_>>();
        let placeholders = (1..=revisions.len())
            .map(|index| format!("${index}"))
            .collect::<Vec<_>>()
            .join(",");
        let captured_sql = format!(
            "SELECT revision,source,request_id,tenant_id,key_id,created_at,snapshot FROM request_history_immutable_outbox WHERE revision IN ({placeholders})"
        );
        let mut captured_query = sqlx::query(sqlx::AssertSqlSafe(captured_sql));
        for revision in &revisions {
            captured_query = captured_query.bind(revision);
        }
        let mut captured = HashMap::new();
        for row in captured_query.fetch_all(&mut *transaction).await? {
            captured.insert(row.try_get::<i64, _>("revision")?, row);
        }

        let mut remaining = Vec::new();
        for (revision, identity) in locked {
            if let Some(row) = captured.get(&revision) {
                let stored_identity = crate::request_history::HistoryIdentity {
                    source: row.try_get("source")?,
                    request_id: parse_uuid(row.try_get("request_id")?)?,
                    tenant_id: parse_uuid(row.try_get("tenant_id")?)?,
                    key_id: parse_uuid(row.try_get("key_id")?)?,
                    created_at: row.try_get("created_at")?,
                };
                if stored_identity != identity {
                    return Err(AppError::storage("immutable_history_capture_identity"));
                }
                let frozen: String = row.try_get("snapshot")?;
                decode_captured_envelope(&frozen, &identity, revision).map_err(AppError::from)?;
            } else {
                remaining.push((revision, identity));
            }
        }
        capture_event_envelopes_in_transaction(&mut transaction, &remaining).await?;
        transaction.commit().await?;
        Ok(())
    }

    async fn capture_history_group(
        &self,
        rows: Vec<PendingHistoryCapture>,
        lock: &str,
    ) -> Result<(), AppError> {
        for row in rows {
            let PendingHistoryCapture {
                revision,
                identity,
                captured,
            } = row;
            if let Some(frozen) = captured {
                decode_captured_envelope(&frozen, &identity, revision).map_err(AppError::from)?;
                continue;
            }
            let mut transaction = self.pool.begin().await?;
            let locked=sqlx::query(sqlx::AssertSqlSafe(format!("SELECT revision,tenant_id,key_id,created_at FROM request_history_export WHERE revision=$1 AND source=$2 AND request_id=$3 AND tenant_id=$4 AND key_id=$5 AND created_at=$6 AND snapshot IS NULL{lock}")))
                .bind(revision).bind(&identity.source).bind(identity.request_id.to_string())
                .bind(identity.tenant_id.to_string()).bind(identity.key_id.to_string()).bind(identity.created_at)
                .fetch_optional(&mut *transaction).await?;
            if locked.is_none() {
                continue;
            }
            // A committed immutable capture owns this revision even when the
            // source or its DTO has since changed or retired.
            if let Some(captured) = sqlx::query("SELECT source,request_id,tenant_id,key_id,created_at,snapshot FROM request_history_immutable_outbox WHERE revision=$1")
                .bind(revision).fetch_optional(&mut *transaction).await?
            {
                let stored_identity = crate::request_history::HistoryIdentity {
                    source: captured.try_get("source")?,
                    request_id: parse_uuid(captured.try_get("request_id")?)?,
                    tenant_id: parse_uuid(captured.try_get("tenant_id")?)?,
                    key_id: parse_uuid(captured.try_get("key_id")?)?,
                    created_at: captured.try_get("created_at")?,
                };
                if stored_identity != identity {
                    return Err(AppError::storage("immutable_history_capture_identity"));
                }
                let frozen: String = captured.try_get("snapshot")?;
                decode_captured_envelope(&frozen, &identity, revision).map_err(AppError::from)?;
                transaction.commit().await?;
                continue;
            }
            let request_id = identity.request_id.to_string();
            if identity.source == "event" {
                capture_event_envelope_in_transaction(&mut transaction, &identity, revision)
                    .await?;
                transaction.commit().await?;
                continue;
            }
            // The partition-pruned native read also establishes existence.
            // Only a missing request (not a missing dependency) is a tombstone.
            let locked_identity = locked.as_ref().expect("journal identity is locked");
            let captured = if identity.source == "native" {
                optional_native_envelope(&mut transaction, &request_id, locked_identity).await?
            } else {
                let source_sql = match identity.source.as_str() {
                    "generation" => {
                        "SELECT 1 FROM generation_jobs WHERE id=$1 AND tenant_id=$2 AND key_id=$3 AND created_at=$4"
                    }
                    "archive" => {
                        "SELECT 1 FROM session_archive_unlinked_requests WHERE archive_request_id=$1 AND tenant_id=$2 AND key_id=$3 AND source_started_at=$4"
                    }
                    _ => return Err(AppError::storage("immutable_history_unknown_source")),
                };
                let exists = sqlx::query(sqlx::AssertSqlSafe(source_sql))
                    .bind(&request_id)
                    .bind(identity.tenant_id.to_string())
                    .bind(identity.key_id.to_string())
                    .bind(identity.created_at)
                    .fetch_optional(&mut *transaction)
                    .await?
                    .is_some();
                if !exists {
                    None
                } else if identity.source == "generation" {
                    Some(
                        source_generation_envelope_in_transaction(
                            &mut transaction,
                            &request_id,
                            locked_identity,
                        )
                        .await?,
                    )
                } else {
                    Some(
                        source_archive_envelope_in_transaction(
                            &mut transaction,
                            &request_id,
                            locked_identity,
                        )
                        .await?,
                    )
                }
            };
            let (captured_identity, envelope) = captured.unwrap_or_else(|| {
                let envelope = serde_json::json!({"version":1,"source":identity.source,"revision":revision,"request_id":identity.request_id,"tenant_id":identity.tenant_id,"key_id":identity.key_id,"created_at":identity.created_at,"payload":null,"read_model":null,"statistics":null,"filter_cost_micros":null});
                (identity, envelope)
            });
            insert_envelope_in_transaction(
                &mut transaction,
                &captured_identity,
                revision,
                &envelope,
            )
            .await?;
            transaction.commit().await?;
        }
        Ok(())
    }

    /// Resolve immutable object identities only after the producer committed.
    /// Once resolved, delivery bytes are frozen for retries and exact ACK.
    #[cfg(test)]
    pub(crate) async fn history_immutable_pending(
        &self,
        page_size: i64,
        ceiling: Option<i64>,
    ) -> Result<Vec<crate::request_history::HistorySnapshot>, crate::request_history::HistoryError>
    {
        self.history_immutable_pending_scoped(page_size, ceiling, None, PageOrder::Oldest)
            .await
    }
    pub(crate) async fn history_immutable_pending_scoped(
        &self,
        page_size: i64,
        ceiling: Option<i64>,
        scope: Option<&crate::request_history::ExactEventExport>,
        order: PageOrder,
    ) -> Result<Vec<crate::request_history::HistorySnapshot>, crate::request_history::HistoryError>
    {
        // Select only the indexed page before probing the legacy journal.
        // The join preserves the original legacy lookup identity and avoids one
        // connection checkout / SQL round trip per unfrozen delivery.
        let rows = sqlx::query(sqlx::AssertSqlSafe(format!("WITH page AS MATERIALIZED (SELECT revision,source,request_id,tenant_id,key_id,created_at,CASE WHEN delivery_snapshot IS NULL THEN snapshot END AS snapshot,delivery_snapshot FROM request_history_immutable_outbox WHERE revision <= COALESCE($2,9223372036854775807) AND ($3 IS NULL OR (revision=$3 AND source=$8 AND request_id=$4 AND tenant_id=$5 AND key_id=$6 AND created_at=$7)) ORDER BY revision {} LIMIT $1) SELECT p.*,e.snapshot AS legacy_snapshot FROM page p LEFT JOIN request_history_export e ON p.delivery_snapshot IS NULL AND e.revision=p.revision AND e.source=p.source AND e.request_id=p.request_id ORDER BY p.revision", order.sql())))
            .bind(page_size).bind(ceiling).bind(scope.map(|s|s.revision)).bind(scope.map(|s|s.identity.request_id.to_string())).bind(scope.map(|s|s.identity.tenant_id.to_string())).bind(scope.map(|s|s.identity.key_id.to_string())).bind(scope.map(|s|s.identity.created_at)).bind(scope.map(|s|s.identity.source.as_str())).fetch_all(&self.pool).await?;
        self.prepare_immutable_history_page(rows).await
    }

    pub(super) async fn prepare_immutable_history_page(
        &self,
        rows: Vec<AnyRow>,
    ) -> Result<Vec<crate::request_history::HistorySnapshot>, crate::request_history::HistoryError>
    {
        use crate::request_history::{HistoryError, HistorySnapshot};
        use futures_util::{StreamExt, stream};
        let mut snapshots = Vec::with_capacity(rows.len());
        let summaries = SummaryBatch::default();
        let prepared = stream::iter(rows).map(|row| {
            let summaries = &summaries;
            async move {
                let revision: i64 = row.try_get("revision")?;
                let identity = super::request_history::history_identity(&row)?;
                if let Some(frozen) = row.try_get::<Option<String>, _>("delivery_snapshot")? {
                    return Ok::<_, HistoryError>(PreparedHistoryDelivery {
                        identity,
                        revision,
                        original: None,
                        delivery: frozen,
                    });
                }
                let original: String = row.try_get("snapshot")?;
                let envelope = decode_captured_envelope(&original, &identity, revision)?;
                let delivery =
                    if let Some(legacy) = row.try_get::<Option<String>, _>("legacy_snapshot")? {
                        serde_json::from_str::<HistorySnapshot>(&legacy)?
                    } else {
                        self.history_build_envelope_with_batch(
                            &envelope,
                            identity.clone(),
                            revision,
                            summaries,
                        )
                        .await?
                    };
                if delivery.identity != identity || delivery.revision != revision {
                    return Err(HistoryError::Invalid(
                        "immutable prepared delivery identity",
                    ));
                }
                let frozen = serde_json::to_string(&delivery)?;
                Ok(PreparedHistoryDelivery {
                    identity,
                    revision,
                    original: Some(original),
                    delivery: frozen,
                })
            }
        });
        let prepared = preparation_windows(prepared);
        futures_util::pin_mut!(prepared);
        if matches!(self.backend, DatabaseBackend::PostgreSql) {
            let mut window = Vec::with_capacity(POSTGRES_WRITE_ROWS);
            let mut window_bytes = 0usize;
            while let Some(result) = prepared.next().await {
                let delivery = match result {
                    Ok(delivery) => delivery,
                    Err(error) => {
                        if !window.is_empty() {
                            self.freeze_prepared_history_window_postgres(
                                std::mem::take(&mut window),
                                &mut snapshots,
                            )
                            .await?;
                        }
                        return Err(error);
                    }
                };
                // Keep every revision and its page order. A single large
                // envelope must still make progress without growing the batch.
                let bytes = delivery
                    .delivery
                    .len()
                    .saturating_add(delivery.original.as_ref().map_or(0, String::len));
                if !window.is_empty() && window_bytes.saturating_add(bytes) > FREEZE_TARGET_BYTES {
                    self.freeze_prepared_history_window_postgres(
                        std::mem::take(&mut window),
                        &mut snapshots,
                    )
                    .await?;
                    window_bytes = 0;
                }
                window.push(delivery);
                window_bytes += bytes;
                if window.len() == POSTGRES_WRITE_ROWS || window_bytes >= FREEZE_TARGET_BYTES {
                    self.freeze_prepared_history_window_postgres(
                        std::mem::take(&mut window),
                        &mut snapshots,
                    )
                    .await?;
                    window_bytes = 0;
                }
            }
            if !window.is_empty() {
                self.freeze_prepared_history_window_postgres(window, &mut snapshots)
                    .await?;
            }
        } else {
            while let Some(result) = prepared.next().await {
                let PreparedHistoryDelivery {
                    identity,
                    revision,
                    original,
                    delivery,
                } = result?;
                let stored = if let Some(original) = original {
                    // No row means the captured envelope changed/disappeared.
                    // A returned NULL means our bytes won or exactly match the
                    // concurrent winner. Otherwise use the winner's stored bytes.
                    sqlx::query_scalar::<_, Option<String>>(FREEZE_DELIVERY)
                        .bind(&delivery)
                        .bind(revision)
                        .bind(original)
                        .bind(&identity.source)
                        .bind(identity.request_id.to_string())
                        .bind(identity.tenant_id.to_string())
                        .bind(identity.key_id.to_string())
                        .bind(identity.created_at)
                        .fetch_optional(&self.pool)
                        .await?
                        .map(|other| other.unwrap_or(delivery))
                } else {
                    Some(delivery)
                };
                if let Some(stored) = stored {
                    let snapshot: HistorySnapshot = serde_json::from_str(&stored)?;
                    if snapshot.identity != identity || snapshot.revision != revision {
                        return Err(HistoryError::Invalid("immutable frozen delivery identity"));
                    }
                    snapshots.push(snapshot);
                }
            }
        }
        Ok(snapshots)
    }

    async fn freeze_prepared_history_window_postgres(
        &self,
        deliveries: Vec<PreparedHistoryDelivery>,
        snapshots: &mut Vec<crate::request_history::HistorySnapshot>,
    ) -> Result<(), crate::request_history::HistoryError> {
        use crate::request_history::{HistoryError, HistorySnapshot};
        use std::collections::HashMap;

        let update_count = deliveries
            .iter()
            .filter(|delivery| delivery.original.is_some())
            .count();
        let mut stored_by_revision = HashMap::with_capacity(update_count);
        if update_count > 0 {
            let sql = postgres_freeze_delivery_sql(update_count);
            let mut query = sqlx::query(sqlx::AssertSqlSafe(sql));
            for delivery in deliveries
                .iter()
                .filter(|delivery| delivery.original.is_some())
            {
                query = query
                    .bind(delivery.revision)
                    .bind(&delivery.delivery)
                    .bind(
                        delivery
                            .original
                            .as_deref()
                            .expect("filtered freeze delivery has an original"),
                    )
                    .bind(&delivery.identity.source)
                    .bind(delivery.identity.request_id.to_string())
                    .bind(delivery.identity.tenant_id.to_string())
                    .bind(delivery.identity.key_id.to_string())
                    .bind(delivery.identity.created_at);
            }
            for row in query.fetch_all(&self.pool).await? {
                let revision: i64 = row.try_get(0)?;
                let winner: Option<String> = row.try_get(1)?;
                stored_by_revision.insert(revision, winner);
            }
        }

        // Iterate in prepared-page order. A missing returning row means the
        // captured envelope or identity changed, or the row was deleted; skip
        // it exactly as the scalar FREEZE_DELIVERY path does. NULL means our
        // bytes won or matched the concurrent winner; otherwise retain theirs.
        for PreparedHistoryDelivery {
            identity,
            revision,
            original,
            delivery,
        } in deliveries
        {
            let stored = if original.is_some() {
                match stored_by_revision.remove(&revision) {
                    Some(winner) => winner.unwrap_or(delivery),
                    None => continue,
                }
            } else {
                delivery
            };
            let snapshot: HistorySnapshot = serde_json::from_str(&stored)?;
            if snapshot.identity != identity || snapshot.revision != revision {
                return Err(HistoryError::Invalid("immutable frozen delivery identity"));
            }
            snapshots.push(snapshot);
        }
        Ok(())
    }
}

fn postgres_freeze_delivery_sql(row_count: usize) -> String {
    use std::fmt::Write;

    let mut values = String::new();
    for index in 0..row_count {
        if index > 0 {
            values.push(',');
        }
        let base = index * 8 + 1;
        write!(
            values,
            "(${base}::BIGINT,${}::TEXT,${}::TEXT,${}::TEXT,${}::TEXT,${}::TEXT,${}::TEXT,${}::BIGINT)",
            base + 1,
            base + 2,
            base + 3,
            base + 4,
            base + 5,
            base + 6,
            base + 7,
        )
        .expect("writing to a String cannot fail");
    }
    format!(
        "UPDATE request_history_immutable_outbox AS target
         SET delivery_snapshot=COALESCE(target.delivery_snapshot,incoming.delivery)
         FROM (VALUES {values}) AS incoming(revision,delivery,original,source,request_id,tenant_id,key_id,created_at)
         WHERE target.revision=incoming.revision AND target.snapshot=incoming.original
           AND target.source=incoming.source AND target.request_id=incoming.request_id
           AND target.tenant_id=incoming.tenant_id AND target.key_id=incoming.key_id
           AND target.created_at=incoming.created_at
         RETURNING target.revision,NULLIF(target.delivery_snapshot,incoming.delivery)"
    )
}

pub(super) const FREEZE_DELIVERY: &str = "UPDATE request_history_immutable_outbox
    SET delivery_snapshot=COALESCE(delivery_snapshot,$1)
    WHERE revision=$2 AND snapshot=$3 AND source=$4 AND request_id=$5
      AND tenant_id=$6 AND key_id=$7 AND created_at=$8
    RETURNING NULLIF(delivery_snapshot,$1)";

#[cfg(test)]
mod tests {
    #[tokio::test]
    async fn request_history_freeze_can_acquire_the_only_slot_after_preparation() {
        use futures_util::{StreamExt, stream};
        let pool = tokio::sync::Semaphore::new(1);
        let pending = stream::iter(0..5).map(|index| {
            let pool = &pool;
            async move {
                if index == 1 {
                    let _connection = pool.acquire().await.unwrap();
                    tokio::task::yield_now().await;
                } else if index == 0 {
                    tokio::task::yield_now().await;
                }
                index
            }
        });
        let prepared = super::preparation_windows(pending);
        futures_util::pin_mut!(prepared);
        for index in 0..5 {
            assert_eq!(prepared.next().await, Some(index));
            let _freeze = pool.try_acquire().expect("no suspended pool owner");
        }
    }

    use super::*;
    use crate::request_history::{HistoryIdentity, HistorySnapshot};

    fn test_history_identity(source: &str, revision: i64) -> HistoryIdentity {
        HistoryIdentity {
            source: source.to_owned(),
            request_id: Uuid::now_v7(),
            tenant_id: Uuid::now_v7(),
            key_id: Uuid::now_v7(),
            created_at: revision,
        }
    }

    fn test_capture_envelope(identity: &HistoryIdentity, revision: i64) -> String {
        serde_json::json!({
            "version": 1,
            "source": identity.source.clone(),
            "revision": revision,
            "request_id": identity.request_id.to_string(),
            "tenant_id": identity.tenant_id.to_string(),
            "key_id": identity.key_id.to_string(),
            "created_at": identity.created_at,
            "payload": null,
            "read_model": null,
            "statistics": null,
            "filter_cost_micros": null,
        })
        .to_string()
    }

    #[test]
    fn borrowed_capture_identity_checks_the_outer_revision_and_scope() {
        let id = test_history_identity("event", 7);
        let mut envelope: Value = serde_json::from_str(&test_capture_envelope(&id, 9)).unwrap();
        let other = HistoryIdentity {
            key_id: Uuid::now_v7(),
            ..id.clone()
        };
        envelope["originals"] = serde_json::json!({"event": other});
        let frozen = envelope.to_string();
        assert_eq!(decode_captured_envelope(&frozen, &id, 9).unwrap(), envelope);
        assert!(decode_captured_envelope(&frozen, &other, 9).is_err());
        assert!(decode_captured_envelope(&frozen, &id, 7).is_err());
    }

    fn test_delivery(
        identity: &HistoryIdentity,
        revision: i64,
        filter_cost_micros: Option<i64>,
    ) -> String {
        serde_json::to_string(&HistorySnapshot {
            identity: identity.clone(),
            revision,
            payload: None,
            read_model: Value::Null,
            statistics: None,
            filter_cost_micros,
        })
        .unwrap()
    }

    async fn insert_test_outbox_row(
        db: &Database,
        identity: &HistoryIdentity,
        revision: i64,
        snapshot: &str,
        delivery: Option<&str>,
    ) {
        sqlx::query("INSERT INTO request_history_immutable_outbox (revision,source,request_id,tenant_id,key_id,created_at,snapshot,delivery_snapshot) VALUES ($1,$2,$3,$4,$5,$6,$7,$8)")
            .bind(revision)
            .bind(&identity.source)
            .bind(identity.request_id.to_string())
            .bind(identity.tenant_id.to_string())
            .bind(identity.key_id.to_string())
            .bind(identity.created_at)
            .bind(snapshot)
            .bind(delivery)
            .execute(&db.pool)
            .await
            .unwrap();
    }

    #[test]
    fn postgres_freeze_delivery_values_match_the_write_window() {
        let sql = postgres_freeze_delivery_sql(POSTGRES_WRITE_ROWS);
        assert_eq!(sql.matches("::BIGINT").count(), POSTGRES_WRITE_ROWS * 2);
        assert_eq!(sql.matches("::TEXT").count(), POSTGRES_WRITE_ROWS * 6);
        assert!(sql.contains("$512::BIGINT"));
        assert!(!sql.contains("$513"));
    }

    #[tokio::test]
    async fn postgres_capture_reuses_only_the_same_unfrozen_delivery_page() {
        let Ok(url) = std::env::var("MTC_TEST_POSTGRES_URL") else {
            return;
        };
        let fixture = crate::db::test_support::PostgresTestDatabase::create(&url).await;
        let db = Database::connect_with_max(fixture.url(), 4).await.unwrap();
        db.migrate().await.unwrap();
        db.history_start().await.unwrap();
        for revision in [20, 21, 22] {
            let id = test_history_identity("event", revision);
            let envelope = test_capture_envelope(&id, revision);
            insert_test_outbox_row(&db, &id, revision, &envelope, None).await;
            // Revision 20 is an older, still deliverable outbox-only entry.
            if revision != 20 {
                sqlx::query("INSERT INTO request_history_export (revision,source,request_id,tenant_id,key_id,created_at) VALUES ($1,'event',$2,$3,$4,$5)")
                    .bind(revision).bind(id.request_id.to_string()).bind(id.tenant_id.to_string())
                    .bind(id.key_id.to_string()).bind(id.created_at).execute(&db.pool).await.unwrap();
            }
        }
        for (order, ceiling) in [(PageOrder::Oldest, None), (PageOrder::Newest, Some(21))] {
            assert!(
                db.history_capture_pending_scoped(2, ceiling, None, order)
                    .await
                    .unwrap()
                    .is_none()
            );
        }
        let page = db
            .history_capture_pending_scoped(2, None, None, PageOrder::Newest)
            .await
            .unwrap()
            .expect("matching bounded pages");
        let rows = db.prepare_immutable_history_page(page).await.unwrap();
        assert_eq!(
            rows.iter().map(|s| s.revision).collect::<Vec<_>>(),
            [21, 22]
        );
        assert!(
            db.history_capture_pending_scoped(2, None, None, PageOrder::Newest)
                .await
                .unwrap()
                .is_none(),
            "do not rebuild a frozen winner"
        );
        let oldest = db
            .history_pending_ordered(1, None, None, PageOrder::Oldest)
            .await
            .unwrap();
        assert_eq!(oldest[0].revision, 20);
        db.close().await;
        fixture.cleanup().await;
    }

    #[tokio::test]
    async fn postgres_freeze_delivery_batch_preserves_concurrent_and_missing_rows() {
        let Ok(postgres) = std::env::var("MTC_TEST_POSTGRES_URL") else {
            return;
        };
        let fixture = crate::db::test_support::PostgresTestDatabase::create(&postgres).await;
        let db = Database::connect_with_max(fixture.url(), 4).await.unwrap();
        db.migrate().await.unwrap();

        let frozen_identity = test_history_identity("event", 25);
        let frozen = test_delivery(&frozen_identity, 25, Some(25));
        insert_test_outbox_row(&db, &frozen_identity, 25, "{}", Some(&frozen)).await;

        let winner_identity = test_history_identity("event", 23);
        let original23 = test_capture_envelope(&winner_identity, 23);
        let winner = test_delivery(&winner_identity, 23, Some(7));
        insert_test_outbox_row(&db, &winner_identity, 23, &original23, Some(&winner)).await;

        let changed_identity = test_history_identity("event", 21);
        let original21 = test_capture_envelope(&changed_identity, 21);
        insert_test_outbox_row(&db, &changed_identity, 21, &original21, None).await;

        let identity22 = test_history_identity("event", 22);
        let original22 = test_capture_envelope(&identity22, 22);
        insert_test_outbox_row(&db, &identity22, 22, &original22, None).await;
        let mut wrong_identity22 = identity22.clone();
        wrong_identity22.key_id = Uuid::now_v7();

        let mut snapshots = Vec::new();
        db.freeze_prepared_history_window_postgres(
            vec![
                PreparedHistoryDelivery {
                    identity: frozen_identity.clone(),
                    revision: 25,
                    original: None,
                    delivery: frozen.clone(),
                },
                PreparedHistoryDelivery {
                    identity: winner_identity.clone(),
                    revision: 23,
                    original: Some(original23),
                    delivery: test_delivery(&winner_identity, 23, Some(23)),
                },
                PreparedHistoryDelivery {
                    identity: changed_identity.clone(),
                    revision: 21,
                    original: Some("changed".into()),
                    delivery: test_delivery(&changed_identity, 21, Some(21)),
                },
                PreparedHistoryDelivery {
                    identity: wrong_identity22.clone(),
                    revision: 22,
                    original: Some(original22),
                    delivery: test_delivery(&wrong_identity22, 22, Some(22)),
                },
            ],
            &mut snapshots,
        )
        .await
        .unwrap();
        assert_eq!(
            snapshots
                .iter()
                .map(|snapshot| snapshot.revision)
                .collect::<Vec<_>>(),
            vec![25, 23]
        );
        assert_eq!(snapshots[0].filter_cost_micros, Some(25));
        assert_eq!(snapshots[1].filter_cost_micros, Some(7));
        let unchanged: Vec<Option<String>> = sqlx::query_scalar(
            "SELECT delivery_snapshot FROM request_history_immutable_outbox WHERE revision IN (21,22) ORDER BY revision",
        )
        .fetch_all(&db.pool)
        .await
        .unwrap();
        assert_eq!(unchanged, vec![None, None]);

        let identity20 = test_history_identity("event", 20);
        let original20 = test_capture_envelope(&identity20, 20);
        insert_test_outbox_row(&db, &identity20, 20, &original20, None).await;
        let deleted_identity = test_history_identity("event", 24);
        db.freeze_prepared_history_window_postgres(
            vec![
                PreparedHistoryDelivery {
                    identity: identity20.clone(),
                    revision: 20,
                    original: Some(original20),
                    delivery: test_delivery(&identity20, 20, Some(20)),
                },
                PreparedHistoryDelivery {
                    identity: deleted_identity.clone(),
                    revision: 24,
                    original: Some("deleted".into()),
                    delivery: test_delivery(&deleted_identity, 24, None),
                },
            ],
            &mut snapshots,
        )
        .await
        .unwrap();
        assert_eq!(snapshots.last().unwrap().revision, 20);
        assert_eq!(snapshots.len(), 3);
        let stored: Option<String> = sqlx::query_scalar(
            "SELECT delivery_snapshot FROM request_history_immutable_outbox WHERE revision=20",
        )
        .fetch_one(&db.pool)
        .await
        .unwrap();
        let expected = serde_json::to_string(&snapshots[2]).unwrap();
        assert_eq!(stored.as_deref(), Some(expected.as_str()));

        db.close().await;
        fixture.cleanup().await;
    }

    #[test]
    fn pending_history_capture_groups_keep_identity_revision_order() {
        let native = HistoryIdentity {
            source: "native".into(),
            request_id: Uuid::now_v7(),
            tenant_id: Uuid::now_v7(),
            key_id: Uuid::now_v7(),
            created_at: 42,
        };
        let event = HistoryIdentity {
            source: "event".into(),
            request_id: native.request_id,
            ..native.clone()
        };
        let groups = group_pending_history_captures(vec![
            PendingHistoryCapture {
                revision: 8,
                identity: native.clone(),
                captured: None,
            },
            PendingHistoryCapture {
                revision: 5,
                identity: event.clone(),
                captured: None,
            },
            PendingHistoryCapture {
                revision: 3,
                identity: native,
                captured: Some("frozen".into()),
            },
            PendingHistoryCapture {
                revision: 6,
                identity: event,
                captured: None,
            },
        ]);
        assert_eq!(groups.len(), 2);
        let native = groups
            .iter()
            .find(|group| group[0].identity.source == "native")
            .unwrap();
        assert_eq!(
            native.iter().map(|row| row.revision).collect::<Vec<_>>(),
            vec![3, 8]
        );
        let event = groups
            .iter()
            .find(|group| group[0].identity.source == "event")
            .unwrap();
        assert_eq!(
            event.iter().map(|row| row.revision).collect::<Vec<_>>(),
            vec![5, 6]
        );
    }

    #[tokio::test]
    async fn request_history_capture_reuses_legacy_immutable_without_source() {
        let directory = tempfile::tempdir().unwrap();
        let db = Database::connect(&format!(
            "sqlite://{}?mode=rwc",
            directory.path().join("frozen.sqlite").display()
        ))
        .await
        .unwrap();
        db.migrate().await.unwrap();
        sqlx::query("UPDATE request_history_state SET mode='shadow' WHERE id=1")
            .execute(&db.pool)
            .await
            .unwrap();
        let identity = HistoryIdentity {
            source: "event".into(),
            request_id: Uuid::now_v7(),
            tenant_id: Uuid::now_v7(),
            key_id: Uuid::now_v7(),
            created_at: 42,
        };
        // The source has retired; this old schema deliberately lacks new DTO fields.
        let envelope = serde_json::json!({"version":1,"source":"event","revision":7,"request_id":identity.request_id,"tenant_id":identity.tenant_id,"key_id":identity.key_id,"created_at":42,"payload":null,"read_model":null,"statistics":null,"filter_cost_micros":null});
        let frozen = serde_json::to_string(&envelope).unwrap();
        sqlx::query("INSERT INTO request_history_export (revision,source,request_id,tenant_id,key_id,created_at) VALUES (7,'event',$1,$2,$3,42)")
            .bind(identity.request_id.to_string()).bind(identity.tenant_id.to_string()).bind(identity.key_id.to_string()).execute(&db.pool).await.unwrap();
        sqlx::query("INSERT INTO request_history_immutable_outbox (revision,source,request_id,tenant_id,key_id,created_at,snapshot) VALUES (7,'event',$1,$2,$3,42,$4)")
            .bind(identity.request_id.to_string()).bind(identity.tenant_id.to_string()).bind(identity.key_id.to_string()).bind(&frozen).execute(&db.pool).await.unwrap();
        for _ in 0..2 {
            db.history_capture_pending(64).await.unwrap();
            let stored: String = sqlx::query_scalar(
                "SELECT snapshot FROM request_history_immutable_outbox WHERE revision=7",
            )
            .fetch_one(&db.pool)
            .await
            .unwrap();
            assert_eq!(stored, frozen);
        }
        let mut legacy = HistorySnapshot {
            identity: identity.clone(),
            revision: 7,
            filter_cost_micros: Some(31),
            payload: None,
            statistics: None,
            read_model: Value::Null,
        };
        legacy.identity.tenant_id = Uuid::now_v7();
        sqlx::query("UPDATE request_history_export SET snapshot=$1 WHERE revision=7")
            .bind(serde_json::to_string(&legacy).unwrap())
            .execute(&db.pool)
            .await
            .unwrap();
        assert!(db.history_immutable_pending(64, None).await.is_err());
        let delivery: Option<String> = sqlx::query_scalar(
            "SELECT delivery_snapshot FROM request_history_immutable_outbox WHERE revision=7",
        )
        .fetch_one(&db.pool)
        .await
        .unwrap();
        assert!(delivery.is_none());

        legacy.identity = identity.clone();
        sqlx::query("UPDATE request_history_export SET snapshot=$1 WHERE revision=7")
            .bind(serde_json::to_string(&legacy).unwrap())
            .execute(&db.pool)
            .await
            .unwrap();
        let snapshots = db.history_immutable_pending(64, None).await.unwrap();
        assert_eq!(snapshots.len(), 1);
        assert_eq!(snapshots[0].identity, identity);
        assert_eq!(snapshots[0].revision, 7);
        let hash = crate::request_history::canonical_hash(&snapshots[0]).unwrap();
        assert_eq!(
            hash,
            crate::request_history::canonical_hash(&legacy).unwrap()
        );
        sqlx::query("UPDATE request_history_export SET snapshot=NULL WHERE revision=7")
            .execute(&db.pool)
            .await
            .unwrap();
        assert_eq!(
            crate::request_history::canonical_hash(
                &db.history_immutable_pending(64, None).await.unwrap()[0]
            )
            .unwrap(),
            hash
        );
        for field in ["source", "request_id", "tenant_id", "key_id", "created_at"] {
            let mut wrong = envelope.clone();
            wrong[field] = if field == "created_at" {
                Value::from(43)
            } else if field == "source" {
                Value::from("native")
            } else {
                Value::from(Uuid::now_v7().to_string())
            };
            sqlx::query("UPDATE request_history_immutable_outbox SET snapshot=$1 WHERE revision=7")
                .bind(serde_json::to_string(&wrong).unwrap())
                .execute(&db.pool)
                .await
                .unwrap();
            assert!(db.history_capture_pending(64).await.is_err(), "{field}");
        }
    }

    async fn exact_event_scope_contract(db: &Database) {
        db.migrate().await.unwrap();
        db.history_start().await.unwrap();
        let tenant = Uuid::now_v7();
        let key = Uuid::now_v7();
        let ids = [Uuid::now_v7(), Uuid::now_v7()];
        for id in ids {
            sqlx::query("INSERT INTO request_events(event_id,tenant_id,key_id,request_id,event_at,event_kind,protocol,model,status_code,input_tokens,output_tokens,cost_micros) VALUES($1,$2,$3,$4,42,'finished','openai','fixture',200,1,2,0)")
                .bind(id.to_string()).bind(tenant.to_string()).bind(key.to_string()).bind(Uuid::now_v7().to_string()).execute(&db.pool).await.unwrap();
        }
        let revision: i64 = sqlx::query_scalar(
            "SELECT revision FROM request_history_export WHERE source='event' AND request_id=$1",
        )
        .bind(ids[1].to_string())
        .fetch_one(&db.pool)
        .await
        .unwrap();
        let scope = crate::request_history::ExactEventExport {
            identity: HistoryIdentity {
                source: "event".into(),
                request_id: ids[1],
                tenant_id: tenant,
                key_id: key,
                created_at: 42,
            },
            revision,
        };
        assert!(
            db.history_pending_scoped(1, Some(revision - 1), Some(&scope))
                .await
                .unwrap()
                .is_empty()
        );
        let mut wrong = scope.clone();
        wrong.identity.key_id = Uuid::now_v7();
        assert!(
            db.history_pending_scoped(1, None, Some(&wrong))
                .await
                .unwrap()
                .is_empty()
        );
        if matches!(db.backend, DatabaseBackend::PostgreSql) {
            let mut held = db.pool.begin().await.unwrap();
            sqlx::query("SELECT revision FROM request_history_export WHERE revision=$1 FOR UPDATE")
                .bind(revision)
                .fetch_one(&mut *held)
                .await
                .unwrap();
            let locked = tokio::time::timeout(
                std::time::Duration::from_secs(2),
                db.history_pending_scoped(1, None, Some(&scope)),
            )
            .await
            .expect("scoped claim must not fall back to a blocking UPDATE")
            .unwrap();
            assert!(locked.is_empty());
            let frozen: i64 =
                sqlx::query_scalar("SELECT COUNT(*) FROM request_history_immutable_outbox")
                    .fetch_one(&db.pool)
                    .await
                    .unwrap();
            assert_eq!(
                frozen, 0,
                "held exact claim cannot store target or neighbours"
            );
            let changed: i64 = sqlx::query_scalar(
                "SELECT COUNT(*) FROM request_history_export WHERE snapshot IS NOT NULL",
            )
            .fetch_one(&db.pool)
            .await
            .unwrap();
            assert_eq!(changed, 0);
            held.rollback().await.unwrap();
        }
        let rows = db
            .history_pending_scoped(1, None, Some(&scope))
            .await
            .unwrap();
        assert_eq!(rows.len(), 1);
        assert!(scope.matches(&rows[0]));
        let hash = crate::request_history::canonical_hash(&rows[0]).unwrap();
        let retry = db
            .history_pending_scoped(1, None, Some(&scope))
            .await
            .unwrap();
        assert_eq!(
            crate::request_history::canonical_hash(&retry[0]).unwrap(),
            hash
        );
        let untouched: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM request_history_immutable_outbox WHERE request_id=$1",
        )
        .bind(ids[0].to_string())
        .fetch_one(&db.pool)
        .await
        .unwrap();
        assert_eq!(untouched, 0, "scoped capture must not freeze its neighbour");
        let mut bad = rows[0].clone();
        bad.read_model = serde_json::json!({"wrong_hash":true});
        db.history_acknowledge(&[bad]).await.unwrap();
        assert_eq!(
            db.history_pending_scoped(1, None, Some(&scope))
                .await
                .unwrap()
                .len(),
            1
        );
        db.history_acknowledge(&rows).await.unwrap();
        assert!(
            db.history_pending_scoped(1, None, Some(&scope))
                .await
                .unwrap()
                .is_empty()
        );
        let neighbour: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM request_history_export WHERE request_id=$1")
                .bind(ids[0].to_string())
                .fetch_one(&db.pool)
                .await
                .unwrap();
        assert_eq!(neighbour, 1, "ACK leaves unrelated journal untouched");

        // Leave an older frozen page and an uncaptured journal row in front
        // of a new arrival. Both selection stages must reach the new revision.
        let oldest = db.history_pending(1).await.unwrap();
        assert_eq!(oldest[0].identity.request_id, ids[0]);
        let arrivals = [Uuid::now_v7(), Uuid::now_v7()];
        for id in arrivals {
            sqlx::query("INSERT INTO request_events(event_id,tenant_id,key_id,request_id,event_at,event_kind,protocol,model,status_code,input_tokens,output_tokens,cost_micros) VALUES($1,$2,$3,$4,42,'finished','openai','fixture',200,1,2,0)")
                .bind(id.to_string()).bind(tenant.to_string()).bind(key.to_string()).bind(Uuid::now_v7().to_string()).execute(&db.pool).await.unwrap();
        }
        let fenced = db
            .history_pending_ordered(1, Some(oldest[0].revision), None, PageOrder::Newest)
            .await
            .unwrap();
        assert_eq!(fenced[0].revision, oldest[0].revision);
        let captured: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM request_history_immutable_outbox WHERE request_id IN ($1,$2)",
        )
        .bind(arrivals[0].to_string())
        .bind(arrivals[1].to_string())
        .fetch_one(&db.pool)
        .await
        .unwrap();
        assert_eq!(captured, 0, "capture respects the delivery ceiling");
        let live = db
            .history_pending_ordered(1, None, None, PageOrder::Newest)
            .await
            .unwrap();
        assert_eq!(live.len(), 1);
        assert_eq!(live[0].identity.request_id, arrivals[1]);
        db.history_acknowledge(&live).await.unwrap();
        let next = db
            .history_pending_ordered(1, None, None, PageOrder::Oldest)
            .await
            .unwrap();
        assert_eq!(next[0].revision, oldest[0].revision);
        db.history_acknowledge(&next).await.unwrap();
        assert_eq!(
            db.history_pending(1).await.unwrap()[0].identity.request_id,
            arrivals[0]
        );
    }

    #[tokio::test]
    async fn sqlite_exact_event_export_preserves_scope_ceiling_and_frozen_retry() {
        let dir = tempfile::tempdir().unwrap();
        let db = Database::connect(&format!(
            "sqlite://{}?mode=rwc",
            dir.path().join("scope.sqlite").display()
        ))
        .await
        .unwrap();
        exact_event_scope_contract(&db).await;
    }

    #[tokio::test]
    #[ignore = "requires existing CI PostgreSQL service"]
    async fn postgres_exact_event_export_preserves_scope_ceiling_and_frozen_retry() {
        let pg = std::env::var("MTC_TEST_POSTGRES_URL").unwrap();
        let admin = sqlx::PgPool::connect(&pg).await.unwrap();
        let schema = format!("history_exact_{}", Uuid::now_v7().simple());
        sqlx::query(sqlx::AssertSqlSafe(format!("CREATE SCHEMA {schema}")))
            .execute(&admin)
            .await
            .unwrap();
        let mut url = url::Url::parse(&pg).unwrap();
        url.query_pairs_mut()
            .append_pair("options", &format!("-csearch_path={schema}"));
        let db = Database::connect(url.as_str()).await.unwrap();
        exact_event_scope_contract(&db).await;
        db.close().await;
        sqlx::query(sqlx::AssertSqlSafe(format!("DROP SCHEMA {schema} CASCADE")))
            .execute(&admin)
            .await
            .unwrap();
    }

    async fn compact_identity_receipt_contract(database: &Database) {
        database.migrate().await.unwrap();
        let identity = HistoryIdentity {
            source: "event".into(),
            request_id: Uuid::now_v7(),
            tenant_id: Uuid::now_v7(),
            key_id: Uuid::now_v7(),
            created_at: 42,
        };
        let mut transaction = database.pool.begin().await.unwrap();
        capture_identity_in_transaction(&mut transaction, &identity, 5)
            .await
            .unwrap();
        capture_identity_in_transaction(&mut transaction, &identity, 3)
            .await
            .unwrap();
        transaction.commit().await.unwrap();
        assert_eq!(
            database
                .history_identity_for_view(identity.request_id)
                .await
                .unwrap(),
            identity
        );
        let mut wrong = identity.clone();
        wrong.tenant_id = Uuid::now_v7();
        let mut transaction = database.pool.begin().await.unwrap();
        assert!(
            capture_identity_in_transaction(&mut transaction, &wrong, 6)
                .await
                .is_err()
        );
        transaction.rollback().await.unwrap();
        let snapshot = HistorySnapshot {
            identity: identity.clone(),
            revision: 3,
            payload: None,
            read_model: Value::Null,
            statistics: None,
            filter_cost_micros: None,
        };
        let frozen = serde_json::to_string(&snapshot).unwrap();
        sqlx::query("INSERT INTO request_history_immutable_outbox (revision,source,request_id,tenant_id,key_id,created_at,snapshot,delivery_snapshot) VALUES (3,$1,$2,$3,$4,42,'{}',$5)")
            .bind(&identity.source).bind(identity.request_id.to_string()).bind(identity.tenant_id.to_string()).bind(identity.key_id.to_string()).bind(frozen).execute(&database.pool).await.unwrap();
        database
            .history_acknowledge(std::slice::from_ref(&snapshot))
            .await
            .unwrap();
        let row = sqlx::query("SELECT head_revision,acknowledged_revision,acknowledged_hash,tenant_id FROM request_history_identities WHERE source=$1 AND request_id=$2")
            .bind(&identity.source).bind(identity.request_id.to_string()).fetch_one(&database.pool).await.unwrap();
        assert_eq!(row.try_get::<i64, _>("head_revision").unwrap(), 5);
        assert_eq!(row.try_get::<i64, _>("acknowledged_revision").unwrap(), 3);
        assert_eq!(
            row.try_get::<String, _>("tenant_id").unwrap(),
            identity.tenant_id.to_string()
        );
        assert_eq!(
            row.try_get::<String, _>("acknowledged_hash").unwrap(),
            crate::request_history::canonical_hash(&snapshot).unwrap()
        );
        database
            .history_acknowledge(std::slice::from_ref(&snapshot))
            .await
            .unwrap();
        assert_eq!(database.history_pending_count().await.unwrap(), 0);
    }

    #[tokio::test]
    async fn request_history_compact_identity_keeps_head_after_old_ack_and_rejects_scope_change() {
        let directory = tempfile::tempdir().unwrap();
        let database = Database::connect(&format!(
            "sqlite://{}?mode=rwc",
            directory.path().join("identity.sqlite").display()
        ))
        .await
        .unwrap();
        compact_identity_receipt_contract(&database).await;
    }

    #[tokio::test]
    #[ignore = "existing CI supplies the real PostgreSQL service"]
    async fn request_history_real_services_acceptance_compact_identity_receipt() {
        let postgres = std::env::var("MTC_TEST_POSTGRES_URL").expect("PostgreSQL acceptance URL");
        let admin = sqlx::PgPool::connect(&postgres).await.unwrap();
        let schema = format!("history_identity_{}", Uuid::now_v7().simple());
        sqlx::query(sqlx::AssertSqlSafe(format!("CREATE SCHEMA {schema}")))
            .execute(&admin)
            .await
            .unwrap();
        let mut isolated = url::Url::parse(&postgres).unwrap();
        isolated
            .query_pairs_mut()
            .append_pair("options", &format!("-csearch_path={schema}"));
        let database = Database::connect(isolated.as_str()).await.unwrap();
        compact_identity_receipt_contract(&database).await;
        database.close().await;
        sqlx::query(sqlx::AssertSqlSafe(format!("DROP SCHEMA {schema} CASCADE")))
            .execute(&admin)
            .await
            .unwrap();
        admin.close().await;
    }

    #[tokio::test]
    #[ignore = "requires the CI PostgreSQL fixture"]
    async fn postgres_history_capture_skips_locked_identity_and_commits_progress() {
        let postgres = std::env::var("MTC_TEST_POSTGRES_URL").unwrap();
        let admin = sqlx::PgPool::connect(&postgres).await.unwrap();
        let schema = format!("history_capture_{}", Uuid::now_v7().simple());
        sqlx::query(sqlx::AssertSqlSafe(format!("CREATE SCHEMA {schema}")))
            .execute(&admin)
            .await
            .unwrap();
        let mut isolated = url::Url::parse(&postgres).unwrap();
        isolated
            .query_pairs_mut()
            .append_pair("options", &format!("-csearch_path={schema}"));
        let db = Database::connect(isolated.as_str()).await.unwrap();
        db.migrate().await.unwrap();
        sqlx::query("UPDATE request_history_state SET mode='shadow' WHERE id=1")
            .execute(&db.pool)
            .await
            .unwrap();
        for revision in [1_i64, 2] {
            sqlx::query("INSERT INTO request_history_export (revision,source,request_id,tenant_id,key_id,created_at) VALUES ($1,'native',$2,$3,$4,42)")
                .bind(revision).bind(Uuid::now_v7().to_string()).bind(Uuid::now_v7().to_string()).bind(Uuid::now_v7().to_string()).execute(&db.pool).await.unwrap();
        }
        let mut held = db.pool.begin().await.unwrap();
        sqlx::query("SELECT revision FROM request_history_export WHERE revision=2 FOR UPDATE")
            .fetch_one(&mut *held)
            .await
            .unwrap();
        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            db.history_capture_pending(2),
        )
        .await
        .expect("locked second identity must not block first")
        .unwrap();
        let count: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM request_history_immutable_outbox WHERE revision=1",
        )
        .fetch_one(&db.pool)
        .await
        .unwrap();
        assert_eq!(count, 1);
        let mut probe = db.pool.begin().await.unwrap();
        sqlx::query(
            "SELECT revision FROM request_history_export WHERE revision=1 FOR UPDATE NOWAIT",
        )
        .fetch_one(&mut *probe)
        .await
        .expect("first identity lock must already be released");
        probe.rollback().await.unwrap();
        held.rollback().await.unwrap();
        db.history_capture_pending(2).await.unwrap();
        let count: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM request_history_immutable_outbox")
                .fetch_one(&db.pool)
                .await
                .unwrap();
        assert_eq!(count, 2);
        // Different source relations let only the second identity pause.
        for (revision, source) in [(3_i64, "native"), (4, "generation")] {
            sqlx::query("INSERT INTO request_history_export (revision,source,request_id,tenant_id,key_id,created_at) VALUES ($1,$2,$3,$4,$5,42)")
                .bind(revision).bind(source).bind(Uuid::now_v7().to_string()).bind(Uuid::now_v7().to_string()).bind(Uuid::now_v7().to_string()).execute(&db.pool).await.unwrap();
        }
        let mut source_lock = db.pool.begin().await.unwrap();
        sqlx::query("LOCK TABLE generation_jobs IN ACCESS EXCLUSIVE MODE")
            .execute(&mut *source_lock)
            .await
            .unwrap();
        let capture = db.history_capture_pending(4);
        tokio::pin!(capture);
        let observer = async {
            loop {
                let waiting: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM pg_stat_activity WHERE datname=current_database() AND wait_event_type='Lock' AND query LIKE 'SELECT 1 FROM generation_jobs%' AND pid<>pg_backend_pid()")
                    .fetch_one(&db.pool).await.unwrap();
                if waiting > 0 {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
            let mut probe = db.pool.begin().await.unwrap();
            sqlx::query(
                "SELECT revision FROM request_history_export WHERE revision=3 FOR UPDATE NOWAIT",
            )
            .fetch_one(&mut *probe)
            .await
            .expect("first identity must commit before second source finishes");
            let visible: i64 = sqlx::query_scalar(
                "SELECT COUNT(*) FROM request_history_immutable_outbox WHERE revision=3",
            )
            .fetch_one(&mut *probe)
            .await
            .unwrap();
            assert_eq!(visible, 1);
            probe.rollback().await.unwrap();
            source_lock.rollback().await.unwrap();
        };
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            tokio::select! {
                result = &mut capture => panic!("capture returned before the locked second source was released: {result:?}"),
                () = observer => {}
            }
            capture.await.unwrap();
        }).await.expect("capture interleaving must finish within deadline");
        db.close().await;
        sqlx::query(sqlx::AssertSqlSafe(format!("DROP SCHEMA {schema} CASCADE")))
            .execute(&admin)
            .await
            .unwrap();
        admin.close().await;
    }

    #[tokio::test]
    async fn postgres_history_capture_overlaps_distinct_identities() {
        let Ok(postgres) = std::env::var("MTC_TEST_POSTGRES_URL") else {
            return;
        };
        let isolated = crate::db::test_support::PostgresTestDatabase::create(&postgres).await;
        let db = Database::connect_with_max(isolated.url(), 5).await.unwrap();
        db.migrate().await.unwrap();
        db.history_start().await.unwrap();
        // Revision 1 blocks on generation_jobs while revision 2 (native) has
        // no source row and can commit immediately. Serial capture would leave
        // revision 2 untouched until revision 1 finishes.
        sqlx::query("INSERT INTO request_history_export (revision,source,request_id,tenant_id,key_id,created_at) VALUES (1,'generation',$1,$2,$3,42),(2,'native',$4,$5,$6,42)")
            .bind(Uuid::now_v7().to_string()).bind(Uuid::now_v7().to_string()).bind(Uuid::now_v7().to_string())
            .bind(Uuid::now_v7().to_string()).bind(Uuid::now_v7().to_string()).bind(Uuid::now_v7().to_string())
            .execute(&db.pool).await.unwrap();
        let mut source_lock = db.pool.begin().await.unwrap();
        sqlx::query("LOCK TABLE generation_jobs IN ACCESS EXCLUSIVE MODE")
            .execute(&mut *source_lock)
            .await
            .unwrap();
        let capture = db.history_capture_pending(2);
        tokio::pin!(capture);
        let observer = async {
            loop {
                let waiting: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM pg_stat_activity WHERE datname=current_database() AND wait_event_type='Lock' AND query LIKE 'SELECT 1 FROM generation_jobs%' AND pid<>pg_backend_pid()")
                    .fetch_one(&db.pool).await.unwrap();
                if waiting > 0 {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
            loop {
                let visible: i64 = sqlx::query_scalar(
                    "SELECT COUNT(*) FROM request_history_immutable_outbox WHERE revision=2",
                )
                .fetch_one(&db.pool)
                .await
                .unwrap();
                if visible == 1 {
                    break;
                }
                assert!(
                    std::time::Instant::now() < deadline,
                    "independent identity must commit while its neighbour waits"
                );
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
            let blocked: i64 = sqlx::query_scalar(
                "SELECT COUNT(*) FROM request_history_immutable_outbox WHERE revision=1",
            )
            .fetch_one(&db.pool)
            .await
            .unwrap();
            assert_eq!(blocked, 0);
            source_lock.rollback().await.unwrap();
        };
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            tokio::select! {
                result = &mut capture => panic!("capture returned before the blocked source was released: {result:?}"),
                () = observer => {}
            }
            capture.await.unwrap();
        })
        .await
        .expect("distinct identities must overlap capture within the deadline");
        let captured: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM request_history_immutable_outbox WHERE revision IN (1,2)",
        )
        .fetch_one(&db.pool)
        .await
        .unwrap();
        assert_eq!(captured, 2);
        db.close().await;
        isolated.cleanup().await;
    }

    #[tokio::test]
    async fn immutable_history_delivery_survives_source_absence_restart_and_stale_ack() {
        let directory = tempfile::tempdir().unwrap();
        let url = format!(
            "sqlite://{}?mode=rwc",
            directory.path().join("history.sqlite").display()
        );
        let db = Database::connect(&url).await.unwrap();
        db.migrate().await.unwrap();
        let identity = HistoryIdentity {
            source: "native".into(),
            request_id: Uuid::now_v7(),
            tenant_id: Uuid::now_v7(),
            key_id: Uuid::now_v7(),
            created_at: 42,
        };
        let first = HistorySnapshot {
            identity: identity.clone(),
            revision: 1,
            filter_cost_micros: None,
            payload: None,
            statistics: None,
            read_model: Value::Null,
        };
        let second = HistorySnapshot {
            revision: 2,
            ..first.clone()
        };
        for snapshot in [&first, &second] {
            sqlx::query("INSERT INTO request_history_immutable_outbox (revision,source,request_id,tenant_id,key_id,created_at,snapshot,delivery_snapshot) VALUES ($1,$2,$3,$4,$5,$6,'{}',$7)")
                .bind(snapshot.revision).bind(&identity.source).bind(identity.request_id.to_string()).bind(identity.tenant_id.to_string()).bind(identity.key_id.to_string()).bind(identity.created_at).bind(serde_json::to_string(snapshot).unwrap())
                .execute(&db.pool).await.unwrap();
        }
        sqlx::query("INSERT INTO request_history_export (revision,source,request_id,tenant_id,key_id,created_at,snapshot) VALUES ($1,$2,$3,$4,$5,$6,$7)")
            .bind(first.revision).bind(&identity.source).bind(identity.request_id.to_string()).bind(identity.tenant_id.to_string()).bind(identity.key_id.to_string()).bind(identity.created_at).bind(serde_json::to_string(&first).unwrap()).execute(&db.pool).await.unwrap();
        // The mixed queues count the same global revision only once. No
        // original request or key exists to reconstruct either delivery.
        assert_eq!(db.history_pending_count().await.unwrap(), 2);
        let pending = db.history_pending(1).await.unwrap();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].revision, 1);
        // The source advanced after revision 1 was prepared. A pinned ACK
        // must roll back deletion from both journals, unlike ordinary delivery.
        sqlx::query(
            "INSERT INTO request_history_identities
             (source,request_id,tenant_id,key_id,created_at,head_revision)
             VALUES ('native',$1,$2,$3,$4,$5)",
        )
        .bind(identity.request_id.to_string())
        .bind(identity.tenant_id.to_string())
        .bind(identity.key_id.to_string())
        .bind(identity.created_at)
        .bind(second.revision)
        .execute(&db.pool)
        .await
        .unwrap();
        assert!(matches!(
            db.history_acknowledge_refs(&[&first], Some(first.revision))
                .await,
            Err(crate::request_history::HistoryError::Changed)
        ));
        let untouched: (i64, i64, Option<i64>) = sqlx::query_as(
            "SELECT (SELECT count(*) FROM request_history_export WHERE revision=1),
                    (SELECT count(*) FROM request_history_immutable_outbox WHERE revision=1),
                    acknowledged_revision FROM request_history_identities WHERE request_id=$1",
        )
        .bind(identity.request_id.to_string())
        .fetch_one(&db.pool)
        .await
        .unwrap();
        assert_eq!(untouched, (1, 1, None));
        let mut wrong_tenant = first.clone();
        wrong_tenant.identity.tenant_id = Uuid::now_v7();
        db.history_acknowledge(&[wrong_tenant]).await.unwrap();
        let mut wrong_key = first.clone();
        wrong_key.identity.key_id = Uuid::now_v7();
        db.history_acknowledge(&[wrong_key]).await.unwrap();
        let mut wrong_payload = first.clone();
        wrong_payload.filter_cost_micros = Some(0);
        db.history_acknowledge(&[wrong_payload]).await.unwrap();
        assert_eq!(db.history_pending_count().await.unwrap(), 2);
        db.history_acknowledge(std::slice::from_ref(&first))
            .await
            .unwrap();
        db.history_acknowledge(&[first]).await.unwrap();
        assert_eq!(db.history_pending_count().await.unwrap(), 1);
        db.pool.close().await;
        let reopened = Database::connect(&url).await.unwrap();
        let pending = reopened.history_pending(10).await.unwrap();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].revision, 2);
        assert_eq!(pending[0].identity, identity);
        assert_eq!(pending[0].filter_cost_micros, None);
        // Only immutable revision 2 remains. All completion gates must see it.
        sqlx::query("UPDATE request_history_backfill SET done=1")
            .execute(&reopened.pool)
            .await
            .unwrap();
        reopened.history_save_verification(
            reopened.history_revision().await.unwrap(),
            &serde_json::json!({"read_model_version":crate::request_history::READ_MODEL_VERSION}),
        ).await.unwrap();
        assert!(reopened.history_refresh().await.is_err());
        assert!(reopened.history_switch(true).await.is_err());
        let writes = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let observed = writes.clone();
        let router = axum::Router::new().route(
            "/",
            axum::routing::post(move |body: axum::body::Bytes| {
                let observed = observed.clone();
                async move {
                    let row: Value = serde_json::from_slice(&body).unwrap();
                    assert_eq!(row["revision"], 2);
                    observed.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    ""
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            axum::serve(listener, router).await.unwrap();
        });
        let client = crate::request_history::ClickHouse::new(
            reopened
                .http_clients
                .handle(crate::http_settings::HttpPurpose::General),
            &endpoint,
            "default".into(),
            "default".into(),
            String::new(),
        )
        .unwrap();
        assert!(matches!(
            crate::request_history::migration::verify(&reopened, &client).await,
            Err(crate::request_history::HistoryError::Changed)
        ));
        assert_eq!(writes.load(std::sync::atomic::Ordering::SeqCst), 0);
        crate::request_history::migration::drain(&reopened, &client, 1)
            .await
            .unwrap();
        assert_eq!(writes.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert_eq!(reopened.history_pending_count().await.unwrap(), 0);
        server.abort();
    }
}

#[cfg(test)]
mod reuse_tests;

#[cfg(test)]
mod event_capture_tests;

#[cfg(test)]
mod command_only_tests;
