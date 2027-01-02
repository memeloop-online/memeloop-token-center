// Explicit ancestry stays stable as asynchronous archive write fills atoms.
fn compaction_or_branch_relation(
    explicit_compaction: bool,
    explicit_branch: bool,
    inferred_compaction: bool,
) -> Option<RelationKind> {
    if explicit_compaction {
        Some(RelationKind::Compacts)
    } else if explicit_branch {
        Some(RelationKind::Branch)
    } else if inferred_compaction {
        Some(RelationKind::Compacts)
    } else {
        None
    }
}

use std::collections::HashSet;
use std::fmt::Write as _;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

use super::super::*;

mod archive_retry;
mod identity_update;
mod independent_body;
pub(crate) mod prefix_storage;
mod request_copy;
mod retention;
mod semantic_payload;

#[cfg(test)]
mod semantic_order_tests;

#[cfg(test)]
mod archive_readiness_tests;

#[cfg(test)]
tokio::task_local! {
    static BEFORE_LOCATOR_CHECKOUT: std::sync::Arc<tokio::sync::Barrier>;
}

use super::super::session_rollup::{
    RequestSessionDelta, SessionProjection, apply_session_delta_in_transaction,
};
use archive_retry::ConversationContentError;

async fn conversation_terminal_times(
    tx: &mut Transaction<'_, Any>,
    request_id: Uuid,
) -> Result<Option<(i64, Option<i64>)>, sqlx::Error> {
    sqlx::query_as(
        "SELECT created_at, projected_at FROM terminal_projection_outbox WHERE request_id = $1",
    )
    .bind(request_id.to_string())
    .fetch_optional(&mut **tx)
    .await
}

#[derive(Default)]
pub(crate) struct ArchiveWriters {
    locks: archive_retry::ArchiveWriters,
    prefixes: prefix_storage::CommittedPrefixes,
    // Per-database hints only. Losing a cursor just restarts the ordered scan.
    scans: std::sync::Mutex<[ClaimScan; 5]>,
    isolated_claims_left: AtomicUsize,
}

// Count actual visits to each lane, not global turns: the weighted schedule
// can otherwise keep a lane permanently out of phase with its probe.
const CLAIM_REVISIT_INTERVAL: u8 = 4;

#[derive(Clone, Default, PartialEq)]
struct ClaimScan {
    forward: Option<ClaimCursor>,
    prefix_end: Option<ClaimCursor>,
    prefix_after: Option<ClaimCursor>,
    visits: u8,
}

#[derive(Clone, PartialEq)]
struct ClaimCursor {
    due: i64,
    observed_at: i64,
    request_id: String,
}

/// The reviewed current row and source bytes for one pending session archive write.
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExactSecondaryBodyClaim {
    /// Only populated by the worker after reading the acknowledged manifest.
    #[serde(skip)]
    pub(crate) bound_sources: Option<(
        crate::db::semantic_archive_binding::ReviewedHistoryBinding,
        crate::archive::CasArchiveObject,
    )>,
    pub(crate) expected_history_target: Option<crate::request_history::HistoryTargetIdentity>,
    pub tenant_id: Uuid,
    pub key_id: Uuid,
    pub request_id: Uuid,
    pub created_at: i64,
    pub expected_terminal_lease_owner: Option<String>,
    pub expected_terminal_lease_expires_at: Option<i64>,
    pub semantic_snapshot_sha256: String,
    pub request: crate::archive::CasArchiveObject,
    pub response: crate::archive::CasArchiveObject,
}

// The legacy terminal owner is intentionally left in place by both claim lanes.
const LEGACY_TERMINAL_BODY: &str = "lease_owner = 'terminal-v118' AND lease_expires_at = 9223372036854775807 AND (semantic_snapshot_json IS NOT NULL OR semantic_payload_snapshot_json IS NOT NULL)";

// Match conversation_pending_recent_idx exactly. This is a speculative lane,
// not an exhaustive search: terminal statistics can lag the entire newest
// prefix. Probe a bounded window before checking readiness, then lend
// unused slots to the normal due-order pass. Only the outer query takes locks.
const RECENT_PENDING: &str = "FROM conversation_projection_outbox
    WHERE projected_at IS NULL AND attempts = 0
      AND lease_owner = 'terminal-v118' AND lease_expires_at = 9223372036854775807";
const RECENT_ORDER: &str = "observed_at DESC, request_id DESC";
pub(in crate::db) const BODY_REOPEN_HEAD: &str =
    "SELECT observed_at,request_id FROM conversation_projection_outbox
     WHERE projected_at IS NOT NULL AND COALESCE(statistics_outcome,'') <> 'session_body'
     ORDER BY observed_at DESC,request_id DESC LIMIT 1";

// A single free writer can look past recent requests still settling. Only
// the outer UPDATE spends slots ($4); the page and its cursor share $5.
const RECENT_PAGE_MIN: i64 = 16;

fn recent_claim_page(resume: bool, revisit: bool, update: &str) -> String {
    let seek = match (resume, revisit) {
        (false, false) => "",
        (true, false) => "AND (observed_at, request_id) < ($6, $7)",
        (false, true) => "AND (observed_at, request_id) >= ($6, $7)",
        (true, true) => {
            "AND (observed_at, request_id) < ($6, $7)
             AND (observed_at, request_id) >= ($8, $9)"
        }
    };
    format!(
        "WITH page AS MATERIALIZED (
            SELECT observed_at, request_id {RECENT_PENDING} {seek}
            ORDER BY {RECENT_ORDER} LIMIT $5
         ), claimed AS ({update})
         SELECT request_id, observed_at, NULL::bigint AS cursor_due FROM claimed
         UNION ALL
         (SELECT request_id, observed_at, observed_at AS cursor_due FROM page
          ORDER BY {RECENT_ORDER} OFFSET ($5 - 1))"
    )
}

// The only eligible non-primary rows have a permanent legacy lease. Its
// sentinel is not a retry deadline. Keeping the clock in WHERE, not ORDER BY,
// lets the pending queue use the same ordering index on every poll.
pub(in crate::db) const SESSION_CLAIM_ORDER: &str = "( CASE WHEN lease_owner = 'session-body-rebuild'::text THEN observed_at ELSE COALESCE(terminal_lease_expires_at, NULLIF(lease_expires_at, '9223372036854775807'::bigint), observed_at) END), observed_at, request_id";

const CLAIM_PAGE_MIN: i64 = 128;

// LIMIT and SKIP LOCKED don't bound page reads. Match the exact rebuild
// claim's statement budget, without overriding a shorter deployment timeout.
async fn bound_archive_claim_pages(
    tx: &mut sqlx::Transaction<'_, sqlx::Any>,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "SELECT set_config('statement_timeout', $1, true)
         WHERE current_setting('statement_timeout')::interval
               NOT BETWEEN interval '1ms' AND $1::text::interval",
    )
    .bind("3s")
    .execute(&mut **tx)
    .await?;
    Ok(())
}

fn due_claim_page(index: usize, lane: &str, resume: bool, revisit: bool, update: &str) -> String {
    // Only retry and rebuild have matching partial indexes. In particular,
    // filtering first attempts here could scan every pending retry/rebuild.
    let predicate = if matches!(index, 1 | 2) { lane } else { "TRUE" };
    let seek = match (resume, revisit) {
        (false, false) => String::new(),
        (true, false) => format!("AND ({SESSION_CLAIM_ORDER}) > ($6, $7, $8)"),
        (false, true) => format!("AND ({SESSION_CLAIM_ORDER}) <= ($6, $7, $8)"),
        (true, true) => format!(
            "AND ({SESSION_CLAIM_ORDER}) > ($6, $7, $8)
             AND ({SESSION_CLAIM_ORDER}) <= ($9, $10, $11)"
        ),
    };
    // The extra row is a continuation hint, never a claim. OFFSET is local
    // to the materialized page; the next poll seeks directly by the full key.
    format!(
        "WITH page(due, observed_at, request_id) AS MATERIALIZED (
            SELECT {SESSION_CLAIM_ORDER}
            FROM conversation_projection_outbox
            WHERE projected_at IS NULL AND ({predicate}) {seek}
            ORDER BY {SESSION_CLAIM_ORDER} LIMIT $5
         ), claimed AS ({update})
         SELECT request_id, observed_at, NULL::bigint AS cursor_due FROM claimed
         UNION ALL
         (SELECT request_id, observed_at, due FROM page
          ORDER BY due, observed_at, request_id OFFSET ($5 - 1))"
    )
}

pub(in crate::db) struct ReviewedTerminalBody<'a> {
    pub tenant_id: Uuid,
    pub key_id: Uuid,
    pub request_id: Uuid,
    pub created_at: i64,
    pub expected_terminal_lease_owner: Option<&'a str>,
    pub expected_terminal_lease_expires_at: Option<i64>,
    pub semantic_snapshot_sha256: &'a str,
    pub request_locator: &'a str,
    pub response_locator: Option<&'a str>,
}

struct ExactRebuildClaim<'a> {
    tenant_id: Uuid,
    key_id: Uuid,
    request_id: Uuid,
    expected_projected_at: Option<i64>,
    request_locator: &'a str,
    response_locator: &'a str,
    lease_owner: Uuid,
    prepared_snapshot: Option<&'a str>,
    previous_lease_owner: Option<Uuid>,
    reviewed_identity_and_expiry: Option<(i64, i64)>,
}

// Candidate selection reads at most 50 observations. Persisting the complete
// atom list for a near-limit request would otherwise let one ordinary request
// make the next request decode hundreds of MiB of JSON. The full Merkle
// leaf remains in `leaf_node_hash`, so retries and true prefix continuations do
// not lose precision when the diagnostic fingerprint is capped.
const MAX_CONVERSATION_FINGERPRINT_ATOMS: usize = 1_024;
const MAX_CONVERSATION_FINGERPRINT_JSON_BYTES: usize = 70_000;
// Stay below SQLite's historical default of 999 bind variables as well as
// PostgreSQL's much larger protocol limit.
const CONVERSATION_INSERT_BATCH_BIND_LIMIT: usize = 900;
const SEMANTIC_ATOM_INSERT_BIND_COUNT: usize = 7;
// Flush on raw JSON bytes before replacing the batch with object references.
const CONVERSATION_INSERT_BATCH_BYTES: usize = 256 * 1024;
const CONTEXT_NODE_INSERT_BIND_COUNT: usize = 6;
const EXPLICIT_SESSION_LOCK_SEED: i64 = 734_627_102_948_338;
const CONVERSATION_REFERENCE_LOCK_SEED: i64 = 734_627_102_948_339;
const CONVERSATION_KEY_LOCK_SEED: i64 = 734_627_102_948_340;

#[derive(Clone, Debug)]
pub struct ConversationListFilter {
    pub limit: i64,
    pub before_updated_at: Option<i64>,
    pub before_cluster_id: Option<Uuid>,
}

#[derive(Clone, Debug)]
pub struct ConversationDetailFilter {
    pub limit: i64,
    pub before_created_at: Option<i64>,
    pub before_request_id: Option<Uuid>,
}

struct ConversationSelection {
    observation_id: String,
    relation: RelationKind,
    confidence: i64,
    direct_parent: bool,
    same_turn: bool,
    semantic_prefix: bool,
    compaction_overlap: bool,
    client_match: bool,
    write_edge: bool,
    reverse_edge: bool,
}

pub(crate) struct ConversationObservationInput<'a> {
    pub(crate) key: &'a AuthenticatedKey,
    pub(crate) request_id: Uuid,
    pub(crate) request_json: &'a serde_json::Value,
    pub(crate) hints: &'a ConversationHints,
    pub(crate) client_name: Option<&'a str>,
    /// If the terminal transaction already knows the upstream response id,
    /// include it in the record-phase reference lock ordering.
    pub(crate) upstream_response_id: Option<&'a str>,
    pub(crate) observed_at: i64,
    /// Archive-only observations intentionally have no request_records row.
    pub(crate) attach_request_record: bool,
    /// Content-addressed atoms and prefixes were committed before this
    /// transaction, so the session lock never nests shared unique-row waits.
    pub(crate) content_stored: bool,
}

/// A lease-owned terminal observation awaiting semantic content storage.
///
/// The payload intentionally remains private to the database layer: workers
/// only need the stable request identity to project it, which prevents an
/// untrusted caller from altering a persisted observation between claim and
/// archive write.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConversationArchiveTask {
    pub request_id: Uuid,
    pub observed_at: i64,
}

pub(crate) struct SessionBodyLocators {
    pub(crate) tenant_id: Uuid,
    pub(crate) hints: ConversationHints,
    pub(crate) response_complete: bool,
    pub(crate) request: String,
    pub(crate) response: Option<String>,
    pub(crate) pending: bool,
    pub(crate) source_identity: Option<ArchiveSpoolIdentity>,
    pub(crate) source_failed: bool,
    pub(crate) source_recorded: bool,
}

pub(crate) struct ConversationArchiveEnqueueInput<'a> {
    pub(crate) request_id: Uuid,
    pub(crate) key: &'a AuthenticatedKey,
    pub(crate) hints: &'a ConversationHints,
    pub(crate) client_name: Option<&'a str>,
    pub(crate) upstream_response_id: Option<&'a str>,
    pub(crate) observed_at: i64,
}

#[derive(Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
struct ConversationSemanticSnapshot {
    leaf: Option<String>,
    atom_hashes: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    payload_digest: Option<String>,
}

impl ConversationSemanticSnapshot {
    // The pending proof and its exact prefix must survive (or roll back)
    // together. Serialize the borrowed publication without copying the atoms.
    fn encode_for_archive(
        &self,
        pending: Option<&crate::archive::SemanticPublication>,
    ) -> Result<String, AppError> {
        #[derive(serde::Serialize)]
        struct Receipt<'a> {
            #[serde(flatten)]
            snapshot: &'a ConversationSemanticSnapshot,
            #[serde(skip_serializing_if = "Option::is_none")]
            semantic_coverage_pending: Option<&'a crate::archive::SemanticPublication>,
        }
        serde_json::to_string(&Receipt {
            snapshot: self,
            semantic_coverage_pending: pending,
        })
        .map_err(|_| AppError::storage("semantic_snapshot_invalid"))
    }
}

struct ExactSecondaryWrite<'a> {
    source: ReviewedSource<'a>,
    stored_prefix: prefix_storage::PrefixPaths,
    snapshot: &'a ConversationSemanticSnapshot,
    encoded: &'a str,
}

/// Scoped to one worker invocation. Never share cached graph nodes between
/// tenants or substitute them for the durable lease and snapshot checks.
pub(crate) struct StoredBodyPrefix {
    tenant_id: String,
    snapshot: ConversationSemanticSnapshot,
    paths: prefix_storage::PrefixPaths,
}

enum ReviewedSource<'a> {
    Pair {
        claim: &'a ExactSecondaryBodyClaim,
        objects: &'a [crate::archive::CasArchiveObject; 2],
        staging: &'a [crate::db::object_bodies::VerifiedLegacyStaging],
    },
    Request(&'a crate::db::ExactRequestArchiveCopy, &'a str),
}

impl ReviewedSource<'_> {
    fn identity(&self) -> (Uuid, Uuid) {
        match self {
            Self::Pair { claim, .. } => (claim.tenant_id, claim.request_id),
            Self::Request(copy, _) => (copy.tenant_id, copy.request_id),
        }
    }
}

fn empty_semantic_snapshot(item: &ConversationSemanticSnapshot) -> bool {
    item.leaf.is_none() && item.atom_hashes.is_empty() && item.payload_digest.is_none()
}

// 已归档行保留 7 天便于排查，超期即回收。每行携带请求/语义快照（可达数 MB），
// 没有回收路径时该表会无限增长并把存储 IO 打满。
const CONVERSATION_ARCHIVE_RETENTION_MS: i64 = 7 * 24 * 60 * 60 * 1_000;
const CONVERSATION_ARCHIVE_LEASE_MILLIS: i64 = 5 * 60 * 1_000;

pub(super) enum ArchiveWriteOutcome {
    Projected,
    BodyAwaitingMerge,
    Deferred(&'static str),
    CursorBusy,
}
const SESSION_BODY_REBUILD_LEASE_OWNER: &str = "session-body-rebuild";
const SESSION_BODY_REBUILD_OUTCOME: &str = "session_body";
// Archive bind events clear this deadline. Persistent unavailable sources back off.
const SESSION_BODY_RETRY_DELAY_SQL: &str = "CASE WHEN attempts <= 1 THEN 5000 WHEN attempts = 2 THEN 10000 WHEN attempts = 3 THEN 20000 WHEN attempts = 4 THEN 40000 WHEN attempts = 5 THEN 80000 WHEN attempts = 6 THEN 160000 ELSE 300000 END";

/// 网关结算只把请求身份放进队列。
/// 不在这里解析原始请求 JSON 或原始返回 JSON。
/// 会话正文由 worker 读取 locator 后存入对象归档。
pub(crate) async fn enqueue_conversation_archive_in_transaction(
    transaction: &mut Transaction<'_, Any>,
    input: ConversationArchiveEnqueueInput<'_>,
) -> Result<(), AppError> {
    enqueue_conversation_archive_with_source(transaction, input, None).await
}

async fn enqueue_conversation_archive_with_source(
    transaction: &mut Transaction<'_, Any>,
    input: ConversationArchiveEnqueueInput<'_>,
    source: Option<(&PendingProxySettlementClaim, &str)>,
) -> Result<(), AppError> {
    let ConversationArchiveEnqueueInput {
        request_id,
        key,
        hints,
        client_name,
        upstream_response_id,
        observed_at,
    } = input;
    let request_json = "{}";
    let semantic_snapshot = {
        let snapshot = ConversationSemanticSnapshot {
            leaf: None,
            atom_hashes: Vec::new(),
            payload_digest: None,
        };
        Some(serde_json::to_string(&snapshot).map_err(|_| {
            AppError::internal("conversations_enqueue_conversation_archive_in_transaction_1")
        })?)
    };
    let hints_json = serde_json::to_string(hints).map_err(|_| {
        AppError::internal("conversations_enqueue_conversation_archive_in_transaction_2")
    })?;
    let key_snapshot = serde_json::json!({
        "account_id": key.account_id,
        "alias": key.alias,
        "currency": key.currency,
        "credential_generation": key.credential_generation,
        "policy": key.policy,
    })
    .to_string();
    let inserted = sqlx::query(
        "INSERT INTO conversation_projection_outbox (request_id, tenant_id, key_id, principal_id, request_json, hints_json, client_name, upstream_response_id, observed_at, key_snapshot_json, semantic_snapshot_json, lease_owner, lease_expires_at) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, 'terminal-v118', 9223372036854775807) ON CONFLICT(request_id) DO NOTHING",
    )
    .bind(request_id.to_string())
    .bind(key.tenant_id.to_string())
    .bind(key.key_id.to_string())
    .bind(key.principal_id.to_string())
    .bind(request_json)
    .bind(&hints_json)
    .bind(client_name)
    .bind(upstream_response_id)
    .bind(observed_at)
    .bind(&key_snapshot)
    .bind(semantic_snapshot.as_deref())
    .execute(&mut **transaction)
    .await?;
    if inserted.rows_affected() == 0 {
        let existing = sqlx::query("SELECT tenant_id, key_id, principal_id, request_json, hints_json, client_name, upstream_response_id, observed_at, key_snapshot_json, projected_at, COALESCE(semantic_payload_snapshot_json, semantic_snapshot_json) AS semantic_snapshot_json, CAST(CASE WHEN semantic_payload_snapshot_json IS NOT NULL THEN 1 ELSE 0 END AS BIGINT) AS payload_required,
            CAST(CASE WHEN projected_at IS NULL AND semantic_snapshot_json IS NULL
                 AND semantic_payload_snapshot_json IS NULL AND statistics_outcome='session_body'
                 AND lease_owner='session-body-rebuild' AND lease_expires_at=9223372036854775807
                 AND terminal_lease_owner IS NULL AND terminal_lease_expires_at IS NULL
                 AND NOT EXISTS (SELECT 1 FROM conversation_observations
                                 WHERE request_id=$1 AND leaf_node_hash IS NOT NULL)
                 THEN 1 ELSE 0 END AS BIGINT) AS empty_rebuild
            FROM conversation_projection_outbox WHERE request_id = $1")
            .bind(request_id.to_string()).fetch_one(&mut **transaction).await?;
        let completed = existing
            .try_get::<Option<i64>, _>("projected_at")?
            .is_some();
        // `observed_at` is when the winning terminal completed, not part of this
        // row's identity. Two owners that raced their own terminals legitimately
        // disagree by a few milliseconds, and `ON CONFLICT DO NOTHING` already
        // made the first value authoritative, so a later replay is not a content
        // conflict. Everything below is content and stays fatal.
        let observed_at_differs = existing.try_get::<i64, _>("observed_at")? != observed_at;
        let mismatched: Vec<&'static str> = [
            (
                "tenant_id",
                existing.try_get::<String, _>("tenant_id")? != key.tenant_id.to_string(),
            ),
            (
                "key_id",
                existing.try_get::<String, _>("key_id")? != key.key_id.to_string(),
            ),
            (
                "principal_id",
                existing.try_get::<String, _>("principal_id")? != key.principal_id.to_string(),
            ),
            (
                "request_json",
                existing.try_get::<String, _>("request_json")? != request_json,
            ),
            (
                "hints_json",
                existing.try_get::<String, _>("hints_json")? != hints_json,
            ),
            (
                "client_name",
                existing
                    .try_get::<Option<String>, _>("client_name")?
                    .as_deref()
                    != client_name,
            ),
            (
                "upstream_response_id",
                existing
                    .try_get::<Option<String>, _>("upstream_response_id")?
                    .as_deref()
                    != upstream_response_id,
            ),
            // `observed_at` is when the winning terminal completed, not part of
            // this row's identity. Two owners that raced their own terminals
            // legitimately disagree by a few milliseconds, and `ON CONFLICT DO
            // NOTHING` already made the first value authoritative. Treating it
            // as a content conflict turned a correct exactly-once settlement
            // into a 409 for the loser.
            (
                "key_snapshot_json",
                existing
                    .try_get::<Option<String>, _>("key_snapshot_json")?
                    .as_deref()
                    != Some(key_snapshot.as_str()),
            ),
            (
                "semantic_snapshot_json",
                !semantic_payload::snapshot_matches(
                    existing
                        .try_get::<Option<String>, _>("semantic_snapshot_json")?
                        .as_deref(),
                    semantic_snapshot.as_deref(),
                    completed,
                ),
            ),
            (
                "payload_required",
                existing.try_get::<i64, _>("payload_required")? != 0,
            ),
        ]
        .into_iter()
        .filter_map(|(field, differs)| differs.then_some(field))
        .collect();
        // reopen_empty_session_body cleared the skipped snapshot, not the
        // durable obligation. Only an exact operational replay may recognize it.
        if mismatched.as_slice() == ["semantic_snapshot_json"]
            && existing.try_get::<i64, _>("empty_rebuild")? == 1
            && let Some((claim, locator)) = source
            && Database::terminal_bound_source(&mut **transaction, claim, locator)
                .await?
                .is_some()
        {
            return Ok(());
        }
        if !mismatched.is_empty() {
            tracing::warn!(
                %request_id,
                fields = %mismatched.join(","),
                "conversation archive enqueue disagrees with the stored row"
            );
            return Err(AppError::Conflict(
                "会话正文归档的入队记录和已有记录不一致".into(),
            ));
        }
        if observed_at_differs {
            // Expected when concurrent owners settle their own terminals.
            tracing::debug!(
                %request_id,
                "conversation archive replay carries a different observation time"
            );
        }
        if completed {
            return Ok(());
        }
    }
    Ok(())
}

/// 已有观测的历史行换成会话正文的叶子。没有观测时返回 false，调用方再插入。
async fn rewrite_session_body_observation_in_transaction(
    transaction: &mut Transaction<'_, Any>,
    tenant_id: &str,
    request_id: &str,
    snapshot: &ConversationSemanticSnapshot,
    prepared_paths: Option<&prefix_storage::PreparedCandidatePaths>,
) -> Result<bool, ConversationContentError> {
    if let Some(leaf) = snapshot.leaf.as_deref() {
        let mut roots = std::collections::BTreeSet::new();
        roots.insert(leaf.to_owned());
        let loaded;
        let graph = if let Some(prepared) = prepared_paths {
            prepared.for_fresh_candidates(tenant_id, &[], Some(leaf))?
        } else {
            loaded = prefix_storage::load_paths(transaction, tenant_id, roots).await?;
            &loaded
        };
        let full = graph.hashes(Some(leaf), None)?;
        if full
            .iter()
            .take(MAX_CONVERSATION_FINGERPRINT_ATOMS)
            .ne(snapshot.atom_hashes.iter())
        {
            return Err(AppError::Conflict("conversation prefix content mismatch".into()).into());
        }
    } else if !snapshot.atom_hashes.is_empty() {
        return Err(AppError::Conflict("conversation prefix content mismatch".into()).into());
    }
    let fingerprint = prefix_storage::Fingerprint::from_hashes(&snapshot.atom_hashes);
    let encoded = serde_json::to_string(&fingerprint)
        .map_err(|_| AppError::internal("conversations_rewrite_session_body_observation_1"))?;
    let updated = sqlx::query(
        "UPDATE conversation_observations SET leaf_node_hash = $1, atom_hashes_json = $2 WHERE request_id = $3",
    )
    .bind(snapshot.leaf.as_deref())
    .bind(&encoded)
    .bind(request_id)
    .execute(&mut **transaction)
    .await?;
    Ok(updated.rows_affected() == 1)
}

async fn rewrite_reopened_session_body_if_present(
    transaction: &mut Transaction<'_, Any>,
    request_id: Uuid,
    prepared_paths: &prefix_storage::PreparedCandidatePaths,
) -> Result<(), ConversationContentError> {
    let row = sqlx::query(
        "SELECT tenant_id, statistics_outcome, COALESCE(semantic_payload_snapshot_json, semantic_snapshot_json) AS semantic_snapshot_json FROM conversation_projection_outbox WHERE request_id = $1",
    )
    .bind(request_id.to_string())
    .fetch_optional(&mut **transaction)
    .await?;
    let Some(row) = row else {
        return Ok(());
    };
    if row
        .try_get::<Option<String>, _>("statistics_outcome")?
        .as_deref()
        != Some(SESSION_BODY_REBUILD_OUTCOME)
    {
        return Ok(());
    }
    let Some(encoded) = row.try_get::<Option<String>, _>("semantic_snapshot_json")? else {
        return Ok(());
    };
    let snapshot: ConversationSemanticSnapshot = serde_json::from_str(&encoded)
        .map_err(|_| AppError::internal("conversations_rewrite_reopened_session_body_1"))?;
    let tenant_id: String = row.try_get("tenant_id")?;
    let request_id = request_id.to_string();
    rewrite_session_body_observation_in_transaction(
        transaction,
        &tenant_id,
        &request_id,
        &snapshot,
        Some(prepared_paths),
    )
    .await?;
    Ok(())
}

const MISSING_SOURCE: &str = "session_body_skipped_missing_source";

/// Both orders of the missing-source acknowledgement and late binding converge
/// on this row. Reuse the rebuild lane without replaying usage.
pub(crate) async fn reopen_empty_session_body(
    transaction: &mut Transaction<'_, Any>,
    request_id: Uuid,
) -> Result<(), AppError> {
    let note = serde_json::json!({ "session_body_skip": MISSING_SOURCE }).to_string();
    sqlx::query(
        "UPDATE conversation_projection_outbox
         SET projected_at=NULL, semantic_snapshot_json=NULL, semantic_payload_snapshot_json=NULL,
             lease_owner='session-body-rebuild', lease_expires_at=9223372036854775807,
             terminal_lease_expires_at=NULL
         WHERE request_id=$1 AND projected_at IS NOT NULL AND statistics_outcome='session_body'
           AND lease_owner IS NULL AND terminal_lease_owner IS NULL
           AND semantic_snapshot_json=$2
           AND EXISTS (SELECT 1 FROM request_archive_spools s WHERE s.request_id=$1
                       AND s.tenant_id=conversation_projection_outbox.tenant_id AND s.state='bound')
           AND NOT EXISTS (SELECT 1 FROM conversation_observations o
                           WHERE o.request_id=$1 AND o.leaf_node_hash IS NOT NULL)",
    )
    .bind(request_id.to_string())
    .bind(note)
    .execute(&mut **transaction)
    .await?;
    Ok(())
}

pub(crate) async fn wake_session_body_archive_in_transaction(
    transaction: &mut Transaction<'_, Any>,
    request_id: Uuid,
) -> Result<(), AppError> {
    sqlx::query(
        "UPDATE conversation_projection_outbox
         SET lease_expires_at = CASE WHEN lease_owner IS NULL THEN NULL ELSE lease_expires_at END,
             terminal_lease_expires_at = NULL
         WHERE request_id = $1 AND projected_at IS NULL
           AND terminal_lease_owner IS NULL
           AND (lease_owner IS NULL OR lease_owner = 'terminal-v118')",
    )
    .bind(request_id.to_string())
    .execute(&mut **transaction)
    .await?;
    Ok(())
}

// Count complete schedule cycles arithmetically so a large configured claim
// budget never causes a proportional loop while holding the transaction.
fn projection_lane_budgets(limit: i64, turn: usize) -> Vec<(usize, i64)> {
    let schedule = [0usize, 3, 1, 2];
    let width = schedule.len() as i64;
    (0..limit.min(width))
        .map(|offset| {
            let lane = schedule[turn.wrapping_add(offset as usize) % schedule.len()];
            (lane, limit / width + i64::from(offset < limit % width))
        })
        .collect()
}

impl Database {
    /// Retain conversation evidence without acknowledging financial settlement.
    /// The operational receipt supplies a stable timestamp for exact replay.
    pub(crate) async fn enqueue_operational_conversation_archive(
        &self,
        claim: &PendingProxySettlementClaim,
        receipt_id: Uuid,
        conversation: &ProxyConversationInput<'_>,
        source: Option<(i64, &mut Option<String>)>,
    ) -> Result<(), AppError> {
        if conversation.key.tenant_id != claim.tenant_id
            || conversation.key.key_id != claim.key_id
            || conversation.key.account_id != claim.account_id
        {
            return Err(AppError::NotFound);
        }
        let mut transaction = self.begin_write_transaction().await?;
        // A gap can be filled, or staging promoted, after the operational ACK.
        // Read the current binding with the same exact identity on each attempt.
        // Pin the partition at plan time and never hold this transaction over IO.
        let locator = match &source {
            Some((created_at, _)) => format!(
                "(SELECT r.request_object FROM request_records r
                  WHERE r.id=o.request_id AND r.tenant_id=o.tenant_id AND r.key_id=o.key_id
                    AND r.reservation_id=o.reservation_id AND r.created_at=o.request_created_at
                    AND r.created_at={created_at})"
            ),
            None => "CAST(NULL AS TEXT)".into(),
        };
        let observation = sqlx::query(sqlx::AssertSqlSafe(format!(
            r#"SELECT CASE WHEN p.request_id IS NOT NULL THEN o.completed_at END AS enqueue_at,
                      {locator} AS request_object
               FROM proxy_operational_terminals o
               LEFT JOIN pending_proxy_settlements p
                 ON p.request_id = o.request_id AND p.fence = o.fence
                AND p.tenant_id = o.tenant_id AND p.key_id = o.key_id
                AND p.account_id = o.account_id AND p.reservation_id = o.reservation_id
                AND p.owner_token = o.owner_token AND p.contract_digest = o.contract_digest
               WHERE o.request_id = $1 AND o.tenant_id = $2 AND o.key_id = $3
                 AND o.account_id = $4 AND o.reservation_id = $5
                 AND o.owner_token = $6 AND o.fence = $7
                 AND o.contract_digest = $8 AND o.receipt_id = $9"#,
        )))
        .persistent(false)
        .bind(claim.request_id.to_string())
        .bind(claim.tenant_id.to_string())
        .bind(claim.key_id.to_string())
        .bind(claim.account_id.to_string())
        .bind(claim.reservation_id.to_string())
        .bind(claim.owner_token.to_string())
        .bind(claim.fence.to_string())
        .bind(&claim.contract_digest)
        .bind(receipt_id.to_string())
        .fetch_optional(&mut *transaction)
        .await?;
        // Runtime publication can race this background attempt. Absence is
        // retryable; it is not a conflicting financial receipt.
        let observation = observation.ok_or(AppError::NotFound)?;
        // The exact operational receipt can still locate the original after a
        // handoff. Only the matching settlement owner may enqueue a conversation.
        let locator = if let Some((_, out)) = source {
            *out = observation.try_get("request_object")?;
            out.as_deref()
        } else {
            None
        };
        let observed_at = observation
            .try_get::<Option<i64>, _>("enqueue_at")?
            .ok_or(AppError::NotFound)?;
        enqueue_conversation_archive_with_source(
            &mut transaction,
            ConversationArchiveEnqueueInput {
                request_id: claim.request_id,
                key: conversation.key,
                hints: conversation.hints,
                client_name: conversation.client_name,
                upstream_response_id: conversation.upstream_response_id,
                observed_at,
            },
            locator.map(|location| (claim, location)),
        )
        .await?;
        transaction.commit().await?;
        Ok(())
    }

    pub(crate) async fn conversation_source_archived(
        &self,
        request_id: Uuid,
    ) -> Result<bool, AppError> {
        let mut tx = self.pool.begin().await?;
        let archived = crate::db::archive_staging::conversation_archive_committed(
            &mut tx,
            &request_id.to_string(),
        )
        .await?;
        tx.commit().await?;
        Ok(archived)
    }

    pub(in crate::db) async fn lock_reviewed_terminal_body(
        &self,
        tx: &mut Transaction<'_, Any>,
        exact: ReviewedTerminalBody<'_>,
        now: i64,
    ) -> Result<bool, AppError> {
        use sha2::{Digest, Sha256};
        let request = exact.request_id.to_string();
        let tenant = exact.tenant_id.to_string();
        let key = exact.key_id.to_string();
        let postgres = matches!(self.backend, DatabaseBackend::PostgreSql);
        let lock = if postgres {
            sqlx::query("SET LOCAL lock_timeout = '1s'")
                .execute(&mut **tx)
                .await?;
            " FOR UPDATE OF o SKIP LOCKED"
        } else {
            ""
        };
        let snapshot = if postgres {
            "encode(sha256(convert_to(o.semantic_snapshot_json,'UTF8')),'hex')"
        } else {
            "o.semantic_snapshot_json"
        };
        let select = format!("SELECT {snapshot}
            FROM conversation_projection_outbox o
            WHERE o.request_id=$1 AND o.tenant_id=$2 AND o.key_id=$3
              AND o.projected_at IS NULL AND ({LEGACY_TERMINAL_BODY})
              AND o.semantic_snapshot_json IS NOT NULL
              AND o.semantic_snapshot_json <> ''
              AND terminal_lease_owner IS NOT DISTINCT FROM $4
              AND terminal_lease_expires_at IS NOT DISTINCT FROM $5
              AND (terminal_lease_expires_at IS NULL OR terminal_lease_expires_at <= $6)
              AND EXISTS (SELECT 1 FROM request_record_locators l JOIN request_records r
                ON r.id=l.id AND r.tenant_id=l.tenant_id AND r.key_id=l.key_id AND r.created_at=l.created_at
                WHERE l.id=$1 AND l.tenant_id=$2 AND l.key_id=$3 AND l.created_at=$7
                  AND r.request_object=$8 AND r.response_object IS NOT DISTINCT FROM $9
                  AND r.completed_at IS NOT NULL AND r.status_code BETWEEN 200 AND 299 AND r.error_code IS NULL)
            {lock}");
        let snapshot: Option<String> =
            sqlx::query_scalar::<_, Option<String>>(sqlx::AssertSqlSafe(select))
                .bind(&request)
                .bind(&tenant)
                .bind(&key)
                .bind(exact.expected_terminal_lease_owner)
                .bind(exact.expected_terminal_lease_expires_at)
                .bind(now)
                .bind(exact.created_at)
                .bind(exact.request_locator)
                .bind(exact.response_locator)
                .fetch_optional(&mut **tx)
                .await?
                .flatten();
        let Some(snapshot) = snapshot else {
            return Ok(false);
        };
        let semantic_snapshot_sha256 = if postgres {
            snapshot
        } else {
            format!("{:x}", Sha256::digest(snapshot.as_bytes()))
        };
        Ok(semantic_snapshot_sha256 == exact.semantic_snapshot_sha256)
    }

    pub(crate) async fn claim_exact_secondary_session_body(
        &self,
        exact: &ExactSecondaryBodyClaim,
        owner: Uuid,
    ) -> Result<bool, AppError> {
        let now = unix_millis();
        let request = exact.request_id.to_string();
        let mut tx = self.begin_write_transaction().await?;
        let reviewed = ReviewedTerminalBody {
            tenant_id: exact.tenant_id,
            key_id: exact.key_id,
            request_id: exact.request_id,
            created_at: exact.created_at,
            expected_terminal_lease_owner: exact.expected_terminal_lease_owner.as_deref(),
            expected_terminal_lease_expires_at: exact.expected_terminal_lease_expires_at,
            semantic_snapshot_sha256: &exact.semantic_snapshot_sha256,
            request_locator: &exact.request.object_locator,
            response_locator: Some(&exact.response.object_locator),
        };
        if !self
            .lock_reviewed_terminal_body(&mut tx, reviewed, now)
            .await?
        {
            return Ok(false);
        }
        let result = sqlx::query(
            "UPDATE conversation_projection_outbox
            SET terminal_lease_owner=$1, terminal_lease_expires_at=$2, attempts=attempts+1
            WHERE request_id=$3",
        )
        .bind(owner.to_string())
        .bind(now.saturating_add(CONVERSATION_ARCHIVE_LEASE_MILLIS))
        .bind(request)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(result.rows_affected() == 1)
    }

    pub(crate) async fn release_exact_secondary_session_body(
        &self,
        exact: &ExactSecondaryBodyClaim,
        owner: Uuid,
    ) -> Result<(), AppError> {
        sqlx::query(
            "UPDATE conversation_projection_outbox SET terminal_lease_owner=$1,
            terminal_lease_expires_at=$2 WHERE request_id=$3 AND terminal_lease_owner=$4
            AND projected_at IS NULL",
        )
        .bind(exact.expected_terminal_lease_owner.as_deref())
        .bind(exact.expected_terminal_lease_expires_at)
        .bind(exact.request_id.to_string())
        .bind(owner.to_string())
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn bind_exact_secondary_body_in_transaction(
        &self,
        tx: &mut Transaction<'_, Any>,
        owner: Uuid,
        archive_write: &ExactSecondaryWrite<'_>,
    ) -> Result<bool, ConversationContentError> {
        use sha2::{Digest, Sha256};
        let ReviewedSource::Pair {
            claim: exact,
            objects,
            staging,
        } = archive_write.source
        else {
            return self
                .bind_request_copy_session(tx, owner, archive_write)
                .await;
        };
        let id = exact.request_id.to_string();
        let tenant = exact.tenant_id.to_string();
        let key = exact.key_id.to_string();
        let owner = owner.to_string();
        let lock = if matches!(self.backend, DatabaseBackend::PostgreSql) {
            " FOR UPDATE"
        } else {
            ""
        };
        let select = format!("SELECT semantic_snapshot_json FROM conversation_projection_outbox
            WHERE request_id=$1 AND tenant_id=$2 AND key_id=$3 AND terminal_lease_owner=$4
            AND terminal_lease_expires_at >= $5 AND projected_at IS NULL AND ({LEGACY_TERMINAL_BODY}){lock}");
        let old = sqlx::query_scalar::<_, Option<String>>(sqlx::AssertSqlSafe(select))
            .bind(&id)
            .bind(&tenant)
            .bind(&key)
            .bind(&owner)
            .bind(unix_millis())
            .fetch_optional(&mut **tx)
            .await?
            .flatten();
        if !old.is_some_and(|old| {
            format!("{:x}", Sha256::digest(old.as_bytes())) == exact.semantic_snapshot_sha256
        }) {
            return Ok(false);
        }
        // The reaper may only claim this predecessor once the normal
        // history/coverage readback has confirmed the persisted hold.
        for proof in staging {
            if !Self::hold_verified_legacy_staging(tx, exact.request_id, proof).await? {
                return Ok(false);
            }
        }
        if sqlx::query("UPDATE request_records SET request_object=$1,response_object=$2
            WHERE id=$3 AND tenant_id=$4 AND key_id=$5 AND created_at=$6
            AND request_object=$7 AND response_object=$8
            AND completed_at IS NOT NULL AND status_code BETWEEN 200 AND 299 AND error_code IS NULL
            AND EXISTS (SELECT 1 FROM request_record_locators WHERE id=$3 AND tenant_id=$4 AND key_id=$5 AND created_at=$6)")
            .bind(&objects[0].object_locator).bind(&objects[1].object_locator)
            .bind(&id).bind(&tenant).bind(&key).bind(exact.created_at)
            .bind(&exact.request.object_locator).bind(&exact.response.object_locator)
            .execute(&mut **tx).await?.rows_affected() != 1 {
            return Ok(false);
        }
        let updated = sqlx::query(
            "UPDATE conversation_projection_outbox SET
            semantic_snapshot_json=$1,semantic_payload_snapshot_json=NULL WHERE request_id=$2
            AND terminal_lease_owner=$3 AND projected_at IS NULL",
        )
        .bind(archive_write.encoded)
        .bind(&id)
        .bind(&owner)
        .execute(&mut **tx)
        .await?;
        Ok(updated.rows_affected() == 1)
    }

    /// Claim one independently verified historical body without claiming any other work.
    /// Source locators and the previous acknowledgement are compared atomically.
    #[allow(clippy::too_many_arguments)]
    pub async fn claim_exact_session_body_rebuild(
        &self,
        tenant_id: Uuid,
        key_id: Uuid,
        request_id: Uuid,
        expected_projected_at: Option<i64>,
        request_locator: &str,
        response_locator: &str,
        lease_owner: Uuid,
        prepared_snapshot: Option<&str>,
        previous_lease_owner: Option<Uuid>,
    ) -> Result<bool, AppError> {
        // The legacy entry is initial-only. Prepared continuation requires a
        // reviewed creation identity and exact expired lease in the same CAS.
        if prepared_snapshot.is_some() || previous_lease_owner.is_some() {
            return Ok(false);
        }
        self.claim_exact_session_body_rebuild_inner(ExactRebuildClaim {
            tenant_id,
            key_id,
            request_id,
            expected_projected_at,
            request_locator,
            response_locator,
            lease_owner,
            prepared_snapshot,
            previous_lease_owner,
            reviewed_identity_and_expiry: None,
        })
        .await
    }

    /// Resume only the non-empty prepared snapshot and expired owner reviewed
    /// by maintenance inspection. The original request/response remain intact.
    #[expect(
        clippy::too_many_arguments,
        reason = "The external maintenance client uses this public entry point; internal claim handling uses ExactRebuildClaim."
    )]
    pub async fn claim_reviewed_session_body_rebuild(
        &self,
        tenant_id: Uuid,
        key_id: Uuid,
        request_id: Uuid,
        request_locator: &str,
        response_locator: &str,
        lease_owner: Uuid,
        prepared_snapshot: &str,
        previous_lease_owner: Uuid,
        expected_created_at: i64,
        expected_lease_expires_at: i64,
    ) -> Result<bool, AppError> {
        self.claim_exact_session_body_rebuild_inner(ExactRebuildClaim {
            tenant_id,
            key_id,
            request_id,
            expected_projected_at: None,
            request_locator,
            response_locator,
            lease_owner,
            prepared_snapshot: Some(prepared_snapshot),
            previous_lease_owner: Some(previous_lease_owner),
            reviewed_identity_and_expiry: Some((expected_created_at, expected_lease_expires_at)),
        })
        .await
    }

    async fn claim_exact_session_body_rebuild_inner(
        &self,
        ExactRebuildClaim {
            tenant_id,
            key_id,
            request_id,
            expected_projected_at,
            request_locator,
            response_locator,
            lease_owner,
            prepared_snapshot,
            previous_lease_owner,
            reviewed_identity_and_expiry,
        }: ExactRebuildClaim<'_>,
    ) -> Result<bool, AppError> {
        let now = unix_millis();
        let mut transaction = self.begin_write_transaction().await?;
        if matches!(self.backend, DatabaseBackend::PostgreSql) {
            sqlx::query("SET LOCAL lock_timeout = '1s'")
                .execute(&mut *transaction)
                .await?;
            sqlx::query("SET LOCAL statement_timeout = '3s'")
                .execute(&mut *transaction)
                .await?;
        }
        let created_at: Option<i64> = sqlx::query_scalar("SELECT created_at FROM request_record_locators WHERE id = $1 AND tenant_id = $2 AND key_id = $3")
            .bind(request_id.to_string()).bind(tenant_id.to_string()).bind(key_id.to_string())
            .fetch_optional(&mut *transaction).await?;
        let Some(created_at) = created_at else {
            return Ok(false);
        };
        let result = sqlx::query(
            "UPDATE conversation_projection_outbox SET projected_at = NULL,
             lease_owner = $1, lease_expires_at = $2,
             terminal_lease_owner = NULL, terminal_lease_expires_at = NULL,
             statistics_outcome = 'session_body', attempts = attempts + 1
             WHERE request_id = $3 AND tenant_id = $4 AND key_id = $5
               AND (projected_at = $6 OR (projected_at IS NULL AND $6 IS NULL))
               AND semantic_payload_snapshot_json IS NULL
               AND (($10 IS NULL AND $11 IS NULL AND semantic_snapshot_json IS NULL) OR
                    ($10 IS NOT NULL AND $11 IS NOT NULL AND semantic_snapshot_json = $10
                     AND lease_owner = $11 AND projected_at IS NULL))
               AND ($13 IS NULL OR (lease_expires_at = $13 AND $13 <= $7 AND $14 = $12))
               AND (lease_owner IS NULL OR lease_expires_at <= $7)
               AND (terminal_lease_owner IS NULL OR terminal_lease_expires_at <= $7)
               AND EXISTS (SELECT 1 FROM request_records r
                 WHERE r.id = $3 AND r.tenant_id = $4 AND r.key_id = $5 AND r.created_at = $12
                   AND r.request_object = $8 AND r.response_object = $9)",
        )
        .bind(lease_owner.to_string())
        .bind(now.saturating_add(CONVERSATION_ARCHIVE_LEASE_MILLIS))
        .bind(request_id.to_string())
        .bind(tenant_id.to_string())
        .bind(key_id.to_string())
        .bind(expected_projected_at)
        .bind(now)
        .bind(request_locator)
        .bind(response_locator)
        .bind(prepared_snapshot)
        .bind(previous_lease_owner.map(|owner| owner.to_string()))
        .bind(created_at)
        .bind(reviewed_identity_and_expiry.map(|(_, expiry)| expiry))
        .bind(reviewed_identity_and_expiry.map(|(created, _)| created))
        .execute(&mut *transaction)
        .await?;
        transaction.commit().await?;
        Ok(result.rows_affected() == 1)
    }

    /// 把已经写过 `projected_at`、并且原始请求 JSON 与原始返回 JSON 的 locator 都还在的行
    /// 收成小批，交给新 worker 重写会话正文。
    ///
    /// 不能只把 `projected_at` 清掉：旧 worker 的第二条领取会忽略主租约，只要快照还在就签收。
    /// 这里同时清掉两份快照，并把主租约钉在 `session-body-rebuild` 上，直到新 worker 换成自己的领取。
    /// `statistics_outcome = session_body` 留在完成之后，避免同一行被反复重开。
    /// locator 缺一就不重开。不改 `request_object` / `response_object`。
    pub async fn reopen_session_body_rebuilds(&self, limit: i64) -> Result<u64, AppError> {
        let mut updated = 0_u64;
        let mut call_remaining: Option<i64> = None;
        let mut cursor: Option<(i64, String)> = None;
        if limit <= 0 {
            return Ok(0);
        }
        let Some(upper) = sqlx::query(BODY_REOPEN_HEAD)
            .fetch_optional(&self.pool)
            .await?
        else {
            return Ok(0);
        };
        let upper_time: i64 = upper.try_get("observed_at")?;
        let upper_id: String = upper.try_get("request_id")?;
        loop {
            // Page only durable non-partitioned obligations. Ineligible rows
            // advance this cursor without taking row locks or starving later work.
            let (after_time, after_id) = cursor.clone().unwrap_or((i64::MIN, String::new()));
            let rows = sqlx::query("SELECT request_id, tenant_id, key_id, observed_at FROM conversation_projection_outbox WHERE projected_at IS NOT NULL AND COALESCE(statistics_outcome,'') <> 'session_body' AND (observed_at,request_id)>($1,$2) AND (observed_at,request_id)<=($3,$4) ORDER BY observed_at,request_id LIMIT 100")
                .bind(after_time).bind(after_id).bind(upper_time).bind(&upper_id).fetch_all(&self.pool).await?;
            if rows.is_empty() {
                break;
            }
            for row in rows {
                let mut transaction = self.begin_write_transaction().await?;
                // Serialize the count and replenishment across worker transactions.
                // This background operation never waits for a busy replenisher.
                if matches!(self.backend, DatabaseBackend::PostgreSql) {
                    let acquired: bool =
                        sqlx::query_scalar("SELECT pg_try_advisory_xact_lock(82420261105)")
                            .fetch_one(&mut *transaction)
                            .await?;
                    if !acquired {
                        transaction.rollback().await?;
                        return Ok(updated);
                    }
                }
                let pending: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM conversation_projection_outbox WHERE projected_at IS NULL AND lease_owner=$1")
            .bind(SESSION_BODY_REBUILD_LEASE_OWNER).fetch_one(&mut *transaction).await?;
                let available = limit.saturating_sub(pending).max(0);
                let budget = call_remaining.get_or_insert(available);
                let remaining = available.min(*budget);
                if remaining == 0 {
                    transaction.commit().await?;
                    return Ok(updated);
                }

                let request: String = row.try_get("request_id")?;
                cursor = Some((row.try_get("observed_at")?, request.clone()));
                let request_id = parse_uuid(request)?;
                let tenant: String = row.try_get("tenant_id")?;
                let tenant_id = parse_uuid(tenant.clone())?;
                let key: String = row.try_get("key_id")?;
                let Some(locator) = self
                    .authoritative_request_locator_in_transaction(
                        &mut transaction,
                        request_id,
                        tenant_id,
                    )
                    .await?
                else {
                    transaction.commit().await?;
                    continue;
                };
                if locator.key_id.to_string() != key {
                    transaction.commit().await?;
                    continue;
                }
                let created = locator.created_at_predicate(self.backend, "r.created_at", "$4");
                let lock = if matches!(self.backend, DatabaseBackend::PostgreSql) {
                    " FOR UPDATE OF o SKIP LOCKED"
                } else {
                    ""
                };
                let statement = format!(
                    "UPDATE conversation_projection_outbox SET projected_at=NULL, semantic_snapshot_json=NULL, semantic_payload_snapshot_json=NULL, lease_owner='session-body-rebuild', lease_expires_at=9223372036854775807, terminal_lease_owner=NULL, terminal_lease_expires_at=NULL, statistics_outcome='session_body' WHERE request_id IN (SELECT o.request_id FROM conversation_projection_outbox o WHERE o.request_id=$1 AND o.tenant_id=$2 AND o.key_id=$3 AND o.projected_at IS NOT NULL AND COALESCE(o.statistics_outcome,'') <> 'session_body' AND EXISTS (SELECT 1 FROM request_records r WHERE r.id=o.request_id AND r.tenant_id=o.tenant_id AND r.key_id=o.key_id AND {created} AND r.request_object<>'' AND r.response_object IS NOT NULL AND r.response_object<>''){lock})"
                );
                let query = sqlx::query(sqlx::AssertSqlSafe(statement))
                    .persistent(false)
                    .bind(request_id.to_string())
                    .bind(&tenant)
                    .bind(&key);
                let query = if matches!(self.backend, DatabaseBackend::Sqlite) {
                    query.bind(locator.created_at)
                } else {
                    query
                };
                let count = query.execute(&mut *transaction).await?.rows_affected();
                updated += count;
                // Every candidate releases its one-leaf footprint before the next.
                transaction.commit().await?;
                *call_remaining
                    .as_mut()
                    .expect("candidate capacity initialized") -= count as i64;
                if call_remaining == Some(0) {
                    return Ok(updated);
                }
            }
        }
        Ok(updated)
    }

    /// 回收已归档且超过保留期的会话 outbox 行。
    ///
    /// `conversation_projection_outbox` 的每一行都携带请求与语义快照，单行可达数 MB。
    /// 缺少回收路径时该表会无限增长（实测累积到数十 GB、数十万行），并让归档、
    /// 归档和结算的普遍查询退化成全表扫描，最终把磁盘 IO 打满。
    ///
    /// 只删除 `projected_at` 已落地且早于保留期的行；未归档任务一律保留。
    /// 用 `request_id` 子查询 + `LIMIT` 分批，避免一次性大事务放大 WAL 与 IO。
    pub async fn delete_projected_conversation_outbox(&self, limit: i64) -> Result<u64, AppError> {
        let cutoff = unix_millis().saturating_sub(CONVERSATION_ARCHIVE_RETENTION_MS);
        self.delete_durably_retired_conversation_outbox(limit, cutoff)
            .await
    }

    /// Claims a bounded batch of terminal conversation observations for one
    /// projector. A crashed worker's lease expires and another worker can
    /// safely retry the same durable payload.
    pub async fn claim_conversation_archive_tasks(
        &self,
        lease_owner: Uuid,
        limit: i64,
    ) -> Result<Vec<ConversationArchiveTask>, AppError> {
        // Explicit callers may need to prepare a body before statistics commit.
        let tx = self.begin_write_transaction().await?;
        self.claim_conversation_archive_batch(tx, lease_owner, limit, 0, false)
            .await
            .map(|(tasks, _)| tasks)
    }

    pub(crate) async fn claim_conversation_archive_tasks_from_turn(
        &self,
        lease_owner: Uuid,
        limit: i64,
        turn: usize,
    ) -> Result<Vec<ConversationArchiveTask>, AppError> {
        self.claim_conversation_archive_page(lease_owner, limit, turn)
            .await
            .map(|(tasks, _)| tasks)
    }

    /// The hint is local to this committed, empty PG poll. It grants no lease.
    pub(crate) async fn claim_conversation_archive_page(
        &self,
        lease_owner: Uuid,
        limit: i64,
        turn: usize,
    ) -> Result<(Vec<ConversationArchiveTask>, bool), AppError> {
        let tx = self.begin_write_transaction().await?;
        self.claim_conversation_archive_batch(tx, lease_owner, limit, turn, true)
            .await
    }

    pub(crate) async fn claim_conversation_archive_segment(
        &self,
        owner: Uuid,
        limit: i64,
        turn: &mut usize,
        extend: Option<impl FnOnce() -> bool>,
    ) -> Result<Vec<ConversationArchiveTask>, AppError> {
        let Some(can_extend) = extend.filter(|_| {
            matches!(self.backend, DatabaseBackend::PostgreSql)
                && self.gateway_archive_retry_deadline().is_none()
        }) else {
            let tasks = self
                .claim_conversation_archive_tasks_from_turn(owner, limit, *turn)
                .await?;
            *turn = turn.wrapping_add(limit as usize);
            return Ok(tasks);
        };
        // Use the ordinary writer queue exactly once, not the billing queue.
        let connection = Box::pin(self.acquire_request_connection("write_transaction")).await?;
        let mut slot = None;
        let first = self
            .begin_write_on_socket(connection.into_pool(), Some(&mut slot))
            .await?;
        let (tasks, advanced) = self
            .claim_conversation_archive_batch(first, owner, limit, *turn, true)
            .await?;
        *turn = turn.wrapping_add(limit as usize);
        // Commit has released all row locks. Yield the checkout to queued
        // work rather than competing for another slot or awaiting its return.
        if !tasks.is_empty()
            || !advanced
            || !can_extend()
            || self.pool.is_closed()
            || self.pool.diagnostics().snapshot().0 != 0
        {
            return Ok(tasks);
        }
        let Some(socket) = slot else { return Ok(tasks) };
        let second = self.begin_write_on_socket(socket, None).await?;
        let (tasks, _) = self
            .claim_conversation_archive_batch(second, owner, limit, *turn, true)
            .await?;
        *turn = turn.wrapping_add(limit as usize);
        Ok(tasks)
    }

    async fn claim_conversation_archive_batch(
        &self,
        mut transaction: Transaction<'_, Any>,
        lease_owner: Uuid,
        limit: i64,
        turn: usize,
        worker: bool,
    ) -> Result<(Vec<ConversationArchiveTask>, bool), AppError> {
        // A worker would only roll back at terminal_pending and immediately
        // reclaim the same body. Filter before the claim LIMIT in every lane, including
        // overflow. Keep the commit-time check for concurrent terminal writes.
        let ready = if worker {
            "AND NOT EXISTS (SELECT 1 FROM terminal_projection_outbox t
                WHERE t.request_id = conversation_projection_outbox.request_id
                  AND t.projected_at IS NULL)"
        } else {
            ""
        };
        let now = unix_millis();
        let expires_at = now.saturating_add(CONVERSATION_ARCHIVE_LEASE_MILLIS);
        let lock = match self.backend {
            DatabaseBackend::PostgreSql => " FOR UPDATE SKIP LOCKED",
            DatabaseBackend::Sqlite => "",
        };
        // Split first attempts between FIFO and recent terminal snapshots.
        // Reserve a quarter for retries and a quarter
        // for historical body rebuilds. An idle lane lends its slots to the
        // others. Both primary and terminal-snapshot claims share these budgets.
        // Retry order uses the previous deadline so one old failing row cannot
        // repeatedly jump ahead of other eligible work.
        let primary = "(lease_owner = 'session-body-rebuild' OR lease_expires_at IS NULL OR lease_expires_at <= $3)";
        let ordinary = "COALESCE(statistics_outcome, '') <> 'session_body' AND COALESCE(lease_owner, '') <> 'session-body-rebuild'";
        let predicates = [
            format!("{ordinary} AND attempts = 0"),
            format!("{ordinary} AND attempts > 0"),
            "(statistics_outcome = 'session_body' OR lease_owner = 'session-body-rebuild')"
                .to_owned(),
            format!("{ordinary} AND attempts = 0 AND ({LEGACY_TERMINAL_BODY})"),
        ];
        let paged = worker && matches!(self.backend, DatabaseBackend::PostgreSql);
        let lane_count = predicates.len() + 1; // including overflow
        let isolated = if paged && limit > 0 {
            bound_archive_claim_pages(&mut transaction).await?;
            self.archive_writers
                .isolated_claims_left
                .fetch_update(Relaxed, Relaxed, |left| left.checked_sub(1))
                .ok()
                .map(|left| lane_count - left)
        } else {
            None
        };
        // One slow page aborts the entire batch. Give each lane one small
        // transaction on subsequent polls, even if the same page times out
        // again. This schedule is independent of the commit-only cursors.
        let lanes = if let Some(index) = isolated {
            vec![(index, 1)]
        } else {
            let mut lanes = projection_lane_budgets(limit, turn);
            lanes.push((predicates.len(), limit));
            lanes
        };
        let mut rows = Vec::new();
        let mut advances = Vec::new();
        for (index, lane_budget) in lanes {
            let index = if !worker && index == 3 { 0 } else { index };
            let lane = predicates.get(index).map_or("1 = 1", String::as_str);
            let recent = index == 3;
            let order = if recent {
                RECENT_ORDER
            } else if matches!(self.backend, DatabaseBackend::Sqlite) {
                "CASE WHEN lease_owner = 'session-body-rebuild' THEN observed_at
                      WHEN lease_expires_at <= $3 THEN COALESCE(terminal_lease_expires_at, lease_expires_at, observed_at)
                      ELSE COALESCE(terminal_lease_expires_at, observed_at) END,
                      observed_at, request_id"
            } else {
                SESSION_CLAIM_ORDER
            };
            let budget = lane_budget.min(limit - rows.len() as i64);
            if budget == 0 {
                continue;
            }
            let window = if paged {
                "AND request_id = ANY(ARRAY(SELECT request_id FROM page))".to_owned()
            } else if recent {
                format!(
                    "AND request_id IN (SELECT request_id {RECENT_PENDING} ORDER BY {RECENT_ORDER} LIMIT $4)"
                )
            } else {
                String::new()
            };
            let statement = format!(
                "UPDATE conversation_projection_outbox SET
                    lease_owner = CASE WHEN {primary} THEN $1 ELSE lease_owner END,
                    lease_expires_at = CASE WHEN {primary} THEN $2 ELSE lease_expires_at END,
                    terminal_lease_owner = CASE WHEN {primary} THEN NULL ELSE $1 END,
                    terminal_lease_expires_at = CASE WHEN {primary} THEN NULL ELSE $2 END,
                    attempts = attempts + 1
                 WHERE request_id IN (
                    SELECT request_id FROM conversation_projection_outbox
                    WHERE projected_at IS NULL AND ({lane}) {window} {ready}
                      AND (lease_owner IS NULL OR lease_owner <> $1 OR lease_expires_at <= $3)
                      AND (terminal_lease_expires_at IS NULL OR terminal_lease_expires_at <= $3)
                      AND ({primary} OR ({LEGACY_TERMINAL_BODY}))
                    ORDER BY {order} LIMIT $4{lock}
                 ) RETURNING request_id, observed_at"
            );
            let previous = if paged {
                self.archive_writers
                    .scans
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())[index]
                    .clone()
            } else {
                ClaimScan::default()
            };
            let mut scan = previous.clone();
            if scan.forward.is_some() || (recent && scan.prefix_end.is_some()) {
                scan.visits += 1;
            }
            let probe = scan.visits == CLAIM_REVISIT_INTERVAL;
            if probe {
                scan.visits = 0;
                // Freeze the skipped range for this sweep, even if the
                // forward cursor keeps moving under continuous arrivals.
                if scan.prefix_end.is_none() {
                    scan.prefix_end.clone_from(&scan.forward);
                }
            }
            let mut remaining = budget;
            for revisit in [true, false] {
                if revisit && !probe {
                    continue;
                }
                let cursor = if revisit {
                    &scan.prefix_after
                } else {
                    &scan.forward
                };
                let statement = if paged && recent {
                    recent_claim_page(cursor.is_some(), revisit, &statement)
                } else if paged {
                    due_claim_page(index, lane, cursor.is_some(), revisit, &statement)
                } else {
                    statement.clone()
                };
                let mut query = sqlx::query(sqlx::AssertSqlSafe(statement))
                    .bind(lease_owner.to_string())
                    .bind(expires_at)
                    .bind(now)
                    .bind(remaining);
                if paged {
                    // Isolation limits leases, not how far a healthy lane
                    // can advance past an ineligible prefix in one poll.
                    query = query.bind(budget.max(if recent {
                        RECENT_PAGE_MIN
                    } else {
                        CLAIM_PAGE_MIN
                    }));
                    for key in cursor
                        .iter()
                        .chain(scan.prefix_end.iter().filter(|_| revisit))
                    {
                        if !recent {
                            query = query.bind(key.due);
                        }
                        query = query.bind(key.observed_at).bind(&key.request_id);
                    }
                }
                let before = rows.len();
                let mut next = None;
                let page = query
                    .fetch_all(&mut *transaction)
                    .await
                    .inspect_err(|error| {
                        let kind = crate::error::sqlx_error_kind(error);
                        if paged && matches!(kind, "query_cancelled" | "lock_unavailable") {
                            if isolated.is_none() {
                                let _ = self
                                    .archive_writers
                                    .isolated_claims_left
                                    .compare_exchange(0, lane_count, Relaxed, Relaxed);
                            }
                            tracing::warn!(
                                lane = index,
                                revisit,
                                isolated = isolated.is_some(),
                                kind,
                                "conversation archive claim page interrupted"
                            );
                        }
                    })?;
                for row in page {
                    if paged && let Some(due) = row.try_get::<Option<i64>, _>("cursor_due")? {
                        next = Some(ClaimCursor {
                            due,
                            observed_at: row.try_get("observed_at")?,
                            request_id: row.try_get("request_id")?,
                        });
                    } else {
                        rows.push(row);
                    }
                }
                remaining -= (rows.len() - before) as i64;
                // A due page can outsize the claim. A recent revisit instead
                // consumes exactly one window: advance past it even on a hit,
                // so newer arrivals cannot continually displace its next row.
                if !paged || (remaining == 0 && !(recent && revisit)) {
                    break;
                }
                if revisit {
                    if recent && next == scan.prefix_end {
                        next = None;
                    }
                    scan.prefix_after = next;
                    if scan.prefix_after.is_none() {
                        scan.prefix_end = None;
                    }
                    if recent {
                        break;
                    }
                } else if next.is_some() || (recent && scan.prefix_end.is_some()) {
                    // Wrapping the forward scan must not discard a pending revisit.
                    scan.forward = next;
                } else {
                    scan = ClaimScan::default();
                }
            }
            if scan != previous {
                advances.push((index, previous, scan));
            }
        }
        transaction.commit().await?;
        let mut advanced = false;
        if !advances.is_empty() {
            let mut scans = self
                .archive_writers
                .scans
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            for (index, previous, next) in advances {
                if scans[index] == previous {
                    // Only a full due page proves forward progress. A
                    // recent probe, a prefix revisit, a wrap or future leases
                    // alone must never buy another round of index reads.
                    advanced |= isolated.is_none()
                        && rows.is_empty()
                        && index != 3
                        && previous.forward != next.forward
                        && next.forward.as_ref().is_some_and(|key| key.due <= now);
                    scans[index] = next;
                }
            }
        }
        let tasks = rows
            .into_iter()
            .map(|row| {
                Ok(ConversationArchiveTask {
                    request_id: parse_uuid(row.try_get("request_id")?)?,
                    observed_at: row.try_get("observed_at")?,
                })
            })
            .collect::<Result<_, AppError>>()?;
        Ok((tasks, advanced))
    }

    /// Read the claim context and both sources in one snapshot. The global
    /// locator pins the partition and must agree with the queue's owner.
    pub(crate) async fn session_body_locators(
        &self,
        request_id: Uuid,
    ) -> Result<SessionBodyLocators, AppError> {
        #[cfg(test)]
        if let Ok(gate) = BEFORE_LOCATOR_CHECKOUT.try_with(Clone::clone) {
            gate.wait().await;
            gate.wait().await;
        }
        let mut connection = self.pool.acquire().await?;
        let result = Self::session_body_locators_on(&mut connection, request_id).await;
        if result.is_ok() {
            connection.finish();
        }
        result
    }

    async fn session_body_locators_on(
        connection: &mut sqlx::AnyConnection,
        request_id: Uuid,
    ) -> Result<SessionBodyLocators, AppError> {
        // The scalar timestamp becomes an InitPlan. A plain join can put the
        // partitioned table first and probe every day's request-id index.
        let row = sqlx::query(
            "WITH body_locator AS MATERIALIZED (
               SELECT created_at, tenant_id, key_id FROM request_record_locators WHERE id = $1
             )
             SELECT o.hints_json, r.request_object, r.response_object, r.tenant_id, r.reservation_id, q.state AS source_state,
             CAST(CASE WHEN r.completed_at IS NOT NULL AND r.status_code BETWEEN 200 AND 299
                AND r.error_code IS NULL THEN 1 ELSE 0 END AS BIGINT) AS response_complete,
             CAST(CASE WHEN s.state IN ('capturing', 'pending', 'uploading')
                OR (s.request_id IS NULL AND r.response_object = 'gap://' || r.id || '/response')
                THEN 1 ELSE 0 END AS BIGINT) AS response_pending,
             CAST(CASE WHEN
                q.state IN ('capturing', 'pending', 'uploading')
                OR s.state IN ('capturing', 'pending', 'uploading')
                OR (q.request_id IS NULL AND r.request_object = 'gap://' || r.id || '/request')
                OR (s.request_id IS NULL AND r.response_object = 'gap://' || r.id || '/response')
                THEN 1 ELSE 0 END AS BIGINT) AS archives_pending
             FROM conversation_projection_outbox o
             JOIN body_locator l ON l.tenant_id = o.tenant_id AND l.key_id = o.key_id
             JOIN request_records r ON r.id = o.request_id AND r.created_at = (SELECT created_at FROM body_locator)
               AND r.tenant_id = l.tenant_id AND r.key_id = l.key_id
             LEFT JOIN request_archive_spools q ON q.request_id = r.id AND q.tenant_id = r.tenant_id AND q.reservation_id = r.reservation_id
             LEFT JOIN response_archive_spools s ON s.request_id = r.id AND s.tenant_id = r.tenant_id AND s.reservation_id = r.reservation_id
             WHERE o.request_id = $1",
        )
        .bind(request_id.to_string())
        .fetch_optional(connection)
        .await?
        .ok_or(AppError::NotFound)?;
        let tenant_id = parse_uuid(row.try_get("tenant_id")?)?;
        let request: String = row.try_get("request_object")?;
        let source_state: Option<String> = row.try_get("source_state")?;
        let source_identity = (crate::gateway_body::request_spool::source_request_id(&request)
            == Some(request_id))
        .then(|| -> Result<_, AppError> {
            Ok(ArchiveSpoolIdentity {
                request_id,
                tenant_id,
                reservation_id: parse_uuid(row.try_get("reservation_id")?)?,
            })
        })
        .transpose()?;
        Ok(SessionBodyLocators {
            tenant_id,
            hints: serde_json::from_str(&row.try_get::<String, _>("hints_json")?)
                .map_err(|_| AppError::storage("conversation_hints_invalid"))?,
            response_complete: row.try_get::<i64, _>("response_complete")? == 1,
            request,
            response: row.try_get("response_object")?,
            pending: row.try_get::<i64, _>("response_pending")? != 0
                || (source_identity.is_none() && row.try_get::<i64, _>("archives_pending")? != 0),
            source_identity,
            source_failed: source_state.as_deref() == Some("gap"),
            source_recorded: source_state.as_deref() == Some("bound"),
        })
    }

    pub(crate) async fn defer_pending_session_body_archive(
        &self,
        lease_owner: Uuid,
        request_id: Uuid,
    ) -> Result<(), AppError> {
        let mut transaction = self.begin_write_transaction().await?;
        let updated = sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE conversation_projection_outbox SET lease_owner = CASE WHEN lease_owner = 'terminal-v118' THEN lease_owner ELSE NULL END, lease_expires_at = CASE WHEN lease_owner = 'terminal-v118' THEN lease_expires_at ELSE $1 + {SESSION_BODY_RETRY_DELAY_SQL} END, terminal_lease_owner = NULL, terminal_lease_expires_at = $1 + {SESSION_BODY_RETRY_DELAY_SQL} WHERE request_id = $2 AND projected_at IS NULL AND COALESCE(terminal_lease_owner, lease_owner) = $3",
        )))
        .bind(unix_millis())
        .bind(request_id.to_string())
        .bind(lease_owner.to_string())
        .execute(&mut *transaction)
        .await?;
        if updated.rows_affected() == 1
            && !Self::session_body_locators_on(&mut transaction, request_id)
                .await?
                .pending
        {
            wake_session_body_archive_in_transaction(&mut transaction, request_id).await?;
        }
        transaction.commit().await?;
        Ok(())
    }

    pub(crate) async fn defer_session_body_archive(
        &self,
        lease_owner: Uuid,
        request_id: Uuid,
    ) -> Result<(), AppError> {
        Self::defer_session_body_retry(&self.pool, lease_owner, request_id, None).await
    }

    pub(crate) async fn defer_busy_session_body_archive(
        &self,
        lease_owner: Uuid,
        request_id: Uuid,
    ) -> Result<(), AppError> {
        Self::defer_session_body_retry(
            &self.pool,
            lease_owner,
            request_id,
            Some(Self::busy_retry_ms(request_id)),
        )
        .await
    }

    fn busy_retry_ms(request_id: Uuid) -> i64 {
        // Spread transient storage and writer retries across the first two tiers.
        1000 + (request_id.as_u128() % 1001) as i64
    }

    async fn defer_session_body_retry<'e>(
        executor: impl sqlx::Executor<'e, Database = Any>,
        lease_owner: Uuid,
        request_id: Uuid,
        delay_ms: Option<i64>,
    ) -> Result<(), AppError> {
        let delay = format!("COALESCE(CAST($4 AS BIGINT), {SESSION_BODY_RETRY_DELAY_SQL})");
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE conversation_projection_outbox SET lease_owner = CASE WHEN lease_owner = 'terminal-v118' THEN lease_owner ELSE NULL END, lease_expires_at = CASE WHEN lease_owner = 'terminal-v118' THEN lease_expires_at ELSE $1 + {delay} END, terminal_lease_owner = NULL, terminal_lease_expires_at = $1 + {delay} WHERE request_id = $2 AND projected_at IS NULL AND COALESCE(terminal_lease_owner, lease_owner) = $3",
        )))
        .bind(unix_millis())
        .bind(request_id.to_string())
        .bind(lease_owner.to_string())
        .bind(delay_ms)
        .execute(executor)
        .await?;
        Ok(())
    }

    /// A freshly claimed body can cross multiple raw-source boundaries before
    /// the first heartbeat. Check ownership there without rewriting the outbox.
    /// Each actual binding and the final commit still fence the owner.
    pub(crate) async fn ensure_session_body_claim(
        &self,
        lease_owner: Uuid,
        request_id: Uuid,
    ) -> Result<bool, AppError> {
        let Some(until) = self.owned_archive_expiry(lease_owner, request_id).await? else {
            return Ok(false);
        };
        let remaining = until.saturating_sub(unix_millis());
        if remaining <= 0 {
            return Ok(false);
        }
        if remaining > 2 * Self::ARCHIVE_HEARTBEAT_INTERVAL.as_millis() as i64 {
            return Ok(true);
        }
        Ok(self.extend_archive_lease(lease_owner, request_id).await?)
    }

    /// Only the periodic heartbeat may defer a contended renewal. The final
    /// archive transaction locks this very row; cancelling it on a lock timeout
    /// would roll back the work that the heartbeat is meant to protect.
    pub(crate) async fn heartbeat_session_body_archive(
        &self,
        lease_owner: Uuid,
        request_id: Uuid,
        interval: std::time::Duration,
    ) -> Result<bool, AppError> {
        match self.extend_archive_lease(lease_owner, request_id).await {
            Ok(renewed) => return Ok(renewed),
            Err(sqlx::Error::Database(error))
                if matches!(self.backend, DatabaseBackend::PostgreSql)
                    && error.code().as_deref() == Some("55P03") => {}
            Err(error) => return Err(error.into()),
        }
        // A nonlocking snapshot is not a renewal. Continue only if the same
        // committed owner already has enough time for the next heartbeat.
        let expiry = self.owned_archive_expiry(lease_owner, request_id).await?;
        let next =
            unix_millis().saturating_add(i64::try_from(interval.as_millis()).unwrap_or(i64::MAX));
        let valid = expiry.is_some_and(|until| until > next);
        tracing::warn!(%request_id, valid, stage="archive_heartbeat_contended", "archive heartbeat could not extend the lease");
        Ok(valid)
    }

    async fn owned_archive_expiry(
        &self,
        lease_owner: Uuid,
        request_id: Uuid,
    ) -> Result<Option<i64>, sqlx::Error> {
        sqlx::query_scalar::<_, Option<i64>>(
            "SELECT CASE WHEN terminal_lease_owner IS NOT NULL THEN terminal_lease_expires_at ELSE lease_expires_at END
             FROM conversation_projection_outbox WHERE request_id=$1
             AND projected_at IS NULL AND COALESCE(terminal_lease_owner, lease_owner)=$2",
        )
        .bind(request_id.to_string())
        .bind(lease_owner.to_string())
        .fetch_optional(&self.pool)
        .await
        .map(Option::flatten)
    }

    async fn extend_archive_lease(
        &self,
        lease_owner: Uuid,
        request_id: Uuid,
    ) -> Result<bool, sqlx::Error> {
        let now = unix_millis();
        let updated = sqlx::query(
            "UPDATE conversation_projection_outbox
             SET terminal_lease_expires_at = CASE WHEN terminal_lease_owner IS NOT NULL THEN $1 ELSE terminal_lease_expires_at END,
                 lease_expires_at = CASE WHEN terminal_lease_owner IS NULL THEN $1 ELSE lease_expires_at END
             WHERE request_id = $2 AND projected_at IS NULL AND COALESCE(terminal_lease_owner, lease_owner) = $3
               AND CASE WHEN terminal_lease_owner IS NOT NULL THEN terminal_lease_expires_at ELSE lease_expires_at END > $4",
        )
        .bind(now.saturating_add(CONVERSATION_ARCHIVE_LEASE_MILLIS))
        .bind(request_id.to_string())
        .bind(lease_owner.to_string())
        .bind(now)
        .execute(&self.pool)
        .await?;
        Ok(updated.rows_affected() == 1)
    }

    /// 先持久化对象，再把正文引用及媒体 locator 写入归档元数据。
    pub async fn prepare_session_body_archive(
        &self,
        lease_owner: Uuid,
        request_id: Uuid,
        atoms: Vec<SemanticAtom>,
        nodes: &[PrefixNode],
        media: &[crate::conversation::SessionMediaLocator],
    ) -> Result<bool, AppError> {
        let tenant_id: Option<String> = sqlx::query_scalar(
            "SELECT tenant_id FROM conversation_projection_outbox WHERE request_id = $1 AND projected_at IS NULL AND COALESCE(terminal_lease_owner, lease_owner) = $2",
        )
        .bind(request_id.to_string())
        .bind(lease_owner.to_string())
        .fetch_optional(&self.pool)
        .await?;
        let Some(tenant_id) = tenant_id else {
            return Ok(false);
        };
        let archived_atoms = self
            .archive_atom_bodies(parse_uuid(tenant_id)?, atoms)
            .await?;
        self.prepare_archived_session_body_archive(
            lease_owner,
            request_id,
            archived_atoms,
            nodes,
            media,
        )
        .await
    }

    pub(crate) async fn prepare_archived_session_body_archive(
        &self,
        lease_owner: Uuid,
        request_id: Uuid,
        archived_atoms: Vec<SemanticAtom>,
        nodes: &[PrefixNode],
        media: &[crate::conversation::SessionMediaLocator],
    ) -> Result<bool, AppError> {
        Ok(self
            .prepare_archived_body(
                lease_owner,
                request_id,
                archived_atoms,
                nodes,
                media,
                None,
                None,
            )
            .await?
            .is_some())
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn prepare_archived_body(
        &self,
        lease_owner: Uuid,
        request_id: Uuid,
        archived_atoms: Vec<SemanticAtom>,
        nodes: &[PrefixNode],
        media: &[crate::conversation::SessionMediaLocator],
        prefix_tenant: Option<Uuid>,
        publication: Option<&crate::archive::SemanticPublication>,
    ) -> Result<Option<StoredBodyPrefix>, AppError> {
        // Probe immutable paths with the tenant from the body locator. The
        // transaction checks tenant and lease again before using these paths.
        let prepared_prefix = if let Some(tenant) = prefix_tenant
            && matches!(self.backend, DatabaseBackend::PostgreSql)
        {
            let tenant_id = tenant.to_string();
            let mut connection = self.pool.acquire().await?;
            let mut paths = prefix_storage::PrefixPaths::for_worker();
            paths
                .probe_committed(
                    &mut connection,
                    &tenant_id,
                    &archived_atoms,
                    nodes,
                    &self.archive_writers.prefixes,
                )
                .await?;
            connection.finish();
            Some((tenant_id, paths))
        } else {
            None
        };
        let cache_prefix = prepared_prefix.is_some();
        let mut transaction = self.begin_write_transaction().await?;
        let Some(prepared) = self
            .prepare_session_body_archive_in_transaction(
                &mut transaction,
                lease_owner,
                request_id,
                &archived_atoms,
                nodes,
                media,
                publication,
                prepared_prefix,
            )
            .await?
        else {
            transaction.rollback().await?;
            return Ok(None);
        };
        transaction.commit().await?;
        if cache_prefix {
            self.archive_writers.prefixes.remember_committed(
                &prepared.tenant_id,
                &archived_atoms,
                &prepared.paths,
            );
        }
        Ok(Some(prepared))
    }

    #[allow(clippy::too_many_arguments)]
    pub(in crate::db) async fn prepare_session_body_archive_in_transaction(
        &self,
        transaction: &mut Transaction<'_, Any>,
        lease_owner: Uuid,
        request_id: Uuid,
        atoms: &[SemanticAtom],
        nodes: &[PrefixNode],
        media: &[crate::conversation::SessionMediaLocator],
        publication: Option<&crate::archive::SemanticPublication>,
        prepared_prefix: Option<(String, prefix_storage::PrefixPaths)>,
    ) -> Result<Option<StoredBodyPrefix>, AppError> {
        let now = unix_millis();
        let row = sqlx::query(
            "SELECT tenant_id, observed_at FROM conversation_projection_outbox WHERE request_id = $1 AND projected_at IS NULL AND COALESCE(terminal_lease_owner, lease_owner) = $2 AND COALESCE(terminal_lease_expires_at, lease_expires_at) >= $3",
        )
        .bind(request_id.to_string())
        .bind(lease_owner.to_string())
        .bind(now)
        .fetch_optional(&mut **transaction)
        .await?;
        let Some(row) = row else {
            return Ok(None);
        };
        let tenant_id: String = row.try_get("tenant_id")?;
        let observed_at: i64 = row.try_get("observed_at")?;
        let snapshot = archived_session_snapshot(atoms, nodes);
        if let Some(proof) = publication
            && (proof.request_id != request_id || proof.tenant_id.to_string() != tenant_id)
        {
            return Err(AppError::storage("semantic_publication_invalid"));
        }
        let retain_prefix = prepared_prefix.is_some();
        let mut paths = match prepared_prefix {
            Some((probe_tenant, paths)) if probe_tenant == tenant_id => paths,
            Some(_) => return Ok(None),
            None => prefix_storage::PrefixPaths::for_worker(),
        };
        Self::store_archived_session_body_in_transaction(
            transaction,
            &tenant_id,
            observed_at,
            atoms,
            nodes,
            media,
            retain_prefix.then_some(&mut paths),
        )
        .await?;
        let encoded = snapshot.encode_for_archive(publication)?;
        let updated = sqlx::query(
            "UPDATE conversation_projection_outbox SET semantic_snapshot_json = $1, semantic_payload_snapshot_json = NULL WHERE request_id = $2 AND projected_at IS NULL AND COALESCE(terminal_lease_owner, lease_owner) = $3",
        )
        .bind(encoded)
        .bind(request_id.to_string())
        .bind(lease_owner.to_string())
        .execute(&mut **transaction)
        .await?;
        if updated.rows_affected() != 1 {
            return Ok(None);
        }
        Ok(Some(StoredBodyPrefix {
            tenant_id,
            snapshot,
            paths,
        }))
    }

    async fn store_archived_session_body_in_transaction(
        transaction: &mut Transaction<'_, Any>,
        tenant_id: &str,
        observed_at: i64,
        atoms: &[SemanticAtom],
        nodes: &[PrefixNode],
        media: &[crate::conversation::SessionMediaLocator],
        stored_prefix: Option<&mut prefix_storage::PrefixPaths>,
    ) -> Result<(), ConversationContentError> {
        store_conversation_content_with_statement_error(
            transaction,
            tenant_id,
            atoms.iter(),
            nodes,
            observed_at,
            stored_prefix,
        )
        .await?;
        for item in media {
            if item.part_index < 0
                || item.byte_length < 0
                || item.media_type.is_empty()
                || item.media_type.len() > 128
                || item.content_blake3.len() != 64
                || item.object_locator.is_empty()
                || item.object_locator.len() > 1024
                || item.turn_id.is_empty()
            {
                continue;
            }
            sqlx::query(
                "INSERT INTO conversation_media_parts (tenant_id, turn_id, part_index, media_type, byte_length, content_blake3, object_locator) VALUES ($1, $2, $3, $4, $5, $6, $7) ON CONFLICT(tenant_id, turn_id, part_index) DO NOTHING",
            )
            .bind(tenant_id)
            .bind(&item.turn_id)
            .bind(item.part_index)
            .bind(&item.media_type)
            .bind(item.byte_length)
            .bind(&item.content_blake3)
            .bind(&item.object_locator)
            .execute(&mut **transaction)
            .await?;
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn store_exact_secondary_session_body(
        &self,
        owner: Uuid,
        exact: &ExactSecondaryBodyClaim,
        atoms: Vec<SemanticAtom>,
        nodes: &[PrefixNode],
        media: &[crate::conversation::SessionMediaLocator],
        publication: &crate::archive::SemanticPublication,
        objects: &[crate::archive::CasArchiveObject; 2],
    ) -> Result<bool, AppError> {
        if !crate::archive::same_raw_bytes(&exact.request, &objects[0])
            || !crate::archive::same_raw_bytes(&exact.response, &objects[1])
            || publication.tenant_id != exact.tenant_id
            || publication.request_id != exact.request_id
        {
            return Err(AppError::storage("exact_session_body_source_changed"));
        }
        let staging = self.verify_exact_secondary_staging(exact, objects).await?;
        let snapshot = archived_session_snapshot(&atoms, nodes);
        let encoded = snapshot.encode_for_archive(Some(publication))?;
        self.store_reviewed_body(
            owner,
            ReviewedSource::Pair {
                claim: exact,
                objects,
                staging: &staging,
            },
            atoms,
            nodes,
            media,
            &snapshot,
            &encoded,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn store_reviewed_body(
        &self,
        owner: Uuid,
        source: ReviewedSource<'_>,
        atoms: Vec<SemanticAtom>,
        nodes: &[PrefixNode],
        media: &[crate::conversation::SessionMediaLocator],
        snapshot: &ConversationSemanticSnapshot,
        encoded: &str,
    ) -> Result<bool, AppError> {
        let (tenant, request_id) = source.identity();
        let tenant_id = tenant.to_string();
        let request_id_text = request_id.to_string();
        // Only immutable content is installed ahead of the final transaction.
        // The reviewed snapshot and original locator pair remain retryable.
        let deadline = tokio::time::Instant::now()
            + std::time::Duration::from_millis(CONVERSATION_ARCHIVE_LEASE_MILLIS as u64);
        let mut retries = 0_u64;
        let stored_prefix = 'prepare: loop {
            let (error, safe_to_retry) = 'attempt: {
                // Reviewed archive rows are immutable and are never retired by a
                // concurrent cleanup. Probe the committed tenant rows before the
                // write transaction; each retry refreshes the probe after rollback.
                let mut stored_prefix = prefix_storage::PrefixPaths::default();
                if matches!(self.backend, DatabaseBackend::PostgreSql) {
                    let mut connection = self.pool.acquire().await?;
                    let probe = stored_prefix
                        .probe_committed(
                            &mut connection,
                            &tenant_id,
                            &atoms,
                            nodes,
                            &self.archive_writers.prefixes,
                        )
                        .await;
                    if let Err(error) = probe {
                        // No write transaction exists yet.
                        break 'attempt (ConversationContentError::from(error), true);
                    }
                    connection.finish();
                }
                let mut transaction = self.begin_write_transaction().await?;
                let result: Result<Option<prefix_storage::PrefixPaths>, ConversationContentError> =
                    async {
                        let row = sqlx::query_scalar::<_, i64>(
                            "SELECT observed_at FROM conversation_projection_outbox
                        WHERE request_id=$1 AND tenant_id=$2 AND terminal_lease_owner=$3
                        AND projected_at IS NULL AND terminal_lease_expires_at >= $4",
                        )
                        .bind(&request_id_text)
                        .bind(&tenant_id)
                        .bind(owner.to_string())
                        .bind(unix_millis())
                        .fetch_optional(&mut *transaction)
                        .await?;
                        let Some(observed_at) = row else {
                            return Ok(None);
                        };
                        Self::store_archived_session_body_in_transaction(
                            &mut transaction,
                            &tenant_id,
                            observed_at,
                            &atoms,
                            nodes,
                            media,
                            Some(&mut stored_prefix),
                        )
                        .await?;
                        Ok(Some(stored_prefix))
                    }
                    .await;
                match result {
                    Ok(Some(prefix)) => {
                        transaction.commit().await?;
                        if matches!(self.backend, DatabaseBackend::PostgreSql) {
                            self.archive_writers
                                .prefixes
                                .remember_committed(&tenant_id, &atoms, &prefix);
                        }
                        break 'prepare prefix;
                    }
                    Ok(None) => {
                        transaction.rollback().await?;
                        return Ok(false);
                    }
                    Err(error) => (error, transaction.rollback().await.is_ok()),
                }
            };
            let retryable_sqlstate = error.retryable_sqlstate();
            let delay = archive_retry::prepared_retry_delay(request_id, retries);
            let now = tokio::time::Instant::now();
            let retry = safe_to_retry
                && retryable_sqlstate.is_some()
                && delay.is_some_and(|delay| now + delay < deadline);
            tracing::warn!(
                %request_id,
                safe_to_retry,
                sqlstate = retryable_sqlstate.unwrap_or("unclassified"),
                retries,
                retry,
                "conversation content preparation failed"
            );
            if !retry {
                return Err(error.into());
            }
            retries += 1;
            tokio::time::sleep_until((now + delay.unwrap()).min(deadline)).await;
        };
        // Only the verified pair may resume its own completion. Publish outside
        // the body transaction; its terminal_pending and binding checks still
        // decide whether this lease can commit the body.
        if let ReviewedSource::Pair { claim, .. } = &source {
            Box::pin(self.resume_reviewed_body_completion(
                claim.request_id,
                claim.tenant_id,
                claim.key_id,
                claim.created_at,
            ))
            .await?;
        }
        self.archive_claimed_conversation(
            owner,
            request_id,
            Some(ExactSecondaryWrite {
                source,
                stored_prefix,
                snapshot,
                encoded,
            }),
            None,
        )
        .await
    }

    /// 缺少 locator 或原始文档读不出来时结束这条队列记录。
    /// 不清理 `request_object` / `response_object`，因此回收不会把还能引用的对象删掉。
    pub async fn skip_session_body_archive(
        &self,
        lease_owner: Uuid,
        request_id: Uuid,
        reason: &str,
    ) -> Result<bool, AppError> {
        let now = unix_millis();
        let note = serde_json::json!({ "session_body_skip": reason }).to_string();
        let mut tx = self.begin_write_transaction().await?;
        let updated = sqlx::query(
            "UPDATE conversation_projection_outbox SET projected_at = $1, semantic_snapshot_json = $2, semantic_payload_snapshot_json = NULL, statistics_outcome = 'session_body', lease_owner = NULL, lease_expires_at = NULL, terminal_lease_owner = NULL, terminal_lease_expires_at = NULL WHERE request_id = $3 AND projected_at IS NULL AND COALESCE(terminal_lease_owner, lease_owner) = $4",
        )
        .bind(now)
        .bind(note)
        .bind(request_id.to_string())
        .bind(lease_owner.to_string())
        .execute(&mut *tx)
        .await?;
        if reason == MISSING_SOURCE && updated.rows_affected() == 1 {
            reopen_empty_session_body(&mut tx, request_id).await?;
        }
        tx.commit().await?;
        Ok(updated.rows_affected() == 1)
    }

    /// Walk relational prefix metadata and restore each tenant CAS body.
    pub async fn export_training_dialogue(
        &self,
        tenant_id: Uuid,
        leaf_node_hash: &str,
    ) -> Result<Vec<crate::conversation::TrainingUtterance>, AppError> {
        let rows = sqlx::query(
            "WITH RECURSIVE chain AS (
                SELECT node_hash, parent_hash, atom_hash, depth FROM context_nodes WHERE tenant_id = $1 AND node_hash = $2
                UNION
                SELECT n.node_hash, n.parent_hash, n.atom_hash, n.depth FROM context_nodes n
                JOIN chain c ON n.tenant_id = $1 AND n.node_hash = c.parent_hash
                WHERE c.depth > 1 AND n.depth = c.depth - 1
            )
            SELECT c.node_hash, c.parent_hash, c.depth, a.content_json FROM chain c
            LEFT JOIN semantic_atoms a ON a.tenant_id = $1 AND a.content_hash = c.atom_hash
            ORDER BY c.depth ASC",
        )
        .bind(tenant_id.to_string())
        .bind(leaf_node_hash)
        .fetch_all(&self.pool)
        .await?;
        use futures_util::{StreamExt, TryStreamExt};
        use std::collections::HashMap;
        // One shared page of in-flight dialogue reads across callers; the
        // object store keeps its existing connection pool and routing.
        const WIDTH: usize = crate::db::session_reading::CONTEXT_PAGE_NODES as usize;
        static READS: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(WIDTH);
        let mut positions = Vec::with_capacity(rows.len());
        let mut last_position = Vec::new();
        let mut unique = HashMap::<String, usize>::new();
        let mut previous = None;
        // Release the SQL query and its connection before opening body objects.
        for row in rows {
            let parent: Option<String> = row.try_get("parent_hash")?;
            let depth: i64 = row.try_get("depth")?;
            if depth
                != i64::try_from(positions.len())
                    .unwrap_or(i64::MAX)
                    .saturating_add(1)
                || parent != previous
            {
                return Err(AppError::storage("conversation_prefix_incomplete"));
            }
            let reference: Option<String> = row.try_get("content_json")?;
            let reference =
                reference.ok_or_else(|| AppError::storage("conversation_body_missing"))?;
            let next = unique.len();
            let index = *unique.entry(reference).or_insert(next);
            if index == next {
                last_position.push(positions.len());
            } else {
                last_position[index] = positions.len();
            }
            positions.push(index);
            previous = Some(row.try_get::<String, _>("node_hash")?);
        }
        if previous.as_deref() != Some(leaf_node_hash) {
            return Err(AppError::storage("conversation_prefix_incomplete"));
        }
        let mut turns = vec![None; unique.len()];
        let mut reads = futures_util::stream::iter(unique)
            .map(|(reference, index)| async move {
                let _permit = READS.acquire().await.map_err(|_| AppError::Overloaded)?;
                let content = self.read_body_reference(tenant_id, &reference).await?;
                let value = serde_json::from_str(&content)
                    .map_err(|_| AppError::internal("conversations_export_training_dialogue_1"))?;
                Ok::<_, AppError>((
                    index,
                    crate::conversation::training_dialogue(&[value]).pop(),
                ))
            })
            .buffer_unordered(WIDTH);
        while let Some((index, turn)) = reads.try_next().await? {
            turns[index] = turn;
        }
        Ok(positions
            .into_iter()
            .enumerate()
            .filter_map(|(position, index)| {
                if position == last_position[index] {
                    turns[index].take()
                } else {
                    turns[index].clone()
                }
            })
            .collect())
    }

    /// Processes one task claimed by `lease_owner`. The observation writes,
    /// request membership update, usage reclassification, and `projected_at`
    /// acknowledgement commit atomically, making a retry exactly-once.
    pub async fn archive_claimed_conversation_task(
        &self,
        lease_owner: Uuid,
        request_id: Uuid,
    ) -> Result<bool, AppError> {
        self.archive_claimed_conversation(lease_owner, request_id, None, None)
            .await
    }

    pub(crate) async fn archive_prepared_conversation(
        &self,
        lease_owner: Uuid,
        request_id: Uuid,
        prefix: StoredBodyPrefix,
    ) -> Result<bool, AppError> {
        self.archive_claimed_conversation(lease_owner, request_id, None, Some(prefix))
            .await
    }

    async fn archive_claimed_conversation(
        &self,
        lease_owner: Uuid,
        request_id: Uuid,
        mut exact: Option<ExactSecondaryWrite<'_>>,
        prepared_prefix: Option<StoredBodyPrefix>,
    ) -> Result<bool, AppError> {
        // Store immutable, tenant-scoped content in its own transaction
        // before taking the explicit-session lock below. A stale lease is
        // rechecked in the final transaction; its durable outbox row makes a
        // committed content-only prefix retryable rather than user-visible.
        let mut prepared_payload = None;
        let mut rebuilt_snapshot = None;
        let (
            prepared_snapshot,
            prepared_paths,
            mut independent,
            _key_guard,
            _session_guard,
            deadline,
        ) = {
            let prepare_now = unix_millis();
            let prepare = sqlx::query(
                "SELECT tenant_id, key_id, principal_id, request_json, hints_json, observed_at, lease_owner, COALESCE(semantic_payload_snapshot_json, semantic_snapshot_json) AS semantic_snapshot_json, CAST(CASE WHEN semantic_payload_snapshot_json IS NOT NULL THEN 1 ELSE 0 END AS BIGINT) AS payload_required, statistics_outcome FROM conversation_projection_outbox WHERE request_id = $1 AND projected_at IS NULL AND COALESCE(terminal_lease_owner, lease_owner) = $2 AND COALESCE(terminal_lease_expires_at, lease_expires_at) >= $3",
            )
            .bind(request_id.to_string())
            .bind(lease_owner.to_string())
            .bind(prepare_now)
            .fetch_optional(&self.pool)
            .await?;
            let Some(prepare) = prepare else {
                return Ok(false);
            };
            let snapshot = if let Some(exact) = &exact {
                Some(exact.snapshot.clone())
            } else {
                prepare
                    .try_get::<Option<String>, _>("semantic_snapshot_json")?
                    .map(|encoded| {
                        serde_json::from_str(&encoded).map_err(|_| {
                            AppError::internal("conversations_archive_claimed_conversation_task_1")
                        })
                    })
                    .transpose()?
            };
            if snapshot.as_ref().is_some_and(empty_semantic_snapshot) {
                // Keep the primary terminal-v118 sentinel pinned so legacy
                // workers cannot claim the deferred body. Release only this
                // worker's lease when the empty snapshot needs another pass.
                let pinned = prepare
                    .try_get::<Option<String>, _>("lease_owner")?
                    .as_deref()
                    == Some("terminal-v118");
                if !pinned {
                    self.release_conversation_archive_lease(request_id, lease_owner)
                        .await?;
                    return Ok(false);
                }
                let terminal_open: Option<Option<i64>> = sqlx::query_scalar(
                    "SELECT projected_at FROM terminal_projection_outbox WHERE request_id = $1",
                )
                .bind(request_id.to_string())
                .fetch_optional(&self.pool)
                .await?;
                if terminal_open.is_some_and(|projected_at| projected_at.is_none()) {
                    if let Err(error) = self
                        .release_conversation_archive_lease(request_id, lease_owner)
                        .await
                    {
                        tracing::warn!(%request_id, %error, "conversation archive lease release failed");
                    }
                    return Ok(false);
                }
                let inline: String = prepare.try_get("request_json")?;
                let body = if inline != "{}" && !inline.is_empty() {
                    inline
                } else {
                    semantic_payload::load_reduced(
                        self,
                        request_id,
                        &prepare.try_get::<String, _>("tenant_id")?,
                        &prepare.try_get::<String, _>("key_id")?,
                        &prepare.try_get::<String, _>("principal_id")?,
                    )
                    .await?
                    .map(|loaded| {
                        prepared_payload = Some(loaded.verified);
                        loaded.body
                    })
                    .filter(|body| body != "{}" && !body.is_empty())
                    .unwrap_or_default()
                };
                if body.is_empty() {
                    self.release_conversation_archive_lease(request_id, lease_owner)
                        .await?;
                    return Ok(false);
                }
                let rebuilt = self
                    .store_streamed_conversation_content(
                        request_id,
                        lease_owner,
                        &prepare.try_get::<String, _>("tenant_id")?,
                        body,
                        prepare.try_get("observed_at")?,
                        None,
                    )
                    .await?;
                if empty_semantic_snapshot(&rebuilt) {
                    self.release_conversation_archive_lease(request_id, lease_owner)
                        .await?;
                    return Ok(false);
                }
                // Keep the persisted sentinel until the final transaction has
                // rechecked the source token. A crash or changed source must
                // retry the read rather than bypass it with a derived snapshot.
                rebuilt_snapshot = Some(rebuilt);
            }
            let payload_required =
                exact.is_none() && prepare.try_get::<i64, _>("payload_required")? != 0;
            if payload_required
                != snapshot
                    .as_ref()
                    .is_some_and(|s| s.payload_digest.is_some())
            {
                return Err(AppError::Conflict(
                    "conversation semantic payload marker mismatch".into(),
                ));
            }
            if snapshot.is_none()
                || snapshot
                    .as_ref()
                    .is_some_and(|s| s.payload_digest.is_some())
            {
                let prepare_tenant_id: String = prepare.try_get("tenant_id")?;
                let prepare_request_json = if let Some(expected) =
                    snapshot.as_ref().and_then(|s| s.payload_digest.as_deref())
                {
                    let loaded = semantic_payload::load(
                        self,
                        request_id,
                        &prepare_tenant_id,
                        &prepare.try_get::<String, _>("key_id")?,
                        &prepare.try_get::<String, _>("principal_id")?,
                        expected,
                    )
                    .await?;
                    prepared_payload = Some(loaded.verified);
                    loaded.body
                } else {
                    prepare.try_get::<String, _>("request_json")?
                };
                // Drop the raw session before the observation transaction. The
                // streamed insert below already released each message.
                self.store_streamed_conversation_content(
                    request_id,
                    lease_owner,
                    &prepare_tenant_id,
                    prepare_request_json,
                    prepare.try_get("observed_at")?,
                    snapshot.as_ref(),
                )
                .await?;
            }
            let tenant: String = prepare.try_get("tenant_id")?;
            let principal: String = prepare.try_get("principal_id")?;
            let key: String = prepare.try_get("key_id")?;
            let hints: ConversationHints =
                serde_json::from_str(&prepare.try_get::<String, _>("hints_json")?)
                    .map_err(|_| AppError::internal("conversation_prepare_hints"))?;
            let leaf = if let Some(semantic) = rebuilt_snapshot.as_ref().or(snapshot.as_ref()) {
                semantic.leaf.clone()
            } else {
                let request: String = prepare.try_get("request_json")?;
                let request: Value = serde_json::from_str(&request)
                    .map_err(|_| AppError::internal("conversation_prepare_request"))?;
                build_prefix(&extract_atoms(&request))
                    .last()
                    .map(|node| node.node_hash.clone())
            };
            // Queue only siblings of this explicit session before selecting
            // candidates. No database lock or checkout is held while waiting.
            // Operator replay may retry for an entire lease; it must not
            // monopolize a live session's queue across those waits.
            // All ordinary queue waits and retry sleeps share one worker tick.
            // An uncontended first write may still proceed after a long read.
            let deadline = tokio::time::Instant::now() + crate::worker::WRITE_INTERVAL;
            // Unnamed sessions use the same key to infer a cluster. Queue one
            // such writer per key before reading candidates or checking out a
            // database connection. Named sessions remain concurrent because
            // they already serialize on the explicit session scope.
            let key_guard = match (self.backend, hints.session_id.as_deref()) {
                (DatabaseBackend::PostgreSql, None)
                    if exact.is_none() && !key.trim().is_empty() =>
                {
                    let Ok(guard) =
                        tokio::time::timeout_at(deadline, self.archive_writers.locks.key(&key))
                            .await
                    else {
                        self.defer_busy_session_body_archive(lease_owner, request_id)
                            .await?;
                        return Ok(false);
                    };
                    Some(guard)
                }
                _ => None,
            };
            let session_guard = match (self.backend, hints.session_id.as_deref()) {
                (DatabaseBackend::PostgreSql, Some(id))
                    if exact.is_none() && !id.trim().is_empty() =>
                {
                    let Ok(guard) = tokio::time::timeout_at(
                        deadline,
                        self.archive_writers.locks.session(&key, id),
                    )
                    .await
                    else {
                        self.defer_busy_session_body_archive(lease_owner, request_id)
                            .await?;
                        return Ok(false);
                    };
                    Some(guard)
                }
                _ => None,
            };
            // No database write gate is held while receiving the graph.
            let mut connection = self.pool.acquire().await?;
            let mut read = sqlx::Connection::begin(&mut *connection).await?;
            let candidates = fetch_conversation_candidates(
                &mut read,
                &tenant,
                &principal,
                &key,
                &hints,
                leaf.is_some(),
                prepare.try_get("observed_at")?,
                &request_id.to_string(),
            )
            .await?;
            let mut remember_read = false;
            let stored_prefix = if let Some(exact) = &mut exact {
                if tenant != exact.source.identity().0.to_string() {
                    return Err(AppError::Conflict(
                        "conversation prefix tenant changed".into(),
                    ));
                }
                std::mem::take(&mut exact.stored_prefix)
            } else if let Some(prepared) = prepared_prefix {
                if tenant != prepared.tenant_id || snapshot.as_ref() != Some(&prepared.snapshot) {
                    return Err(AppError::Conflict(
                        "conversation prefix source changed after preparation".into(),
                    ));
                }
                prepared.paths
            } else if let (DatabaseBackend::PostgreSql, Some(hash)) =
                (self.backend, leaf.as_deref())
            {
                self.archive_writers
                    .prefixes
                    .recall_leaf(&tenant, hash)
                    .unwrap_or_else(|| {
                        remember_read = true;
                        prefix_storage::PrefixPaths::default()
                    })
            } else {
                prefix_storage::PrefixPaths::default()
            };
            // Immutable pages can use separate statement snapshots. The writer
            // reselects candidates and checks ownership before publication.
            read.commit().await?;
            let paths = prefix_storage::PreparedCandidatePaths::load(
                &mut connection,
                tenant,
                &candidates,
                leaf.as_deref(),
                stored_prefix,
            )
            .await?;
            // RequestConnection treats an unfinished drop as cancellation
            // and detaches the PostgreSQL socket, even after successful reads.
            connection.finish();
            // Only cache committed, independently read paths. Import and
            // prepared-write paths have their own publication boundaries.
            if remember_read {
                self.archive_writers.prefixes.remember_read(&paths);
            }
            let independent = matches!(self.backend, DatabaseBackend::PostgreSql)
                && leaf.is_some()
                && (rebuilt_snapshot.is_some() || snapshot.is_some())
                && (exact.is_none()
                    || hints
                        .session_id
                        .as_deref()
                        .is_some_and(|id| !id.trim().is_empty()));
            (
                snapshot,
                paths,
                independent,
                key_guard,
                session_guard,
                deadline,
            )
        };

        // Keep streamed objects and prepared paths across transient contention.
        let deadline = if exact.is_some() {
            tokio::time::Instant::now()
                + std::time::Duration::from_millis(CONVERSATION_ARCHIVE_LEASE_MILLIS as u64)
        } else {
            deadline
        };
        let mut retries = 0_u64;
        let (transaction, result, rebuild_guard) = loop {
            // Only transactions that already require the same exclusive
            // PostgreSQL rebuild key queue here. Independent writers bypass it.
            let rebuild_guard = if exact.is_none()
                && !independent
                && matches!(self.backend, DatabaseBackend::PostgreSql)
            {
                let Ok(guard) =
                    tokio::time::timeout_at(deadline, self.archive_writers.locks.rebuild.lock())
                        .await
                else {
                    self.defer_busy_session_body_archive(lease_owner, request_id)
                        .await?;
                    return Ok(false);
                };
                Some(guard)
            } else {
                None
            };
            let mut transaction = self.begin_write_transaction().await?;
            let result: Result<ArchiveWriteOutcome, ConversationContentError> = async {
        let mut body_only = false;
        let (now, terminal_created_at) = if independent {
            let created_at = independent_body::try_lock(&mut transaction, request_id, lease_owner)
                .await?.ok_or(ConversationContentError::RequiresRebuild)?;
            (unix_millis(), Some(created_at))
        } else if !super::super::stats_lock::archive_rebuild_turn(&mut transaction, exact.as_ref().map(|_| retries)).await? {
            // A later turn may have arrived before this response was indexed.
            // Publish only the immutable body while the aggregate gate is busy.
            // The original outbox remains responsible for reconciliation.
            if exact.is_some() || rebuilt_snapshot.is_some()
                || prepared_snapshot.as_ref().and_then(|s| s.leaf.as_ref()).is_none()
            {
                return Err(ConversationContentError::WriterBusy("stats_exclusive_busy"));
            }
            let created_at = independent_body::try_lock_body(
                &mut transaction, request_id, independent_body::Membership::BodyBeforeMerge(lease_owner)
            ).await?.ok_or(ConversationContentError::WriterBusy("stats_exclusive_busy"))?;
            body_only = true;
            (unix_millis(), Some(created_at))
        } else {
            let now = unix_millis();
            let terminal = conversation_terminal_times(&mut transaction, request_id).await?;
            match terminal {
                Some((_, None)) => return Ok(ArchiveWriteOutcome::Deferred("terminal_pending")),
                Some((created_at, Some(_))) => (now, Some(created_at)),
                None => (now, None),
            }
        };
        if let Some(created_at) = terminal_created_at
            && super::terminal_stats_write::statistics_pruned_in_transaction(
                &mut transaction,
                created_at,
            )
            .await?
        {
            if exact.is_some() || body_only {
                return Ok(ArchiveWriteOutcome::Deferred("statistics_pruned"));
            }
            rewrite_reopened_session_body_if_present(&mut transaction, request_id, &prepared_paths).await?;
            let skipped = sqlx::query("UPDATE conversation_projection_outbox SET projected_at = $1, statistics_outcome = CASE WHEN statistics_outcome = 'session_body' THEN 'session_body' ELSE 'pruned' END, lease_owner = NULL, lease_expires_at = NULL, terminal_lease_owner = NULL, terminal_lease_expires_at = NULL WHERE request_id = $2 AND projected_at IS NULL AND COALESCE(terminal_lease_owner, lease_owner) = $3 AND COALESCE(terminal_lease_expires_at, lease_expires_at) > $1")
                .bind(now).bind(request_id.to_string()).bind(lease_owner.to_string()).execute(&mut *transaction).await?;
            if skipped.rows_affected() == 1 {
                sqlx::query("DELETE FROM conversation_semantic_payloads WHERE request_id = $1")
                    .bind(request_id.to_string())
                    .execute(&mut *transaction)
                    .await?;
            }
            return Ok(if skipped.rows_affected() == 1 {
                ArchiveWriteOutcome::Projected
            } else {
                ArchiveWriteOutcome::Deferred("lease_changed")
            });
        }
        if let Some(exact) = &exact
            && !self.bind_exact_secondary_body_in_transaction(
                &mut transaction, lease_owner, exact,
            ).await?
        {
            return Ok(ArchiveWriteOutcome::Deferred("exact_binding_changed"));
        }
        // A prepared snapshot supplies the leaf and fingerprint. Avoid fetching
        // the inline body again while the owner holds the queue row lock.
        let lock = match self.backend {
            DatabaseBackend::PostgreSql => " FOR UPDATE",
            DatabaseBackend::Sqlite => "",
        };
        let inline = if prepared_snapshot.is_some() || rebuilt_snapshot.is_some() {
            ""
        } else {
            "request_json,"
        };
        let select = format!("SELECT tenant_id, key_id, principal_id, {inline}
            hints_json, client_name, upstream_response_id, observed_at, key_snapshot_json,
            CAST(CASE WHEN EXISTS (SELECT 1 FROM conversation_observations o
                WHERE o.request_id = $1 AND o.leaf_node_hash IS NOT NULL)
                THEN 1 ELSE 0 END AS BIGINT) AS has_body,
            COALESCE(semantic_payload_snapshot_json, semantic_snapshot_json) AS semantic_snapshot_json,
            CAST(CASE WHEN semantic_payload_snapshot_json IS NOT NULL THEN 1 ELSE 0 END AS BIGINT) AS payload_required
            FROM conversation_projection_outbox WHERE request_id = $1 AND projected_at IS NULL
            AND COALESCE(terminal_lease_owner, lease_owner) = $2
            AND COALESCE(terminal_lease_expires_at, lease_expires_at) >= $3{lock}");
        let task = sqlx::query(sqlx::AssertSqlSafe(select))
            .bind(request_id.to_string())
            .bind(lease_owner.to_string())
            .bind(now)
            .fetch_optional(&mut *transaction)
            .await?;
        let Some(task) = task else {
            return Ok(ArchiveWriteOutcome::Deferred("lease_changed"));
        };

        let tenant_id = parse_uuid(task.try_get("tenant_id")?)?;
        let key_id = parse_uuid(task.try_get("key_id")?)?;
        let principal_id = parse_uuid(task.try_get("principal_id")?)?;
        let archive_key = if let Some(snapshot) =
            task.try_get::<Option<String>, _>("key_snapshot_json")?
        {
            let snapshot: serde_json::Value =
                serde_json::from_str(&snapshot).map_err(|_| AppError::internal("conversations_site_1"))?;
            AuthenticatedKey {
                key_id,
                tenant_id,
                principal_id,
                account_id: serde_json::from_value(snapshot["account_id"].clone())
                    .map_err(|_| AppError::internal("conversations_site_2"))?,
                alias: serde_json::from_value(snapshot["alias"].clone())
                    .map_err(|_| AppError::internal("conversations_site_3"))?,
                currency: serde_json::from_value(snapshot["currency"].clone())
                    .map_err(|_| AppError::internal("conversations_site_4"))?,
                credential_generation: serde_json::from_value(
                    snapshot["credential_generation"].clone(),
                )
                .map_err(|_| AppError::internal("conversations_site_5"))?,
                policy: serde_json::from_value(snapshot["policy"].clone())
                    .map_err(|_| AppError::internal("conversations_site_6"))?,
            }
        } else {
            let key_row = sqlx::query(
            "SELECT id, tenant_id, principal_id, account_id, alias, currency, credential_generation, policy_json FROM key_records WHERE id = $1 AND tenant_id = $2 AND principal_id = $3",
        )
        .bind(key_id.to_string())
        .bind(tenant_id.to_string())
        .bind(principal_id.to_string())
        .fetch_optional(&mut *transaction)
        .await?
        .ok_or(AppError::NotFound)?;
            AuthenticatedKey {
                key_id: parse_uuid(key_row.try_get("id")?)?,
                tenant_id: parse_uuid(key_row.try_get("tenant_id")?)?,
                principal_id: parse_uuid(key_row.try_get("principal_id")?)?,
                account_id: parse_uuid(key_row.try_get("account_id")?)?,
                alias: key_row.try_get("alias")?,
                currency: key_row.try_get("currency")?,
                credential_generation: key_row.try_get("credential_generation")?,
                policy: serde_json::from_str(&key_row.try_get::<String, _>("policy_json")?)
                    .map_err(|_| AppError::internal("conversations_site_7"))?,
            }
        };
        let hints = serde_json::from_str(&task.try_get::<String, _>("hints_json")?)
            .map_err(|_| AppError::internal("conversations_site_9"))?;
        let client_name: Option<String> = task.try_get("client_name")?;
        let upstream_response_id: Option<String> = task.try_get("upstream_response_id")?;
        let observed_at: i64 = task.try_get("observed_at")?;

        let snapshot: Option<ConversationSemanticSnapshot> = task
            .try_get::<Option<String>, _>("semantic_snapshot_json")?
            .map(|encoded| serde_json::from_str(&encoded).map_err(|_| AppError::internal("conversations_site_10")))
            .transpose()?;
        let payload_required = task.try_get::<i64, _>("payload_required")? != 0;
        if payload_required
            != snapshot
                .as_ref()
                .is_some_and(|s| s.payload_digest.is_some())
        {
            return Err(AppError::Conflict(
                "conversation semantic payload marker mismatch".into(),
                ).into());
        }
        if snapshot != prepared_snapshot {
            return Err(AppError::Conflict(
                "conversation semantic snapshot changed during archive write".into(),
            ).into());
        }
        if let Some(verified) = prepared_payload.as_ref() {
            semantic_payload::verify_in_transaction(
                &mut transaction, self.backend, request_id, &archive_key, verified,
            ).await?;
        }
        let snapshot = rebuilt_snapshot.clone().or(snapshot);
        if body_only {
            let Some(snapshot) = snapshot.as_ref() else {
                return Ok(ArchiveWriteOutcome::Deferred("snapshot_changed"));
            };
            if task.try_get::<i64, _>("has_body")? != 0 ||
                !rewrite_session_body_observation_in_transaction(
                    &mut transaction, &tenant_id.to_string(), &request_id.to_string(),
                    snapshot, Some(&prepared_paths),
                ).await?
            {
                return Ok(ArchiveWriteOutcome::Deferred("identity_changed"));
            }
            // Neither acknowledge the archive nor consume the parent duty.
            Self::defer_session_body_retry(&mut *transaction, lease_owner, request_id, None).await?;
            return Ok(ArchiveWriteOutcome::BodyAwaitingMerge);
        }
        // Both first publication and identity enrichment validate the prefix
        // in staging. Only an existing body needs the separate rewrite path.
        let rewrote_existing = if task.try_get::<i64, _>("has_body")? != 0
            && let Some(snapshot) = snapshot.as_ref()
        {
            let tenant = tenant_id.to_string();
            let request = request_id.to_string();
            rewrite_session_body_observation_in_transaction(
                &mut transaction,
                &tenant,
                &request,
                snapshot,
                Some(&prepared_paths),
            )
            .await?
        } else {
            false
        };
        let pending_delta = if rewrote_existing {
            None
        } else {
            let request_json = if snapshot.is_some() {
                serde_json::Value::Null
            } else {
                serde_json::from_str(&task.try_get::<String, _>("request_json")?)
                    .map_err(|_| AppError::internal("conversations_site_8"))?
            };
            let (_, delta) = self.stage_conversation_observation_in_transaction(
                &mut transaction,
                ConversationObservationInput {
                    key: &archive_key,
                    request_id,
                    request_json: &request_json,
                    hints: &hints,
                    client_name: client_name.as_deref(),
                    upstream_response_id: upstream_response_id.as_deref(),
                    observed_at,
                    attach_request_record: true,
                    content_stored: true,
                },
                snapshot.as_ref(),
                Some(&prepared_paths),
                independent,
            )
            .await?;
            delta
        };
        if independent {
            // The scoped reference lock fences new children until commit.
            if let Some(response) = upstream_response_id.as_deref() {
                set_observation_response(&mut transaction, request_id, response.trim()).await?;
            }
        } else if let Some(upstream_response_id) = upstream_response_id.as_deref() {
            attach_response_under_stats_gate(
                &mut transaction,
                self.backend,
                request_id,
                upstream_response_id,
            )
            .await?;
        }
        let completed_snapshot = if let Some(rebuilt) = rebuilt_snapshot.as_ref() {
            Some(serde_json::to_string(rebuilt).map_err(|_| AppError::internal("conversations_completed_snapshot"))?)
        } else {
            task.try_get::<Option<String>, _>("semantic_snapshot_json")?
        };
        let receipt = completed_snapshot.as_deref().map(semantic_payload::completed_receipt);
        let acknowledged = sqlx::query(
            "UPDATE conversation_projection_outbox SET projected_at = $1, statistics_outcome = 'session_body', lease_owner = $5, lease_expires_at = NULL, terminal_lease_owner = NULL, terminal_lease_expires_at = NULL, semantic_snapshot_json = CASE WHEN semantic_payload_snapshot_json IS NULL THEN $4 ELSE NULL END, semantic_payload_snapshot_json = CASE WHEN semantic_payload_snapshot_json IS NOT NULL THEN $4 ELSE NULL END WHERE request_id = $2 AND projected_at IS NULL AND COALESCE(terminal_lease_owner, lease_owner) = $3",
        )
        .bind(now)
        .bind(request_id.to_string())
        .bind(lease_owner.to_string())
        .bind(&receipt)
        .bind(if receipt.as_deref().is_some_and(|value| value.contains("\"semantic_coverage_pending\"")) { Some("semantic-coverage-v2") } else { None })
        .execute(&mut *transaction)
        .await?;
        if acknowledged.rows_affected() != 1 {
            return Err(AppError::Conflict(
                "conversation archive lease ownership changed".into(),
            ).into());
        }
        sqlx::query("DELETE FROM conversation_semantic_payloads WHERE request_id = $1 AND tenant_id = $2 AND key_id = $3")
            .bind(request_id.to_string()).bind(tenant_id.to_string()).bind(key_id.to_string()).execute(&mut *transaction).await?;
        // Exact recovery verifies the same event contract before claiming.
        let deferred_events = exact.is_some() || self.can_drain_deferred_terminal_events();
        // Only a successful independent membership lock proves the native
        // row still exists. A terminal timestamp alone is not that proof.
        let locked_native_at = if independent { terminal_created_at } else { None };
        emit_conversation_projected_event_in_transaction(
            &mut transaction,
            (request_id, locked_native_at),
            tenant_id,
            key_id,
            deferred_events,
            pending_delta,
        )
        .await
        }.await;
            let contention = match &result {
                Err(ConversationContentError::RequiresRebuild) if independent => {
                    // Release the shared gate, source rows and any partial delta
                    // before retrying the entire operation under exclusive mode.
                    transaction.rollback().await?;
                    independent = false;
                    continue;
                }
                Err(ConversationContentError::WriterBusy(reason)) => *reason,
                Err(error) => match error.retryable_sqlstate() {
                    Some(sqlstate) => sqlstate,
                    None => break (transaction, result, rebuild_guard),
                },
                Ok(ArchiveWriteOutcome::CursorBusy) => "event_cursor_busy",
                _ => break (transaction, result, rebuild_guard),
            };
            let delay = if exact.is_some() {
                Some(crate::worker::WRITE_INTERVAL)
            } else if matches!(&result, Err(ConversationContentError::WriterBusy(_))) {
                archive_retry::prepared_retry_delay(request_id, retries)
            } else {
                None
            };
            let Some(delay) = delay.filter(|delay| {
                let now = tokio::time::Instant::now();
                now < deadline && (exact.is_some() || now + *delay < deadline)
            }) else {
                break (transaction, result, rebuild_guard);
            };
            // Never wait for the cursor while holding the stats gate or rows.
            // Rebind and revalidate the lease and source on every fresh attempt.
            transaction.rollback().await?;
            drop(rebuild_guard);
            #[cfg(test)]
            if contention == "55P03" {
                let _ = archive_retry::COPY_LOCK_RETRY.try_with(|signal| signal.notify_one());
            }
            #[cfg(test)]
            if retries == 0
                && contention == "explicit_session_busy"
                && let Ok(gate) = archive_retry::FIRST_BUSY_ROLLBACK.try_with(Clone::clone)
            {
                gate.wait().await;
                gate.wait().await;
            }
            retries += 1;
            tracing::info!(%request_id, stage = "semantic_archive_retry", contention, retries,
                exact = exact.is_some(), "retrying prepared conversation archive");
            tokio::time::sleep_until((tokio::time::Instant::now() + delay).min(deadline)).await;
            if exact.is_none() && tokio::time::Instant::now() >= deadline {
                self.defer_busy_session_body_archive(lease_owner, request_id)
                    .await?;
                return Ok(false);
            }
        };
        match result {
            Ok(ArchiveWriteOutcome::BodyAwaitingMerge) => {
                transaction.commit().await?;
                tracing::info!(%request_id, "conversation body published before parent merge");
                Ok(false)
            }
            Ok(ArchiveWriteOutcome::Projected) => {
                transaction.commit().await?;
                Ok(true)
            }
            Ok(outcome) => {
                transaction.rollback().await?;
                drop(rebuild_guard);
                if exact.is_some() {
                    let reason = match outcome {
                        ArchiveWriteOutcome::Deferred(reason) => reason,
                        ArchiveWriteOutcome::CursorBusy => "event_cursor_busy",
                        ArchiveWriteOutcome::Projected | ArchiveWriteOutcome::BodyAwaitingMerge => {
                            unreachable!()
                        }
                    };
                    tracing::warn!(%request_id, stage = "semantic_archive_deferred", reason, retries,
                        "exact conversation archive rolled back");
                }
                if exact.is_none()
                    && let Err(error) = self
                        .release_conversation_archive_lease(request_id, lease_owner)
                        .await
                {
                    tracing::warn!(%request_id, %error, "conversation archive lease release failed");
                }
                Ok(false)
            }
            Err(error) => {
                let retryable_sqlstate = error.retryable_sqlstate();
                let rollback_confirmed = transaction.rollback().await.is_ok();
                drop(rebuild_guard);
                let failure_kind = match &error {
                    ConversationContentError::CandidatesChanged => "candidates_changed",
                    ConversationContentError::WriterBusy(reason) => *reason,
                    ConversationContentError::RequiresRebuild => "requires_rebuild",
                    ConversationContentError::Database(_) => "database",
                    ConversationContentError::Application(_) => "application",
                };
                tracing::debug!(
                    %request_id, %lease_owner, stage = "semantic_archive_rollback",
                    failure_kind, rollback_confirmed,
                    sqlstate = retryable_sqlstate.unwrap_or("unclassified"),
                    "conversation archive stage"
                );
                tracing::warn!(
                    %request_id,
                    failure_kind, retries,
                    rollback_confirmed,
                    sqlstate = retryable_sqlstate.unwrap_or("unclassified"),
                    "conversation archive transaction failed"
                );
                if exact.is_none() && rollback_confirmed && error.is_stats_writer_busy() {
                    self.defer_busy_session_body_archive(lease_owner, request_id)
                        .await?;
                } else if exact.is_none()
                    && rollback_confirmed
                    && error.retry_after_confirmed_rollback()
                {
                    self.try_schedule_rolled_back_conversation_retry(
                        request_id,
                        lease_owner,
                        &error,
                    )
                    .await;
                }
                Err(error.into())
            }
        }
    }

    pub async fn record_conversation_observation(
        &self,
        key: &AuthenticatedKey,
        request_id: Uuid,
        request_json: &serde_json::Value,
        hints: &ConversationHints,
        client_name: Option<&str>,
    ) -> Result<Uuid, AppError> {
        // Object storage must finish before the global replacement gate is held.
        let atoms = extract_atoms(request_json);
        let nodes = build_prefix(&atoms);
        let archived_atoms = self.archive_atom_bodies(key.tenant_id, &atoms).await?;
        let observed_at = unix_millis();
        let mut transaction = self.begin_write_transaction().await?;
        // Identity publication can replace session aggregates. Fence before any source lock.
        lock_request_stats_rebuild_in_transaction(&mut transaction).await?;
        store_conversation_content_in_transaction(
            &mut transaction,
            &key.tenant_id.to_string(),
            &archived_atoms,
            &nodes,
            observed_at,
        )
        .await?;
        let cluster_id = self
            .record_conversation_observation_in_transaction(
                &mut transaction,
                ConversationObservationInput {
                    key,
                    request_id,
                    request_json,
                    hints,
                    client_name,
                    upstream_response_id: None,
                    observed_at,
                    attach_request_record: true,
                    content_stored: true,
                },
            )
            .await?;
        transaction.commit().await?;
        Ok(cluster_id)
    }

    pub(crate) async fn record_conversation_observation_in_transaction(
        &self,
        transaction: &mut Transaction<'_, Any>,
        input: ConversationObservationInput<'_>,
    ) -> Result<Uuid, AppError> {
        lock_request_stats_writer_in_transaction(transaction).await?;
        self.publish_conversation_observation(transaction, input, None, false)
            .await
            .map_err(Into::into)
    }

    #[cfg(test)]
    async fn record_conversation_observation_with_snapshot_in_transaction(
        &self,
        transaction: &mut Transaction<'_, Any>,
        input: ConversationObservationInput<'_>,
        snapshot: Option<&ConversationSemanticSnapshot>,
    ) -> Result<Uuid, ConversationContentError> {
        lock_request_stats_writer_in_transaction(transaction).await?;
        self.publish_conversation_observation(transaction, input, snapshot, false)
            .await
    }

    async fn publish_conversation_observation(
        &self,
        transaction: &mut Transaction<'_, Any>,
        input: ConversationObservationInput<'_>,
        snapshot: Option<&ConversationSemanticSnapshot>,
        independent: bool,
    ) -> Result<Uuid, ConversationContentError> {
        let request_id = input.request_id.to_string();
        let (cluster_id, delta) = self
            .stage_conversation_observation_in_transaction(
                transaction,
                input,
                snapshot,
                None,
                independent,
            )
            .await?;
        super::super::history_immutable_outbox::capture_request_in_transaction(
            transaction,
            &request_id,
        )
        .await?;
        finish_session_delta(transaction, delta).await?;
        Ok(cluster_id)
    }

    // The archive owner captures history once, after acknowledging the body.
    // Other callers finish the observation immediately in the wrapper above.
    async fn stage_conversation_observation_in_transaction(
        &self,
        transaction: &mut Transaction<'_, Any>,
        input: ConversationObservationInput<'_>,
        snapshot: Option<&ConversationSemanticSnapshot>,
        prepared_paths: Option<&prefix_storage::PreparedCandidatePaths>,
        independent: bool,
    ) -> Result<(Uuid, Option<RequestSessionDelta>), ConversationContentError> {
        let ConversationObservationInput {
            key,
            request_id,
            request_json,
            hints,
            client_name,
            upstream_response_id,
            observed_at,
            attach_request_record,
            content_stored,
        } = input;
        // Archive and identity workers already acquired the shared or exclusive
        // gate before their row locks. Direct callers acquire it at entry.
        let atoms = extract_atoms(request_json);
        let nodes = build_prefix(&atoms);
        let atom_hashes = snapshot
            .map(|snapshot| snapshot.atom_hashes.clone())
            .unwrap_or_else(|| bounded_atom_hashes(&atoms));
        let leaf = snapshot
            .map(|snapshot| snapshot.leaf.clone())
            .unwrap_or_else(|| nodes.last().map(|node| node.node_hash.clone()));
        let now = observed_at;
        let request_id = request_id.to_string();
        let existing_identity = sqlx::query(
            "SELECT o.id, o.cluster_id, u.parent_reference FROM conversation_observations o
             LEFT JOIN conversation_unresolved_explicit_parents u ON u.child_observation_id=o.id
             WHERE o.request_id = $1 AND o.key_id = $2 AND o.leaf_node_hash IS NULL",
        )
        .bind(&request_id)
        .bind(key.key_id.to_string())
        .fetch_optional(&mut **transaction)
        .await?;
        let enriching_identity = existing_identity.is_some();
        let observation_id = existing_identity
            .as_ref()
            .map(|row| {
                row.try_get::<String, _>("id")
                    .map_err(AppError::from)
                    .and_then(parse_uuid)
            })
            .transpose()?
            .unwrap_or_else(Uuid::now_v7);
        let request_created_at = if attach_request_record {
            let locator = sqlx::query(
                "SELECT created_at, tenant_id, key_id FROM request_record_locators WHERE id = $1 UNION ALL SELECT created_at, tenant_id, key_id FROM terminal_projection_outbox WHERE request_id = $1 AND NOT EXISTS (SELECT 1 FROM request_record_locators WHERE id = $1)",
            )
            .bind(&request_id)
            .fetch_optional(&mut **transaction)
            .await?
            .ok_or(AppError::NotFound)?;
            if locator.try_get::<String, _>("tenant_id")? != key.tenant_id.to_string()
                || locator.try_get::<String, _>("key_id")? != key.key_id.to_string()
            {
                return Err(AppError::NotFound.into());
            }
            Some(locator.try_get::<i64, _>("created_at")?)
        } else {
            None
        };
        let request_fact_exists = if let Some(request_created_at) = request_created_at {
            lock_request_records_stats_source_in_transaction(transaction).await?;
            if matches!(self.backend, DatabaseBackend::PostgreSql) {
                let source = sqlx::query(
                    "SELECT id FROM request_records WHERE id = $1 AND created_at = $2 FOR UPDATE",
                )
                .bind(&request_id)
                .bind(request_created_at)
                .fetch_optional(&mut **transaction)
                .await?;
                if source.is_none() && sqlx::query("SELECT request_id FROM terminal_projection_outbox WHERE request_id = $1 AND created_at = $2")
                    .bind(&request_id).bind(request_created_at).fetch_optional(&mut **transaction).await?.is_none() {
                    return Err(AppError::NotFound.into());
                }
            }
            sqlx::query_scalar::<_, i64>(
                "SELECT COUNT(*) FROM request_stats_facts WHERE request_id = $1",
            )
            .bind(&request_id)
            .fetch_one(&mut **transaction)
            .await?
                != 0
        } else {
            false
        };
        if matches!(self.backend, DatabaseBackend::PostgreSql)
            && let Some(session_id) = hints.session_id.as_deref()
            // Independent writers already acquired this transaction lock in
            // try_lock_membership, which treats blank IDs as unnamed.
            && (!independent || session_id.trim().is_empty())
        {
            // Explicit session identity is authoritative within one stable key.
            // Serialize candidate selection for that identity so two PostgreSQL
            // writers cannot both observe an empty cluster and create one.
            // Synchronous writers keep this lock before their content-addressed
            // INSERT ... ON CONFLICT writes below. Moving it later would invert
            // lock order with an older process during a rolling deploy. Projected
            // tasks instead commit those rows in a separate transaction first, so
            // they retain no content-row lock when they enter this session scope.
            sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, $2))")
                .bind(format!("{}:{session_id}", key.key_id))
                .bind(EXPLICIT_SESSION_LOCK_SEED)
                .execute(&mut **transaction)
                .await?;
        }

        let tenant_id = key.tenant_id.to_string();
        if !content_stored {
            let archived_atoms = self.archive_atom_bodies(key.tenant_id, &atoms).await?;
            store_conversation_content_in_transaction(
                transaction,
                &tenant_id,
                &archived_atoms,
                &nodes,
                now,
            )
            .await?;
        }

        let principal_id = key.principal_id.to_string();
        let key_id = key.key_id.to_string();
        if !independent {
            lock_conversation_references_in_transaction(
                transaction,
                self.backend,
                &tenant_id,
                &principal_id,
                &key_id,
                &[
                    hints.parent_turn_id.as_deref(),
                    hints.turn_id.as_deref(),
                    upstream_response_id,
                ],
            )
            .await?;
        }
        let candidates = fetch_conversation_candidates(
            transaction,
            &tenant_id,
            &principal_id,
            &key_id,
            hints,
            leaf.is_some(),
            now,
            &request_id,
        )
        .await?;

        let fingerprint = prefix_storage::Fingerprint::from_hashes(&atom_hashes);
        let loaded;
        // An identity receipt has no content to compare and publishes no
        // prefix reference. Its candidate is selected under the session lock.
        let identity_only = content_stored
            && snapshot.is_none()
            && leaf.is_none()
            && atom_hashes.is_empty()
            && prepared_paths.is_none();
        let graph = if identity_only {
            loaded = prefix_storage::PrefixPaths::default();
            &loaded
        } else if let Some(prepared) = prepared_paths {
            prepared.for_fresh_candidates(&tenant_id, &candidates, leaf.as_deref())?
        } else {
            loaded = prefix_storage::load_candidate_paths(
                transaction,
                &tenant_id,
                &candidates,
                leaf.as_deref(),
            )
            .await?;
            &loaded
        };
        {
            // A reference must never publish before its complete content-addressed
            // path exists, including when an importer claims content_stored.
            let full = graph.hashes(leaf.as_deref(), None)?;
            if full
                .iter()
                .take(MAX_CONVERSATION_FINGERPRINT_ATOMS)
                .ne(atom_hashes.iter())
                || (snapshot.is_none() && full.len() != atoms.len())
            {
                return Err(
                    AppError::Conflict("conversation prefix content mismatch".into()).into(),
                );
            }
        }
        let atom_hashes_json = serde_json::to_string(&fingerprint)
            .map_err(|_| AppError::internal("conversations_site_11"))?;
        let has_semantic_atoms = !atom_hashes.is_empty();
        debug_assert!(atom_hashes_json.len() <= MAX_CONVERSATION_FINGERPRINT_JSON_BYTES);
        let current_node_hashes: HashSet<&str> =
            nodes.iter().map(|node| node.node_hash.as_str()).collect();
        let current_ancestors = if snapshot.is_some() {
            graph.ancestors(leaf.as_deref())?
        } else {
            HashSet::new()
        };
        let mut selected: Option<ConversationSelection> = None;
        let mut candidate_selection: Option<ConversationSelection> = None;
        for row in candidates {
            let candidate_session: Option<String> = row.try_get("explicit_session_id")?;
            if independent {
                if hints.session_id.is_some() && candidate_session.is_none() {
                    return Err(ConversationContentError::RequiresRebuild);
                }
                if candidate_session == hints.session_id
                    && let Some(existing) = &existing_identity
                    && existing.try_get::<String, _>("cluster_id")?
                        != row.try_get::<String, _>("cluster_id")?
                {
                    return Err(ConversationContentError::RequiresRebuild);
                }
            }
            let candidate_turn: Option<String> = row.try_get("turn_id")?;
            let candidate_response: Option<String> = row.try_get("upstream_response_id")?;
            let candidate_branch: Option<String> = row.try_get("branch_id")?;
            let candidate_client: Option<String> = row.try_get("client_name")?;
            let candidate_leaf: Option<String> = row.try_get("leaf_node_hash")?;
            let (previous_hashes, previous_count) = if identity_only {
                let encoded: String = row.try_get("atom_hashes_json")?;
                (Vec::new(), prefix_storage::decode(&encoded)?.atom_count)
            } else {
                let hashes = prefix_storage::candidate_hashes(&row, graph)?;
                let count = hashes.len();
                (hashes, count)
            };
            let has_previous_semantic_atoms = previous_count != 0;
            let is_prefix = candidate_leaf.as_deref().is_some_and(|candidate| {
                if snapshot.is_some() {
                    current_ancestors.contains(candidate)
                } else {
                    current_node_hashes.contains(candidate)
                }
            });
            let merkle_prefix =
                leaf.is_some() && (leaf.as_deref() == candidate_leaf.as_deref() || is_prefix);
            let (relation, confidence) =
                if leaf.as_deref() == candidate_leaf.as_deref() && leaf.is_some() {
                    (RelationKind::Retry, 980)
                } else if is_prefix {
                    (RelationKind::Continues, 950)
                } else if has_semantic_atoms && has_previous_semantic_atoms {
                    infer_hash_relation(&previous_hashes, &atom_hashes)
                } else {
                    (RelationKind::Candidate, 0)
                };
            let created_at: i64 = row.try_get("created_at")?;
            let direct_parent = hints.parent_turn_id.is_some()
                && (hints.parent_turn_id.as_deref() == candidate_turn.as_deref()
                    || hints.parent_turn_id.as_deref() == candidate_response.as_deref());
            let same_turn =
                hints.turn_id.is_some() && hints.turn_id.as_deref() == candidate_turn.as_deref();
            let explicit_match = hints.session_id.is_some()
                && hints.session_id.as_deref() == candidate_session.as_deref();
            if independent && (direct_parent || same_turn) && !explicit_match {
                // A reference can select a different explicit session. We
                // only locked the incoming session, never the other one.
                return Err(ConversationContentError::RequiresRebuild);
            }
            // Settlement can finish after a later request has already settled.
            // Native session ancestry follows admission time, not that async
            // completion order. Imports retain their supplied observation time.
            let causally_prior = if explicit_match
                && let Some(request_created_at) = request_created_at
            {
                let candidate_created_at: i64 = sqlx::query_scalar(
                    "SELECT COALESCE(r.created_at, t.created_at, o.created_at) FROM conversation_observations o LEFT JOIN request_record_locators r ON r.id = o.request_id LEFT JOIN terminal_projection_outbox t ON t.request_id = o.request_id WHERE o.id = $1",
                )
                .bind(row.try_get::<String, _>("id")?)
                .fetch_one(&mut **transaction)
                .await?;
                candidate_created_at <= request_created_at
            } else {
                created_at <= now
            };
            let conflicting_sessions = sessions_conflict(hints, candidate_session.as_deref());
            let exact_prefix = merkle_prefix
                || (has_semantic_atoms && has_previous_semantic_atoms && confidence >= 700);
            let recent_candidate = now.saturating_sub(created_at) <= 30 * 60 * 1_000;
            let same_client = client_name.is_some() && client_name == candidate_client.as_deref();
            let compaction_overlap = hints.compaction
                && recent_candidate
                && same_client
                && meaningful_atom_overlap(&previous_hashes, &atom_hashes);
            if direct_parent
                || same_turn
                || explicit_match
                || (exact_prefix && !conflicting_sessions)
                || (compaction_overlap && !conflicting_sessions)
            {
                let branch_changed = hints.branch_id.is_some()
                    && candidate_branch.is_some()
                    && hints.branch_id.as_deref() != candidate_branch.as_deref();
                let reverse_prefix = !causally_prior
                    && explicit_match
                    && !direct_parent
                    && !same_turn
                    && !branch_changed
                    && !hints.compaction
                    && leaf.is_some()
                    && leaf != candidate_leaf
                    && row
                        .try_get::<Option<String>, _>("parent_turn_id")?
                        .is_none()
                    && row.try_get::<i64, _>("compaction")? == 0
                    && graph
                        .ancestors(candidate_leaf.as_deref())?
                        .contains(leaf.as_deref().unwrap());
                let relation = if reverse_prefix {
                    RelationKind::Continues
                } else if direct_parent && hints.subagent {
                    RelationKind::Subagent
                } else if same_turn {
                    RelationKind::Retry
                } else if let Some(relation) = compaction_or_branch_relation(
                    hints.compaction,
                    direct_parent && branch_changed,
                    explicit_match && atom_hashes.len() * 2 < previous_count,
                ) {
                    relation
                } else if direct_parent {
                    RelationKind::Continues
                } else {
                    relation
                };
                let confidence = if direct_parent || same_turn {
                    995
                } else if explicit_match {
                    confidence.max(990)
                } else if compaction_overlap {
                    confidence.max(880)
                } else {
                    confidence
                };
                selected = Some(ConversationSelection {
                    observation_id: row.try_get("id")?,
                    relation,
                    confidence,
                    direct_parent,
                    same_turn,
                    semantic_prefix: exact_prefix || reverse_prefix,
                    compaction_overlap,
                    client_match: same_client,
                    // A durable session id is sufficient to place observations in one
                    // cluster, but it does not prove that two adjacent requests are a
                    // continuation. Persist a directed edge only when the protocol names
                    // the parent/turn, the payload establishes a Merkle-prefix relation,
                    // or the client explicitly marks a compaction.
                    write_edge: direct_parent
                        || (causally_prior && (same_turn || exact_prefix || hints.compaction))
                        || reverse_prefix,
                    reverse_edge: reverse_prefix,
                });
                if direct_parent || same_turn || explicit_match || exact_prefix {
                    break;
                }
            } else if candidate_selection.is_none()
                && has_semantic_atoms
                && has_previous_semantic_atoms
                && recent_candidate
                && same_client
                && !conflicting_sessions
            {
                candidate_selection = Some(ConversationSelection {
                    observation_id: row.try_get("id")?,
                    relation: RelationKind::Candidate,
                    confidence,
                    direct_parent: false,
                    same_turn: false,
                    semantic_prefix: false,
                    compaction_overlap: false,
                    client_match: true,
                    write_edge: true,
                    reverse_edge: false,
                });
            }
        }

        let mut unresolved_parent_reference = hints.parent_turn_id.as_deref().filter(|_| {
            !selected
                .as_ref()
                .is_some_and(|selection| selection.direct_parent)
        });
        if independent
            && let Some(existing) = &existing_identity
            && let Some(queued) = existing.try_get::<Option<String>, _>("parent_reference")?
        {
            // The membership guard verified the exact scoped duty, session and
            // fact, and locked both references before candidate selection.
            // Only enrich in place: never resolve, replace or reinsert the duty.
            if unresolved_parent_reference != Some(queued.as_str())
                || queued.trim().is_empty()
                || upstream_response_id.map(str::trim) == Some(queued.as_str())
                || leaf.is_none()
                || !request_fact_exists
            {
                return Err(ConversationContentError::RequiresRebuild);
            }
            unresolved_parent_reference = None;
        }
        if independent && let Some(parent) = unresolved_parent_reference {
            // A new declared identity without a turn or body cannot resolve a
            // child or merge clusters. try_lock_membership locked this parent
            // before candidate selection and fenced the single unlinked fact.
            // A late publisher rechecks the duty under the same reference lock.
            let isolated_identity = leaf.is_none()
                && snapshot.is_none()
                && !enriching_identity
                && selected.is_none()
                && hints.turn_id.is_none()
                && hints
                    .session_id
                    .as_deref()
                    .is_some_and(|id| !id.trim().is_empty())
                && !parent.trim().is_empty()
                && upstream_response_id.map(str::trim) != Some(parent);
            if !isolated_identity {
                return Err(ConversationContentError::RequiresRebuild);
            }
        }
        let cluster_id = if let Some(existing) = &existing_identity {
            parse_uuid(existing.try_get("cluster_id")?)?
        } else if let Some(selection) = &selected {
            lock_selected_conversation_cluster_in_transaction(
                transaction,
                self.backend,
                &selection.observation_id,
            )
            .await?
        } else {
            let id = Uuid::now_v7();
            sqlx::query(
                "INSERT INTO conversation_clusters (id, tenant_id, principal_id, explicit_session_id, created_at, updated_at) VALUES ($1, $2, $3, $4, $5, $6)",
            )
            .bind(id.to_string())
            .bind(key.tenant_id.to_string())
            .bind(key.principal_id.to_string())
            .bind(hints.session_id.as_deref())
            .bind(now)
            .bind(now)
            .execute(&mut **transaction)
            .await?;
            id
        };

        let execution_metadata = hints.execution_metadata();
        let labels_json = serde_json::to_string(&hints.labels)
            .map_err(|_| AppError::internal("conversations_site_12"))?;

        if enriching_identity {
            sqlx::query(
                "UPDATE conversation_observations SET leaf_node_hash = $1, atom_hashes_json = $2 WHERE id = $3",
            )
            .bind(&leaf)
            .bind(&atom_hashes_json)
            .bind(observation_id.to_string())
            .execute(&mut **transaction)
            .await?;
        } else {
            let early_response = if independent
                && identity_only
                && let Some(response) = upstream_response_id
                && hints.parent_turn_id.as_deref() != Some(response)
            {
                independent_body::early_response(
                    transaction,
                    &tenant_id,
                    &principal_id,
                    &key_id,
                    response,
                )
                .await?
            } else {
                None
            };
            sqlx::query(
            "INSERT INTO conversation_observations (id, cluster_id, request_id, key_id, leaf_node_hash, atom_hashes_json, explicit_session_id, client_name, created_at, inference_version, turn_id, parent_turn_id, branch_id, compaction, session_name, trace_id, span_id, parent_span_id, agent_id, parent_agent_id, task_kind, labels_json, metadata_source, upstream_response_id) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, 2, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21, $22, $23)",
        )
        .bind(observation_id.to_string())
        .bind(cluster_id.to_string())
        .bind(request_id.to_string())
        .bind(key.key_id.to_string())
        .bind(leaf)
        .bind(atom_hashes_json)
        .bind(hints.session_id.as_deref())
        .bind(client_name)
        .bind(now)
        .bind(hints.turn_id.as_deref())
        .bind(hints.parent_turn_id.as_deref())
        .bind(hints.branch_id.as_deref())
        .bind(i64::from(hints.compaction))
        .bind(hints.session_name.as_deref())
        .bind(hints.trace_id.as_deref())
        .bind(hints.span_id.as_deref())
        .bind(hints.parent_span_id.as_deref())
        .bind(hints.agent_id.as_deref())
        .bind(hints.parent_agent_id.as_deref())
        .bind(hints.task_kind.as_deref())
        .bind(labels_json)
        .bind(execution_metadata.as_ref().map(|metadata| metadata.source.as_str()))
        .bind(early_response)
        .execute(&mut **transaction)
        .await?;
        }

        if let Some(parent_reference) = unresolved_parent_reference {
            sqlx::query(
                "INSERT INTO conversation_unresolved_explicit_parents (child_observation_id, tenant_id, principal_id, key_id, parent_reference, subagent, created_at) VALUES ($1, $2, $3, $4, $5, $6, $7) ON CONFLICT(child_observation_id) DO NOTHING",
            )
            .bind(observation_id.to_string())
            .bind(&tenant_id)
            .bind(&principal_id)
            .bind(&key_id)
            .bind(parent_reference)
            .bind(i64::from(hints.subagent))
            .bind(now)
            .execute(&mut **transaction)
            .await?;
        }

        let edge_selection = selected
            .filter(|selection| selection.write_edge)
            .or(candidate_selection);
        let mut candidate_edge_increment = i64::from(
            edge_selection
                .as_ref()
                .is_some_and(|selection| selection.relation == RelationKind::Candidate),
        );
        if let Some(selection) = edge_selection {
            let (from_observation_id, to_observation_id) = if selection.reverse_edge {
                (observation_id.to_string(), selection.observation_id)
            } else {
                (selection.observation_id, observation_id.to_string())
            };
            let inserted = sqlx::query(
                "INSERT INTO conversation_edges (id, cluster_id, from_observation_id, to_observation_id, relation_kind, confidence_millis, evidence_json, pinned, inference_version, created_at) SELECT $1, $2, $3, $4, $5, $6, $7, 0, 2, $8 WHERE NOT EXISTS (SELECT 1 FROM conversation_edges WHERE from_observation_id = $3 AND to_observation_id = $4 AND relation_kind = $5)",
            )
            .bind(Uuid::now_v7().to_string())
            .bind(cluster_id.to_string())
            .bind(from_observation_id)
            .bind(to_observation_id)
            .bind(relation_name(selection.relation))
            .bind(selection.confidence)
            .bind(serde_json::json!({
                "explicit_session": hints.session_id.is_some(),
                "explicit_parent": selection.direct_parent,
                "same_turn": selection.same_turn,
                "branch": hints.branch_id.is_some(),
                "compaction": hints.compaction,
                "subagent": hints.subagent && selection.direct_parent,
                "semantic_prefix": selection.semantic_prefix,
                "compaction_overlap": selection.compaction_overlap,
                "client_match": selection.client_match,
                "inference_version": 2
            }).to_string())
            .bind(now)
            .execute(&mut **transaction)
            .await?;
            candidate_edge_increment *= inserted.rows_affected() as i64;
        }
        // Body enrichment usually follows an identity write at the same
        // timestamp. Avoid rewriting both summary rows for an unchanged turn.
        sqlx::query("UPDATE conversation_clusters SET created_at = CASE WHEN created_at > $1 THEN $1 ELSE created_at END, updated_at = CASE WHEN updated_at < $1 THEN $1 ELSE updated_at END, explicit_session_id = COALESCE(explicit_session_id, $2)
            WHERE id = $3 AND (created_at > $1 OR updated_at < $1
                OR (explicit_session_id IS NULL AND $2 IS NOT NULL))")
            .bind(now)
            .bind(hints.session_id.as_deref())
            .bind(cluster_id.to_string())
            .execute(&mut **transaction)
            .await?;
        sqlx::query(
            "INSERT INTO conversation_key_clusters (key_id, cluster_id, explicit_session_id, updated_at, request_count, candidate_edge_count) VALUES ($1, $2, $3, $4, $6, $5) ON CONFLICT(key_id, cluster_id) DO UPDATE SET explicit_session_id = COALESCE(conversation_key_clusters.explicit_session_id, excluded.explicit_session_id), updated_at = CASE WHEN conversation_key_clusters.updated_at < excluded.updated_at THEN excluded.updated_at ELSE conversation_key_clusters.updated_at END, request_count = conversation_key_clusters.request_count + excluded.request_count, candidate_edge_count = conversation_key_clusters.candidate_edge_count + excluded.candidate_edge_count
            WHERE excluded.request_count <> 0 OR excluded.candidate_edge_count <> 0
               OR conversation_key_clusters.updated_at < excluded.updated_at
               OR (conversation_key_clusters.explicit_session_id IS NULL AND excluded.explicit_session_id IS NOT NULL)",
        )
        .bind(key.key_id.to_string())
        .bind(cluster_id.to_string())
        .bind(hints.session_id.as_deref())
        .bind(now)
        .bind(candidate_edge_increment)
        .bind(i64::from(!enriching_identity))
        .execute(&mut **transaction)
        .await?;
        if !enriching_identity
            && client_name != Some("session-title")
            && hints
                .session_name
                .as_deref()
                .is_none_or(|name| name.trim().is_empty())
        {
            enqueue_initial_session_title(transaction, key.tenant_id, key.key_id, cluster_id)
                .await?;
        }
        let mut pending_delta = None;
        if let Some(request_created_at) = request_created_at
            && !(independent && enriching_identity)
        {
            let attached = sqlx::query(
                "UPDATE request_records SET conversation_cluster_id = $1 WHERE id = $2 AND created_at = $3",
            )
                .bind(cluster_id.to_string())
                .bind(&request_id)
                .bind(request_created_at)
                .execute(&mut **transaction)
                .await?;
            let snapshot = sqlx::query("UPDATE terminal_projection_outbox SET session_id = $1 WHERE request_id = $2 AND created_at = $3")
                .bind(cluster_id.to_string()).bind(&request_id).bind(request_created_at).execute(&mut **transaction).await?;
            if attached.rows_affected() != 1 && snapshot.rows_affected() != 1 {
                return Err(AppError::internal("conversations_site_1").into());
            }
            if request_fact_exists && independent {
                // Independent writes cannot reconcile parents or merge
                // clusters. Freeze the updated fact in history before taking
                // any hot session aggregate locks.
                pending_delta =
                    super::super::session_rollup::move_request_membership_with_stats_gate_held(
                        transaction,
                        parse_uuid(request_id.clone())?,
                    )
                    .await?;
            } else if request_fact_exists
                && let super::super::session_rollup::SessionProjection::RequiresRebuild =
                    reclassify_request_session_in_transaction(
                        transaction,
                        parse_uuid(request_id.clone())?,
                        true,
                    )
                    .await?
            {
                return Err(ConversationContentError::RequiresRebuild);
            }
        }
        if !independent && let Some(turn_id) = hints.turn_id.as_deref() {
            reconcile_unresolved_explicit_parents_in_transaction(
                transaction,
                self.backend,
                &observation_id.to_string(),
                turn_id,
            )
            .await?;
        }
        Ok((cluster_id, pending_delta))
    }

    pub async fn attach_conversation_upstream_response(
        &self,
        request_id: Uuid,
        upstream_response_id: &str,
    ) -> Result<(), AppError> {
        let mut transaction = self.begin_write_transaction().await?;
        // Resolving response references may merge and replace session aggregates.
        lock_request_stats_rebuild_in_transaction(&mut transaction).await?;
        attach_conversation_upstream_response_in_transaction(
            &mut transaction,
            self.backend,
            request_id,
            upstream_response_id,
        )
        .await?;
        super::super::history_immutable_outbox::capture_request_in_transaction(
            &mut transaction,
            &request_id.to_string(),
        )
        .await?;
        transaction.commit().await?;
        Ok(())
    }

    pub async fn conversation_clusters(
        &self,
        key_id: Uuid,
        filter: ConversationListFilter,
    ) -> Result<Vec<ConversationClusterView>, AppError> {
        let limit = filter.limit;
        let key_id = key_id.to_string();
        let rows = if let (Some(before_updated_at), Some(before_cluster_id)) =
            (filter.before_updated_at, filter.before_cluster_id)
        {
            sqlx::query(
                "SELECT p.cluster_id AS id, p.explicit_session_id, p.updated_at, p.request_count, p.candidate_edge_count FROM conversation_key_clusters p WHERE p.key_id = $1 AND (p.updated_at < $2 OR (p.updated_at = $2 AND p.cluster_id < $3)) ORDER BY p.updated_at DESC, p.cluster_id DESC LIMIT $4",
            )
            .bind(&key_id)
            .bind(before_updated_at)
            .bind(before_cluster_id.to_string())
            .bind(limit)
            .fetch_all(&self.pool)
            .await?
        } else {
            sqlx::query(
                "SELECT p.cluster_id AS id, p.explicit_session_id, p.updated_at, p.request_count, p.candidate_edge_count FROM conversation_key_clusters p WHERE p.key_id = $1 ORDER BY p.updated_at DESC, p.cluster_id DESC LIMIT $2",
            )
            .bind(&key_id)
            .bind(limit)
            .fetch_all(&self.pool)
            .await?
        };
        rows.into_iter()
            .map(|row| {
                Ok(ConversationClusterView {
                    cluster_id: parse_uuid(row.try_get("id")?)?,
                    explicit_session_id: row.try_get("explicit_session_id")?,
                    updated_at: row.try_get("updated_at")?,
                    request_count: row.try_get("request_count")?,
                    candidate_edge_count: row.try_get("candidate_edge_count")?,
                })
            })
            .collect()
    }

    pub async fn conversation_cluster_detail(
        &self,
        key_id: Uuid,
        cluster_id: Uuid,
        filter: ConversationDetailFilter,
    ) -> Result<ConversationClusterDetail, AppError> {
        let key_id = key_id.to_string();
        let cluster_id = cluster_id.to_string();
        let cluster_row = sqlx::query(
            "SELECT p.cluster_id AS id, p.explicit_session_id, p.updated_at, p.request_count, p.candidate_edge_count FROM conversation_key_clusters p WHERE p.key_id = $1 AND p.cluster_id = $2",
        )
        .bind(&key_id)
        .bind(&cluster_id)
        .fetch_optional(&self.pool)
        .await?
        .ok_or(AppError::NotFound)?;
        let cluster = ConversationClusterView {
            cluster_id: parse_uuid(cluster_row.try_get("id")?)?,
            explicit_session_id: cluster_row.try_get("explicit_session_id")?,
            updated_at: cluster_row.try_get("updated_at")?,
            request_count: cluster_row.try_get("request_count")?,
            candidate_edge_count: cluster_row.try_get("candidate_edge_count")?,
        };
        let limit = filter.limit;
        // Bound each ordered source before touching archive spools. Applying
        // only the outer LIMIT makes large sessions hash-join the entire spool
        // tables and sort the complete history just to display one page.
        // Keep the cursor inside both sources as well as on the merged page.
        let mut requests = if let Some(client) = self.history_reader().await? {
            client
                .conversation_requests(
                    self.history_key_scope(parse_uuid(key_id.clone())?).await?,
                    &cluster_id,
                    &filter,
                )
                .await?
        } else {
            let request_rows = if let (Some(before_created_at), Some(before_request_id)) =
                (filter.before_created_at, filter.before_request_id)
            {
                sqlx::query(
                "SELECT requests.*, observation.session_name, observation.trace_id, observation.span_id, observation.parent_span_id, observation.agent_id, observation.parent_agent_id, observation.task_kind, observation.labels_json, observation.metadata_source, observation.explicit_session_id, observation.turn_id, observation.parent_turn_id, observation.upstream_response_id, observation.branch_id, observation.compaction, observation.client_name FROM (SELECT r.id, r.created_at, r.completed_at, CAST(NULL AS BIGINT) AS source_completed_at, r.protocol, r.model, r.upstream_model, r.upstream_account_id, r.model_route_id AS route_id, r.status_code, r.duration_ms, r.first_output_ms, r.generation_duration_ms, r.usage_basis, r.input_tokens, r.cached_input_tokens, r.cache_write_tokens, r.output_tokens, r.billed_units, r.billing_unit, r.cost_micros, r.currency, r.error_code, r.terminal_cause_code, r.in_flight_stage, CASE WHEN request_spool.state = 'uploading' OR spool.state = 'uploading' THEN 'uploading' WHEN request_spool.state = 'pending' OR spool.state = 'pending' THEN 'pending' WHEN request_spool.state = 'capturing' OR spool.state = 'capturing' OR r.completed_at IS NULL THEN 'capturing' WHEN request_spool.state = 'gap' OR spool.state = 'gap' OR r.request_object LIKE 'gap://%' OR r.response_object IS NULL OR r.response_object LIKE 'gap://%' THEN 'gap' ELSE 'bound' END AS archive_state, 'live' AS source_kind, 'native' AS provenance_kind, CAST(0 AS BIGINT) AS unlinked, NULL AS archive_source, NULL AS external_request_id, r.conversation_cluster_id AS session_id, 'confirmed' AS session_association FROM (SELECT * FROM request_records WHERE key_id = $1 AND conversation_cluster_id = $2 AND (created_at < $3 OR (created_at = $3 AND id < $4)) ORDER BY created_at DESC, id DESC LIMIT $5) r LEFT JOIN request_archive_spools request_spool ON request_spool.request_id = r.id AND request_spool.tenant_id = r.tenant_id AND request_spool.reservation_id = r.reservation_id LEFT JOIN response_archive_spools spool ON spool.request_id = r.id AND spool.tenant_id = r.tenant_id AND spool.reservation_id = r.reservation_id WHERE r.key_id = $1 AND r.conversation_cluster_id = $2 UNION ALL SELECT archive_request_id AS id, source_started_at AS created_at, CAST(NULL AS BIGINT) AS completed_at, source_completed_at, protocol, model, CAST(NULL AS TEXT) AS upstream_model, CAST(NULL AS TEXT) AS upstream_account_id, CAST(NULL AS TEXT) AS route_id, status_code, duration_ms, CAST(NULL AS BIGINT) AS first_output_ms, CAST(NULL AS BIGINT) AS generation_duration_ms, CAST(NULL AS TEXT) AS usage_basis, input_tokens, CAST(0 AS BIGINT) AS cached_input_tokens, CAST(0 AS BIGINT) AS cache_write_tokens, output_tokens, CAST(0 AS BIGINT) AS billed_units, CAST(NULL AS TEXT) AS billing_unit, CAST(0 AS BIGINT) AS cost_micros, NULL AS currency, error_code, CAST(NULL AS TEXT) AS terminal_cause_code, CAST(NULL AS TEXT) AS in_flight_stage, CASE WHEN request_object IS NULL OR request_object LIKE 'gap://%' OR response_object IS NULL OR response_object LIKE 'gap://%' THEN 'gap' ELSE 'bound' END AS archive_state, 'session_archive' AS source_kind, 'archive_unlinked' AS provenance_kind, CAST(1 AS BIGINT) AS unlinked, source AS archive_source, external_request_id, conversation_cluster_id AS session_id, 'unlinked' AS session_association FROM (SELECT * FROM session_archive_unlinked_requests WHERE key_id = $1 AND conversation_cluster_id = $2 AND (source_started_at < $3 OR (source_started_at = $3 AND archive_request_id < $4)) ORDER BY source_started_at DESC, archive_request_id DESC LIMIT $5) archive_page) requests LEFT JOIN conversation_observations observation ON observation.request_id = requests.id AND observation.key_id = $1 AND observation.cluster_id = requests.session_id WHERE requests.created_at < $3 OR (requests.created_at = $3 AND requests.id < $4) ORDER BY requests.created_at DESC, requests.id DESC LIMIT $5",
            )
            .bind(&key_id)
            .bind(&cluster_id)
            .bind(before_created_at)
            .bind(before_request_id.to_string())
            .bind(limit + 1)
            .fetch_all(&self.pool)
            .await?
            } else {
                sqlx::query(
                "SELECT requests.*, observation.session_name, observation.trace_id, observation.span_id, observation.parent_span_id, observation.agent_id, observation.parent_agent_id, observation.task_kind, observation.labels_json, observation.metadata_source, observation.explicit_session_id, observation.turn_id, observation.parent_turn_id, observation.upstream_response_id, observation.branch_id, observation.compaction, observation.client_name FROM (SELECT r.id, r.created_at, r.completed_at, CAST(NULL AS BIGINT) AS source_completed_at, r.protocol, r.model, r.upstream_model, r.upstream_account_id, r.model_route_id AS route_id, r.status_code, r.duration_ms, r.first_output_ms, r.generation_duration_ms, r.usage_basis, r.input_tokens, r.cached_input_tokens, r.cache_write_tokens, r.output_tokens, r.billed_units, r.billing_unit, r.cost_micros, r.currency, r.error_code, r.terminal_cause_code, r.in_flight_stage, CASE WHEN request_spool.state = 'uploading' OR spool.state = 'uploading' THEN 'uploading' WHEN request_spool.state = 'pending' OR spool.state = 'pending' THEN 'pending' WHEN request_spool.state = 'capturing' OR spool.state = 'capturing' OR r.completed_at IS NULL THEN 'capturing' WHEN request_spool.state = 'gap' OR spool.state = 'gap' OR r.request_object LIKE 'gap://%' OR r.response_object IS NULL OR r.response_object LIKE 'gap://%' THEN 'gap' ELSE 'bound' END AS archive_state, 'live' AS source_kind, 'native' AS provenance_kind, CAST(0 AS BIGINT) AS unlinked, NULL AS archive_source, NULL AS external_request_id, r.conversation_cluster_id AS session_id, 'confirmed' AS session_association FROM (SELECT * FROM request_records WHERE key_id = $1 AND conversation_cluster_id = $2 ORDER BY created_at DESC, id DESC LIMIT $3) r LEFT JOIN request_archive_spools request_spool ON request_spool.request_id = r.id AND request_spool.tenant_id = r.tenant_id AND request_spool.reservation_id = r.reservation_id LEFT JOIN response_archive_spools spool ON spool.request_id = r.id AND spool.tenant_id = r.tenant_id AND spool.reservation_id = r.reservation_id WHERE r.key_id = $1 AND r.conversation_cluster_id = $2 UNION ALL SELECT archive_request_id AS id, source_started_at AS created_at, CAST(NULL AS BIGINT) AS completed_at, source_completed_at, protocol, model, CAST(NULL AS TEXT) AS upstream_model, CAST(NULL AS TEXT) AS upstream_account_id, CAST(NULL AS TEXT) AS route_id, status_code, duration_ms, CAST(NULL AS BIGINT) AS first_output_ms, CAST(NULL AS BIGINT) AS generation_duration_ms, CAST(NULL AS TEXT) AS usage_basis, input_tokens, CAST(0 AS BIGINT) AS cached_input_tokens, CAST(0 AS BIGINT) AS cache_write_tokens, output_tokens, CAST(0 AS BIGINT) AS billed_units, CAST(NULL AS TEXT) AS billing_unit, CAST(0 AS BIGINT) AS cost_micros, NULL AS currency, error_code, CAST(NULL AS TEXT) AS terminal_cause_code, CAST(NULL AS TEXT) AS in_flight_stage, CASE WHEN request_object IS NULL OR request_object LIKE 'gap://%' OR response_object IS NULL OR response_object LIKE 'gap://%' THEN 'gap' ELSE 'bound' END AS archive_state, 'session_archive' AS source_kind, 'archive_unlinked' AS provenance_kind, CAST(1 AS BIGINT) AS unlinked, source AS archive_source, external_request_id, conversation_cluster_id AS session_id, 'unlinked' AS session_association FROM (SELECT * FROM session_archive_unlinked_requests WHERE key_id = $1 AND conversation_cluster_id = $2 ORDER BY source_started_at DESC, archive_request_id DESC LIMIT $3) archive_page) requests LEFT JOIN conversation_observations observation ON observation.request_id = requests.id AND observation.key_id = $1 AND observation.cluster_id = requests.session_id ORDER BY requests.created_at DESC, requests.id DESC LIMIT $3",
            )
            .bind(&key_id)
            .bind(&cluster_id)
            .bind(limit + 1)
            .fetch_all(&self.pool)
            .await?
            };
            conversation_request_views(request_rows)?
        };
        let has_more = requests.len() > limit as usize;
        if has_more {
            requests.truncate(limit as usize);
        }
        let next_cursor = has_more.then(|| {
            let oldest = requests
                .last()
                .expect("a page with another row has at least one returned request");
            ConversationCursor {
                before_created_at: oldest.request.created_at,
                before_request_id: oldest.request.request_id,
            }
        });
        let page_request_ids: Vec<String> = requests
            .iter()
            .map(|request| request.request.request_id.to_string())
            .collect();
        requests.reverse();

        let edge_limit = limit * 2;
        let edge_rows = if page_request_ids.is_empty() {
            Vec::new()
        } else {
            let request_ids_json = serde_json::to_string(&page_request_ids)
                .map_err(|_| AppError::internal("conversations_site_13"))?;
            let query = match self.backend {
                DatabaseBackend::PostgreSql => {
                    "SELECT source_o.request_id AS from_request_id, target_o.request_id AS to_request_id, e.relation_kind, e.confidence_millis, e.evidence_json FROM conversation_edges e JOIN conversation_observations target_o ON target_o.id = e.to_observation_id LEFT JOIN conversation_observations source_o ON source_o.id = e.from_observation_id WHERE e.cluster_id = $1 AND target_o.key_id = $2 AND (source_o.key_id = $3 OR source_o.id IS NULL) AND target_o.request_id IN (SELECT jsonb_array_elements_text(CAST($4 AS JSONB))) ORDER BY target_o.created_at ASC, target_o.id ASC, e.id ASC LIMIT $5"
                }
                DatabaseBackend::Sqlite => {
                    "SELECT source_o.request_id AS from_request_id, target_o.request_id AS to_request_id, e.relation_kind, e.confidence_millis, e.evidence_json FROM conversation_edges e JOIN conversation_observations target_o ON target_o.id = e.to_observation_id LEFT JOIN conversation_observations source_o ON source_o.id = e.from_observation_id WHERE e.cluster_id = $1 AND target_o.key_id = $2 AND (source_o.key_id = $3 OR source_o.id IS NULL) AND target_o.request_id IN (SELECT value FROM json_each($4)) ORDER BY target_o.created_at ASC, target_o.id ASC, e.id ASC LIMIT $5"
                }
            };
            sqlx::query(query)
                .bind(&cluster_id)
                .bind(&key_id)
                .bind(&key_id)
                .bind(request_ids_json)
                .bind(edge_limit + 1)
                .fetch_all(&self.pool)
                .await?
        };
        let mut edges = edge_rows
            .into_iter()
            .map(|row| {
                let from_request_id: Option<String> = row.try_get("from_request_id")?;
                let evidence: String = row.try_get("evidence_json")?;
                let confidence: i64 = row.try_get("confidence_millis")?;
                Ok(ConversationEdgeView {
                    from_request_id: from_request_id.map(parse_uuid).transpose()?,
                    to_request_id: parse_uuid(row.try_get("to_request_id")?)?,
                    relation: row.try_get("relation_kind")?,
                    confidence: confidence as f64 / 1_000.0,
                    evidence: serde_json::from_str(&evidence).unwrap_or(serde_json::Value::Null),
                })
            })
            .collect::<Result<Vec<_>, AppError>>()?;
        let edges_truncated = edges.len() > edge_limit as usize;
        if edges_truncated {
            edges.truncate(edge_limit as usize);
        }
        Ok(ConversationClusterDetail {
            cluster,
            requests,
            edges,
            has_more,
            next_cursor,
            edges_truncated,
        })
    }
}

fn sessions_conflict(hints: &ConversationHints, candidate: Option<&str>) -> bool {
    matches!((hints.session_id.as_deref(), candidate), (Some(a), Some(b)) if a != b)
}

#[allow(clippy::too_many_arguments)]
async fn fetch_conversation_candidates(
    transaction: &mut Transaction<'_, Any>,
    tenant_id: &str,
    principal_id: &str,
    key_id: &str,
    hints: &ConversationHints,
    has_semantic_leaf: bool,
    observed_at: i64,
    excluded_request_id: &str,
) -> Result<Vec<AnyRow>, AppError> {
    let structured_candidate = fetch_structured_conversation_candidate(
        transaction,
        tenant_id,
        principal_id,
        key_id,
        hints,
        (observed_at, excluded_request_id, has_semantic_leaf),
    )
    .await?;
    let candidates = if let Some(candidate) = structured_candidate {
        vec![candidate]
    } else if hints.parent_turn_id.is_some() {
        // A declared parent is authoritative. If it is not committed yet,
        // keep this observation isolated and durable for reconciliation
        // instead of attaching it to an unrelated semantic candidate.
        Vec::new()
    } else {
        let recent = sqlx::query(
                "SELECT o.id, o.cluster_id, o.atom_hashes_json, o.leaf_node_hash, o.explicit_session_id, o.turn_id, o.upstream_response_id, o.branch_id, o.client_name, o.created_at FROM conversation_observations o JOIN conversation_clusters c ON c.id = o.cluster_id WHERE c.tenant_id = $1 AND c.principal_id = $2 AND o.key_id = $3 AND o.created_at <= $4 AND o.request_id <> $5 ORDER BY o.created_at DESC LIMIT 50",
            )
            .bind(tenant_id)
            .bind(principal_id)
            .bind(key_id)
            .bind(observed_at)
            .bind(excluded_request_id)
            .fetch_all(&mut **transaction)
            .await?;
        // Never push this predicate below LIMIT: an older observation must
        // not enter the inference window. Without a leaf only a structured
        // match can contribute, including one committed between the reads.
        // Anonymous semantic candidates remain eligible across turns.
        let mut eligible = Vec::with_capacity(recent.len());
        for row in recent {
            let session: Option<String> = row.try_get("explicit_session_id")?;
            let turn: Option<String> = row.try_get("turn_id")?;
            if (has_semantic_leaf && !sessions_conflict(hints, session.as_deref()))
                || (hints.turn_id.is_some() && hints.turn_id == turn)
                || (hints.session_id.is_some() && hints.session_id == session)
            {
                eligible.push(row);
            }
        }
        eligible
    };

    Ok(candidates)
}

async fn fetch_structured_conversation_candidate(
    transaction: &mut Transaction<'_, Any>,
    tenant_id: &str,
    principal_id: &str,
    key_id: &str,
    hints: &ConversationHints,
    (observed_at, excluded_request_id, has_semantic_leaf): (i64, &str, bool),
) -> Result<Option<AnyRow>, AppError> {
    if let Some(parent_turn_id) = hints.parent_turn_id.as_deref() {
        let by_turn = sqlx::query(
            "SELECT o.id, o.cluster_id, o.atom_hashes_json, o.leaf_node_hash, o.explicit_session_id, o.turn_id, o.upstream_response_id, o.branch_id, o.client_name, o.created_at FROM conversation_observations o JOIN conversation_clusters c ON c.id = o.cluster_id WHERE c.tenant_id = $1 AND c.principal_id = $2 AND o.key_id = $3 AND o.turn_id = $4 AND o.request_id <> $5 ORDER BY o.created_at DESC LIMIT 1",
        )
        .bind(tenant_id)
        .bind(principal_id)
        .bind(key_id)
        .bind(parent_turn_id)
        .bind(excluded_request_id)
        .fetch_optional(&mut **transaction)
        .await?;
        let by_response = sqlx::query(
            "SELECT o.id, o.cluster_id, o.atom_hashes_json, o.leaf_node_hash, o.explicit_session_id, o.turn_id, o.upstream_response_id, o.branch_id, o.client_name, o.created_at FROM conversation_observations o JOIN conversation_clusters c ON c.id = o.cluster_id WHERE c.tenant_id = $1 AND c.principal_id = $2 AND o.key_id = $3 AND o.upstream_response_id = $4 AND o.request_id <> $5 ORDER BY o.created_at DESC LIMIT 1",
        )
        .bind(tenant_id)
        .bind(principal_id)
        .bind(key_id)
        .bind(parent_turn_id)
        .bind(excluded_request_id)
        .fetch_optional(&mut **transaction)
        .await?;
        return newest_conversation_candidate(by_turn, by_response);
    }

    if let Some(turn_id) = hints.turn_id.as_deref() {
        let candidate = sqlx::query(
            "SELECT o.id, o.cluster_id, o.atom_hashes_json, o.leaf_node_hash, o.explicit_session_id, o.turn_id, o.upstream_response_id, o.branch_id, o.client_name, o.created_at FROM conversation_observations o JOIN conversation_clusters c ON c.id = o.cluster_id WHERE c.tenant_id = $1 AND c.principal_id = $2 AND o.key_id = $3 AND o.turn_id = $4 AND o.created_at <= $5 AND o.request_id <> $6 ORDER BY o.created_at DESC LIMIT 1",
        )
        .bind(tenant_id)
        .bind(principal_id)
        .bind(key_id)
        .bind(turn_id)
        .bind(observed_at)
        .bind(excluded_request_id)
        .fetch_optional(&mut **transaction)
        .await?;
        if candidate.is_some() {
            return Ok(candidate);
        }
    }

    if let Some(session_id) = hints.session_id.as_deref() {
        // Prefer the previous observation, retaining the indexed LIMIT for both
        // directions. Imports order by observation, native requests by admission.
        // Prepare the path for either order; only the locked selection writes an edge.
        for comparison in ["<=", ">"] {
            let sql = format!(
                "WITH candidate AS (
                    SELECT o.id, o.request_id, o.cluster_id, o.atom_hashes_json, o.leaf_node_hash,
                           o.explicit_session_id, o.turn_id, o.parent_turn_id, o.compaction,
                           o.upstream_response_id, o.branch_id, o.client_name, o.created_at
                    FROM conversation_observations o JOIN conversation_clusters c ON c.id=o.cluster_id
                    WHERE c.tenant_id=$1 AND c.principal_id=$2 AND o.key_id=$3
                      AND o.explicit_session_id=$4 AND o.created_at {comparison} $5 AND o.request_id<>$6
                    ORDER BY o.created_at DESC LIMIT 1
                 )
                 SELECT o.*, CASE WHEN $7 AND o.leaf_node_hash IS NOT NULL AND o.parent_turn_id IS NULL
                     AND o.compaction=0 AND (o.created_at > $5 OR COALESCE(
                         (SELECT created_at FROM request_record_locators WHERE id=o.request_id),
                         (SELECT created_at FROM terminal_projection_outbox WHERE request_id=o.request_id),o.created_at)
                     > COALESCE((SELECT created_at FROM request_record_locators WHERE id=$6),
                         (SELECT created_at FROM terminal_projection_outbox WHERE request_id=$6),$5))
                   THEN (SELECT depth FROM context_nodes WHERE tenant_id=$1 AND node_hash=o.leaf_node_hash)
                   END AS reverse_depth FROM candidate o"
            );
            let candidate = sqlx::query(sqlx::AssertSqlSafe(sql))
                .bind(tenant_id)
                .bind(principal_id)
                .bind(key_id)
                .bind(session_id)
                .bind(observed_at)
                .bind(excluded_request_id)
                .bind(has_semantic_leaf)
                .fetch_optional(&mut **transaction)
                .await?;
            if candidate.is_some() {
                return Ok(candidate);
            }
        }
    }

    Ok(None)
}

fn newest_conversation_candidate(
    left: Option<AnyRow>,
    right: Option<AnyRow>,
) -> Result<Option<AnyRow>, AppError> {
    match (left, right) {
        (Some(left), Some(right)) => {
            let left_created_at: i64 = left.try_get("created_at")?;
            let right_created_at: i64 = right.try_get("created_at")?;
            Ok(Some(if left_created_at >= right_created_at {
                left
            } else {
                right
            }))
        }
        (left @ Some(_), None) => Ok(left),
        (None, right @ Some(_)) => Ok(right),
        (None, None) => Ok(None),
    }
}

async fn finish_session_delta(
    transaction: &mut Transaction<'_, Any>,
    pending_delta: Option<RequestSessionDelta>,
) -> Result<(), ConversationContentError> {
    if let Some(delta) = pending_delta
        && let SessionProjection::RequiresRebuild =
            apply_session_delta_in_transaction(transaction, delta, false).await?
    {
        return Err(ConversationContentError::RequiresRebuild);
    }
    Ok(())
}

pub(super) async fn emit_conversation_projected_event_in_transaction(
    transaction: &mut Transaction<'_, Any>,
    (request_id, locked_native_at): (Uuid, Option<i64>),
    tenant_id: Uuid,
    key_id: Uuid,
    deferred_events: bool,
    pending_delta: Option<RequestSessionDelta>,
) -> Result<ArchiveWriteOutcome, ConversationContentError> {
    // Take the cursor timestamp only after semantic content storage and the
    // outbox acknowledgement have succeeded. Reusing the projector's lease
    // timestamp would let a live cursor advance past this still-uncommitted
    // event while the more expensive archive writes are running.
    let request_id = request_id.to_string();
    let tenant_id = tenant_id.to_string();
    let key_id = key_id.to_string();
    let pending_started =
        super::lifecycle::prepare_pending_started_in_transaction(transaction, &request_id, true)
            .await?;
    super::super::history_immutable_outbox::capture_request_in_transaction(
        transaction,
        &request_id,
    )
    .await?;
    let draft_cursor = crate::db::RequestEventCursor {
        event_id: Uuid::nil().to_string(),
        event_at: unix_millis(),
    };
    let draft = projected_event_draft(
        transaction,
        &draft_cursor,
        &request_id,
        &tenant_id,
        &key_id,
        locked_native_at,
    )
    .await?;
    let prepared = match draft {
        Some(draft) => Some(draft.prepare(transaction).await?),
        None => None,
    };
    // Keep the hot unlinked row out of receipt, history and event preparation.
    // As with terminal writers, aggregates must still precede the event cursor.
    finish_session_delta(transaction, pending_delta).await?;
    if deferred_events {
        if !super::lifecycle::try_request_event_cursor(transaction).await? {
            return Ok(ArchiveWriteOutcome::CursorBusy);
        }
        if !super::terminal_stats_write::terminal_events_are_delivered_in_transaction(
            transaction,
            &request_id,
            true,
        )
        .await?
        {
            return Ok(ArchiveWriteOutcome::Deferred("terminal_events_pending"));
        }
    }
    let (_, inserted) = crate::db::history_immutable_outbox::PreparedEventCapture::publish_pair(
        transaction,
        pending_started,
        prepared,
        unix_millis(),
        unix_millis(),
    )
    .await?;
    if inserted != 1 {
        return Err(AppError::internal(
            "conversations_emit_conversation_projected_event_in_transaction_1",
        )
        .into());
    }

    Ok(ArchiveWriteOutcome::Projected)
}

async fn projected_event_draft(
    transaction: &mut Transaction<'_, Any>,
    cursor: &crate::db::RequestEventCursor,
    request_id: &str,
    tenant_id: &str,
    key_id: &str,
    locked_native_at: Option<i64>,
) -> Result<Option<crate::db::history_immutable_outbox::EventDraft>, AppError> {
    const NATIVE: &str = r#"SELECT CAST($1 AS TEXT) AS event_id, CAST(r.tenant_id AS TEXT) AS tenant_id, CAST(r.key_id AS TEXT) AS key_id, CAST(r.id AS TEXT) AS request_id, CAST($2 AS BIGINT) AS event_at, CAST('projected' AS TEXT) AS event_kind, CAST(r.protocol AS TEXT) AS protocol, CAST(r.model AS TEXT) AS model, CAST(COALESCE(o.status_code, r.status_code) AS BIGINT) AS status_code, CAST(COALESCE(o.duration_ms, r.duration_ms) AS BIGINT) AS duration_ms, CAST(r.input_tokens AS BIGINT) AS input_tokens, CAST(r.output_tokens AS BIGINT) AS output_tokens, CAST(r.cost_micros AS BIGINT) AS cost_micros, CAST(CASE WHEN o.request_id IS NOT NULL THEN o.error_code ELSE r.error_code END AS TEXT) AS error_code
             FROM request_records r
             LEFT JOIN proxy_operational_terminals o
               ON o.request_id = r.id AND o.request_created_at = r.created_at
              AND o.tenant_id = r.tenant_id AND o.key_id = r.key_id
              AND o.reservation_id = r.reservation_id
            WHERE r.id = $3 AND r.tenant_id = $4 AND r.key_id = $5
              AND (r.completed_at IS NOT NULL OR o.request_id IS NOT NULL)"#;
    const FALLBACK: &str = r#"
            UNION ALL SELECT CAST($1 AS TEXT) AS event_id, CAST(tenant_id AS TEXT) AS tenant_id, CAST(key_id AS TEXT) AS key_id, CAST(request_id AS TEXT) AS request_id, CAST($2 AS BIGINT) AS event_at, CAST('projected' AS TEXT) AS event_kind, CAST(protocol AS TEXT) AS protocol, CAST(model AS TEXT) AS model, CAST(status_code AS BIGINT) AS status_code, CAST(duration_ms AS BIGINT) AS duration_ms, CAST(input_tokens AS BIGINT) AS input_tokens, CAST(output_tokens AS BIGINT) AS output_tokens, CAST(cost_micros AS BIGINT) AS cost_micros, CAST(NULLIF(error_code, '') AS TEXT) AS error_code
             FROM terminal_projection_outbox
            WHERE request_id = $3 AND tenant_id = $4 AND key_id = $5
              AND NOT EXISTS (SELECT 1 FROM request_records WHERE id = $3)"#;
    // FOR UPDATE OF p,r,t makes the fallback's NOT EXISTS false until commit.
    // Other writers must still check *all* days before using a retained terminal.
    let sql = match locked_native_at {
        Some(at) => format!(
            "{NATIVE} AND r.created_at = $6{}",
            Database::native_day_guard(at)
        ),
        None => format!("{NATIVE}{FALLBACK}"),
    };
    let mut query = sqlx::query(sqlx::AssertSqlSafe(sql))
        .bind(&cursor.event_id)
        .bind(cursor.event_at)
        .bind(request_id)
        .bind(tenant_id)
        .bind(key_id);
    if let Some(at) = locked_native_at {
        query = query.bind(at);
    }
    let row = query.fetch_optional(&mut **transaction).await?;
    row.as_ref()
        .map(crate::db::history_immutable_outbox::EventDraft::from_row)
        .transpose()
}

fn ordered_references<'a>(references: &[Option<&'a str>]) -> Vec<&'a str> {
    let mut references = references.iter().copied().flatten().collect::<Vec<_>>();
    references.sort_unstable();
    references.dedup();
    references
}

async fn lock_conversation_references_in_transaction(
    transaction: &mut Transaction<'_, Any>,
    backend: DatabaseBackend,
    tenant_id: &str,
    principal_id: &str,
    key_id: &str,
    references: &[Option<&str>],
) -> Result<(), AppError> {
    if matches!(backend, DatabaseBackend::PostgreSql) {
        for reference in ordered_references(references) {
            sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, $2))")
                .bind(format!("{tenant_id}:{principal_id}:{key_id}:{reference}"))
                .bind(CONVERSATION_REFERENCE_LOCK_SEED)
                .execute(&mut **transaction)
                .await?;
        }
    }
    Ok(())
}

async fn lock_selected_conversation_cluster_in_transaction(
    transaction: &mut Transaction<'_, Any>,
    backend: DatabaseBackend,
    observation_id: &str,
) -> Result<Uuid, AppError> {
    let statement = if matches!(backend, DatabaseBackend::PostgreSql) {
        "SELECT c.id FROM conversation_observations o JOIN conversation_clusters c ON c.id = o.cluster_id WHERE o.id = $1 FOR UPDATE OF o, c"
    } else {
        "SELECT c.id FROM conversation_observations o JOIN conversation_clusters c ON c.id = o.cluster_id WHERE o.id = $1"
    };
    let cluster_id: String = sqlx::query_scalar(statement)
        .bind(observation_id)
        .fetch_one(&mut **transaction)
        .await?;
    parse_uuid(cluster_id)
}

async fn lock_reconciliation_clusters_in_transaction(
    transaction: &mut Transaction<'_, Any>,
    backend: DatabaseBackend,
    parent_observation_id: &str,
    child_observation_id: &str,
) -> Result<(String, String), AppError> {
    let target = lock_selected_conversation_cluster_in_transaction(
        transaction,
        backend,
        parent_observation_id,
    )
    .await?
    .to_string();
    let source = lock_selected_conversation_cluster_in_transaction(
        transaction,
        backend,
        child_observation_id,
    )
    .await?
    .to_string();
    Ok((target, source))
}

async fn merge_conversation_clusters_in_transaction(
    transaction: &mut Transaction<'_, Any>,
    backend: DatabaseBackend,
    tenant_id: &str,
    principal_id: &str,
    key_id: &str,
    parent_observation_id: &str,
    child_observation_id: &str,
) -> Result<String, AppError> {
    // An unresolved explicit-parent observation is born in a fresh cluster,
    // so no other reconciliation can use its source in the opposite direction.
    // Normal descendants lock that source row before insertion; locking target
    // then source therefore either moves them too or waits for their commit.
    let (target_cluster_id, source_cluster_id) = lock_reconciliation_clusters_in_transaction(
        transaction,
        backend,
        parent_observation_id,
        child_observation_id,
    )
    .await?;
    let owned_clusters: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM conversation_clusters WHERE (id = $1 OR id = $2) AND tenant_id = $3 AND principal_id = $4",
    )
    .bind(&target_cluster_id)
    .bind(&source_cluster_id)
    .bind(tenant_id)
    .bind(principal_id)
    .fetch_one(&mut **transaction)
    .await?;
    let expected = if target_cluster_id == source_cluster_id {
        1
    } else {
        2
    };
    if owned_clusters != expected {
        return Err(AppError::NotFound);
    }
    if target_cluster_id == source_cluster_id {
        return Ok(target_cluster_id);
    }

    let source_fields = sqlx::query(
        "SELECT explicit_session_id, updated_at, request_count, candidate_edge_count FROM conversation_key_clusters WHERE key_id = $1 AND cluster_id = $2",
    )
    .bind(key_id)
    .bind(&source_cluster_id)
    .fetch_one(&mut **transaction)
    .await?;
    let source_explicit_session_id: Option<String> =
        source_fields.try_get("explicit_session_id")?;
    let source_updated_at: i64 = source_fields.try_get("updated_at")?;
    let source_request_count: i64 = source_fields.try_get("request_count")?;
    let source_candidate_edge_count: i64 = source_fields.try_get("candidate_edge_count")?;
    let target_fields = sqlx::query(
        "UPDATE conversation_key_clusters SET explicit_session_id = COALESCE(explicit_session_id, $1), updated_at = CASE WHEN updated_at < $2 THEN $2 ELSE updated_at END, request_count = request_count + $3, candidate_edge_count = candidate_edge_count + $4 WHERE key_id = $5 AND cluster_id = $6",
    )
    .bind(source_explicit_session_id.as_deref())
    .bind(source_updated_at)
    .bind(source_request_count)
    .bind(source_candidate_edge_count)
    .bind(key_id)
    .bind(&target_cluster_id)
    .execute(&mut **transaction)
    .await?;
    if target_fields.rows_affected() != 1 {
        return Err(AppError::internal(
            "conversations_merge_conversation_clusters_in_transaction_1",
        ));
    }

    // Migration 0031 intentionally retained inert historical cross-key edges.
    // Move only edges whose endpoints both belong to this stable key; foreign
    // evidence remains attached to the legacy source cluster.
    sqlx::query(
        "UPDATE conversation_edges SET cluster_id = $1 WHERE cluster_id = $2 AND to_observation_id IN (SELECT id FROM conversation_observations WHERE cluster_id = $2 AND key_id = $3) AND (from_observation_id IS NULL OR from_observation_id IN (SELECT id FROM conversation_observations WHERE cluster_id = $2 AND key_id = $3))",
    )
    .bind(&target_cluster_id)
    .bind(&source_cluster_id)
    .bind(key_id)
    .execute(&mut **transaction)
    .await?;
    let moved_observations = sqlx::query(
        "UPDATE conversation_observations SET cluster_id = $1 WHERE cluster_id = $2 AND key_id = $3",
    )
    .bind(&target_cluster_id)
    .bind(&source_cluster_id)
    .bind(key_id)
    .execute(&mut **transaction)
    .await?;
    if moved_observations.rows_affected() == 0 {
        return Err(AppError::internal(
            "conversations_merge_conversation_clusters_in_transaction_2",
        ));
    }
    sqlx::query(
        "UPDATE request_records SET conversation_cluster_id = $1 WHERE tenant_id = $2 AND key_id = $3 AND conversation_cluster_id = $4",
    )
    .bind(&target_cluster_id)
    .bind(tenant_id)
    .bind(key_id)
    .bind(&source_cluster_id)
    .execute(&mut **transaction)
    .await?;
    sqlx::query("UPDATE terminal_projection_outbox SET session_id = $1 WHERE tenant_id = $2 AND key_id = $3 AND session_id = $4")
        .bind(&target_cluster_id).bind(tenant_id).bind(key_id).bind(&source_cluster_id)
        .execute(&mut **transaction).await?;
    let moved_archive_requests = sqlx::query(
        "UPDATE session_archive_unlinked_requests SET conversation_cluster_id = $1 WHERE tenant_id = $2 AND key_id = $3 AND conversation_cluster_id = $4",
    )
    .bind(&target_cluster_id)
    .bind(tenant_id)
    .bind(key_id)
    .bind(&source_cluster_id)
    .execute(&mut **transaction)
    .await?;
    if moved_archive_requests.rows_affected() != 0 {
        sqlx::query(
            "DELETE FROM session_archive_totals WHERE tenant_id = $1 AND key_id = $2 AND (session_id = $3 OR session_id = $4)",
        )
        .bind(tenant_id)
        .bind(key_id)
        .bind(&source_cluster_id)
        .bind(&target_cluster_id)
        .execute(&mut **transaction)
        .await?;
        sqlx::query(
            "INSERT INTO session_archive_totals (tenant_id, key_id, session_id, last_activity_at, requests, errors, input_tokens, output_tokens, duration_count, duration_sum_ms) SELECT tenant_id, key_id, conversation_cluster_id, MAX(source_started_at), COUNT(*), SUM(CASE WHEN status_code IS NOT NULL AND (status_code < 200 OR status_code >= 400) THEN 1 ELSE 0 END), SUM(input_tokens), SUM(output_tokens), SUM(CASE WHEN duration_ms IS NULL THEN 0 ELSE 1 END), SUM(COALESCE(duration_ms, 0)) FROM session_archive_unlinked_requests WHERE tenant_id = $1 AND key_id = $2 AND conversation_cluster_id = $3 GROUP BY tenant_id, key_id, conversation_cluster_id",
        )
        .bind(tenant_id)
        .bind(key_id)
        .bind(&target_cluster_id)
        .execute(&mut **transaction)
        .await?;
    }
    merge_request_session_rollup_in_transaction(
        transaction,
        tenant_id,
        key_id,
        &source_cluster_id,
        &target_cluster_id,
    )
    .await?;
    let target_cluster = sqlx::query(
        "UPDATE conversation_clusters SET created_at = (SELECT MIN(created_at) FROM conversation_observations WHERE cluster_id = $1), updated_at = (SELECT MAX(created_at) FROM conversation_observations WHERE cluster_id = $1), explicit_session_id = COALESCE(explicit_session_id, $2) WHERE id = $1",
    )
    .bind(&target_cluster_id)
    .bind(source_explicit_session_id.as_deref())
    .execute(&mut **transaction)
    .await?;
    if target_cluster.rows_affected() != 1 {
        return Err(AppError::internal("conversations_site_2"));
    }
    merge_session_reading_in_transaction(
        transaction,
        tenant_id,
        key_id,
        &source_cluster_id,
        &target_cluster_id,
    )
    .await?;
    sqlx::query("DELETE FROM conversation_key_clusters WHERE key_id = $1 AND cluster_id = $2")
        .bind(key_id)
        .bind(&source_cluster_id)
        .execute(&mut **transaction)
        .await?;
    let deleted_cluster = sqlx::query(
        "DELETE FROM conversation_clusters WHERE id = $1 AND NOT EXISTS (SELECT 1 FROM conversation_observations WHERE cluster_id = $1)",
    )
        .bind(&source_cluster_id)
        .execute(&mut **transaction)
        .await?;
    if deleted_cluster.rows_affected() == 0 {
        let retained_source = sqlx::query(
            "UPDATE conversation_clusters SET created_at = (SELECT MIN(created_at) FROM conversation_observations WHERE cluster_id = $1), updated_at = (SELECT MAX(created_at) FROM conversation_observations WHERE cluster_id = $1), explicit_session_id = (SELECT MIN(explicit_session_id) FROM conversation_observations WHERE cluster_id = $1) WHERE id = $1",
        )
        .bind(&source_cluster_id)
        .execute(&mut **transaction)
        .await?;
        if retained_source.rows_affected() != 1 {
            return Err(AppError::internal("conversations_site_3"));
        }
    }
    Ok(target_cluster_id)
}

async fn reconcile_unresolved_explicit_parents_in_transaction(
    transaction: &mut Transaction<'_, Any>,
    backend: DatabaseBackend,
    parent_observation_id: &str,
    parent_reference: &str,
) -> Result<(), AppError> {
    let parent = sqlx::query(
        "SELECT o.key_id, o.branch_id, c.tenant_id, c.principal_id FROM conversation_observations o JOIN conversation_clusters c ON c.id = o.cluster_id WHERE o.id = $1",
    )
    .bind(parent_observation_id)
    .fetch_one(&mut **transaction)
    .await?;
    let tenant_id: String = parent.try_get("tenant_id")?;
    let principal_id: String = parent.try_get("principal_id")?;
    let key_id: String = parent.try_get("key_id")?;
    let parent_branch_id: Option<String> = parent.try_get("branch_id")?;
    let unresolved = sqlx::query(
        "SELECT u.child_observation_id, u.subagent, child.explicit_session_id, child.branch_id, child.compaction FROM conversation_unresolved_explicit_parents u JOIN conversation_observations child ON child.id = u.child_observation_id AND child.key_id = u.key_id WHERE u.tenant_id = $1 AND u.principal_id = $2 AND u.key_id = $3 AND u.parent_reference = $4 ORDER BY u.created_at ASC, u.child_observation_id ASC",
    )
    .bind(&tenant_id)
    .bind(&principal_id)
    .bind(&key_id)
    .bind(parent_reference)
    .fetch_all(&mut **transaction)
    .await?;
    for child in unresolved {
        let child_observation_id: String = child.try_get("child_observation_id")?;
        if child_observation_id == parent_observation_id {
            sqlx::query(
                "DELETE FROM conversation_unresolved_explicit_parents WHERE child_observation_id = $1",
            )
            .bind(&child_observation_id)
            .execute(&mut **transaction)
            .await?;
            continue;
        }
        let child_branch_id: Option<String> = child.try_get("branch_id")?;
        let child_explicit_session_id: Option<String> = child.try_get("explicit_session_id")?;
        let subagent = child.try_get::<i64, _>("subagent")? != 0;
        let compaction = child.try_get::<i64, _>("compaction")? != 0;
        let cluster_id = merge_conversation_clusters_in_transaction(
            transaction,
            backend,
            &tenant_id,
            &principal_id,
            &key_id,
            parent_observation_id,
            &child_observation_id,
        )
        .await?;
        let relation = if subagent {
            RelationKind::Subagent
        } else if compaction {
            RelationKind::Compacts
        } else if child_branch_id.is_some()
            && parent_branch_id.is_some()
            && child_branch_id != parent_branch_id
        {
            RelationKind::Branch
        } else {
            RelationKind::Continues
        };
        sqlx::query(
            "INSERT INTO conversation_edges (id, cluster_id, from_observation_id, to_observation_id, relation_kind, confidence_millis, evidence_json, pinned, inference_version, created_at) VALUES ($1, $2, $3, $4, $5, 995, $6, 0, 2, $7)",
        )
        .bind(Uuid::now_v7().to_string())
        .bind(cluster_id)
        .bind(parent_observation_id)
        .bind(&child_observation_id)
        .bind(relation_name(relation))
        .bind(serde_json::json!({
            "explicit_session": child_explicit_session_id.is_some(),
            "explicit_parent": true,
            "same_turn": false,
            "branch": child_branch_id.is_some(),
            "compaction": compaction,
            "subagent": subagent,
            "semantic_prefix": false,
            "compaction_overlap": false,
            "client_match": false,
            "reconciled": true,
            "inference_version": 2
        }).to_string())
        .bind(unix_millis())
        .execute(&mut **transaction)
        .await?;
        sqlx::query(
            "DELETE FROM conversation_unresolved_explicit_parents WHERE child_observation_id = $1 AND tenant_id = $2 AND principal_id = $3 AND key_id = $4 AND parent_reference = $5",
        )
        .bind(&child_observation_id)
        .bind(&tenant_id)
        .bind(&principal_id)
        .bind(&key_id)
        .bind(parent_reference)
        .execute(&mut **transaction)
        .await?;
    }
    Ok(())
}

fn validated_response_id(value: &str) -> Result<&str, AppError> {
    let value = value.trim();
    if value.is_empty() || value.len() > 256 || value.chars().any(char::is_control) {
        return Err(AppError::BadRequest(
            "upstream response id must contain at most 256 non-control characters".into(),
        ));
    }
    Ok(value)
}

pub(crate) async fn attach_conversation_upstream_response_in_transaction(
    transaction: &mut Transaction<'_, Any>,
    backend: DatabaseBackend,
    request_id: Uuid,
    upstream_response_id: &str,
) -> Result<(), AppError> {
    // The owning transaction already holds the exclusive statistics gate before source locks.
    // This helper can reconcile and replace session archives; it must never upgrade shared mode.
    lock_request_stats_writer_in_transaction(transaction).await?;
    attach_response_under_stats_gate(transaction, backend, request_id, upstream_response_id).await
}

async fn attach_response_under_stats_gate(
    transaction: &mut Transaction<'_, Any>,
    backend: DatabaseBackend,
    request_id: Uuid,
    upstream_response_id: &str,
) -> Result<(), AppError> {
    let upstream_response_id = validated_response_id(upstream_response_id)?;
    let parent = sqlx::query(
        "SELECT o.id, o.key_id, c.tenant_id, c.principal_id FROM conversation_observations o JOIN conversation_clusters c ON c.id = o.cluster_id WHERE o.request_id = $1",
    )
    .bind(request_id.to_string())
    .fetch_optional(&mut **transaction)
    .await?
    .ok_or(AppError::internal("conversations_attach_conversation_upstream_response_in_transacti"))?;
    let parent_observation_id: String = parent.try_get("id")?;
    let key_id: String = parent.try_get("key_id")?;
    let tenant_id: String = parent.try_get("tenant_id")?;
    let principal_id: String = parent.try_get("principal_id")?;
    lock_conversation_references_in_transaction(
        transaction,
        backend,
        &tenant_id,
        &principal_id,
        &key_id,
        &[Some(upstream_response_id)],
    )
    .await?;
    set_observation_response(transaction, request_id, upstream_response_id).await?;
    reconcile_unresolved_explicit_parents_in_transaction(
        transaction,
        backend,
        &parent_observation_id,
        upstream_response_id,
    )
    .await?;
    Ok(())
}

async fn set_observation_response(
    transaction: &mut Transaction<'_, Any>,
    request_id: Uuid,
    upstream_response_id: &str,
) -> Result<(), AppError> {
    let updated = sqlx::query(
        "UPDATE conversation_observations SET upstream_response_id = $1 WHERE request_id = $2",
    )
    .bind(upstream_response_id)
    .bind(request_id.to_string())
    .execute(&mut **transaction)
    .await?;
    if updated.rows_affected() != 1 {
        return Err(AppError::internal(
            "conversations_attach_conversation_upstream_response_in_transacti",
        ));
    }
    Ok(())
}

pub(crate) fn conversation_request_views(
    rows: Vec<AnyRow>,
) -> Result<Vec<ConversationRequestView>, AppError> {
    rows.into_iter()
        .map(|row| {
            let unlinked = row.try_get::<i64, _>("unlinked")? != 0;
            let session_id: Option<String> = row.try_get("session_id")?;
            let source: String = row.try_get("source_kind")?;
            let billable = source == "live";
            let raw_input_tokens: i64 = row.try_get("input_tokens")?;
            let raw_cached_input_tokens: i64 = row.try_get("cached_input_tokens")?;
            let raw_cache_write_tokens: i64 = row.try_get("cache_write_tokens")?;
            let raw_output_tokens: i64 = row.try_get("output_tokens")?;
            let raw_cost_micros: i64 = row.try_get("cost_micros")?;
            let status_code: Option<i64> = row.try_get("status_code")?;
            let error_code: Option<String> = row.try_get("error_code")?;
            let usage_basis = super::queries::request_usage_basis_from_row(&row)?;
            let cost_micros = super::super::effective_cost::effective_displayed_cost_micros(
                raw_cost_micros,
                status_code,
                error_code.as_deref(),
                usage_basis.as_ref().map(|value| value.as_str()),
            );
            let completed_at = row.try_get("completed_at")?;
            let protocol: String = row.try_get("protocol")?;
            let (mut usage, billing, currency) = super::request_detail_accounting_fields(
                billable,
                completed_at,
                [
                    raw_input_tokens,
                    raw_cached_input_tokens,
                    raw_cache_write_tokens,
                    raw_output_tokens,
                ],
                cost_micros,
                row.try_get("currency")?,
            );
            if protocol == "audio-transcription" {
                usage.tokens = None;
                usage.generation = Some(RequestGenerationUsageView {
                    billed_units: completed_at
                        .is_some()
                        .then(|| row.try_get::<i64, _>("billed_units"))
                        .transpose()?,
                    billing_unit: completed_at
                        .is_some()
                        .then(|| row.try_get::<String, _>("billing_unit"))
                        .transpose()?
                        .filter(|value| !value.is_empty()),
                });
            }
            Ok(ConversationRequestView {
                request: RequestView {
                    operational_terminal: None,
                    egress: None,
                    usage_basis,
                    compaction: row
                        .try_get::<Option<i64>, _>("compaction")?
                        .filter(|value| *value == 1)
                        .map(|_| true),
                    first_output_ms: row.try_get("first_output_ms")?,
                    generation_duration_ms: row.try_get("generation_duration_ms")?,
                    request_id: parse_uuid(row.try_get("id")?)?,
                    created_at: row.try_get("created_at")?,
                    completed_at,
                    source_completed_at: row.try_get("source_completed_at")?,
                    lifecycle_state: match status_code {
                        None => crate::model::RequestLifecycleState::Pending,
                        Some(499) => crate::model::RequestLifecycleState::Cancelled,
                        Some(code)
                            if (200..400).contains(&code)
                                && error_code.as_deref()
                                    == Some("upstream_incomplete_response") =>
                        {
                            crate::model::RequestLifecycleState::Failed
                        }
                        Some(code) if (200..400).contains(&code) => {
                            crate::model::RequestLifecycleState::Succeeded
                        }
                        Some(_) => crate::model::RequestLifecycleState::Failed,
                    },
                    protocol,
                    model: row.try_get("model")?,
                    upstream_model: row.try_get("upstream_model")?,
                    upstream_account_id: row
                        .try_get::<Option<String>, _>("upstream_account_id")?
                        .map(parse_uuid)
                        .transpose()?,
                    route_id: row
                        .try_get::<Option<String>, _>("route_id")?
                        .map(parse_uuid)
                        .transpose()?,
                    status_code,
                    duration_ms: row.try_get("duration_ms")?,
                    input_tokens: raw_input_tokens,
                    cached_input_tokens: raw_cached_input_tokens,
                    cache_write_tokens: raw_cache_write_tokens,
                    output_tokens: raw_output_tokens,
                    cost: micros_to_decimal_string(cost_micros),
                    currency: currency.clone(),
                    usage,
                    billing,
                    error_code,
                    terminal_cause_code: row.try_get("terminal_cause_code")?,
                    in_flight_stage: crate::model::recorded_in_flight_stage(
                        row.try_get("in_flight_stage")?,
                    ),
                    supplier_error: None,
                    archive_state: crate::model::RequestArchiveState::from_storage(
                        row.try_get::<String, _>("archive_state")?.as_str(),
                    )
                    .ok_or(AppError::internal(
                        "conversations_conversation_request_views_1",
                    ))?,
                    credential_identity: None,
                    session_context: Some(RequestSessionContext {
                        captured: None,
                        association: if session_id.is_none() {
                            RequestSessionAssociation::Unlinked
                        } else {
                            RequestSessionAssociation::Confirmed
                        },
                        session_id,
                        session_name: row.try_get("session_name")?,
                        task_kind: row.try_get("task_kind")?,
                        agent_id: row.try_get("agent_id")?,
                        semantics_source: row.try_get("metadata_source")?,
                    }),
                },
                source,
                provenance: row.try_get("provenance_kind")?,
                unlinked,
                currency,
                archive_source: row.try_get("archive_source")?,
                external_request_id: row.try_get("external_request_id")?,
                execution: execution_metadata_from_row(&row)?,
                structure: execution_structure_from_row(&row)?,
            })
        })
        .collect()
}

pub(crate) fn execution_structure_from_row(
    row: &AnyRow,
) -> Result<Option<crate::conversation::ExecutionStructure>, AppError> {
    let structure = crate::conversation::ExecutionStructure {
        session_id: row.try_get("explicit_session_id")?,
        turn_id: row.try_get("turn_id")?,
        parent_turn_id: row.try_get("parent_turn_id")?,
        response_id: row.try_get("upstream_response_id")?,
        branch_id: row.try_get("branch_id")?,
        compaction: row
            .try_get::<Option<i64>, _>("compaction")?
            .unwrap_or_default()
            != 0,
        client_name: row.try_get("client_name")?,
        source: "client_protocol".to_owned(),
    };
    Ok(structure.has_values().then_some(structure))
}

pub(crate) fn execution_metadata_from_row(
    row: &AnyRow,
) -> Result<Option<crate::conversation::ExecutionMetadata>, AppError> {
    let source: Option<String> = row.try_get("metadata_source")?;
    let Some(source) = source else {
        return Ok(None);
    };
    let labels_json: String = row.try_get("labels_json")?;
    Ok(Some(crate::conversation::ExecutionMetadata {
        session_name: row.try_get("session_name")?,
        trace_id: row.try_get("trace_id")?,
        span_id: row.try_get("span_id")?,
        parent_span_id: row.try_get("parent_span_id")?,
        agent_id: row.try_get("agent_id")?,
        parent_agent_id: row.try_get("parent_agent_id")?,
        task_kind: row.try_get("task_kind")?,
        labels: serde_json::from_str(&labels_json).unwrap_or_default(),
        source,
    }))
}

fn infer_hash_relation(previous: &[String], current: &[String]) -> (RelationKind, i64) {
    let shared = previous
        .iter()
        .zip(current)
        .take_while(|(left, right)| left == right)
        .count();
    if shared == previous.len() && shared == current.len() {
        (RelationKind::Retry, 980)
    } else if shared == previous.len() && current.len() > previous.len() {
        (RelationKind::Continues, 950)
    // A single shared leading atom is commonly just the client's standard
    // system prompt. It is not sufficient ancestry evidence on its own.
    } else if shared >= 2 && shared + 1 >= previous.len().min(current.len()) {
        (RelationKind::Edit, 820)
    } else if shared >= 2 {
        (RelationKind::Branch, 720)
    } else {
        (RelationKind::Candidate, 350)
    }
}

/// Compaction replaces the beginning of a prompt, so a Merkle-prefix match is
/// impossible even when the client retained a real turn from the old context.
/// One exact atom outside the first/first position is useful evidence when it
/// is combined with the explicit compaction marker, the stable key, the same
/// client and the bounded recency window. Ignoring the first/first match avoids
/// merging unrelated requests merely because they share a standard system
/// prompt. With no such evidence the caller records only a candidate edge.
fn meaningful_atom_overlap(previous: &[String], current: &[String]) -> bool {
    if previous.is_empty() || current.is_empty() {
        return false;
    }
    let previous_positions: std::collections::HashMap<&str, usize> = previous
        .iter()
        .enumerate()
        .map(|(index, hash)| (hash.as_str(), index))
        .collect();
    current.iter().enumerate().any(|(current_index, hash)| {
        previous_positions
            .get(hash.as_str())
            .is_some_and(|previous_index| *previous_index > 0 || current_index > 0)
    })
}

fn conversation_batch_insert_statement(
    prefix: &'static str,
    row_count: usize,
    bind_count_per_row: usize,
    suffix: &'static str,
) -> String {
    debug_assert!(row_count > 0);
    debug_assert!(bind_count_per_row > 0);
    debug_assert!(row_count * bind_count_per_row <= CONVERSATION_INSERT_BATCH_BIND_LIMIT);

    let mut statement =
        String::with_capacity(prefix.len() + suffix.len() + row_count * bind_count_per_row * 6);
    statement.push_str(prefix);
    let mut bind_index = 1;
    for row_index in 0..row_count {
        if row_index > 0 {
            statement.push(',');
        }
        statement.push('(');
        for column_index in 0..bind_count_per_row {
            if column_index > 0 {
                statement.push(',');
            }
            // Only monotonically generated placeholders enter the statement;
            // every persisted value is supplied separately through bind().
            write!(statement, "${bind_index}").expect("writing to String cannot fail");
            bind_index += 1;
        }
        statement.push(')');
    }
    statement.push_str(suffix);
    statement
}

struct PendingAtom {
    role: String,
    kind: String,
    content_json: String,
    content_hash: String,
    instance_hash: String,
}

struct PendingNode {
    node_hash: String,
    parent_hash: Option<String>,
    atom_hash: String,
    depth: i64,
}

fn conversation_prefix_from_request_json(
    request_json: &[u8],
) -> Result<(Option<String>, Vec<String>), serde_json::Error> {
    let mut parent = None;
    let mut fingerprint = Vec::new();
    crate::conversation::try_for_each_request_atom(request_json, |atom| {
        if fingerprint.len() < MAX_CONVERSATION_FINGERPRINT_ATOMS {
            fingerprint.push(atom.content_hash.clone());
        }
        let node_hash = crate::conversation::digest_parts(parent.as_deref(), &atom.content_hash);
        parent = Some(node_hash);
        Ok::<(), serde_json::Error>(())
    })
    .map_err(|error| match error {
        crate::conversation::RequestAtomError::Json(error)
        | crate::conversation::RequestAtomError::Visitor(error) => error,
    })?;
    Ok((parent, fingerprint))
}

impl Database {
    /// Rebuild one session from its stored request without holding every message.
    ///
    /// The worker is limited to 384Mi. Parsing the whole session into one JSON
    /// value, then cloning every message into atoms, exceeds that while the raw
    /// body is still live. Atoms and prefix nodes written here match
    /// `extract_atoms` and `build_prefix`.
    async fn store_streamed_conversation_content(
        &self,
        request_id: Uuid,
        lease_owner: Uuid,
        tenant_id: &str,
        request_json: String,
        observed_at: i64,
        snapshot: Option<&ConversationSemanticSnapshot>,
    ) -> Result<ConversationSemanticSnapshot, AppError> {
        let (leaf, fingerprint) = conversation_prefix_from_request_json(request_json.as_bytes())
            .map_err(|_| {
                AppError::internal("conversations_store_streamed_conversation_content_1")
            })?;
        if let Some(snapshot) = snapshot
            && (snapshot.leaf != leaf || snapshot.atom_hashes != fingerprint)
        {
            return Err(AppError::Conflict(
                "conversation semantic snapshot integrity mismatch".into(),
            ));
        }
        let rebuilt = ConversationSemanticSnapshot {
            leaf,
            atom_hashes: fingerprint,
            payload_digest: None,
        };
        if empty_semantic_snapshot(&rebuilt) {
            return Ok(rebuilt);
        }
        let mut transaction = self.begin_write_transaction().await?;
        let result = insert_streamed_conversation_content(
            self,
            &mut transaction,
            tenant_id,
            request_json,
            observed_at,
        )
        .await;
        if let Err(error) = result {
            let retryable_sqlstate = error.retryable_sqlstate();
            let rollback_confirmed = transaction.rollback().await.is_ok();
            tracing::warn!(
                %request_id,
                rollback_confirmed,
                sqlstate = retryable_sqlstate.unwrap_or("unclassified"),
                "conversation content transaction failed"
            );
            if rollback_confirmed && retryable_sqlstate.is_some() {
                self.try_schedule_rolled_back_conversation_retry(request_id, lease_owner, &error)
                    .await;
            }
            return Err(error.into());
        }
        transaction.commit().await?;
        Ok(rebuilt)
    }
}

async fn insert_streamed_conversation_content(
    database: &Database,
    transaction: &mut Transaction<'_, Any>,
    tenant_id: &str,
    request_json: String,
    observed_at: i64,
) -> Result<(), ConversationContentError> {
    let (tx, mut rx) = tokio::sync::mpsc::channel(1);
    let walk = tokio::task::spawn_blocking(move || {
        crate::conversation::try_for_each_request_atom(request_json.as_bytes(), |atom| {
            tx.blocking_send(atom).map_err(|_| ())
        })
    });
    let mut parent = None;
    let mut depth = 0_i64;
    let mut atoms = Vec::new();
    let mut nodes = Vec::new();
    let mut batch_bytes = 0_usize;
    let max_rows = CONVERSATION_INSERT_BATCH_BIND_LIMIT / SEMANTIC_ATOM_INSERT_BIND_COUNT;
    let mut failed: Option<ConversationContentError> = None;
    while let Some(atom) = rx.recv().await {
        let crate::conversation::SemanticAtom {
            role,
            kind,
            content,
            content_hash,
            instance_hash,
        } = atom;
        let Ok(content_json) = serde_json::to_string(&content) else {
            failed = Some(
                AppError::internal("conversations_insert_streamed_conversation_content_1").into(),
            );
            break;
        };
        drop(content);
        depth += 1;
        let node_hash = crate::conversation::digest_parts(parent.as_deref(), &content_hash);
        nodes.push(PendingNode {
            node_hash: node_hash.clone(),
            parent_hash: parent.clone(),
            atom_hash: content_hash.clone(),
            depth,
        });
        parent = Some(node_hash);
        batch_bytes = batch_bytes.saturating_add(content_json.len());
        atoms.push(PendingAtom {
            role,
            kind,
            content_json,
            content_hash,
            instance_hash,
        });
        if atoms.len() >= max_rows || batch_bytes >= CONVERSATION_INSERT_BATCH_BYTES {
            if let Err(error) = flush_conversation_batches(
                database,
                transaction,
                tenant_id,
                observed_at,
                &mut atoms,
                &nodes,
            )
            .await
            {
                failed = Some(error);
                break;
            }
            atoms.clear();
            nodes.clear();
            batch_bytes = 0;
        }
    }
    drop(rx);
    let walk_result = match walk.await {
        Ok(result) => result,
        Err(_) => {
            return Err(
                AppError::internal("conversations_insert_streamed_conversation_content_2").into(),
            );
        }
    };
    if let Some(error) = failed {
        return Err(error);
    }
    if !atoms.is_empty() {
        flush_conversation_batches(
            database,
            transaction,
            tenant_id,
            observed_at,
            &mut atoms,
            &nodes,
        )
        .await?;
    }
    match walk_result {
        Ok(()) => Ok(()),
        Err(crate::conversation::RequestAtomError::Json(_)) => {
            Err(AppError::internal("conversations_insert_streamed_conversation_content_3").into())
        }
        // The sender only fails when this task drops the receiver after its own error.
        Err(crate::conversation::RequestAtomError::Visitor(())) => {
            Err(AppError::internal("conversations_insert_streamed_conversation_content_4").into())
        }
    }
}

async fn flush_conversation_batches(
    database: &Database,
    transaction: &mut Transaction<'_, Any>,
    tenant_id: &str,
    observed_at: i64,
    atoms: &mut Vec<PendingAtom>,
    nodes: &[PendingNode],
) -> Result<(), ConversationContentError> {
    // Probe immutable tenant-local identities before object I/O. Preserve the
    // first occurrence (as ON CONFLICT would) and every node in the path.
    if !atoms.is_empty() {
        let mut seen = std::collections::HashMap::new();
        atoms.retain(|atom| {
            let index = seen.len();
            if let std::collections::hash_map::Entry::Vacant(slot) =
                seen.entry(atom.content_hash.clone())
            {
                slot.insert(index);
                true
            } else {
                false
            }
        });
        let sql = format!(
            "SELECT content_hash, content_json FROM semantic_atoms WHERE tenant_id = $1 AND content_hash IN ({})",
            prefix_storage::placeholders(atoms.len())
        );
        let mut query = sqlx::query(sqlx::AssertSqlSafe(sql)).bind(tenant_id);
        for atom in atoms.iter() {
            query = query.bind(&atom.content_hash);
        }
        let tenant = parse_uuid(tenant_id.to_owned())?;
        let archive = database.body_archive()?;
        for row in query.fetch_all(&mut **transaction).await? {
            let hash: String = row.try_get("content_hash")?;
            let encoded: String = row.try_get("content_json")?;
            let binding: crate::archive::ConversationBodyReference = serde_json::from_str(&encoded)
                .map_err(|_| AppError::storage("conversation_object_migration_required"))?;
            let index = seen
                .remove(&hash)
                .ok_or_else(|| AppError::storage("conversation_object_invalid"))?;
            // Request atom hashes cover exactly the canonical serialized
            // value. A readable object belonging to another turn is not a hit.
            let source = &mut atoms[index].content_json;
            if binding.conversation_body_v1.blake3_digest != hash
                || binding.conversation_body_v1.size_bytes != source.len() as u64
                || binding.chars != source.chars().count() as u64
            {
                return Err(AppError::storage("conversation_atom_binding_mismatch").into());
            }
            archive
                .verify_or_restore_atom(tenant, &binding.conversation_body_v1, source)
                .await?;
        }
        atoms.retain(|atom| seen.contains_key(&atom.content_hash));
    }
    if !atoms.is_empty() {
        let tenant = parse_uuid(tenant_id.to_owned())?;
        for atom in atoms.iter_mut() {
            atom.content_json = database
                .store_body_reference(tenant, std::mem::take(&mut atom.content_json))
                .await?;
        }
        let statement = conversation_batch_insert_statement(
            "INSERT INTO semantic_atoms (tenant_id, content_hash, instance_hash, role, kind, content_json, created_at) VALUES ",
            atoms.len(),
            SEMANTIC_ATOM_INSERT_BIND_COUNT,
            " ON CONFLICT(tenant_id, content_hash) DO NOTHING",
        );
        let mut query = sqlx::query(sqlx::AssertSqlSafe(statement));
        for atom in atoms {
            query = query
                .bind(tenant_id)
                .bind(&atom.content_hash)
                .bind(&atom.instance_hash)
                .bind(&atom.role)
                .bind(&atom.kind)
                .bind(&atom.content_json)
                .bind(observed_at);
        }
        query.execute(&mut **transaction).await?;
    }
    if !nodes.is_empty() {
        let statement = conversation_batch_insert_statement(
            "INSERT INTO context_nodes (tenant_id, node_hash, parent_hash, atom_hash, depth, created_at) VALUES ",
            nodes.len(),
            CONTEXT_NODE_INSERT_BIND_COUNT,
            " ON CONFLICT(tenant_id, node_hash) DO NOTHING",
        );
        let mut query = sqlx::query(sqlx::AssertSqlSafe(statement));
        for node in nodes {
            query = query
                .bind(tenant_id)
                .bind(&node.node_hash)
                .bind(&node.parent_hash)
                .bind(&node.atom_hash)
                .bind(node.depth)
                .bind(observed_at);
        }
        query.execute(&mut **transaction).await?;
    }
    Ok(())
}

pub(crate) async fn store_conversation_content_in_transaction<
    Atom: std::borrow::Borrow<SemanticAtom>,
>(
    transaction: &mut Transaction<'_, Any>,
    tenant_id: &str,
    atoms: impl IntoIterator<Item = Atom>,
    nodes: &[PrefixNode],
    observed_at: i64,
) -> Result<(), AppError> {
    store_conversation_content_with_statement_error(
        transaction,
        tenant_id,
        atoms,
        nodes,
        observed_at,
        None,
    )
    .await
    .map_err(Into::into)
}

async fn store_conversation_content_with_statement_error<
    Atom: std::borrow::Borrow<SemanticAtom>,
>(
    transaction: &mut Transaction<'_, Any>,
    tenant_id: &str,
    atoms: impl IntoIterator<Item = Atom>,
    nodes: &[PrefixNode],
    observed_at: i64,
    mut stored_prefix: Option<&mut prefix_storage::PrefixPaths>,
) -> Result<(), ConversationContentError> {
    // Worker callers may supply committed immutable probes on the retained
    // PrefixPaths. Keep ON CONFLICT for concurrent fills and retain the
    // transactional probes for SQLite, staged writes and synchronous callers.
    let reuse = transaction.as_mut().backend_name() == "PostgreSQL";
    let known_atoms = if reuse {
        stored_prefix
            .as_deref_mut()
            .and_then(prefix_storage::PrefixPaths::take_known_atoms)
    } else {
        None
    };
    let nodes_preprobed = known_atoms.is_some();
    let mut atoms = atoms.into_iter();
    loop {
        let mut atom_batch: Vec<_> = atoms
            .by_ref()
            .take(CONVERSATION_INSERT_BATCH_BIND_LIMIT / SEMANTIC_ATOM_INSERT_BIND_COUNT)
            .collect();
        if atom_batch.is_empty() {
            break;
        }
        if let Some(existing) = known_atoms.as_ref() {
            if !existing.is_empty() {
                atom_batch.retain(|atom| !existing.contains(&atom.borrow().content_hash));
            }
            if atom_batch.is_empty() {
                continue;
            }
        } else if reuse {
            let hashes = atom_batch
                .iter()
                .map(|atom| atom.borrow().content_hash.as_str());
            let existing = prefix_storage::existing_atoms(transaction, tenant_id, hashes).await?;
            if !existing.is_empty() {
                atom_batch.retain(|atom| !existing.contains(&atom.borrow().content_hash));
            }
            if atom_batch.is_empty() {
                continue;
            }
        }
        let statement = conversation_batch_insert_statement(
            "INSERT INTO semantic_atoms (tenant_id, content_hash, instance_hash, role, kind, content_json, created_at) VALUES ",
            atom_batch.len(),
            SEMANTIC_ATOM_INSERT_BIND_COUNT,
            " ON CONFLICT(tenant_id, content_hash) DO NOTHING",
        );
        let mut query = sqlx::query(sqlx::AssertSqlSafe(statement));
        for owned_atom in atom_batch {
            let atom = owned_atom.borrow();
            let encoded = serde_json::to_string(&atom.content).map_err(|_| {
                AppError::internal("conversations_store_conversation_content_with_statement_er")
            })?;
            query = query
                .bind(tenant_id)
                .bind(atom.content_hash.clone())
                .bind(atom.instance_hash.clone())
                .bind(atom.role.clone())
                .bind(atom.kind.clone())
                .bind(encoded)
                .bind(observed_at);
            drop(owned_atom);
        }
        query.execute(&mut **transaction).await?;
    }
    let retain = stored_prefix.is_some();
    for batch in nodes.chunks(CONVERSATION_INSERT_BATCH_BIND_LIMIT / CONTEXT_NODE_INSERT_BIND_COUNT)
    {
        let mut scratch = prefix_storage::PrefixPaths::default();
        let paths = stored_prefix.as_deref_mut().unwrap_or(&mut scratch);
        if reuse && !nodes_preprobed {
            paths
                .query_keys(
                    transaction,
                    tenant_id,
                    batch.iter().map(|node| node.node_hash.as_str()),
                )
                .await?;
        }
        let count = if reuse {
            batch
                .iter()
                .filter(|node| !paths.contains_node(&node.node_hash))
                .count()
        } else {
            batch.len()
        };
        if count == 0 {
            continue;
        }
        let mut statement = conversation_batch_insert_statement(
            "INSERT INTO context_nodes (tenant_id, node_hash, parent_hash, atom_hash, depth, created_at) VALUES ",
            count,
            CONTEXT_NODE_INSERT_BIND_COUNT,
            " ON CONFLICT(tenant_id, node_hash) DO NOTHING",
        );
        if retain {
            statement.push_str(" RETURNING node_hash, parent_hash, atom_hash, depth");
        }
        let mut query = sqlx::query(sqlx::AssertSqlSafe(statement));
        for node in batch {
            if reuse && paths.contains_node(&node.node_hash) {
                continue;
            }
            query = query
                .bind(tenant_id)
                .bind(&node.node_hash)
                .bind(&node.parent_hash)
                .bind(&node.atom_hash)
                .bind(node.depth as i64)
                .bind(observed_at);
        }
        if retain {
            let rows = query.fetch_all(&mut **transaction).await?;
            let conflicts = rows.len() != count;
            paths.extend_rows(rows)?;
            if conflicts {
                paths.load_conflicts(transaction, tenant_id, batch).await?;
            }
        } else {
            query.execute(&mut **transaction).await?;
        }
    }
    Ok(())
}

fn archived_session_snapshot(
    atoms: &[SemanticAtom],
    nodes: &[PrefixNode],
) -> ConversationSemanticSnapshot {
    ConversationSemanticSnapshot {
        leaf: nodes.last().map(|node| node.node_hash.clone()),
        atom_hashes: bounded_atom_hashes(atoms),
        payload_digest: None,
    }
}

fn bounded_atom_hashes(atoms: &[crate::conversation::SemanticAtom]) -> Vec<String> {
    atoms
        .iter()
        .take(MAX_CONVERSATION_FINGERPRINT_ATOMS)
        .map(|atom| atom.content_hash.clone())
        .collect()
}

fn relation_name(relation: RelationKind) -> &'static str {
    match relation {
        RelationKind::Continues => "continues",
        RelationKind::Retry => "retry",
        RelationKind::Edit => "edit",
        RelationKind::Branch => "branch",
        RelationKind::Compacts => "compacts",
        RelationKind::Subagent => "subagent",
        RelationKind::Candidate => "candidate",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn projection_budgets_preserve_rotating_order_and_partial_cycles() {
        assert_eq!(projection_lane_budgets(1, 2), [(1, 1)]);
        assert_eq!(
            projection_lane_budgets(7, 3),
            [(2, 2), (0, 2), (3, 2), (1, 1)]
        );
        assert_eq!(
            projection_lane_budgets(i64::from(u32::MAX), 0),
            [
                (0, 1_073_741_824),
                (3, 1_073_741_824),
                (1, 1_073_741_824),
                (2, 1_073_741_823)
            ]
        );
    }

    #[test]
    fn candidate_fingerprint_has_a_fixed_serialized_memory_bound() {
        let request = serde_json::json!({
            "messages": (0..(MAX_CONVERSATION_FINGERPRINT_ATOMS + 100))
                .map(|index| serde_json::json!({"role": "user", "content": index.to_string()}))
                .collect::<Vec<_>>()
        });
        let atoms = extract_atoms(&request);
        let fingerprint = bounded_atom_hashes(&atoms);
        let encoded = serde_json::to_vec(&fingerprint).unwrap();

        assert_eq!(fingerprint.len(), MAX_CONVERSATION_FINGERPRINT_ATOMS);
        assert!(encoded.len() <= MAX_CONVERSATION_FINGERPRINT_JSON_BYTES);
    }

    #[test]
    fn compaction_overlap_ignores_a_shared_leading_system_prompt() {
        let shared_system = "system".to_owned();
        let retained_turn = "retained".to_owned();
        assert!(!meaningful_atom_overlap(
            &[shared_system.clone(), "old".into()],
            &[shared_system.clone(), "new".into()]
        ));
        assert!(meaningful_atom_overlap(
            &[shared_system, retained_turn.clone()],
            &["summary".into(), retained_turn]
        ));
    }

    #[test]
    fn a_single_shared_leading_atom_never_becomes_a_merge_relation() {
        assert_eq!(
            infer_hash_relation(
                &["shared-system".into(), "old-user".into()],
                &["shared-system".into(), "unrelated-user".into()]
            ),
            (RelationKind::Candidate, 350)
        );
    }

    #[test]
    fn conversation_batch_insert_uses_ordered_bound_placeholders() {
        assert_eq!(
            conversation_batch_insert_statement("VALUES ", 2, 3, " ON CONFLICT DO NOTHING"),
            "VALUES ($1,$2,$3),($4,$5,$6) ON CONFLICT DO NOTHING"
        );
    }

    #[tokio::test]
    async fn streamed_session_rebuild_matches_extracted_prefix() {
        let directory = tempfile::tempdir().unwrap();
        let db = Database::connect(&format!(
            "sqlite://{}?mode=rwc",
            directory.path().join("session-rebuild.db").display()
        ))
        .await
        .unwrap();
        db.migrate().await.unwrap();
        let mut messages = vec![
            serde_json::json!({"role": "system", "content": "rules", "id": "s"}),
            serde_json::json!({"role": "user", "content": "keep [}{] \"quotes\"", "created_at": 3}),
            serde_json::json!({"role": "assistant", "content": [{"type": "text", "text": "answer", "call_id": "c"}], "tool_call_id": "t"}),
        ];
        messages.extend((0..200).map(|index| {
            serde_json::json!({"role": "user", "content": format!("turn-{index}"), "id": format!("id-{index}")})
        }));
        messages.push(messages[3].clone());
        messages.push(messages[3].clone());
        messages.push(serde_json::json!({"role": "user", "content": "tail"}));
        let body = serde_json::json!({
            "model": "session-rebuild",
            "tools": [{"name": "unused", "description": "x".repeat(2048)}],
            "messages": messages
        });
        let text = serde_json::to_string(&body).unwrap();
        let tenant = Uuid::now_v7().to_string();
        let (leaf, fingerprint) = conversation_prefix_from_request_json(text.as_bytes()).unwrap();
        let mismatch = db
            .store_streamed_conversation_content(
                Uuid::now_v7(),
                Uuid::now_v7(),
                &tenant,
                text.clone(),
                7,
                Some(&ConversationSemanticSnapshot {
                    leaf: Some("not-the-leaf".into()),
                    atom_hashes: fingerprint.clone(),
                    payload_digest: None,
                }),
            )
            .await;
        assert!(mismatch.is_err());
        let untouched: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM semantic_atoms WHERE tenant_id = $1")
                .bind(&tenant)
                .fetch_one(&db.pool)
                .await
                .unwrap();
        assert_eq!(untouched, 0);
        sqlx::query("CREATE TRIGGER reject_repeated_atom BEFORE INSERT ON semantic_atoms
            WHEN EXISTS (SELECT 1 FROM semantic_atoms WHERE tenant_id = NEW.tenant_id AND content_hash = NEW.content_hash)
            BEGIN SELECT RAISE(ABORT, 'already persisted'); END")
            .execute(&db.pool).await.unwrap();
        db.store_streamed_conversation_content(
            Uuid::now_v7(),
            Uuid::now_v7(),
            &tenant,
            text.clone(),
            7,
            Some(&ConversationSemanticSnapshot {
                leaf: leaf.clone(),
                atom_hashes: fingerprint.clone(),
                payload_digest: None,
            }),
        )
        .await
        .unwrap();
        let encoded: String = sqlx::query_scalar(
            "SELECT content_json FROM semantic_atoms WHERE tenant_id=$1 LIMIT 1",
        )
        .bind(&tenant)
        .fetch_one(&db.pool)
        .await
        .unwrap();
        let binding: crate::archive::ConversationBodyReference =
            serde_json::from_str(&encoded).unwrap();
        db.body_archive()
            .unwrap()
            .remove_raw_body_for_test(&binding.conversation_body_v1)
            .await;
        let replayed = db
            .store_streamed_conversation_content(
                Uuid::now_v7(),
                Uuid::now_v7(),
                &tenant,
                text.clone(),
                7,
                None,
            )
            .await
            .unwrap();
        assert_eq!(replayed.leaf, leaf);
        assert_eq!(replayed.atom_hashes, fingerprint);
        sqlx::query("DROP TRIGGER reject_repeated_atom")
            .execute(&db.pool)
            .await
            .unwrap();
        let atoms = extract_atoms(&body);
        let nodes = build_prefix(&atoms);
        let rows = sqlx::query(
            "SELECT n.depth, n.node_hash, n.parent_hash, n.atom_hash, a.role, a.kind, a.instance_hash, a.content_json FROM context_nodes n JOIN semantic_atoms a ON a.tenant_id = n.tenant_id AND a.content_hash = n.atom_hash WHERE n.tenant_id = $1 ORDER BY n.depth",
        )
        .bind(&tenant)
        .fetch_all(&db.pool)
        .await
        .unwrap();
        assert_eq!(rows.len(), atoms.len());
        assert!(
            atoms.len() > CONVERSATION_INSERT_BATCH_BIND_LIMIT / SEMANTIC_ATOM_INSERT_BIND_COUNT
        );
        for (row, (atom, node)) in rows.iter().zip(atoms.iter().zip(&nodes)) {
            let depth: i64 = row.try_get("depth").unwrap();
            let node_hash: String = row.try_get("node_hash").unwrap();
            let parent_hash: Option<String> = row.try_get("parent_hash").unwrap();
            let atom_hash: String = row.try_get("atom_hash").unwrap();
            let role: String = row.try_get("role").unwrap();
            let kind: String = row.try_get("kind").unwrap();
            let instance_hash: String = row.try_get("instance_hash").unwrap();
            let content_json: String = row.try_get("content_json").unwrap();
            assert_eq!(depth, node.depth as i64);
            assert_eq!(node_hash, node.node_hash);
            assert_eq!(parent_hash, node.parent_hash);
            assert_eq!(atom_hash, atom.content_hash);
            assert_eq!(role, atom.role);
            assert_eq!(kind, atom.kind);
            assert_eq!(instance_hash, atom.instance_hash);
            let restored = db
                .read_body_reference(Uuid::parse_str(&tenant).unwrap(), &content_json)
                .await
                .unwrap();
            assert_eq!(restored, serde_json::to_string(&atom.content).unwrap());
            assert!(
                serde_json::from_str::<crate::archive::ConversationBodyReference>(&content_json)
                    .is_ok()
            );
        }
        assert_eq!(
            leaf.as_deref(),
            nodes.last().map(|node| node.node_hash.as_str())
        );
        assert_eq!(
            fingerprint,
            atoms
                .iter()
                .take(MAX_CONVERSATION_FINGERPRINT_ATOMS)
                .map(|atom| atom.content_hash.clone())
                .collect::<Vec<_>>()
        );
        let owned_tenant = Uuid::now_v7().to_string();
        let mut transaction = db.begin_write_transaction().await.unwrap();
        store_conversation_content_in_transaction(
            &mut transaction,
            &owned_tenant,
            extract_atoms(&body),
            &nodes,
            7,
        )
        .await
        .unwrap();
        transaction.commit().await.unwrap();
        let atom_sql = "SELECT content_hash, instance_hash, role, kind, content_json FROM semantic_atoms WHERE tenant_id = $1 ORDER BY content_hash";
        let mut expected_atoms: Vec<(String, String, String, String, String)> =
            sqlx::query_as(atom_sql)
                .bind(&tenant)
                .fetch_all(&db.pool)
                .await
                .unwrap();
        let owned_atoms: Vec<(String, String, String, String, String)> = sqlx::query_as(atom_sql)
            .bind(&owned_tenant)
            .fetch_all(&db.pool)
            .await
            .unwrap();
        for atom in &mut expected_atoms {
            atom.4 = db
                .read_body_reference(Uuid::parse_str(&tenant).unwrap(), &atom.4)
                .await
                .unwrap();
        }
        assert_eq!(owned_atoms, expected_atoms);
        let node_sql = "SELECT node_hash, parent_hash, atom_hash, depth FROM context_nodes WHERE tenant_id = $1 ORDER BY depth";
        let expected_nodes: Vec<(String, Option<String>, String, i64)> = sqlx::query_as(node_sql)
            .bind(&tenant)
            .fetch_all(&db.pool)
            .await
            .unwrap();
        let owned_nodes: Vec<(String, Option<String>, String, i64)> = sqlx::query_as(node_sql)
            .bind(&owned_tenant)
            .fetch_all(&db.pool)
            .await
            .unwrap();
        assert_eq!(owned_nodes, expected_nodes);
        let other: String = sqlx::query_scalar(
            "SELECT content_json FROM semantic_atoms WHERE tenant_id=$1 AND content_json<>$2 LIMIT 1",
        ).bind(&tenant).bind(&encoded).fetch_one(&db.pool).await.unwrap();
        let original_hash = binding.conversation_body_v1.blake3_digest.clone();
        let mut corrupt = binding;
        corrupt.conversation_body_v1.size_bytes += 1;
        for invalid in [other, serde_json::to_string(&corrupt).unwrap()] {
            sqlx::query(
                "UPDATE semantic_atoms SET content_json=$1 WHERE tenant_id=$2 AND content_hash=$3",
            )
            .bind(invalid)
            .bind(&tenant)
            .bind(&original_hash)
            .execute(&db.pool)
            .await
            .unwrap();
            assert!(matches!(
                db.store_streamed_conversation_content(
                    Uuid::now_v7(),
                    Uuid::now_v7(),
                    &tenant,
                    text.clone(),
                    7,
                    None
                )
                .await,
                Err(AppError::Storage {
                    code: "conversation_atom_binding_mismatch",
                    ..
                })
            ));
        }
        db.pool.close().await;
    }

    #[test]
    fn explicit_branch_is_stable_across_empty_and_stored_atoms() {
        let previous_atoms = ["one", "two", "three", "four"];
        for current_atoms in [vec![], vec!["summary"], previous_atoms.to_vec()] {
            let inferred = current_atoms.len() * 2 < previous_atoms.len();
            assert!(matches!(
                compaction_or_branch_relation(false, true, inferred),
                Some(RelationKind::Branch)
            ));
            assert!(matches!(
                compaction_or_branch_relation(true, true, inferred),
                Some(RelationKind::Compacts)
            ));
        }
        assert!(matches!(
            compaction_or_branch_relation(false, false, true),
            Some(RelationKind::Compacts)
        ));
        assert!(compaction_or_branch_relation(false, false, false).is_none());
    }

    #[test]
    fn conversation_insert_batches_stay_below_sqlite_bind_limit() {
        const { assert!(CONVERSATION_INSERT_BATCH_BIND_LIMIT < 999) };
        for bind_count_per_row in [
            SEMANTIC_ATOM_INSERT_BIND_COUNT,
            CONTEXT_NODE_INSERT_BIND_COUNT,
        ] {
            let rows = CONVERSATION_INSERT_BATCH_BIND_LIMIT / bind_count_per_row;
            assert!(rows * bind_count_per_row <= CONVERSATION_INSERT_BATCH_BIND_LIMIT);
            assert!((rows + 1) * bind_count_per_row > CONVERSATION_INSERT_BATCH_BIND_LIMIT);
        }
    }
}
