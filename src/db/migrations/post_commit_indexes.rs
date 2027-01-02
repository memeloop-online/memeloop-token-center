use super::online174::index_status;
use sqlx::AnyConnection;

pub(super) struct Index {
    name: &'static str,
    table: &'static str,
    keys: &'static str,
    predicate: Option<&'static str>,
}

// Lease expiry is a range filter, not an equality prefix for the claim order.
pub(super) const TERMINAL_ORDER: Index = Index {
    name: "terminal_pending_completion_order_idx",
    table: "terminal_projection_outbox",
    keys: "completed_at, request_id",
    predicate: Some("(projected_at IS NULL)"),
};

// Cluster merges move even completed snapshots under the exclusive stats
// gate. Probe by source cluster UUID; the UPDATE still checks tenant and key.
pub(super) const TERMINAL_SESSION: Index = Index {
    name: "terminal_projection_session_idx",
    table: "terminal_projection_outbox",
    keys: "session_id",
    predicate: None,
};

// Once facts commit, notification-only backlog must not lengthen either
// direction of the facts queue, even when no new work remains.
pub(super) const TERMINAL_FACT_ORDER: Index = Index {
    name: "terminal_pending_fact_order_idx",
    predicate: Some(
        "((projected_at IS NULL) AND (statistics_outcome IS NULL) AND (usage_basis = 'provider_reported'::text) AND (error_code = ''::text))",
    ),
    ..TERMINAL_ORDER
};

pub(super) const SESSION_DUE: Index = Index {
    name: "conversation_pending_due_idx",
    table: "conversation_projection_outbox",
    keys: crate::db::requests::conversations::SESSION_CLAIM_ORDER,
    predicate: Some("(projected_at IS NULL)"),
};

// Live and historical identity cursors must not walk completed body receipts.
const SESSION_IDENTITY: Index = Index {
    name: "conversation_identity_pending_request_idx",
    keys: "request_id",
    predicate: Some("((projected_at IS NULL) AND (key_snapshot_json IS NOT NULL))"),
    ..SESSION_DUE
};

// Seek by the retention cursor and read the two ownership keys without
// visiting body snapshots. Pending work never enters this index.
const SESSION_RETIRED_PAGE: Index = Index {
    name: "conversation_retired_page_idx",
    keys: "projected_at, request_id, tenant_id, key_id",
    predicate: Some("(projected_at IS NOT NULL)"),
    ..SESSION_DUE
};

// Sparse lanes would otherwise walk the entire first-attempt backlog when empty.
pub(super) const SESSION_RETRY: Index = Index {
    name: "conversation_pending_ordinary_retry_idx",
    predicate: Some(
        "((projected_at IS NULL) AND (attempts > 0) AND (COALESCE(statistics_outcome, ''::text) <> 'session_body'::text) AND (COALESCE(lease_owner, ''::text) <> 'session-body-rebuild'::text))",
    ),
    ..SESSION_DUE
};

pub(super) const SESSION_REBUILD: Index = Index {
    name: "conversation_pending_rebuild_idx",
    predicate: Some(
        "((projected_at IS NULL) AND ((statistics_outcome = 'session_body'::text) OR (lease_owner = 'session-body-rebuild'::text)))",
    ),
    ..SESSION_DUE
};

// The rebuild poll needs the newest eligible row and then walks forward.
// Completed session bodies must not participate in either read.
pub(super) const BODY_REOPEN: Index = Index {
    name: "conversation_body_reopen_idx",
    table: "conversation_projection_outbox",
    keys: "observed_at, request_id",
    predicate: Some(
        "((projected_at IS NOT NULL) AND (COALESCE(statistics_outcome, ''::text) <> 'session_body'::text))",
    ),
};

// Coverage recovery polls even when empty. Only index pending confirmations,
// never the snapshot payload or unrelated, already projected conversations.
pub(super) const SEMANTIC_COVERAGE: Index = Index {
    name: "conversation_semantic_coverage_order_idx",
    table: "conversation_projection_outbox",
    keys: "observed_at, request_id",
    predicate: Some(
        "((projected_at IS NOT NULL) AND (lease_owner = 'semantic-coverage-v2'::text))",
    ),
};

// Retirement runs after projection, outside all the pending-only indexes.
// Keep the NULL-as-zero retry order of SEMANTIC_RETIREMENT_PAGE.
pub(super) const SEMANTIC_RETIREMENT: Index = Index {
    name: "conversation_semantic_retirement_due_idx",
    table: "conversation_projection_outbox",
    keys: "( CASE WHEN lease_expires_at IS NULL THEN '0'::bigint ELSE lease_expires_at END), observed_at, request_id",
    predicate: Some(
        "((projected_at IS NOT NULL) AND (lease_owner = 'semantic-raw-retire-v1'::text))",
    ),
};

// Both retirement and retention check for an active writer across owner
// kinds. The general owner index starts with owner_kind, not owner_id.
pub(super) const STAGING_WRITER: Index = Index {
    name: "archive_staging_writing_owner_idx",
    table: "archive_staging_attempts",
    keys: "owner_id",
    predicate: Some("(state = 'writing'::text)"),
};

pub(super) const SESSION_RECENT: Index = Index {
    name: "conversation_pending_recent_idx",
    table: "conversation_projection_outbox",
    keys: "observed_at, request_id",
    predicate: Some(
        "((projected_at IS NULL) AND (attempts = 0) AND (lease_owner = 'terminal-v118'::text) AND (lease_expires_at = '9223372036854775807'::bigint))",
    ),
};

// The edge existence probe knows the source but has no cluster predicate.
pub(super) const EDGE_SOURCE: Index = Index {
    name: "conversation_edges_source_idx",
    table: "conversation_edges",
    keys: "from_observation_id",
    predicate: None,
};

// Keep historical holds out of the ordered scan for every cleanup batch.
pub(super) const ELIGIBLE_CLEANUP: Index = Index {
    name: "archive_staging_eligible_cleanup_idx",
    table: "archive_staging_attempts",
    keys: "next_cleanup_at, lease_expires_at, attempt_id",
    predicate: Some(
        "((state = 'cleanup_pending'::text) AND ((historical_retirement IS NULL) OR (historical_retirement ~~ 'verified:%'::text)))",
    ),
};

// Avoid walking unbound frozen attempts before the first active cleanup.
const QUALIFIED_CLEANUP: Index = Index {
    name: "archive_staging_qualified_cleanup_idx",
    predicate: Some(
        "((state = 'cleanup_pending'::text) AND ((historical_retirement IS NULL) OR (historical_retirement ~~ 'verified:%'::text)) AND (backend_identity IS NOT NULL))",
    ),
    ..ELIGIBLE_CLEANUP
};

pub(super) const UNKNOWN_RECOVERY: Index = Index {
    name: "pending_unknown_recovery_idx",
    table: "pending_proxy_settlements",
    keys: "request_id",
    predicate: Some("((state = 'pending'::text) AND (unknown_reason IS NOT NULL))"),
};

// The settlement sweep already checks operational receipts for unknown usage.
// Keep the gateway owner sweep proportional to outstanding dispatches.
const OWNER_CHECK: Index = Index {
    name: "pending_owner_check_idx",
    keys: "updated_at, request_id",
    predicate: Some("((state = 'pending'::text) AND (unknown_reason IS NULL))"),
    ..UNKNOWN_RECOVERY
};

// Request history's time-first index cannot bound a quiet key's monthly read.
// Cover the identity only; per-request data still comes from the matching leaf.
const KEY_WINDOW: Index = Index {
    name: "request_record_locators_key_window_idx",
    table: "request_record_locators",
    keys: "key_id, created_at, id",
    predicate: None,
};

// A generic plan can probe once per request in the window. Exclude settled
// rows here so those misses never read the historical settlement payloads.
const PENDING_BY_KEY: Index = Index {
    name: "pending_proxy_settlements_key_request_idx",
    table: "pending_proxy_settlements",
    keys: "key_id, request_id",
    predicate: Some("(state = 'pending'::text)"),
};

// A thread can have thousands of settled requests. Only outstanding facts
// can invalidate a receipt, irrespective of provider or error classification.
const UNPROJECTED_FACT_BY_REQUEST: Index = Index {
    name: "terminal_unsettled_by_request_idx",
    table: "terminal_projection_outbox",
    keys: "request_id, key_id, tenant_id",
    predicate: Some("((projected_at IS NULL) AND (statistics_outcome IS NULL))"),
};

// Keep common source checks index-only without putting unbounded user
// labels into a btree entry. Each declaration belongs to exactly one index.
const THREAD_INLINE: Index = Index {
    name: "conversation_thread_inline_idx",
    table: "conversation_observations",
    keys: "explicit_session_id, key_id, request_id, cluster_id, labels_json",
    predicate: Some(crate::db::session_tasks::THREAD_INLINE_PREDICATE),
};

const THREAD_WIDE: Index = Index {
    name: "conversation_thread_wide_idx",
    keys: "explicit_session_id, key_id, request_id, cluster_id",
    predicate: Some(crate::db::session_tasks::THREAD_WIDE_PREDICATE),
    ..THREAD_INLINE
};

// One declared thread may span thousands of independently verified
// clusters. Check ownership without fetching their mutable metadata.
const THREAD_SCOPE: Index = Index {
    name: "conversation_tenant_cluster_idx",
    table: "conversation_clusters",
    keys: "tenant_id, id",
    predicate: None,
};

// Thread members are keyed by request, not by date. Keep the counters
// together for one key's ordered probes, excluding unlinked traffic.
const THREAD_FACTS: Index = Index {
    name: "request_stats_linked_usage_idx",
    table: "request_stats_facts",
    keys: "key_id, request_id, tenant_id, session_id, created_at, input_tokens, output_tokens, cached_input_tokens, cache_write_tokens",
    predicate: Some("(session_id !~~ 'unlinked:%'::text)"),
};

// Each title poll also retires expired final attempts. The ordinary due
// index includes the entire pending queue, even when no final attempt exists.
const TITLE_FINAL_ATTEMPT: Index = Index {
    name: "session_title_final_attempt_idx",
    table: "session_generated_titles",
    keys: "next_attempt_at, lease_until",
    predicate: Some("((state = 'running'::text) AND (attempts >= 3))"),
};

pub(super) const INDEXES: &[Index] = &[
    TERMINAL_ORDER,
    TERMINAL_FACT_ORDER,
    TERMINAL_SESSION,
    EDGE_SOURCE,
    UNKNOWN_RECOVERY,
    OWNER_CHECK,
    ELIGIBLE_CLEANUP,
    QUALIFIED_CLEANUP,
    SESSION_DUE,
    SESSION_IDENTITY,
    SESSION_RETIRED_PAGE,
    SESSION_RECENT,
    SESSION_RETRY,
    SESSION_REBUILD,
    BODY_REOPEN,
    SEMANTIC_COVERAGE,
    SEMANTIC_RETIREMENT,
    STAGING_WRITER,
    KEY_WINDOW,
    PENDING_BY_KEY,
    UNPROJECTED_FACT_BY_REQUEST,
    THREAD_INLINE,
    THREAD_WIDE,
    THREAD_SCOPE,
    THREAD_FACTS,
    TITLE_FINAL_ATTEMPT,
];

impl Index {
    pub(super) async fn ensure(&self, connection: &mut AnyConnection) -> Result<(), sqlx::Error> {
        let ddl = match self.status(connection).await? {
            Some((true, _)) => return Ok(()),
            Some((false, qualified)) => {
                // A cancelled concurrent build can leave a live INVALID index.
                // The migration lock serializes deploys, not external builders.
                let repairable: bool = sqlx::query_scalar(
                    "SELECT EXISTS (SELECT 1 FROM pg_index i
                     WHERE i.indexrelid=to_regclass($1) AND i.indislive AND NOT i.indisvalid
                       AND NOT EXISTS (SELECT 1 FROM pg_stat_progress_create_index p
                         WHERE p.datid=(SELECT oid FROM pg_database WHERE datname=current_database())
                           AND p.relid=i.indrelid))",
                )
                .bind(&qualified)
                .fetch_one(&mut *connection)
                .await?;
                if !repairable {
                    return Err(sqlx::Error::Protocol(format!(
                        "{qualified} is not safe to rebuild; retry after concurrent DDL finishes"
                    )));
                }
                format!("REINDEX INDEX CONCURRENTLY {qualified}")
            }
            None => {
                let mut ddl = format!(
                    "CREATE INDEX CONCURRENTLY IF NOT EXISTS {} ON {} ({})",
                    self.name, self.table, self.keys
                );
                if let Some(predicate) = self.predicate {
                    ddl.push_str(" WHERE ");
                    ddl.push_str(predicate);
                }
                ddl
            }
        };
        sqlx::query(sqlx::AssertSqlSafe(ddl))
            .execute(&mut *connection)
            .await?;
        if matches!(self.status(connection).await?, Some((true, _))) {
            return Ok(());
        }
        Err(sqlx::Error::Protocol(format!(
            "{} is missing or unusable after concurrent build",
            self.name
        )))
    }

    async fn status(
        &self,
        connection: &mut AnyConnection,
    ) -> Result<Option<(bool, String)>, sqlx::Error> {
        // IF NOT EXISTS only checks the name. Never drop an operator's concurrent
        // build or a conflicting definition; a later migration can retry safely.
        let name = self.name;
        match index_status(
            connection,
            name,
            self.table,
            self.keys,
            self.predicate.unwrap_or_default(),
        )
        .await?
        {
            None => Ok(None),
            Some((true, usable, qualified)) => Ok(Some((usable, qualified))),
            _ => Err(sqlx::Error::Protocol(format!(
                "{name} does not match the expected index definition on {}",
                self.table
            ))),
        }
    }
}
