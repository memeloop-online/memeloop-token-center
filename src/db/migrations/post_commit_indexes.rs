use super::{TRY_MIGRATION_LOCK, online174::index_status};
use crate::db::{
    ConnectionProfile, Database, DatabaseBackend,
    capability::{CapabilityRole, SchemaTrack, catalog},
};
use sqlx::{AnyConnection, Connection};

#[cfg(test)]
mod tests;

impl Database {
    /// A standalone prerequisite, never a shortened version of migrate().
    pub async fn prepare_178_indexes(&self) -> Result<(), sqlx::Error> {
        if !matches!(self.backend, DatabaseBackend::PostgreSql)
            || !matches!(self.pool.profile, ConnectionProfile::Migration)
        {
            return Err(sqlx::Error::Protocol("requires PostgreSQL migrator".into()));
        }
        let mut connection = self.pool.acquire().await?;
        connection.close_on_drop();
        if !sqlx::query_scalar::<_, bool>(TRY_MIGRATION_LOCK)
            .fetch_one(&mut *connection)
            .await?
        {
            return Err(sqlx::Error::Protocol("migration lock busy".into()));
        }
        self.check_177_source(&mut connection, true).await?;
        // As in migrate(), let statement_timeout bound each entire build.
        // A short lock_timeout also interrupts waits for old virtual XIDs
        // after PostgreSQL has committed the invalid catalog entry.
        sqlx::query("SET lock_timeout = 0")
            .execute(&mut *connection)
            .await?;
        for index in INDEXES.iter().filter(|index| index.prepare_on_177) {
            index.install(&mut connection, false).await?;
        }
        self.check_177_source(&mut connection, false).await
    }

    async fn check_177_source(
        &self,
        connection: &mut AnyConnection,
        allow_missing: bool,
    ) -> Result<(), sqlx::Error> {
        let mut tx = connection.begin().await?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            .execute(&mut *tx)
            .await?;
        sqlx::query("SET LOCAL lock_timeout = '500ms'")
            .execute(&mut *tx)
            .await?;
        // Use the read-only capability checks; index ownership is checked
        // separately and does not require maintenance DML permissions.
        let report = catalog::inspect(&mut tx, CapabilityRole::HistoryReader).await?;
        if !matches!(
            report.map(|r| r.track),
            Some(SchemaTrack::StartedDuty { generation: 177 })
        ) || !sqlx::query_scalar::<_, bool>(
            "SELECT NOT pg_is_in_recovery() AND to_regclass('upstream_quota_history') IS NULL",
        )
        .fetch_one(&mut *tx)
        .await?
        {
            return Err(sqlx::Error::Protocol(
                "expected exact PostgreSQL 177".into(),
            ));
        }
        self.verify_generation_receipt_capture_in(&mut tx).await?;
        for index in INDEXES {
            match index.status(&mut tx).await? {
                Some((true, _)) => {}
                None if allow_missing && index.prepare_on_177 => {
                    index.check_build_target(&mut tx).await?;
                }
                Some((false, _)) => return Err(index.invalid()),
                None => {
                    return Err(sqlx::Error::Protocol(format!("{} is missing", index.name)));
                }
            }
        }
        tx.commit().await
    }
}

pub(super) struct Index {
    prepare_on_177: bool,
    name: &'static str,
    table: &'static str,
    keys: &'static str,
    predicate: Option<&'static str>,
}

// Lease expiry is a range filter, not an equality prefix for the claim order.
pub(super) const TERMINAL_ORDER: Index = Index {
    prepare_on_177: false,
    name: "terminal_pending_completion_order_idx",
    table: "terminal_projection_outbox",
    keys: "completed_at, request_id",
    predicate: Some("(projected_at IS NULL)"),
};

// Cluster merges move even completed snapshots under the exclusive stats
// gate. Probe by source cluster UUID; the UPDATE still checks tenant and key.
pub(super) const TERMINAL_SESSION: Index = Index {
    prepare_on_177: true,
    name: "terminal_projection_session_idx",
    table: "terminal_projection_outbox",
    keys: "session_id",
    predicate: None,
};

// Once facts commit, notification-only backlog must not lengthen either
// direction of the facts queue, even when no new work remains.
pub(super) const TERMINAL_FACT_ORDER: Index = Index {
    prepare_on_177: true,
    name: "terminal_pending_fact_order_idx",
    predicate: Some(
        "((projected_at IS NULL) AND (statistics_outcome IS NULL) AND (usage_basis = 'provider_reported'::text) AND (error_code = ''::text))",
    ),
    ..TERMINAL_ORDER
};

pub(super) const SESSION_DUE: Index = Index {
    prepare_on_177: false,
    name: "conversation_pending_due_idx",
    table: "conversation_projection_outbox",
    keys: crate::db::requests::conversations::SESSION_CLAIM_ORDER,
    predicate: Some("(projected_at IS NULL)"),
};

// Live and historical identity cursors must not walk completed body receipts.
const SESSION_IDENTITY: Index = Index {
    prepare_on_177: true,
    name: "conversation_identity_pending_request_idx",
    keys: "request_id",
    predicate: Some("((projected_at IS NULL) AND (key_snapshot_json IS NOT NULL))"),
    ..SESSION_DUE
};

// Seek by the retention cursor and read the two ownership keys without
// visiting body snapshots. Pending work never enters this index.
const SESSION_RETIRED_PAGE: Index = Index {
    prepare_on_177: true,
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
    prepare_on_177: true,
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
    prepare_on_177: true,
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
    prepare_on_177: true,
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
    prepare_on_177: true,
    name: "archive_staging_writing_owner_idx",
    table: "archive_staging_attempts",
    keys: "owner_id",
    predicate: Some("(state = 'writing'::text)"),
};

pub(super) const SESSION_RECENT: Index = Index {
    prepare_on_177: false,
    name: "conversation_pending_recent_idx",
    table: "conversation_projection_outbox",
    keys: "observed_at, request_id",
    predicate: Some(
        "((projected_at IS NULL) AND (attempts = 0) AND (lease_owner = 'terminal-v118'::text) AND (lease_expires_at = '9223372036854775807'::bigint))",
    ),
};

// The edge existence probe knows the source but has no cluster predicate.
pub(super) const EDGE_SOURCE: Index = Index {
    prepare_on_177: false,
    name: "conversation_edges_source_idx",
    table: "conversation_edges",
    keys: "from_observation_id",
    predicate: None,
};

// Keep historical holds out of the ordered scan for every cleanup batch.
pub(super) const ELIGIBLE_CLEANUP: Index = Index {
    prepare_on_177: true,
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
    prepare_on_177: false,
    name: "pending_unknown_recovery_idx",
    table: "pending_proxy_settlements",
    keys: "request_id",
    predicate: Some("((state = 'pending'::text) AND (unknown_reason IS NOT NULL))"),
};

// Request history's time-first index cannot bound a quiet key's monthly read.
// Cover the identity only; per-request data still comes from the matching leaf.
const KEY_WINDOW: Index = Index {
    prepare_on_177: true,
    name: "request_record_locators_key_window_idx",
    table: "request_record_locators",
    keys: "key_id, created_at, id",
    predicate: None,
};

// A generic plan can probe once per request in the window. Exclude settled
// rows here so those misses never read the historical settlement payloads.
const PENDING_BY_KEY: Index = Index {
    prepare_on_177: true,
    name: "pending_proxy_settlements_key_request_idx",
    table: "pending_proxy_settlements",
    keys: "key_id, request_id",
    predicate: Some("(state = 'pending'::text)"),
};

pub(super) const INDEXES: &[Index] = &[
    TERMINAL_ORDER,
    TERMINAL_FACT_ORDER,
    TERMINAL_SESSION,
    EDGE_SOURCE,
    UNKNOWN_RECOVERY,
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
];

impl Index {
    fn invalid(&self) -> sqlx::Error {
        tracing::error!(
            index = self.name,
            "INVALID index; independent inspection required before retry"
        );
        sqlx::Error::Protocol(format!(
            "{} is INVALID; independent inspection required",
            self.name
        ))
    }

    async fn check_build_target(&self, connection: &mut AnyConnection) -> Result<(), sqlx::Error> {
        // CIC waits for both target writers and older snapshots anywhere in
        // this database. A hidden start time cannot prove a snapshot is young.
        let (available, blocked): (bool, bool) = sqlx::query_as(
            "SELECT EXISTS (SELECT FROM pg_class c WHERE c.oid=to_regclass($1)
               AND c.relnamespace=to_regnamespace(current_schema()) AND c.relkind='r' AND c.relpersistence='p'
               AND pg_has_role(c.relowner,'USAGE') AND has_schema_privilege(c.relnamespace,'CREATE')
               AND NOT EXISTS (SELECT FROM pg_locks l WHERE l.locktype='relation' AND l.relation=c.oid
                 AND l.database=(SELECT oid FROM pg_database WHERE datname=current_database())
                 AND l.pid IS DISTINCT FROM pg_backend_pid()
                 AND l.mode NOT IN ('AccessShareLock','RowShareLock'))),
             EXISTS (SELECT FROM pg_stat_activity a
               WHERE a.datname=current_database() AND a.pid <> pg_backend_pid()
                 AND (a.xact_start <= statement_timestamp() - interval '500 ms'
                   OR (a.backend_xmin IS NOT NULL AND (a.xact_start IS NULL
                     OR a.state IS DISTINCT FROM 'active' OR a.wait_event='advisory'))))",
        )
        .bind(self.table)
        .fetch_one(connection)
        .await?;
        if !available {
            tracing::warn!(table = self.table, "index target unavailable or busy");
            return Err(sqlx::Error::Protocol(format!(
                "{} is unavailable for preparation",
                self.table
            )));
        }
        if blocked {
            tracing::warn!(
                index = self.name,
                "defer preparation until old transactions finish"
            );
            return Err(sqlx::Error::Protocol(
                "transaction may block concurrent build".into(),
            ));
        }
        Ok(())
    }

    pub(super) async fn ensure(&self, connection: &mut AnyConnection) -> Result<(), sqlx::Error> {
        self.install(connection, true).await
    }

    async fn install(
        &self,
        connection: &mut AnyConnection,
        repair: bool,
    ) -> Result<(), sqlx::Error> {
        let ddl = match self.status(connection).await? {
            Some((true, _)) => return Ok(()),
            Some((false, _)) if !repair => return Err(self.invalid()),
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
                if !repair {
                    // Earlier builds may have taken minutes. Recheck outside
                    // the original snapshot immediately before each CREATE.
                    self.check_build_target(connection).await?;
                }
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
            .await
            .inspect_err(|_| {
                if !repair {
                    tracing::error!(
                        index = self.name,
                        "build failed; independently check for an INVALID index before retry"
                    );
                }
            })?;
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
