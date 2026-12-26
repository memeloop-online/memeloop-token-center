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

pub(super) const UNKNOWN_RECOVERY: Index = Index {
    name: "pending_unknown_recovery_idx",
    table: "pending_proxy_settlements",
    keys: "request_id",
    predicate: Some("((state = 'pending'::text) AND (unknown_reason IS NOT NULL))"),
};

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
