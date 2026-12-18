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

// The edge existence probe knows the source but has no cluster predicate.
pub(super) const EDGE_SOURCE: Index = Index {
    name: "conversation_edges_source_idx",
    table: "conversation_edges",
    keys: "from_observation_id",
    predicate: None,
};

impl Index {
    pub(super) async fn ensure(&self, connection: &mut AnyConnection) -> Result<(), sqlx::Error> {
        if self.present(connection).await? {
            return Ok(());
        }
        let mut ddl = format!(
            "CREATE INDEX CONCURRENTLY IF NOT EXISTS {} ON {} ({})",
            self.name, self.table, self.keys
        );
        if let Some(predicate) = self.predicate {
            ddl.push_str(" WHERE ");
            ddl.push_str(predicate);
        }
        sqlx::query(sqlx::AssertSqlSafe(ddl))
            .execute(&mut *connection)
            .await?;
        if self.present(connection).await? {
            return Ok(());
        }
        Err(sqlx::Error::Protocol(format!(
            "{} is missing after concurrent creation",
            self.name
        )))
    }

    async fn present(&self, connection: &mut AnyConnection) -> Result<bool, sqlx::Error> {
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
            None => Ok(false),
            Some((true, true, _)) => Ok(true),
            Some((true, false, _)) => Err(sqlx::Error::Protocol(format!(
                "{name} is not usable; wait for any active build in pg_stat_progress_create_index. If still INVALID with no active build, have the index owner run REINDEX INDEX CONCURRENTLY {name} outside a transaction, then retry migration"
            ))),
            _ => Err(sqlx::Error::Protocol(format!(
                "{name} does not match the expected index definition on {}",
                self.table
            ))),
        }
    }
}
