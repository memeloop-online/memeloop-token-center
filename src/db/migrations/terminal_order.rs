use super::online174::index_status;
use sqlx::AnyConnection;

// Lease expiry is a range filter, not an equality prefix for the claim order.
// The metered queue already has (projected_at, created_at, reservation_id).
pub(super) async fn ensure(connection: &mut AnyConnection) -> Result<(), sqlx::Error> {
    ensure_index(
        connection,
        "terminal_pending_completion_order_idx",
        "terminal_projection_outbox",
        "completed_at, request_id",
        "(projected_at IS NULL)",
    )
    .await
}

pub(super) async fn ensure_unknown_recovery(
    connection: &mut AnyConnection,
) -> Result<(), sqlx::Error> {
    ensure_index(
        connection,
        "pending_unknown_recovery_idx",
        "pending_proxy_settlements",
        "request_id",
        "((state = 'pending'::text) AND (unknown_reason IS NOT NULL))",
    )
    .await
}

async fn ensure_index(
    connection: &mut AnyConnection,
    name: &'static str,
    table: &'static str,
    keys: &'static str,
    predicate: &'static str,
) -> Result<(), sqlx::Error> {
    // IF NOT EXISTS only checks the name. Never drop an operator's concurrent
    // build or a conflicting definition; a later migration can retry safely.
    let mut status = index_status(connection, name, table, keys, predicate).await?;
    if status.is_none() {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "CREATE INDEX CONCURRENTLY IF NOT EXISTS {name} ON {table} ({keys}) WHERE {predicate}"
        )))
        .execute(&mut *connection)
        .await?;
        status = index_status(connection, name, table, keys, predicate).await?;
    }
    match status {
        Some((true, true, _)) => Ok(()),
        Some((true, false, _)) => Err(sqlx::Error::Protocol(format!(
            "{name} is not usable; wait for any active build in pg_stat_progress_create_index. If still INVALID with no active build, have the index owner run REINDEX INDEX CONCURRENTLY {name} outside a transaction, then retry migration"
        ))),
        None => Err(sqlx::Error::Protocol(format!(
            "{name} is missing after concurrent creation"
        ))),
        _ => Err(sqlx::Error::Protocol(format!(
            "{name} does not match the expected index definition"
        ))),
    }
}
