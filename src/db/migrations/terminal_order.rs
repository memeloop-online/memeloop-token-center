use super::online174::index_status;
use sqlx::AnyConnection;

// Lease expiry is a range filter, not an equality prefix for the claim order.
// The metered queue already has (projected_at, created_at, reservation_id).
pub(super) async fn ensure(connection: &mut AnyConnection) -> Result<(), sqlx::Error> {
    if present(connection).await? {
        return Ok(());
    }
    sqlx::query(
        "CREATE INDEX CONCURRENTLY IF NOT EXISTS terminal_pending_completion_order_idx
         ON terminal_projection_outbox (completed_at, request_id) WHERE projected_at IS NULL",
    )
    .execute(&mut *connection)
    .await?;
    if present(connection).await? {
        return Ok(());
    }
    Err(sqlx::Error::Protocol(
        "terminal_pending_completion_order_idx is missing after concurrent creation".into(),
    ))
}

async fn present(connection: &mut AnyConnection) -> Result<bool, sqlx::Error> {
    // IF NOT EXISTS only checks the name. Never drop an operator's concurrent
    // build or a conflicting definition; a later migration can retry safely.
    match index_status(
        connection,
        "terminal_pending_completion_order_idx",
        "terminal_projection_outbox",
        "completed_at, request_id",
        "(projected_at IS NULL)",
    )
    .await?
    {
        None => Ok(false),
        Some((true, true, _)) => Ok(true),
        Some((true, false, _)) => Err(sqlx::Error::Protocol(
            "terminal_pending_completion_order_idx is not usable; wait for any active build in pg_stat_progress_create_index. If still INVALID with no active build, have the index owner run REINDEX INDEX CONCURRENTLY terminal_pending_completion_order_idx outside a transaction, then retry migration".into(),
        )),
        _ => Err(sqlx::Error::Protocol(
            "terminal_pending_completion_order_idx does not match the pending terminal claim order".into(),
        )),
    }
}
