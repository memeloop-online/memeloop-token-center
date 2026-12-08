//! PostgreSQL started-event obligations. Callers hold the exact source row
//! before touching a duty; candidate enumeration must remain unlocked.
use super::super::*;

/// Freeze only the original started payload and its exact source identity.
/// In mixed mode the old marker remains authoritative until publication. The
/// thin row is its indexed claim projection, never a second independent event.
pub(super) async fn enqueue(
    tx: &mut Transaction<'_, Any>,
    request: &NewRequest,
    created_at: i64,
) -> Result<(), AppError> {
    let legacy: bool = sqlx::query_scalar(
        "SELECT legacy_column FROM request_started_duty_receipt WHERE singleton=1",
    )
    .fetch_one(&mut **tx)
    .await?;
    if legacy {
        let changed = sqlx::query("UPDATE request_records SET started_event_pending=1 WHERE id=$1 AND created_at=$2 AND tenant_id=$3 AND key_id=$4 AND reservation_id=$5")
            .bind(request.request_id.to_string()).bind(created_at)
            .bind(request.tenant_id.to_string()).bind(request.key_id.to_string())
            .bind(request.reservation_id.to_string()).execute(&mut **tx).await?;
        if changed.rows_affected() != 1 {
            return Err(AppError::Conflict(
                "started duty source identity changed".into(),
            ));
        }
    }
    let inserted=sqlx::query("INSERT INTO request_started_event_duties(request_id,created_at,tenant_id,key_id,reservation_id,protocol,model,request_object,legacy_marker) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9) ON CONFLICT(request_id) DO NOTHING")
        .bind(request.request_id.to_string()).bind(created_at)
        .bind(request.tenant_id.to_string()).bind(request.key_id.to_string())
        .bind(request.reservation_id.to_string()).bind(&request.protocol)
        .bind(&request.model).bind(&request.request_object).bind(legacy)
        .execute(&mut **tx).await?;
    if inserted.rows_affected() == 0 {
        let identical: bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM request_started_event_duties WHERE request_id=$1 AND created_at=$2 AND tenant_id=$3 AND key_id=$4 AND reservation_id=$5 AND protocol=$6 AND model=$7 AND request_object=$8 AND legacy_marker=$9)")
            .bind(request.request_id.to_string()).bind(created_at)
            .bind(request.tenant_id.to_string()).bind(request.key_id.to_string())
            .bind(request.reservation_id.to_string()).bind(&request.protocol)
            .bind(&request.model).bind(&request.request_object).bind(legacy)
            .fetch_one(&mut **tx).await?;
        if !identical {
            return Err(AppError::Conflict(
                "started duty frozen identity changed".into(),
            ));
        }
    }
    Ok(())
}

/// Read candidate identity first, then lock its exact partition row, then duty.
/// The source mutex is shared by old and new terminal publishers during rolling
/// compatibility. A marker already cleared by an old publisher is not replayed.
pub(super) async fn take(
    tx: &mut Transaction<'_, Any>,
    request_id: &str,
) -> Result<Option<(NewRequest, i64)>, AppError> {
    let candidate = sqlx::query(
        "SELECT created_at,tenant_id,key_id FROM request_started_event_duties WHERE request_id=$1",
    )
    .bind(request_id)
    .fetch_optional(&mut **tx)
    .await?;
    let Some(candidate) = candidate else {
        return take_legacy(tx, request_id).await;
    };
    let created_at: i64 = candidate.try_get("created_at")?;
    let tenant: String = candidate.try_get("tenant_id")?;
    let key: String = candidate.try_get("key_id")?;
    let source=sqlx::query("SELECT id FROM request_records WHERE id=$1 AND created_at=$2 AND tenant_id=$3 AND key_id=$4 FOR UPDATE")
        .bind(request_id).bind(created_at).bind(&tenant).bind(&key)
        .fetch_optional(&mut **tx).await?;
    if source.is_none() {
        return Err(AppError::Conflict("started duty source unavailable".into()));
    }
    let row=sqlx::query("SELECT reservation_id,protocol,model,request_object,legacy_marker FROM request_started_event_duties WHERE request_id=$1 AND created_at=$2 AND tenant_id=$3 AND key_id=$4 FOR UPDATE SKIP LOCKED")
        .bind(request_id).bind(created_at).bind(&tenant).bind(&key)
        .fetch_optional(&mut **tx).await?;
    let Some(row) = row else {
        return Ok(None);
    };
    let legacy: bool = row.try_get("legacy_marker")?;
    let consumed = if legacy {
        let pending:i64=sqlx::query_scalar("SELECT started_event_pending FROM request_records WHERE id=$1 AND created_at=$2 AND tenant_id=$3 AND key_id=$4")
            .bind(request_id).bind(created_at).bind(&tenant).bind(&key)
            .fetch_one(&mut **tx).await?;
        pending == 0
    } else {
        false
    };
    // Deletion and actual PreparedEventCapture publication commit together.
    // Any failure or cursor contention rolls back the obligation removal.
    sqlx::query("DELETE FROM request_started_event_duties WHERE request_id=$1 AND created_at=$2 AND tenant_id=$3 AND key_id=$4")
        .bind(request_id).bind(created_at).bind(&tenant).bind(&key)
        .execute(&mut **tx).await?;
    if consumed {
        return Ok(None);
    }
    if legacy {
        sqlx::query("UPDATE request_records SET started_event_pending=0 WHERE id=$1 AND created_at=$2 AND tenant_id=$3 AND key_id=$4")
            .bind(request_id).bind(created_at).bind(&tenant).bind(&key)
            .execute(&mut **tx).await?;
    }
    Ok(Some((
        NewRequest {
            request_id: parse_uuid(request_id.to_owned())?,
            tenant_id: parse_uuid(tenant)?,
            key_id: parse_uuid(key)?,
            reservation_id: parse_uuid(row.try_get("reservation_id")?)?,
            protocol: row.try_get("protocol")?,
            model: row.try_get("model")?,
            request_object: row.try_get("request_object")?,
            upstream_account_id: None,
            model_route_id: None,
        },
        created_at,
    )))
}

// Terminal publishers can encounter an old writer's marker before the bounded
// legacy scanner has indexed it. Resolve through the existing exact locator.
async fn take_legacy(
    tx: &mut Transaction<'_, Any>,
    request_id: &str,
) -> Result<Option<(NewRequest, i64)>, AppError> {
    let legacy: bool = sqlx::query_scalar(
        "SELECT legacy_column FROM request_started_duty_receipt WHERE singleton=1",
    )
    .fetch_one(&mut **tx)
    .await?;
    if !legacy {
        return Ok(None);
    }
    let locator =
        sqlx::query("SELECT created_at,tenant_id,key_id FROM request_record_locators WHERE id=$1")
            .bind(request_id)
            .fetch_optional(&mut **tx)
            .await?;
    let Some(locator) = locator else {
        return Ok(None);
    };
    let created_at: i64 = locator.try_get("created_at")?;
    let tenant: String = locator.try_get("tenant_id")?;
    let key: String = locator.try_get("key_id")?;
    let row=sqlx::query("SELECT reservation_id,protocol,model,request_object,started_event_pending FROM request_records WHERE id=$1 AND created_at=$2 AND tenant_id=$3 AND key_id=$4 FOR UPDATE")
        .bind(request_id).bind(created_at).bind(&tenant).bind(&key).fetch_optional(&mut **tx).await?;
    let Some(row) = row else {
        return Ok(None);
    };
    if row.try_get::<i64, _>("started_event_pending")? == 0 {
        return Ok(None);
    }
    sqlx::query("UPDATE request_records SET started_event_pending=0 WHERE id=$1 AND created_at=$2 AND tenant_id=$3 AND key_id=$4")
        .bind(request_id).bind(created_at).bind(&tenant).bind(&key).execute(&mut **tx).await?;
    Ok(Some((
        NewRequest {
            request_id: parse_uuid(request_id.to_owned())?,
            tenant_id: parse_uuid(tenant)?,
            key_id: parse_uuid(key)?,
            reservation_id: parse_uuid(row.try_get("reservation_id")?)?,
            protocol: row.try_get("protocol")?,
            model: row.try_get("model")?,
            request_object: row.try_get("request_object")?,
            upstream_account_id: None,
            model_route_id: None,
        },
        created_at,
    )))
}
