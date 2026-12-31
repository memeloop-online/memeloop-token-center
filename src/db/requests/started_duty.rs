//! One frozen obligation per started event, consumed in the publication transaction.
use super::super::history_immutable_outbox::{EventDraft, PreparedEventCapture};
use super::super::*;
use futures_util::TryStreamExt;

const PROXY_START_MODE_SQL: &str = "LOCK TABLE request_history_state IN ROW SHARE MODE NOWAIT;
    SELECT mode FROM request_history_state WHERE id=1 FOR SHARE NOWAIT";

fn frozen_draft(request: &NewRequest, created_at: i64) -> EventDraft {
    EventDraft {
        event_id: Uuid::nil().to_string(),
        tenant_id: request.tenant_id.to_string(),
        key_id: request.key_id.to_string(),
        request_id: request.request_id.to_string(),
        event_at: created_at,
        event_kind: "started".into(),
        protocol: request.protocol.clone(),
        model: request.model.clone(),
        status_code: None,
        duration_ms: None,
        input_tokens: 0,
        output_tokens: 0,
        cost_micros: 0,
        error_code: None,
    }
}

/// Freeze while the original business transaction still owns the source. No
/// parent row, history view or locator is needed to publish a native duty later.
pub(super) async fn enqueue(
    tx: &mut Transaction<'_, Any>,
    request: &NewRequest,
    created_at: i64,
) -> Result<(), AppError> {
    let prepared = frozen_draft(request, created_at).prepare(tx).await?;
    let envelope =
        serde_json::to_string(&prepared).map_err(|_| AppError::storage("started_duty_envelope"))?;
    insert_envelope(tx, request, created_at, envelope).await
}

pub(super) struct ProxyDuty<'a> {
    pub request: &'a NewRequest,
    pub envelope: String,
}

pub(super) async fn enqueue_proxy<'a>(
    tx: &mut Transaction<'_, Any>,
    request: &'a NewRequest,
    created_at: i64,
    upstream_model: Option<&str>,
    key: &AuthenticatedKey,
) -> Result<Option<ProxyDuty<'a>>, AppError> {
    let draft = frozen_draft(request, created_at);
    let mut credential = None;
    let preparation = async {
        // Freeze the authenticated alias and principal, not a later owner
        // of the same key. If even this read fails, keep identity unknown.
        // PostgreSQL only. Send the savepoint and reads in one exchange.
        // Keep it open until decoding and preparation also succeed. Only
        // typed UUIDs enter the script; cancellation drops the outer tx.
        let mut rows = sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            "SAVEPOINT proxy_start_capture;
             LOCK TABLE tenants, principals IN ACCESS SHARE MODE NOWAIT;
             SELECT t.external_id AS tenant_external_id, p.external_id AS principal_external_id
             FROM tenants t JOIN principals p ON p.tenant_id=t.id AND p.id='{}'
             WHERE t.id='{}';
             {PROXY_START_MODE_SQL}",
            key.principal_id, key.tenant_id,
        )))
        .fetch(&mut **tx);
        // Retain the first result even if the following mode fence fails.
        let identity = rows.try_next().await?.ok_or(sqlx::Error::RowNotFound)?;
        credential = Some(crate::model::RequestCredentialIdentityView {
            tenant_external_id: identity.try_get("tenant_external_id")?,
            principal_external_id: identity.try_get("principal_external_id")?,
            key_id: key.key_id,
            key_alias: key.alias.clone(),
        });
        let mode: String = rows
            .try_next()
            .await?
            .ok_or(sqlx::Error::RowNotFound)?
            .try_get("mode")?;
        // Drain through completion before releasing the savepoint.
        while rows.try_next().await?.is_some() {}
        draft.clone().prepare_proxy_start(
            &mode,
            request.upstream_account_id,
            request.model_route_id,
            upstream_model,
            credential.clone(),
        )
    }
    .await;
    let envelope = match preparation {
        Ok(prepared) => {
            sqlx::query("RELEASE SAVEPOINT proxy_start_capture")
                .execute(&mut **tx)
                .await?;
            serde_json::to_string(&prepared)
                .map_err(|_| AppError::storage("started_duty_envelope"))?
        }
        Err(error) => {
            // A failed rollback (including a missing savepoint) must abort
            // admission, never turn an unknown transaction into a duty.
            let mut rollback = sqlx::raw_sql(
                "ROLLBACK TO SAVEPOINT proxy_start_capture;
                 RELEASE SAVEPOINT proxy_start_capture",
            )
            .fetch(&mut **tx);
            while rollback.try_next().await?.is_some() {}
            tracing::warn!(phase="request_admission", stage="started_history", request_id=%request.request_id, error_category=error.diagnostic_category(), outcome="deferred", "started history preparation deferred to duty publisher");
            // A distinct envelope keeps older publishers from mistaking this
            // for a frozen off-mode event. Never rebuild from a mutable request.
            serde_json::json!({"draft":draft,"pending_proxy_start":{
                "account":request.upstream_account_id,"route":request.model_route_id,"model":upstream_model,"credential":credential
            },"capture":"pending"}).to_string()
        }
    };
    // Owned PostgreSQL admissions can carry this frozen duty into the
    // private reservation INSERT. Never extend the prepaid lock interval.
    if !key.policy.enforcement_mode.enforces_prepaid_limits() {
        return Ok(Some(ProxyDuty { request, envelope }));
    }
    insert_envelope(tx, request, created_at, envelope).await?;
    Ok(None)
}

pub(super) async fn insert_envelope(
    tx: &mut Transaction<'_, Any>,
    request: &NewRequest,
    created_at: i64,
    envelope: String,
) -> Result<(), AppError> {
    let inserted=sqlx::query("INSERT INTO request_started_event_duties(request_id,created_at,tenant_id,key_id,reservation_id,protocol,model,request_object,legacy_marker,event_envelope_json) VALUES($1,$2,$3,$4,$5,$6,$7,$8,false,$9) ON CONFLICT(request_id) DO NOTHING")
        .bind(request.request_id.to_string()).bind(created_at).bind(request.tenant_id.to_string())
        .bind(request.key_id.to_string()).bind(request.reservation_id.to_string())
        .bind(&request.protocol).bind(&request.model).bind(&request.request_object).bind(&envelope)
        .execute(&mut **tx).await?;
    if inserted.rows_affected() == 0 {
        let identical:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM request_started_event_duties WHERE request_id=$1 AND created_at=$2 AND tenant_id=$3 AND key_id=$4 AND reservation_id=$5 AND protocol=$6 AND model=$7 AND request_object=$8)")
            .bind(request.request_id.to_string()).bind(created_at).bind(request.tenant_id.to_string())
            .bind(request.key_id.to_string()).bind(request.reservation_id.to_string())
            .bind(&request.protocol).bind(&request.model).bind(&request.request_object).fetch_one(&mut **tx).await?;
        if !identical {
            return Err(AppError::Conflict(
                "started duty frozen identity changed".into(),
            ));
        }
    }
    Ok(())
}

pub(super) async fn take(
    tx: &mut Transaction<'_, Any>,
    request_id: &str,
) -> Result<Option<PreparedEventCapture>, AppError> {
    let Some(row) = sqlx::query(
        "DELETE FROM request_started_event_duties
         WHERE request_id=(SELECT request_id FROM request_started_event_duties
                           WHERE request_id=$1 FOR UPDATE SKIP LOCKED)
         RETURNING created_at,tenant_id,key_id,event_envelope_json,legacy_marker",
    )
    .bind(request_id)
    .fetch_optional(&mut **tx)
    .await?
    else {
        return Ok(None);
    };
    if row.try_get::<bool, _>("legacy_marker")? {
        return Err(AppError::Conflict(
            "unfinished started duty migration".into(),
        ));
    }
    let at: i64 = row.try_get("created_at")?;
    let tenant: String = row.try_get("tenant_id")?;
    let key: String = row.try_get("key_id")?;
    let envelope: String = row.try_get("event_envelope_json")?;
    let mut frozen: serde_json::Value =
        serde_json::from_str(&envelope).map_err(|_| AppError::storage("started_duty_envelope"))?;
    let draft = &frozen["draft"];
    if draft["tenant_id"].as_str() != Some(tenant.as_str())
        || draft["key_id"].as_str() != Some(key.as_str())
        || draft["request_id"].as_str() != Some(request_id)
        || draft["event_kind"].as_str() != Some("started")
        || draft["event_at"].as_i64() != Some(at)
        || ["input_tokens", "output_tokens", "cost_micros"]
            .iter()
            .any(|field| draft[*field].as_i64() != Some(0))
    {
        return Err(AppError::Conflict(
            "started duty envelope identity changed".into(),
        ));
    }
    let prepared: PreparedEventCapture = if frozen["capture"] == "pending" {
        #[derive(serde::Deserialize)]
        struct Pending {
            account: Option<Uuid>,
            route: Option<Uuid>,
            model: Option<String>,
            credential: Option<crate::model::RequestCredentialIdentityView>,
        }
        let pending: Pending = serde_json::from_value(frozen["pending_proxy_start"].take())
            .map_err(|_| AppError::storage("started_duty_envelope"))?;
        let draft: EventDraft = serde_json::from_value(frozen["draft"].take())
            .map_err(|_| AppError::storage("started_duty_envelope"))?;
        let mode: String = sqlx::raw_sql(PROXY_START_MODE_SQL)
            .fetch_all(&mut **tx)
            .await?
            .pop()
            .ok_or(sqlx::Error::RowNotFound)?
            .try_get("mode")?;
        draft.prepare_proxy_start(
            &mode,
            pending.account,
            pending.route,
            pending.model.as_deref(),
            pending.credential,
        )?
    } else {
        serde_json::from_value(frozen).map_err(|_| AppError::storage("started_duty_envelope"))?
    };
    // Native preparation is frozen, but the off-mode fence must still be
    // acquired before any caller owns the global event cursor.
    prepared.lock_publication_mode(tx).await?;
    Ok(Some(prepared))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    #[ignore = "requires isolated PostgreSQL"]
    async fn postgres_started_duty_replaces_partial164_without_parent_or_leaf_ddl() {
        tokio::time::timeout(std::time::Duration::from_secs(90), async {
            let url=std::env::var("MTC_TEST_POSTGRES_URL").unwrap();
                let isolated=crate::db::test_support::PostgresTestDatabase::create(&url).await;
                let db=Database::connect_for_migration(isolated.url(),6).await.unwrap();
                sqlx::raw_sql("CREATE TABLE schema_migrations(version BIGINT PRIMARY KEY,name TEXT NOT NULL,applied_at BIGINT NOT NULL); INSERT INTO schema_migrations VALUES(163,'history_event_backfill_cursor',123); CREATE TABLE request_records(id TEXT NOT NULL,created_at BIGINT NOT NULL,tenant_id TEXT NOT NULL,key_id TEXT NOT NULL,reservation_id TEXT NOT NULL,protocol TEXT NOT NULL,model TEXT NOT NULL,request_object TEXT NOT NULL,PRIMARY KEY(id,created_at)) PARTITION BY RANGE(created_at); CREATE TABLE request_records_default PARTITION OF request_records DEFAULT; CREATE TABLE request_record_locators(id TEXT PRIMARY KEY,created_at BIGINT NOT NULL,tenant_id TEXT NOT NULL,key_id TEXT NOT NULL); CREATE TABLE request_history_state(id BIGINT PRIMARY KEY,mode TEXT NOT NULL); INSERT INTO request_history_state VALUES(1,'off');")
                    .execute(&db.pool).await.unwrap();
                for n in 0..109 {
                    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE TABLE day_{n} PARTITION OF request_records FOR VALUES FROM({}) TO({})",n*100,(n+1)*100))).execute(&db.pool).await.unwrap();
                }
                let mut reader=db.pool.begin().await.unwrap();
                sqlx::query("LOCK TABLE request_records IN ACCESS SHARE MODE").execute(&mut *reader).await.unwrap();
                let mut tx=db.pool.begin().await.unwrap();
                sqlx::query("SET LOCAL statement_timeout='2s'").execute(&mut *tx).await.unwrap();
                crate::db::migrations::started_duty::install(&mut tx).await.unwrap();
                crate::db::migrations::apply_migration_range(&mut tx,crate::db::migrations::POSTGRES_MIGRATIONS,164,164).await.unwrap();
                tx.commit().await.unwrap();
                reader.rollback().await.unwrap();
                let receipt:i64=sqlx::query_scalar("SELECT COUNT(*) FROM schema_migrations WHERE version=164").fetch_one(&db.pool).await.unwrap();
                assert_eq!(receipt,0,"replacement must not forge the issued 164 receipt");
                let parent:bool=sqlx::query_scalar("SELECT to_regclass('request_records_started_pending') IS NOT NULL").fetch_one(&db.pool).await.unwrap();
                assert!(!parent);
                let request=NewRequest { request_id:Uuid::now_v7(),tenant_id:Uuid::now_v7(),key_id:Uuid::now_v7(),reservation_id:Uuid::now_v7(),protocol:"openai".into(),model:"frozen-model".into(),request_object:"legacy://synthetic-only".into(),upstream_account_id:None,model_route_id:None };
                sqlx::query("INSERT INTO request_records(id,created_at,tenant_id,key_id,reservation_id,protocol,model,request_object) VALUES($1,1,$2,$3,$4,$5,$6,$7)")
                    .bind(request.request_id.to_string()).bind(request.tenant_id.to_string()).bind(request.key_id.to_string()).bind(request.reservation_id.to_string()).bind(&request.protocol).bind(&request.model).bind(&request.request_object).execute(&db.pool).await.unwrap();
                let mut tx=db.pool.begin().await.unwrap();
                enqueue(&mut tx,&request,1).await.unwrap(); tx.commit().await.unwrap();
                let mut tx=db.pool.begin().await.unwrap();
                let claimed=take(&mut tx,&request.request_id.to_string()).await.unwrap().unwrap();
                let frozen=serde_json::to_value(claimed).unwrap();
                assert_eq!(frozen["draft"]["model"],request.model); assert_eq!(frozen["draft"]["event_at"],1);
                tx.rollback().await.unwrap();
                let count:i64=sqlx::query_scalar("SELECT COUNT(*) FROM request_started_event_duties").fetch_one(&db.pool).await.unwrap(); assert_eq!(count,1);
                let mut tx=db.pool.begin().await.unwrap();
                sqlx::query("DELETE FROM request_started_duty_receipt").execute(&mut *tx).await.unwrap();
                assert!(crate::db::migrations::started_duty::verified(&mut tx).await.is_err());
                tx.rollback().await.unwrap();
                db.close().await; isolated.cleanup().await;
        }).await.expect("bounded forward duty fixture must complete");
    }
}
