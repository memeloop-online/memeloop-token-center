//! Delivery-only maintenance fencing. Request capture never locks this row.
use super::*;
use crate::request_history::{HistoryError, HistoryIdentity, HistorySnapshot};
use std::collections::HashSet;

#[derive(Default, PartialEq, Eq)]
pub(crate) struct HistoryDeliveryBinding {
    epoch: i64,
    owner: Option<String>,
    pub(crate) ceiling: Option<i64>,
    baseline_owner: Option<String>,
    baseline_epoch: Option<i64>,
    target: Option<crate::request_history::HistoryTargetIdentity>,
}

impl Database {
    pub(crate) async fn history_delivery_status(&self) -> Result<Value, HistoryError> {
        let row = sqlx::query(
            "SELECT epoch,owner,ceiling FROM request_history_delivery_control WHERE id=1",
        )
        .fetch_one(&self.pool)
        .await?;
        Ok(serde_json::json!({"epoch":row.try_get::<i64,_>("epoch")?,
            "owner":row.try_get::<Option<String>,_>("owner")?,
            "ceiling":row.try_get::<Option<i64>,_>("ceiling")?,"quiescent":false}))
    }

    // Read the fence and effective target in ONE snapshot. Lock the maintenance
    // rows only for the actual append/ACK, including an active run whose target
    // is still NULL: bind_target can install it without changing the fence.
    async fn history_delivery_binding(
        &self,
        lease: Option<&mut Transaction<'_, Any>>,
    ) -> Result<HistoryDeliveryBinding, HistoryError> {
        if matches!(self.backend, DatabaseBackend::Sqlite) {
            return Ok(HistoryDeliveryBinding::default());
        }
        let (lock_fence, lock_runs) = if lease.is_some() {
            ("FOR SHARE OF d,a NOWAIT", "FOR SHARE OF r NOWAIT")
        } else {
            ("", "")
        };
        let query = sqlx::query(sqlx::AssertSqlSafe(format!(
            "WITH fence AS MATERIALIZED (
                SELECT d.epoch,d.owner,d.ceiling,a.baseline_owner,a.baseline_epoch
                FROM request_history_delivery_control d JOIN request_history_activation a ON a.id=1
                WHERE d.id=1 {lock_fence}
             ), targets AS MATERIALIZED (
                SELECT r.target_identity, (r.owner=f.owner AND r.epoch=f.epoch) AS current_run
                FROM fence f JOIN request_history_baseline_runs r
                ON (r.owner=f.owner AND r.epoch=f.epoch AND r.status='active')
                OR (r.owner=f.baseline_owner AND r.epoch=f.baseline_epoch AND r.status='source_complete')
                {lock_runs}
             )
             SELECT f.*, (SELECT target_identity FROM targets WHERE target_identity IS NOT NULL
                          ORDER BY current_run DESC NULLS LAST LIMIT 1) AS target_identity
             FROM fence f"
        )));
        let row = match lease {
            Some(tx) => query.fetch_one(&mut **tx).await?,
            None => query.fetch_one(&self.pool).await?,
        };
        Ok(HistoryDeliveryBinding {
            epoch: row.try_get("epoch")?,
            owner: row.try_get("owner")?,
            ceiling: row.try_get("ceiling")?,
            baseline_owner: row.try_get("baseline_owner")?,
            baseline_epoch: row.try_get("baseline_epoch")?,
            target: row
                .try_get::<Option<String>, _>("target_identity")?
                .as_deref()
                .map(serde_json::from_str)
                .transpose()?,
        })
    }

    pub(crate) async fn history_check_export_target(
        &self,
        client: &crate::request_history::ClickHouse,
    ) -> Result<HistoryDeliveryBinding, HistoryError> {
        let binding = self.history_delivery_binding(None).await?;
        if let Some(expected) = &binding.target
            && expected != &client.target_identity().await?
        {
            return Err(HistoryError::Mismatch);
        }
        Ok(binding)
    }

    /// Called on a dedicated, reused one-connection maintenance pool. Holding
    /// this transaction across append/ACK cannot occupy a request pool slot.
    pub(crate) async fn history_delivery_lease(
        &self,
        prepared: &HistoryDeliveryBinding,
    ) -> Result<Option<Transaction<'static, Any>>, HistoryError> {
        if matches!(self.backend, DatabaseBackend::Sqlite) {
            return Ok(None);
        }
        let mut transaction = self
            .pool
            .begin_with("BEGIN ISOLATION LEVEL READ COMMITTED")
            .await?;
        // This dedicated lease must survive append and ACK. Preparation
        // never holds this transaction.
        sqlx::query("SET LOCAL idle_in_transaction_session_timeout='0'")
            .execute(&mut *transaction)
            .await?;
        if &self
            .history_delivery_binding(Some(&mut transaction))
            .await?
            != prepared
        {
            transaction.rollback().await?;
            return Err(HistoryError::Changed);
        }
        Ok(Some(transaction))
    }

    /// Shared by the ordinary worker and scoped deliveries. Never lock source,
    /// journal or identity rows during HTTP. Independent revisions can proceed.
    pub(crate) async fn history_claim_delivery(
        lease: &mut Transaction<'_, Any>,
        snapshots: &[HistorySnapshot],
        indices: &[usize],
        scoped: bool,
    ) -> Result<HashSet<usize>, HistoryError> {
        #[derive(serde::Serialize)]
        struct Wanted<'a> {
            pos: usize,
            #[serde(flatten)]
            identity: &'a HistoryIdentity,
            revision: i64,
        }
        let wanted = indices
            .iter()
            .map(|&index| {
                let row = &snapshots[index];
                Wanted {
                    pos: index,
                    identity: &row.identity,
                    revision: row.revision,
                }
            })
            .collect::<Vec<_>>();
        let input = serde_json::to_string(&wanted)?;
        // Scope the key to the actual control table, including isolated schemas.
        let locked = sqlx::query_scalar::<_, i64>(
            "SELECT pos FROM jsonb_to_recordset($1::text::jsonb) AS w(pos bigint,revision bigint)
             WHERE pg_try_advisory_xact_lock(hashtextextended(
                'mtc:history:delivery:' || 'request_history_delivery_control'::regclass::oid::text,
                revision))",
        )
        .bind(&input)
        .fetch_all(&mut **lease)
        .await?;
        if locked.is_empty() {
            return Ok(HashSet::new());
        }
        // A separate READ COMMITTED statement is essential: another exporter
        // may have committed between our preparation (or lock query snapshot)
        // and acquiring the lock. A newer compact ACK does NOT cover an older
        // still-journaled revision. Only scoped native exports require the head.
        let pending = sqlx::query_scalar::<_, i64>(
            "SELECT w.pos FROM jsonb_to_recordset($1::text::jsonb) AS w(
                pos bigint,revision bigint,source text,request_id text,tenant_id text,key_id text,created_at bigint)
             LEFT JOIN request_history_immutable_outbox o
                USING (revision,source,request_id,tenant_id,key_id,created_at)
             LEFT JOIN request_history_export e
                USING (revision,source,request_id,tenant_id,key_id,created_at)
             LEFT JOIN request_history_identities h ON h.source=w.source AND h.request_id=w.request_id
             WHERE (o.delivery_snapshot IS NOT NULL OR e.snapshot IS NOT NULL)
               AND (h.request_id IS NULL OR (h.tenant_id,h.key_id,h.created_at)=(w.tenant_id,w.key_id,w.created_at))
               AND h.acknowledged_revision IS DISTINCT FROM w.revision
               AND (NOT $2 OR w.source <> 'native' OR h.head_revision=w.revision)",
        )
        .bind(input)
        .bind(scoped)
        .fetch_all(&mut **lease)
        .await?;
        let locked: HashSet<_> = locked.into_iter().collect();
        Ok(pending
            .into_iter()
            .filter(|pos| locked.contains(pos))
            .map(|pos| pos as usize)
            .collect())
    }

    /// Existing source triggers hold state FOR SHARE through commit. Obtaining
    /// its conflicting lock first fences committed sequence allocations. The
    /// separate NOWAIT control lock coordinates healthy page leases. A lost
    /// lease may still have an older <= watermark HTTP request in flight, so
    /// this does not prove target quiescence. There is no wait/retry or network
    /// operation while either exclusive lock is held.
    pub(crate) async fn history_fence_delivery(&self, owner: Uuid) -> Result<Value, HistoryError> {
        if matches!(self.backend, DatabaseBackend::Sqlite) {
            return Err(HistoryError::Invalid(
                "delivery fencing requires PostgreSQL",
            ));
        }
        let mut transaction = self.pool.begin().await?;
        let mode: String = sqlx::query_scalar(
            "SELECT mode FROM request_history_state WHERE id=1 FOR UPDATE NOWAIT",
        )
        .fetch_one(&mut *transaction)
        .await?;
        if mode == "off" {
            return Err(HistoryError::Changed);
        }
        let active: Option<String> = sqlx::query_scalar(
            "SELECT owner FROM request_history_delivery_control WHERE id=1 FOR UPDATE NOWAIT",
        )
        .fetch_one(&mut *transaction)
        .await?;
        if active.is_some() {
            return Err(HistoryError::Changed);
        }
        let ceiling:i64=sqlx::query_scalar("SELECT CASE WHEN is_called THEN last_value ELSE 0 END FROM request_history_export_revision_seq")
            .fetch_one(&mut *transaction).await?;
        let epoch:i64=sqlx::query_scalar("UPDATE request_history_delivery_control SET epoch=epoch+1,owner=$1,ceiling=$2 WHERE id=1 RETURNING epoch")
            .bind(owner.to_string()).bind(ceiling).fetch_one(&mut *transaction).await?;
        transaction.commit().await?;
        // This bounds revisions, not completion of already sent requests.
        // Snapshot/delta/in-flight finalization is still required for cutover.
        Ok(serde_json::json!({"owner":owner,"epoch":epoch,"ceiling":ceiling,"quiescent":false}))
    }

    pub(crate) async fn history_resume_delivery(
        &self,
        owner: Uuid,
        epoch: i64,
    ) -> Result<(), HistoryError> {
        if matches!(self.backend, DatabaseBackend::Sqlite) {
            return Err(HistoryError::Invalid(
                "delivery fencing requires PostgreSQL",
            ));
        }
        let mut transaction = self.pool.begin().await?;
        sqlx::query("SELECT id FROM request_history_delivery_control WHERE id=1 FOR UPDATE NOWAIT")
            .execute(&mut *transaction)
            .await?;
        let changed=sqlx::query("UPDATE request_history_delivery_control SET owner=NULL,ceiling=NULL WHERE id=1 AND owner=$1 AND epoch=$2 AND ceiling IS NOT NULL")
            .bind(owner.to_string()).bind(epoch).execute(&mut *transaction).await?;
        if changed.rows_affected() != 1 {
            return Err(HistoryError::Changed);
        }
        transaction.commit().await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    async fn reserve(database: &Database) -> i64 {
        let mut transaction = database.pool.begin().await.unwrap();
        sqlx::query("SELECT id FROM request_history_state WHERE id=1 FOR SHARE")
            .execute(&mut *transaction)
            .await
            .unwrap();
        let revision=sqlx::query_scalar("INSERT INTO request_history_export (source,request_id,tenant_id,key_id,created_at) VALUES ('event',$1,$2,$3,42) RETURNING revision")
            .bind(Uuid::now_v7().to_string()).bind(Uuid::now_v7().to_string()).bind(Uuid::now_v7().to_string()).fetch_one(&mut *transaction).await.unwrap();
        transaction.commit().await.unwrap();
        revision
    }

    fn assert_nowait(error: HistoryError) {
        let HistoryError::Sql(error) = error else {
            panic!("expected PostgreSQL lock failure");
        };
        assert_eq!(
            error.as_database_error().unwrap().code().as_deref(),
            Some("55P03")
        );
    }

    #[tokio::test]
    #[ignore = "existing CI supplies the real PostgreSQL service"]
    async fn request_history_real_services_acceptance_delivery_ceiling_and_recovery() {
        let postgres = std::env::var("MTC_TEST_POSTGRES_URL").expect("PostgreSQL acceptance URL");
        let admin = sqlx::PgPool::connect(&postgres).await.unwrap();
        let schema = format!("history_fence_{}", Uuid::now_v7().simple());
        sqlx::query(sqlx::AssertSqlSafe(format!("CREATE SCHEMA {schema}")))
            .execute(&admin)
            .await
            .unwrap();
        let mut isolated = url::Url::parse(&postgres).unwrap();
        isolated
            .query_pairs_mut()
            .append_pair("options", &format!("-csearch_path={schema}"));
        // The normal CLI pool may have one connection. Its page guard must use
        // its own single connection, never starve snapshot/ACK acquisition.
        let database = Database::connect_with_max(isolated.as_str(), 1)
            .await
            .unwrap();
        database.migrate().await.unwrap();
        database.history_start().await.unwrap();
        let writer_database = database
            .clone()
            .with_auxiliary_pool_max_connections(1)
            .independent_persistence_pool();
        let mut writer = writer_database.pool.begin().await.unwrap();
        sqlx::query("SELECT id FROM request_history_state WHERE id=1 FOR SHARE")
            .execute(&mut *writer)
            .await
            .unwrap();
        let owner = Uuid::now_v7();
        assert_nowait(
            tokio::time::timeout(
                Duration::from_secs(3),
                database.history_fence_delivery(owner),
            )
            .await
            .unwrap()
            .unwrap_err(),
        );
        assert_eq!(
            sqlx::query_scalar::<_, i32>("SELECT 1")
                .fetch_one(&mut *writer)
                .await
                .unwrap(),
            1
        );
        writer.rollback().await.unwrap();
        let first = reserve(&database).await;
        let entered = Arc::new(tokio::sync::Notify::new());
        let released = Arc::new(tokio::sync::Notify::new());
        let sent = Arc::new(std::sync::Mutex::new(Vec::<i64>::new()));
        let requests = Arc::new(AtomicUsize::new(0));
        let router = axum::Router::new().route(
            "/",
            axum::routing::post({
                let entered = entered.clone();
                let released = released.clone();
                let sent = sent.clone();
                let requests = requests.clone();
                move |body: axum::body::Bytes| {
                    let entered = entered.clone();
                    let released = released.clone();
                    let sent = sent.clone();
                    let requests = requests.clone();
                    async move {
                        let row: Value = serde_json::from_slice(&body).unwrap();
                        sent.lock().unwrap().push(row["revision"].as_i64().unwrap());
                        if requests.fetch_add(1, Ordering::SeqCst) == 0 {
                            entered.notify_one();
                            released.notified().await;
                        }
                        ""
                    }
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            axum::serve(listener, router).await.unwrap();
        });
        let client = crate::request_history::ClickHouse::new(
            database
                .http_clients
                .handle(crate::http_settings::HttpPurpose::General),
            &endpoint,
            "default".into(),
            "default".into(),
            String::new(),
        )
        .unwrap();
        let delivery = {
            let database = database.clone();
            let client = client.clone();
            tokio::spawn(async move {
                crate::request_history::migration::export_page(&database, &client, 1).await
            })
        };
        tokio::time::timeout(Duration::from_secs(5), entered.notified())
            .await
            .unwrap();
        // The page owns control across the actual network request. Failure must
        // release the briefly acquired state lock before returning to callers.
        assert_nowait(
            tokio::time::timeout(
                Duration::from_secs(3),
                database.history_fence_delivery(owner),
            )
            .await
            .unwrap()
            .unwrap_err(),
        );
        let mut writer = writer_database.pool.begin().await.unwrap();
        tokio::time::timeout(
            Duration::from_secs(3),
            sqlx::query("SELECT id FROM request_history_state WHERE id=1 FOR SHARE")
                .execute(&mut *writer),
        )
        .await
        .unwrap()
        .unwrap();
        writer.rollback().await.unwrap();
        released.notify_one();
        assert_eq!(delivery.await.unwrap().unwrap(), 1);
        assert_eq!(*sent.lock().unwrap(), vec![first]);
        let second = reserve(&database).await;
        let prepared = database.history_check_export_target(&client).await.unwrap();
        let fence = database.history_fence_delivery(owner).await.unwrap();
        // A fence installed while preparing the page invalidates the old
        // selection before any append, even on a one-connection pool.
        assert!(matches!(
            database.history_delivery_lease(&prepared).await,
            Err(HistoryError::Changed)
        ));
        assert_eq!(fence["ceiling"], second);
        assert_eq!(fence["quiescent"], false);
        // Two sub-batches can have the same owner and ceiling but straddle
        // resume + fence. The original page must not adopt the newer epoch.
        let previous = database.history_check_export_target(&client).await.unwrap();
        database
            .history_resume_delivery(owner, previous.epoch)
            .await
            .unwrap();
        let fence = database.history_fence_delivery(owner).await.unwrap();
        assert_eq!(fence["ceiling"], second);
        assert!(matches!(
            database.history_delivery_lease(&previous).await,
            Err(HistoryError::Changed)
        ));
        let epoch = fence["epoch"].as_i64().unwrap();
        let third = reserve(&database).await;
        assert!(
            third > second,
            "capture proceeds beyond the frozen delivery watermark"
        );
        assert_eq!(
            crate::request_history::migration::export_page(&database, &client, 1)
                .await
                .unwrap(),
            1
        );
        assert_eq!(*sent.lock().unwrap(), vec![first, second]);
        assert_eq!(database.history_pending_count().await.unwrap(), 1);
        assert!(matches!(
            crate::request_history::migration::drain(&database, &client, 1).await,
            Err(HistoryError::Changed)
        ));
        assert!(
            database
                .history_resume_delivery(Uuid::now_v7(), epoch)
                .await
                .is_err()
        );
        assert!(
            database
                .history_resume_delivery(owner, epoch + 1)
                .await
                .is_err()
        );
        assert_eq!(
            database.history_delivery_status().await.unwrap()["ceiling"],
            second
        );
        let reopened = Database::connect_with_max(isolated.as_str(), 1)
            .await
            .unwrap();
        assert_eq!(reopened.history_delivery_status().await.unwrap(), fence);
        reopened
            .history_resume_delivery(owner, epoch)
            .await
            .unwrap();
        assert_eq!(
            crate::request_history::migration::export_page(&database, &client, 1)
                .await
                .unwrap(),
            1
        );
        assert_eq!(*sent.lock().unwrap(), vec![first, second, third]);
        assert_eq!(database.history_pending_count().await.unwrap(), 0);
        assert!(database.history_delivery_status().await.unwrap()["ceiling"].is_null());
        // A baseline can acquire its first target without advancing the fence.
        // Protect even the as-yet unbound run until the HTTP/ACK lease ends.
        database.history_fence_delivery(owner).await.unwrap();
        sqlx::query(
            "INSERT INTO request_history_baseline_runs
                (owner,epoch,ceiling,source_snapshot,status,created_at,updated_at)
             SELECT owner,epoch,ceiling,'fixture','active',1,1 FROM request_history_delivery_control WHERE id=1",
        )
        .execute(&database.pool).await.unwrap();
        let unbound = database.history_check_export_target(&client).await.unwrap();
        let lease = database
            .history_delivery_lease(&unbound)
            .await
            .unwrap()
            .unwrap();
        let conflict =
            sqlx::query("SELECT owner FROM request_history_baseline_runs FOR UPDATE NOWAIT")
                .execute(&writer_database.pool)
                .await
                .unwrap_err();
        assert_nowait(conflict.into());
        lease.rollback().await.unwrap();
        sqlx::query("UPDATE request_history_baseline_runs SET target_identity=$1 WHERE status='active'")
            .bind(serde_json::json!({"database":"test","table":"request_history_v1","authority":"table:B","schema_hash":"test"}).to_string())
            .execute(&database.pool).await.unwrap();
        assert!(matches!(
            database.history_delivery_lease(&unbound).await,
            Err(HistoryError::Changed)
        ));
        assert_eq!(*sent.lock().unwrap(), vec![first, second, third]);
        reopened.close().await;
        writer_database.close().await;
        database.close().await;
        server.abort();
        sqlx::query(sqlx::AssertSqlSafe(format!("DROP SCHEMA {schema} CASCADE")))
            .execute(&admin)
            .await
            .unwrap();
        admin.close().await;
    }
    #[tokio::test]
    #[ignore = "existing CI supplies the real PostgreSQL service"]
    async fn request_history_real_services_acceptance_capture_fence_skips_writer_and_reads_committed_source()
     {
        let postgres = std::env::var("MTC_TEST_POSTGRES_URL").expect("PostgreSQL acceptance URL");
        let admin = sqlx::PgPool::connect(&postgres).await.unwrap();
        let schema = format!("history_capture_fence_{}", Uuid::now_v7().simple());
        sqlx::query(sqlx::AssertSqlSafe(format!("CREATE SCHEMA {schema}")))
            .execute(&admin)
            .await
            .unwrap();
        let mut isolated = url::Url::parse(&postgres).unwrap();
        isolated
            .query_pairs_mut()
            .append_pair("options", &format!("-csearch_path={schema}"));
        let database = Database::connect_with_max(isolated.as_str(), 2)
            .await
            .unwrap();
        database.migrate().await.unwrap();
        database.history_start().await.unwrap();
        let event = Uuid::now_v7();
        sqlx::query("INSERT INTO request_events (event_id,tenant_id,key_id,request_id,event_at,event_kind,protocol,model,status_code,input_tokens,output_tokens,cost_micros) VALUES ($1,$2,$3,$4,$5,'capture-fence','openai','fixture',200,0,0,0)")
            .bind(event.to_string()).bind(Uuid::now_v7().to_string()).bind(Uuid::now_v7().to_string()).bind(Uuid::now_v7().to_string()).bind(unix_millis()).execute(&database.pool).await.unwrap();
        let mut capture = database.pool.begin().await.unwrap();
        let old_revision:i64=sqlx::query_scalar("SELECT revision FROM request_history_export WHERE source='event' AND request_id=$1 FOR UPDATE")
            .bind(event.to_string()).fetch_one(&mut *capture).await.unwrap();
        let writer_database = database
            .clone()
            .with_auxiliary_pool_max_connections(1)
            .independent_persistence_pool();
        let application = format!("history-writer-{}", Uuid::now_v7().simple());
        let writer = {
            let database = writer_database.clone();
            let application = application.clone();
            tokio::spawn(async move {
                let mut transaction = database.pool.begin().await.unwrap();
                sqlx::query("SELECT set_config('application_name',$1,true)")
                    .bind(application)
                    .execute(&mut *transaction)
                    .await
                    .unwrap();
                sqlx::query("UPDATE request_events SET status_code=202 WHERE event_id=$1")
                    .bind(event.to_string())
                    .execute(&mut *transaction)
                    .await
                    .unwrap();
                transaction.commit().await.unwrap();
            })
        };
        tokio::time::timeout(Duration::from_secs(3),async {
            loop {
                let blocked:i64=sqlx::query_scalar("SELECT COUNT(*) FROM pg_stat_activity WHERE application_name=$1 AND wait_event_type='Lock'")
                    .bind(&application).fetch_one(&admin).await.unwrap();
                if blocked==1 {break;}
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }).await.expect("writer must reach its real AFTER-trigger journal fence");
        // An uncommitted source UPDATE waiting in its trigger is invisible to
        // a plain MVCC source SELECT, which must not request a conflicting lock.
        let committed: i64 = tokio::time::timeout(
            Duration::from_secs(3),
            sqlx::query_scalar("SELECT status_code FROM request_events WHERE event_id=$1")
                .bind(event.to_string())
                .fetch_one(&mut *capture),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(committed, 200);
        tokio::time::timeout(Duration::from_secs(3), database.history_capture_pending(64))
            .await
            .unwrap()
            .unwrap();
        let copied: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM request_history_immutable_outbox WHERE request_id=$1",
        )
        .bind(event.to_string())
        .fetch_one(&database.pool)
        .await
        .unwrap();
        assert_eq!(
            copied, 0,
            "locked journal rows are skipped, never copied without their fence"
        );
        capture.rollback().await.unwrap();
        writer.await.unwrap();
        database.history_capture_pending(64).await.unwrap();
        let row = sqlx::query(
            "SELECT revision,snapshot FROM request_history_immutable_outbox WHERE request_id=$1",
        )
        .bind(event.to_string())
        .fetch_one(&database.pool)
        .await
        .unwrap();
        assert!(row.try_get::<i64, _>("revision").unwrap() > old_revision);
        let envelope: Value =
            serde_json::from_str(&row.try_get::<String, _>("snapshot").unwrap()).unwrap();
        assert_eq!(envelope["originals"]["event"]["status_code"], 202);
        writer_database.close().await;
        database.close().await;
        sqlx::query(sqlx::AssertSqlSafe(format!("DROP SCHEMA {schema} CASCADE")))
            .execute(&admin)
            .await
            .unwrap();
        admin.close().await;
    }
}
