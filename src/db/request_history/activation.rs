//! Post-commit activation coverage; request producers never call this module.
use super::*;

pub(super) const ACTIVATION_PROOF_SQL: &str = "SELECT phase='legacy' OR (phase='drained' AND EXISTS (SELECT 1 FROM request_history_baseline_runs r WHERE r.owner=request_history_activation.baseline_owner AND r.epoch=request_history_activation.baseline_epoch AND r.status='source_complete')) FROM request_history_activation WHERE id=1";

#[derive(serde::Deserialize, serde::Serialize)]
struct HorizonIdentity {
    pid: i64,
    backend_start: Option<String>,
    virtualxid: String,
}

// A virtual transaction can hold an old snapshot without an assigned XID.
// Activity is supplementary: another role can hide backend_start, and a
// backend can be absent from the activity snapshot. Neither proves drain.
async fn active_cohort(
    tx: &mut Transaction<'_, Any>,
    previous: Option<&str>,
) -> Result<Vec<HorizonIdentity>, HistoryError> {
    if let Some(json) = previous {
        // Reject malformed persisted identities before the SQL join can
        // silently discard them. Older cohorts have a timestamp string.
        let old: Vec<HorizonIdentity> = serde_json::from_str(json)?;
        if old.is_empty() || old.iter().any(|i| i.pid <= 0 || i.virtualxid.is_empty()) {
            return Err(HistoryError::Mismatch);
        }
    }
    let rows = sqlx::query(
        "SELECT l.pid::bigint AS pid, l.virtualxid::text AS virtualxid,
                CASE WHEN $1::text IS NULL THEN a.backend_start::text
                     ELSE old.backend_start END AS backend_start
         FROM pg_catalog.pg_locks l
         LEFT JOIN pg_catalog.pg_stat_activity a ON a.pid = l.pid
         LEFT JOIN jsonb_to_recordset($1::text::jsonb)
             AS old(pid bigint, virtualxid text, backend_start text)
           ON old.pid = l.pid AND old.virtualxid = l.virtualxid::text
         WHERE l.locktype = 'virtualxid' AND l.mode = 'ExclusiveLock' AND l.granted
           AND l.pid <> pg_backend_pid()
           AND (a.datid IS NULL OR a.datid =
                (SELECT oid FROM pg_catalog.pg_database WHERE datname = current_database()))
           AND ($1::text IS NULL OR (old.pid IS NOT NULL AND
                (old.backend_start IS NULL OR a.backend_start IS NULL
                 OR a.backend_start = old.backend_start::timestamptz)))
         ORDER BY l.pid",
    )
    .bind(previous)
    .fetch_all(&mut **tx)
    .await?;
    rows.iter()
        .map(|row| {
            Ok(HorizonIdentity {
                pid: row.try_get("pid")?,
                backend_start: row.try_get("backend_start")?,
                virtualxid: row.try_get("virtualxid")?,
            })
        })
        .collect()
}

impl Database {
    pub(super) async fn history_require_unprepared(
        transaction: &mut Transaction<'_, Any>,
    ) -> Result<(), HistoryError> {
        let maximum: String = sqlx::query_scalar("SHOW max_prepared_transactions")
            .fetch_one(&mut **transaction)
            .await?;
        if maximum != "0" {
            return Err(HistoryError::Invalid(
                "activation horizon requires prepared transactions disabled",
            ));
        }
        Ok(())
    }

    pub(super) async fn history_mark_activation(
        transaction: &mut Transaction<'_, Any>,
    ) -> Result<(), HistoryError> {
        sqlx::query("UPDATE request_history_activation SET epoch=epoch+1,phase='pending',transactions_json=NULL,baseline_owner=NULL,baseline_epoch=NULL WHERE id=1")
            .execute(&mut **transaction).await?;
        Ok(())
    }

    /// One inspection, never a wait on request locks. A pending cohort survives
    /// process loss. If no cohort was durably recorded after activation COMMIT,
    /// a new post-commit cohort is conservative, including no-XID RR readers.
    pub(crate) async fn history_capture_horizon_ready(&self) -> Result<bool, HistoryError> {
        if matches!(self.backend, DatabaseBackend::Sqlite) {
            return Ok(true);
        }
        let mut transaction = self.pool.begin().await?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
            .execute(&mut *transaction)
            .await?;
        let row=sqlx::query("SELECT phase,transactions_json FROM request_history_activation WHERE id=1 FOR UPDATE NOWAIT")
            .fetch_one(&mut *transaction).await?;
        let phase: String = row.try_get("phase")?;
        if phase == "legacy" || phase == "drained" {
            return Ok(true);
        }
        let mode: String = sqlx::query_scalar("SELECT mode FROM request_history_state WHERE id=1")
            .fetch_one(&mut *transaction)
            .await?;
        if mode != "shadow" {
            return Err(HistoryError::Changed);
        }
        Self::history_require_unprepared(&mut transaction).await?;
        let previous: Option<String> = row.try_get("transactions_json")?;
        match (phase.as_str(), previous.as_deref()) {
            ("pending", None) | ("observing", Some(_)) => {}
            _ => return Err(HistoryError::Mismatch),
        }
        let pending = active_cohort(&mut transaction, previous.as_deref()).await?;
        let ready = pending.is_empty();
        sqlx::query(
            "UPDATE request_history_activation SET phase=$1,transactions_json=$2 WHERE id=1",
        )
        .bind(if ready { "drained" } else { "observing" })
        .bind(serde_json::to_string(&pending)?)
        .execute(&mut *transaction)
        .await?;
        transaction.commit().await?;
        Ok(ready)
    }

    #[cfg(test)]
    pub(crate) async fn wait_for_history_capture_horizon(&self) {
        tokio::time::timeout(Duration::from_secs(5), async {
            while !self.history_capture_horizon_ready().await.unwrap() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("pre-activation transactions did not drain before history backfill");
    }

    pub(crate) async fn history_activation_baseline_proved(&self) -> Result<bool, HistoryError> {
        if matches!(self.backend, DatabaseBackend::Sqlite) {
            return Ok(true);
        }
        Ok(sqlx::query_scalar(ACTIVATION_PROOF_SQL)
            .fetch_one(&self.pool)
            .await?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    #[ignore = "existing CI supplies the real PostgreSQL service"]
    async fn request_history_real_services_acceptance_activation_horizon_limited_visibility() {
        let postgres = std::env::var("MTC_TEST_POSTGRES_URL").unwrap();
        let fixture = crate::db::test_support::PostgresTestDatabase::create(&postgres).await;
        let observer = Database::connect_with_max(fixture.url(), 1).await.unwrap();
        let other = Database::connect_with_max(&postgres, 1).await.unwrap();
        let mut foreign = other.pool.begin().await.unwrap();
        let foreign_pid: i64 = sqlx::query_scalar("SELECT pg_backend_pid()::bigint")
            .fetch_one(&mut *foreign)
            .await
            .unwrap();

        // Cache activity *before* the reader connects. pg_locks is live even
        // when this transaction's activity snapshot lacks the backend.
        let mut tx = observer.pool.begin().await.unwrap();
        let _: i64 = sqlx::query_scalar("SELECT count(*) FROM pg_stat_activity")
            .fetch_one(&mut *tx)
            .await
            .unwrap();
        let reader = Database::connect_with_max(fixture.url(), 1).await.unwrap();
        let mut rr = reader.pool.begin().await.unwrap();
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
            .execute(&mut *rr)
            .await
            .unwrap();
        let (pid, xid): (i64, Option<String>) = sqlx::query_as(
            "SELECT pg_backend_pid()::bigint, pg_current_xact_id_if_assigned()::text",
        )
        .fetch_one(&mut *rr)
        .await
        .unwrap();
        assert!(xid.is_none());
        let visible_rows: i64 =
            sqlx::query_scalar("SELECT count(*) FROM pg_stat_activity WHERE pid::bigint=$1")
                .bind(pid)
                .fetch_one(&mut *tx)
                .await
                .unwrap();
        assert_eq!(visible_rows, 0);
        let missing = active_cohort(&mut tx, None).await.unwrap();
        assert!(!missing.iter().any(|i| i.pid == foreign_pid));
        let identity = missing.iter().find(|i| i.pid == pid).unwrap();
        assert!(identity.backend_start.is_none());
        let unknown = serde_json::to_string(&[identity]).unwrap();
        assert_eq!(
            active_cohort(&mut tx, Some(&unknown)).await.unwrap().len(),
            1
        );
        tx.rollback().await.unwrap();

        let mut tx = observer.pool.begin().await.unwrap();
        let mut known = active_cohort(&mut tx, Some(&unknown)).await.unwrap();
        assert_eq!(known.len(), 1);
        let visible = active_cohort(&mut tx, None).await.unwrap();
        let original = visible.iter().find(|i| i.pid == pid).unwrap();
        assert!(original.backend_start.is_some());
        let persisted = serde_json::to_string(&[original]).unwrap();
        // A different start time is positive evidence of PID reuse.
        known[0].backend_start = Some("2000-01-01T00:00:00Z".into());
        let reused = serde_json::to_string(&known).unwrap();
        assert!(
            active_cohort(&mut tx, Some(&reused))
                .await
                .unwrap()
                .is_empty()
        );
        // No grants: this predefined role cannot see other users' start times.
        sqlx::query("SET LOCAL ROLE pg_read_all_settings")
            .execute(&mut *tx)
            .await
            .unwrap();
        let hidden = active_cohort(&mut tx, None).await.unwrap();
        assert!(
            hidden
                .iter()
                .find(|i| i.pid == pid)
                .unwrap()
                .backend_start
                .is_none()
        );
        let retained = active_cohort(&mut tx, Some(&persisted)).await.unwrap();
        assert_eq!(serde_json::to_string(&retained).unwrap(), persisted);
        rr.rollback().await.unwrap();
        // Same backend, new virtual transaction: never append it to the cohort.
        let mut next = reader.pool.begin().await.unwrap();
        let next_pid: i64 = sqlx::query_scalar("SELECT pg_backend_pid()::bigint")
            .fetch_one(&mut *next)
            .await
            .unwrap();
        assert_eq!(next_pid, pid);
        assert!(
            active_cohort(&mut tx, Some(&unknown))
                .await
                .unwrap()
                .is_empty()
        );
        next.rollback().await.unwrap();
        tx.rollback().await.unwrap();
        foreign.rollback().await.unwrap();
        reader.close().await;
        other.close().await;
        observer.close().await;
        fixture.cleanup().await;
    }

    async fn insert_event(tx: &mut Transaction<'_, Any>, event: Uuid) {
        sqlx::query("INSERT INTO request_events (event_id,tenant_id,key_id,request_id,event_at,event_kind,protocol,model,status_code,input_tokens,output_tokens,cost_micros) VALUES ($1,$2,$3,$4,42,'horizon','openai','fixture',200,0,0,0)")
            .bind(event.to_string()).bind(Uuid::now_v7().to_string()).bind(Uuid::now_v7().to_string()).bind(Uuid::now_v7().to_string()).execute(&mut **tx).await.unwrap();
    }

    #[tokio::test]
    #[ignore = "existing CI supplies the real PostgreSQL service"]
    async fn request_history_real_services_acceptance_activation_horizon_covers_old_no_xid_snapshots()
     {
        let postgres = std::env::var("MTC_TEST_POSTGRES_URL").unwrap();
        let fixture = crate::db::test_support::PostgresTestDatabase::create(&postgres).await;
        let database = Database::connect_with_max(fixture.url(), 1).await.unwrap();
        database.migrate().await.unwrap();
        database.history_bootstrap_capture().await.unwrap();
        // Simulate the known deployed v1 functions; trigger/partition OIDs stay
        // unchanged when PrepareActivation replaces only function bodies.
        for definition in database
            .history_capture_definitions_with_change_guards(false, false)
            .unwrap()
        {
            let old=definition.body.replacen("BEGIN IF (SELECT mode FROM request_history_state WHERE id=1)='off' THEN RETURN NULL; END IF; ","BEGIN ",1);
            let manifest = format!(
                "mtc-history-bootstrap-v1-{}",
                crate::request_history::canonical_hash(&(
                    1,
                    definition.table,
                    definition.event,
                    &old
                ))
                .unwrap()
            );
            sqlx::raw_sql(sqlx::AssertSqlSafe(format!("CREATE OR REPLACE FUNCTION {}() RETURNS trigger LANGUAGE plpgsql VOLATILE SECURITY INVOKER AS $history${old}$history$; COMMENT ON FUNCTION {}() IS '{manifest}';",definition.name,definition.name))).execute(&database.pool).await.unwrap();
        }
        let roots_before:Vec<i64>=sqlx::query_scalar("SELECT t.oid::BIGINT FROM pg_trigger t JOIN pg_class c ON c.oid=t.tgrelid WHERE c.relnamespace=to_regnamespace(current_schema()) AND t.tgname LIKE 'history_%' ORDER BY t.oid").fetch_all(&database.pool).await.unwrap();
        let writers = Database::connect_with_max(fixture.url(), 2).await.unwrap();
        let mut rr = writers.pool.begin().await.unwrap();
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
            .execute(&mut *rr)
            .await
            .unwrap();
        let mode: String = sqlx::query_scalar("SELECT mode FROM request_history_state WHERE id=1")
            .fetch_one(&mut *rr)
            .await
            .unwrap();
        assert_eq!(mode, "off");
        let xid: Option<String> =
            sqlx::query_scalar("SELECT pg_current_xact_id_if_assigned()::TEXT")
                .fetch_one(&mut *rr)
                .await
                .unwrap();
        assert!(xid.is_none());
        database.history_prepare_activation().await.unwrap();
        database.install_prior_terminal_capture().await;
        database.history_prepare_activation().await.unwrap();
        database.history_prepare_activation().await.unwrap();
        let roots_after:Vec<i64>=sqlx::query_scalar("SELECT t.oid::BIGINT FROM pg_trigger t JOIN pg_class c ON c.oid=t.tgrelid WHERE c.relnamespace=to_regnamespace(current_schema()) AND t.tgname LIKE 'history_%' ORDER BY t.oid").fetch_all(&database.pool).await.unwrap();
        assert_eq!(roots_before, roots_after);
        let mut rc = writers.pool.begin().await.unwrap();
        let rc_event = Uuid::now_v7();
        insert_event(&mut rc, rc_event).await;
        database.history_activate_capture().await.unwrap();
        assert_eq!(database.history_mode().await.unwrap(), "shadow");
        assert!(!database.history_capture_horizon_ready().await.unwrap());
        assert!(database.history_backfill_page(64).await.is_err());
        assert!(database.history_prepare_activation().await.is_err());
        let rr_event = Uuid::now_v7();
        insert_event(&mut rr, rr_event).await;
        let pending: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM request_history_export WHERE source='event'")
                .fetch_one(&database.pool)
                .await
                .unwrap();
        assert_eq!(
            pending, 0,
            "both old-snapshot/off writes need subsequent coverage"
        );
        rr.commit().await.unwrap();
        assert!(!database.history_capture_horizon_ready().await.unwrap());
        rc.commit().await.unwrap();
        database.wait_for_history_capture_horizon().await;
        while !database.history_backfill_done().await.unwrap() {
            database.history_backfill_page(64).await.unwrap();
        }
        let captured:i64=sqlx::query_scalar("SELECT COUNT(*) FROM request_history_export WHERE source='event' AND request_id IN ($1,$2)").bind(rc_event.to_string()).bind(rr_event.to_string()).fetch_one(&database.pool).await.unwrap();
        assert_eq!(captured, 2);
        assert!(
            database.history_switch(true).await.is_err(),
            "horizon alone is not baseline or cutover proof"
        );
        let source = Database::connect_with_max(fixture.url(), 1).await.unwrap();
        let owner = Uuid::now_v7();
        let snapshot = database
            .history_begin_source_snapshot(&source, owner)
            .await
            .unwrap();
        let epoch = snapshot.receipt["epoch"].as_i64().unwrap();
        let mut tx = snapshot.transaction;
        let covered: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM request_events WHERE event_id IN ($1,$2)")
                .bind(rc_event.to_string())
                .bind(rr_event.to_string())
                .fetch_one(&mut *tx)
                .await
                .unwrap();
        assert_eq!(
            covered, 2,
            "a fresh RR after natural drain includes both late commits"
        );
        tx.rollback().await.unwrap();
        database
            .history_abort_source_snapshot(owner, epoch)
            .await
            .unwrap();
        source.close().await;
        writers.close().await;
        database.close().await;
        fixture.cleanup().await;
    }
}
