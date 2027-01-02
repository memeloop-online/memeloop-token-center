//! Off-mode bootstrap: one short table transaction, then a separate state flip.
//! PostgreSQL catalogs are the durable version manifest; no new schema is needed.
use super::*;

const MAINTENANCE_LOCK: i64 = 5569905361512744002;

impl Database {
    // Preserve historical bodies and manifests, including the first located
    // release which enqueued both OLD and NEW even for an unchanged request.
    fn prior_capture_versions(&self) -> Result<Vec<CaptureDefinition>, HistoryError> {
        let mut versions =
            self.history_capture_catalog(true, true, true, true, DependencyCapture::Unlocated)?;
        versions.extend(self.history_capture_catalog(
            true,
            true,
            true,
            true,
            DependencyCapture::Located,
        )?);
        versions.extend(
            self.history_capture_catalog(
                true,
                true,
                true,
                true,
                DependencyCapture::DistinctRequests,
            )?
            .into_iter()
            .filter(|d| d.table == "request_egress_attempts" && d.event == "UPDATE"),
        );
        // The last key INSERT already used a single event pass. Tenant and
        // principal INSERTs at that revision still match Unlocated above.
        versions.extend(
            self.history_capture_catalog(
                true,
                true,
                true,
                true,
                DependencyCapture::ChangedEgressAndProjectedKeys,
            )?
            .into_iter()
            .filter(|d| d.table == "key_records" && d.event == "INSERT"),
        );
        // The preceding deployed catalog still fanned request-only changes
        // out to every sibling event, including egress byte progress.
        versions.extend(self.history_capture_catalog(
            true,
            true,
            true,
            true,
            DependencyCapture::FreshCredentialInserts,
        )?);
        let distinct_predecessor =
            self.history_capture_catalog(true, true, true, false, DependencyCapture::Unlocated)?;
        versions.extend(
            distinct_predecessor
                .into_iter()
                .filter(|d| d.table == "terminal_projection_outbox" && d.event == "UPDATE"),
        );
        for prior in self.history_capture_catalog(
            false,
            false,
            self.can_drain_deferred_terminal_events(),
            false,
            DependencyCapture::Unlocated,
        )? {
            versions.push(prior.without_off_guard()?);
            versions.push(prior);
        }
        Ok(versions)
    }

    /// The caller holds the bootstrap mutex and the capture-state barrier.
    /// Keep trigger OIDs and partition clones; reject any unrecognized body.
    pub(super) async fn upgrade_history_dependencies(
        &self,
        tx: &mut Transaction<'_, Any>,
    ) -> Result<(), HistoryError> {
        let versions = self.prior_capture_versions()?;
        let current = self.current_capture_catalog(true)?;
        for (previous, next) in versions.iter().zip(&current) {
            if previous.body == next.body || next.matches(tx).await? {
                continue;
            }
            if !next.matches_version(tx, &versions).await? {
                return Err(HistoryError::Verification(
                    "unknown history dependency capture",
                ));
            }
            sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
                "CREATE OR REPLACE FUNCTION {}() RETURNS trigger LANGUAGE plpgsql VOLATILE SECURITY INVOKER AS $history${}$history$; COMMENT ON FUNCTION {}() IS '{}';",
                next.name, next.body, next.name, next.manifest,
            ))).execute(&mut **tx).await?;
            if !next.matches(tx).await? {
                return Err(HistoryError::Verification(
                    "history dependency capture upgrade",
                ));
            }
        }
        Ok(())
    }

    pub(super) async fn history_bootstrap_maintenance_lock(
        transaction: &mut Transaction<'_, Any>,
    ) -> Result<(), HistoryError> {
        let acquired: bool = sqlx::query_scalar(
            "SELECT pg_try_advisory_xact_lock(hashtextextended(current_schema(),$1))",
        )
        .bind(MAINTENANCE_LOCK)
        .fetch_one(&mut **transaction)
        .await?;
        if !acquired {
            return Err(HistoryError::Changed);
        }
        Ok(())
    }

    pub async fn history_bootstrap_capture(&self) -> Result<Value, HistoryError> {
        if matches!(self.backend, DatabaseBackend::Sqlite) {
            return Err(HistoryError::Invalid(
                "incremental capture bootstrap requires PostgreSQL",
            ));
        }
        let definitions = self.history_capture_definitions()?;
        let mut installed = Vec::new();
        let mut pending = Vec::new();
        for group in definitions.chunks(3) {
            let table = group[0].table;
            let result: Result<(), HistoryError> = async {
                let mut transaction = self.pool.begin().await?;
                // Table first: do not hold the state row while waiting for a
                // live writer. Every contested table fails immediately.
                sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
                    "LOCK TABLE {table} IN SHARE ROW EXCLUSIVE MODE NOWAIT"
                )))
                .execute(&mut *transaction)
                .await?;
                Self::history_bootstrap_maintenance_lock(&mut transaction).await?;
                let mode: String = sqlx::query_scalar(
                    "SELECT mode FROM request_history_state WHERE id=1 FOR SHARE NOWAIT",
                )
                .fetch_one(&mut *transaction)
                .await?;
                if mode != "off" {
                    return Err(HistoryError::Changed);
                }
                for definition in group {
                    if !definition.matches(&mut transaction).await? {
                        sqlx::raw_sql(sqlx::AssertSqlSafe(definition.sql.clone()))
                            .execute(&mut *transaction)
                            .await?;
                    }
                    if !definition.matches(&mut transaction).await? {
                        return Err(HistoryError::Verification("capture catalog definition"));
                    }
                }
                transaction.commit().await?;
                Ok(())
            }
            .await;
            match result {
                Ok(()) => installed.push(table),
                Err(HistoryError::Sql(error))
                    if error
                        .as_database_error()
                        .and_then(|error| error.code())
                        .as_deref()
                        == Some("55P03") =>
                {
                    pending.push(table)
                }
                Err(error) => return Err(error),
            }
        }
        Ok(
            serde_json::json!({"mode":"off","installed":installed,"pending":pending,"capture_version":1}),
        )
    }

    /// Upgrade only a known off-mode function body. Trigger OIDs, partition
    /// clones and source table locks are untouched; unknown catalogs fail closed.
    pub async fn history_prepare_activation(&self) -> Result<(), HistoryError> {
        if !matches!(self.backend, DatabaseBackend::PostgreSql) {
            return Err(HistoryError::Invalid(
                "activation preparation requires PostgreSQL",
            ));
        }
        let mut transaction = self.pool.begin().await?;
        Self::history_bootstrap_maintenance_lock(&mut transaction).await?;
        let mode: String = sqlx::query_scalar(
            "SELECT mode FROM request_history_state WHERE id=1 FOR SHARE NOWAIT",
        )
        .fetch_one(&mut *transaction)
        .await?;
        if mode != "off" {
            return Err(HistoryError::Changed);
        }
        Self::history_require_unprepared(&mut transaction).await?;
        let previous_definitions =
            self.history_capture_definitions_with_change_guards(false, false)?;
        let predecessors = self.prior_capture_versions()?;
        for definition in self.history_capture_definitions()? {
            if definition.matches(&mut transaction).await? {
                continue;
            }
            let previous = previous_definitions
                .iter()
                .find(|old| old.name == definition.name)
                .ok_or(HistoryError::Mismatch)?;
            let old = previous.without_off_guard()?;
            let known = previous.matches(&mut transaction).await?
                || old.matches(&mut transaction).await?
                || definition
                    .matches_version(&mut transaction, &predecessors)
                    .await?
                || self
                    .prior_terminal_matches(&definition, &mut transaction)
                    .await?;
            if !known {
                return Err(HistoryError::Verification(
                    "unknown activation function catalog",
                ));
            }
            let sql = format!(
                "CREATE OR REPLACE FUNCTION {}() RETURNS trigger LANGUAGE plpgsql VOLATILE SECURITY INVOKER AS $history${}$history$; COMMENT ON FUNCTION {}() IS '{}';",
                definition.name, definition.body, definition.name, definition.manifest
            );
            sqlx::raw_sql(sqlx::AssertSqlSafe(sql))
                .execute(&mut *transaction)
                .await?;
            if !definition.matches(&mut transaction).await? {
                return Err(HistoryError::Verification("activation function upgrade"));
            }
        }
        transaction.commit().await?;
        Ok(())
    }

    /// Replace only the known upstream UPDATE function. This changes no
    /// projected business value, capture epoch, source trigger or pending work.
    pub async fn history_upgrade_upstream_capture(&self) -> Result<Value, HistoryError> {
        if !matches!(self.backend, DatabaseBackend::PostgreSql) {
            return Err(HistoryError::Invalid(
                "upstream capture upgrade requires PostgreSQL",
            ));
        }
        let mut tx = self.pool.begin().await?;
        Self::history_bootstrap_maintenance_lock(&mut tx).await?;
        let mode: String = sqlx::query_scalar(
            "SELECT mode FROM request_history_state WHERE id=1 FOR SHARE NOWAIT",
        )
        .fetch_one(&mut *tx)
        .await?;
        let next = self
            .history_capture_definitions()?
            .into_iter()
            .find(|d| d.table == "upstream_accounts" && d.event == "UPDATE")
            .ok_or(HistoryError::Mismatch)?;
        if !next.matches(&mut tx).await? {
            let old = self
                .history_capture_definitions_with_upstream_changes(false)?
                .into_iter()
                .find(|d| d.name == next.name)
                .ok_or(HistoryError::Mismatch)?;
            if !old.matches(&mut tx).await? {
                return Err(HistoryError::Verification(
                    "unknown upstream update capture function",
                ));
            }
            sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
                "CREATE OR REPLACE FUNCTION {}() RETURNS trigger LANGUAGE plpgsql VOLATILE SECURITY INVOKER AS $history${}$history$; COMMENT ON FUNCTION {}() IS '{}';",
                next.name, next.body, next.name, next.manifest,
            ))).execute(&mut *tx).await?;
            if !next.matches(&mut tx).await? {
                return Err(HistoryError::Verification(
                    "upstream update capture upgrade",
                ));
            }
        }
        tx.commit().await?;
        Ok(serde_json::json!({"mode":mode,"upstream_update_capture_upgraded":true}))
    }

    async fn prior_terminal_matches(
        &self,
        next: &CaptureDefinition,
        tx: &mut Transaction<'_, Any>,
    ) -> Result<bool, HistoryError> {
        if next.table != "terminal_projection_outbox" || next.event != "UPDATE" {
            return Ok(false);
        }
        self.history_capture_definitions_with_guards(true, true, true, false)?
            .into_iter()
            .find(|d| d.name == next.name)
            .ok_or(HistoryError::Mismatch)?
            .matches(tx)
            .await
    }

    /// Replace only known terminal lifecycle UPDATE functions. This changes no
    /// projected business value, capture epoch, source trigger or pending work.
    pub async fn history_upgrade_terminal_capture(&self) -> Result<Value, HistoryError> {
        if !matches!(self.backend, DatabaseBackend::PostgreSql) {
            return Err(HistoryError::Invalid(
                "terminal capture upgrade requires PostgreSQL",
            ));
        }
        let mut tx = self.pool.begin().await?;
        Self::history_bootstrap_maintenance_lock(&mut tx).await?;
        let mode: String = sqlx::query_scalar(
            "SELECT mode FROM request_history_state WHERE id=1 FOR SHARE NOWAIT",
        )
        .fetch_one(&mut *tx)
        .await?;
        let previous = self.history_capture_definitions_with_change_guards(true, false)?;
        let predecessors = self.prior_capture_versions()?;
        let current = self.history_capture_definitions()?;
        for table in [
            "terminal_projection_outbox",
            "request_records",
            "response_archive_spools",
        ] {
            let next = current
                .iter()
                .find(|d| d.table == table && d.event == "UPDATE")
                .ok_or(HistoryError::Mismatch)?;
            if next.matches(&mut tx).await? {
                continue;
            }
            let old = previous
                .iter()
                .find(|d| d.name == next.name)
                .ok_or(HistoryError::Mismatch)?;
            let known = old.matches(&mut tx).await?
                || self.prior_terminal_matches(next, &mut tx).await?
                || next.matches_version(&mut tx, &predecessors).await?;
            if !known {
                return Err(HistoryError::Verification(
                    "unknown terminal update capture function",
                ));
            }
            sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
                "CREATE OR REPLACE FUNCTION {}() RETURNS trigger LANGUAGE plpgsql VOLATILE SECURITY INVOKER AS $history${}$history$; COMMENT ON FUNCTION {}() IS '{}';",
                next.name, next.body, next.name, next.manifest,
            ))).execute(&mut *tx).await?;
            if !next.matches(&mut tx).await? {
                return Err(HistoryError::Verification(
                    "terminal update capture upgrade",
                ));
            }
        }
        tx.commit().await?;
        Ok(serde_json::json!({"mode":mode,"terminal_update_capture_upgraded":true}))
    }

    pub async fn history_activate_capture(&self) -> Result<(), HistoryError> {
        if matches!(self.backend, DatabaseBackend::Sqlite) {
            return Err(HistoryError::Invalid(
                "incremental capture bootstrap requires PostgreSQL",
            ));
        }
        let definitions = self.history_capture_definitions()?;
        let mut transaction = self.pool.begin().await?;
        Self::history_bootstrap_maintenance_lock(&mut transaction).await?;
        Self::history_require_unprepared(&mut transaction).await?;
        // The maintenance mutex, not the business state barrier, protects the
        // catalog validation phase from another bootstrap/atomic installer.
        let mode: String = sqlx::query_scalar("SELECT mode FROM request_history_state WHERE id=1")
            .fetch_one(&mut *transaction)
            .await?;
        if mode != "off" {
            return Err(HistoryError::Changed);
        }
        let expected = definitions.len() as i64;
        for definition in definitions {
            if !definition.matches(&mut transaction).await? {
                return Err(HistoryError::Verification(
                    "capture bootstrap incomplete or changed",
                ));
            }
        }
        let actual:i64=sqlx::query_scalar("SELECT COUNT(*) FROM pg_trigger t JOIN pg_class c ON c.oid=t.tgrelid JOIN pg_namespace n ON n.oid=c.relnamespace JOIN pg_proc p ON p.oid=t.tgfoid WHERE n.nspname=current_schema() AND NOT t.tgisinternal AND t.tgparentid=0 AND t.tgname LIKE 'history_%' AND p.proname LIKE 'history_%'")
            .fetch_one(&mut *transaction).await?;
        if actual != expected {
            return Err(HistoryError::Verification(
                "unexpected capture catalog definitions",
            ));
        }
        // A single bounded maintenance wait queues behind short off-mode
        // writers instead of starving on continuous SHARE traffic. This local
        // lock-wait budget neither changes serve settings nor retries a failed
        // flip; later SHARE acquisitions can briefly queue behind this update.
        // It is not an end-to-end latency bound, and long holders still fail.
        sqlx::query("SET LOCAL lock_timeout='100ms'")
            .execute(&mut *transaction)
            .await?;
        // UPDATE takes the state barrier and rechecks off after a concurrent
        // row change. No catalog/source/object operation runs under this lock.
        let activated: Option<i64> = sqlx::query_scalar("UPDATE request_history_state SET mode='shadow',verified_revision=NULL,verification_json=NULL WHERE id=1 AND mode='off' RETURNING id::BIGINT")
            .fetch_optional(&mut *transaction).await?;
        if activated.is_none() {
            return Err(HistoryError::Changed);
        }
        self.require_operational_events_drained(&mut transaction)
            .await?;
        Self::history_mark_activation(&mut transaction).await?;
        transaction.commit().await?;
        Ok(())
    }
}

impl CaptureDefinition {
    fn without_off_guard(&self) -> Result<Self, HistoryError> {
        let body = self.body.replacen(
            "BEGIN IF (SELECT mode FROM request_history_state WHERE id=1)='off' THEN RETURN NULL; END IF; ",
            "BEGIN ", 1,
        );
        Ok(Self {
            table: self.table,
            event: self.event,
            name: self.name.clone(),
            manifest: format!(
                "mtc-history-bootstrap-v1-{}",
                crate::request_history::canonical_hash(&(1, self.table, self.event, &body))?
            ),
            body,
            sql: String::new(),
        })
    }

    async fn matches_version(
        &self,
        transaction: &mut Transaction<'_, Any>,
        versions: &[Self],
    ) -> Result<bool, HistoryError> {
        for version in versions.iter().filter(|version| version.name == self.name) {
            if version.matches(transaction).await? {
                return Ok(true);
            }
        }
        Ok(false)
    }

    pub(super) async fn matches(
        &self,
        transaction: &mut Transaction<'_, Any>,
    ) -> Result<bool, HistoryError> {
        let trigger_type = match self.event {
            "INSERT" => 5_i64,
            "UPDATE" => 17,
            "DELETE" => 9,
            _ => unreachable!("static capture events"),
        };
        Ok(sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM pg_trigger t JOIN pg_class c ON c.oid=t.tgrelid JOIN pg_namespace n ON n.oid=c.relnamespace JOIN pg_proc p ON p.oid=t.tgfoid JOIN pg_language l ON l.oid=p.prolang WHERE n.nspname=current_schema() AND c.relname=$1 AND t.tgname=$2 AND NOT t.tgisinternal AND t.tgenabled='O' AND t.tgtype::BIGINT=$3 AND t.tgqual IS NULL AND t.tgnargs=0 AND t.tgattr=''::int2vector AND t.tgoldtable IS NULL AND t.tgnewtable IS NULL AND p.pronamespace=n.oid AND p.proname=$2 AND p.prosrc=$4 AND obj_description(p.oid,'pg_proc')=$5 AND NOT p.prosecdef AND p.provolatile='v' AND p.proconfig IS NULL AND p.prorettype='trigger'::regtype AND l.lanname='plpgsql')")
            .bind(self.table).bind(&self.name).bind(trigger_type).bind(&self.body).bind(&self.manifest).fetch_one(&mut **transaction).await?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn install_unlocated_predecessors(database: &Database) {
        for (name, lease_guard, off_guard) in [
            ("history_terminal_projection_outbox_update", true, true),
            ("history_response_archive_spools_update", false, true),
            ("history_request_records_update", false, false),
        ] {
            let prior = database
                .history_capture_catalog(
                    false,
                    lease_guard,
                    true,
                    false,
                    DependencyCapture::Unlocated,
                )
                .unwrap()
                .into_iter()
                .find(|d| d.name == name)
                .unwrap();
            let prior = if off_guard {
                prior
            } else {
                prior.without_off_guard().unwrap()
            };
            sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
                "CREATE OR REPLACE FUNCTION {}() RETURNS trigger LANGUAGE plpgsql VOLATILE SECURITY INVOKER AS $history${}$history$; COMMENT ON FUNCTION {}() IS '{}';",
                prior.name, prior.body, prior.name, prior.manifest,
            ))).execute(&database.pool).await.unwrap();
        }
    }

    #[tokio::test]
    #[ignore = "requires the CI PostgreSQL service"]
    async fn request_history_real_services_acceptance_egress_upgrade_and_request_moves() {
        let postgres = std::env::var("MTC_TEST_POSTGRES_URL").unwrap();
        let fixture = crate::db::test_support::PostgresTestDatabase::create(&postgres).await;
        let database = Database::connect_with_max(fixture.url(), 2).await.unwrap();
        database.migrate().await.unwrap();
        database.history_bootstrap_capture().await.unwrap();
        install_unlocated_predecessors(&database).await;
        database.history_prepare_activation().await.unwrap();
        database.history_prepare_activation().await.unwrap();
        database.history_activate_capture().await.unwrap();
        install_unlocated_predecessors(&database).await;
        database.history_upgrade_terminal_capture().await.unwrap();
        database.history_upgrade_terminal_capture().await.unwrap();
        install_unlocated_predecessors(&database).await;
        let prior = database
            .history_capture_catalog(true, true, true, true, DependencyCapture::Unlocated)
            .unwrap()
            .into_iter()
            .find(|d| d.name == "history_request_egress_attempts_insert")
            .unwrap();
        sqlx::raw_sql(sqlx::AssertSqlSafe(prior.sql))
            .execute(&database.pool)
            .await
            .unwrap();
        for version in [
            DependencyCapture::Located,
            DependencyCapture::DistinctRequests,
            DependencyCapture::FreshCredentialInserts,
        ] {
            let previous = database
                .history_capture_catalog(true, true, true, true, version)
                .unwrap()
                .into_iter()
                .find(|d| d.name == "history_request_egress_attempts_update")
                .unwrap();
            sqlx::raw_sql(sqlx::AssertSqlSafe(previous.sql))
                .execute(&database.pool)
                .await
                .unwrap();
            database.migrate().await.unwrap();
        }
        database.migrate().await.unwrap();
        sqlx::raw_sql("INSERT INTO request_record_locators(id,created_at,tenant_id,key_id) VALUES ('request',1,'tenant','key');
            INSERT INTO request_records (id,tenant_id,key_id,created_at,protocol,model,input_tokens,output_tokens,cost_micros,request_object,reservation_id,currency) VALUES ('request','tenant','key',1,'openai','fixture',1,1,1,'gap://fixture/request','reservation','USD');
            INSERT INTO request_event_locators(id,created_at,tenant_id,key_id,request_id) VALUES ('event',2,'tenant','key','request');
            INSERT INTO request_events (event_id,tenant_id,key_id,request_id,event_at,event_kind,protocol,model,input_tokens,output_tokens,cost_micros) VALUES ('event','tenant','key','request',2,'started','openai','fixture',0,0,0);
            DELETE FROM request_history_export;").execute(&database.pool).await.unwrap();
        let mut tx = database.pool.begin().await.unwrap();
        sqlx::query("SET LOCAL plan_cache_mode = force_generic_plan")
            .execute(&mut *tx)
            .await
            .unwrap();
        sqlx::query("INSERT INTO request_egress_attempts (request_id,attempt_id,outbound_attempt,connect_attempt,route_id,upstream_account_id,credential_generation,transport_revision,observed_at,snapshot_json,transport_json) VALUES ('request','attempt',1,1,'route','account',1,1,2,'{}','{}')")
            .execute(&mut *tx).await.unwrap();
        let locks: i64 = sqlx::query_scalar("SELECT count(*) FROM pg_locks WHERE pid=pg_backend_pid() AND relation IN (SELECT inhrelid FROM pg_inherits WHERE inhparent IN ('request_records'::regclass,'request_events'::regclass))")
            .fetch_one(&mut *tx).await.unwrap();
        assert_eq!(locks, 0);
        let count: i64 = sqlx::query_scalar("SELECT count(*) FROM request_history_export WHERE tenant_id='tenant' AND key_id='key' AND ((source='native' AND request_id='request' AND created_at=1) OR (source='event' AND request_id='event' AND created_at=2))")
            .fetch_one(&mut *tx).await.unwrap();
        assert_eq!(count, 2);
        sqlx::raw_sql(
            "CREATE TEMP TABLE capture_writes (request_id TEXT);
             CREATE FUNCTION track_write() RETURNS trigger LANGUAGE plpgsql AS $$
             BEGIN INSERT INTO capture_writes VALUES (NEW.request_id); RETURN NULL; END $$;
             CREATE TRIGGER track_write AFTER INSERT OR UPDATE ON request_history_export
             FOR EACH ROW EXECUTE FUNCTION track_write();
             INSERT INTO request_record_locators(id,created_at,tenant_id,key_id) VALUES ('other',3,'tenant','key');
             INSERT INTO request_event_locators(id,created_at,tenant_id,key_id,request_id) VALUES ('other-event',4,'tenant','key','other');",
        )
        .execute(&mut *tx)
        .await
        .unwrap();
        let progress = "UPDATE request_egress_attempts SET response_payload_bytes=3 WHERE attempt_id='attempt'";
        let both = &["event", "request"][..];
        for (sql, expected) in [
            (progress, &["request"][..]),
            (progress, &[]),
            // An unchanged snapshot can still become the selected attempt.
            (
                "UPDATE request_egress_attempts SET final_response=1 WHERE attempt_id='attempt'",
                both,
            ),
            (
                "UPDATE request_egress_attempts SET snapshot_json='{\"corrected\":true}' WHERE attempt_id='attempt'",
                both,
            ),
            (
                "UPDATE request_egress_attempts SET request_id='other' WHERE attempt_id='attempt'",
                &["event", "other", "other-event", "request"],
            ),
        ] {
            sqlx::query(sql).execute(&mut *tx).await.unwrap();
            let writes: Vec<String> = sqlx::query_scalar(
                "WITH writes AS (DELETE FROM capture_writes RETURNING request_id)
                 SELECT request_id FROM writes ORDER BY request_id",
            )
            .fetch_all(&mut *tx)
            .await
            .unwrap();
            assert_eq!(writes, expected, "{sql}");
        }
        tx.rollback().await.unwrap();
        database.close().await;
        fixture.cleanup().await;
    }

    #[tokio::test]
    #[ignore = "existing CI supplies PostgreSQL and ClickHouse"]
    async fn request_history_real_services_acceptance_fresh_cli_capture_supports_control() {
        use crate::config::{Config, DeferredRequestEvents};
        use crate::db::capability::CapabilityRole;
        use crate::request_history::migration::{HistoryCommand, command};

        let postgres = std::env::var("MTC_TEST_POSTGRES_URL").unwrap();
        let fixture = crate::db::test_support::PostgresTestDatabase::create(&postgres).await;
        let migration = Database::connect_for_migration(fixture.url(), 1)
            .await
            .unwrap();
        migration.migrate().await.unwrap();
        migration.close().await;
        // Bootstrap and activate must each reconstruct the track on a new
        // connection. No second migrate may repair the installed definition.
        let config = Config::for_test(fixture.url().to_owned());
        let installed = command(&config, HistoryCommand::Bootstrap).await.unwrap();
        assert_eq!(installed["pending"], serde_json::json!([]));
        let activated = command(&config, HistoryCommand::Activate).await.unwrap();
        assert_eq!(activated["mode"], "shadow");
        let control = Database::connect_with_max(fixture.url(), 1).await.unwrap();
        control
            .verify_capabilities(CapabilityRole::Control)
            .await
            .unwrap();
        let control = control
            .with_deferred_request_events(DeferredRequestEvents::Off)
            .unwrap();
        assert!(control.can_drain_deferred_terminal_events());
        control
            .verify_startup_capabilities(CapabilityRole::Control)
            .await
            .unwrap();
        control.close().await;
        fixture.cleanup().await;
    }

    async fn insert_event(
        transaction: &mut Transaction<'_, Any>,
        event: Uuid,
    ) -> Result<(), sqlx::Error> {
        sqlx::query("INSERT INTO request_events (event_id,tenant_id,key_id,request_id,event_at,event_kind,protocol,model,status_code,input_tokens,output_tokens,cost_micros) VALUES ($1,$2,$3,$4,$5,'bootstrap-fixture','openai','fixture',200,0,0,0)")
            .bind(event.to_string()).bind(Uuid::now_v7().to_string()).bind(Uuid::now_v7().to_string()).bind(Uuid::now_v7().to_string()).bind(unix_millis()).execute(&mut **transaction).await?;
        Ok(())
    }

    #[tokio::test]
    #[ignore = "existing CI supplies the real PostgreSQL service"]
    async fn request_history_real_services_acceptance_bootstrap_partial_recovery_and_activation_barrier()
     {
        let postgres = std::env::var("MTC_TEST_POSTGRES_URL").expect("PostgreSQL acceptance URL");
        let fixture = crate::db::test_support::PostgresTestDatabase::create(&postgres).await;
        let admin = sqlx::PgPool::connect(fixture.url()).await.unwrap();
        let database = Database::connect_with_max(fixture.url(), 1).await.unwrap();
        database.migrate().await.unwrap();
        let writers = database
            .clone()
            .with_auxiliary_pool_max_connections(1)
            .independent_persistence_pool();
        let mut writer = writers.pool.begin().await.unwrap();
        let preinstall_event = Uuid::now_v7();
        insert_event(&mut writer, preinstall_event).await.unwrap();
        let expected_tables = database.history_capture_definitions().unwrap().len() / 3;
        let partial =
            tokio::time::timeout(Duration::from_secs(5), database.history_bootstrap_capture())
                .await
                .unwrap()
                .unwrap();
        assert_eq!(partial["mode"], "off");
        assert_eq!(partial["pending"], serde_json::json!(["request_events"]));
        assert_eq!(
            partial["installed"].as_array().unwrap().len(),
            expected_tables - 1
        );
        assert_eq!(database.history_mode().await.unwrap(), "off");
        assert!(database.history_activate_capture().await.is_err());
        assert_eq!(
            sqlx::query_scalar::<_, i32>("SELECT 1")
                .fetch_one(&mut *writer)
                .await
                .unwrap(),
            1
        );
        writer.commit().await.unwrap();
        // Persisted partial catalogs survive a CLI/pool restart, without reset.
        let resumed = Database::connect_with_max(fixture.url(), 1).await.unwrap();
        let complete = resumed.history_bootstrap_capture().await.unwrap();
        assert!(complete["pending"].as_array().unwrap().is_empty());
        assert_eq!(
            complete["installed"].as_array().unwrap().len(),
            expected_tables
        );
        let definitions = resumed.history_capture_definitions().unwrap();
        let mut inspection = resumed.pool.begin().await.unwrap();
        for definition in &definitions {
            assert!(definition.matches(&mut inspection).await.unwrap());
        }
        inspection.rollback().await.unwrap();
        // PostgreSQL clones parent row triggers onto existing partitions.
        // Their exact parent definition is already checked above, but they
        // must not count as additional independently installed root triggers.
        let roots: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM pg_trigger t JOIN pg_class c ON c.oid=t.tgrelid JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname=current_schema() AND NOT t.tgisinternal AND t.tgparentid=0 AND t.tgname LIKE 'history_%'")
            .fetch_one(&resumed.pool).await.unwrap();
        let clones: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM pg_trigger t JOIN pg_class c ON c.oid=t.tgrelid JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname=current_schema() AND NOT t.tgisinternal AND t.tgparentid<>0 AND t.tgname LIKE 'history_%'")
            .fetch_one(&resumed.pool).await.unwrap();
        assert_eq!(roots, definitions.len() as i64);
        assert!(
            clones > 0,
            "real partitioned source tables must exercise inherited triggers"
        );
        // A matching count is insufficient: corrupt the durable version label.
        sqlx::raw_sql("COMMENT ON FUNCTION history_request_events_insert() IS 'wrong-version'")
            .execute(&resumed.pool)
            .await
            .unwrap();
        assert!(resumed.history_activate_capture().await.is_err());
        assert_eq!(resumed.history_mode().await.unwrap(), "off");
        resumed.history_bootstrap_capture().await.unwrap();
        // Concurrent maintenance is rejected, without leaving table locks that
        // block a regular source INSERT. Source triggers never use this mutex.
        let mut maintenance = writers.pool.begin().await.unwrap();
        Database::history_bootstrap_maintenance_lock(&mut maintenance)
            .await
            .unwrap();
        assert!(
            tokio::time::timeout(Duration::from_secs(3), resumed.history_bootstrap_capture())
                .await
                .unwrap()
                .is_err()
        );
        maintenance.rollback().await.unwrap();
        let old_event = Uuid::now_v7();
        let mut old_writer = writers.pool.begin().await.unwrap();
        insert_event(&mut old_writer, old_event).await.unwrap();
        // Model a still-running legacy function invocation during upgrade.
        sqlx::query("SELECT id FROM request_history_state WHERE id=1 FOR SHARE")
            .execute(&mut *old_writer)
            .await
            .unwrap();
        assert_eq!(
            resumed.history_pending_count().await.unwrap(),
            0,
            "off-mode trigger does not enqueue"
        );
        let error =
            tokio::time::timeout(Duration::from_secs(3), resumed.history_activate_capture())
                .await
                .unwrap()
                .unwrap_err();
        let error = match error {
            HistoryError::Sql(error) => error,
            HistoryError::Verification(reason) => {
                panic!("activation catalog rejected before writer barrier: {reason}")
            }
            HistoryError::Changed => {
                panic!("activation mode or maintenance ownership changed before writer barrier")
            }
            _ => panic!("activation returned a non-SQL failure before writer barrier"),
        };
        assert_eq!(
            error.as_database_error().unwrap().code().as_deref(),
            Some("55P03")
        );
        assert_eq!(
            sqlx::query_scalar::<_, i32>("SELECT 1")
                .fetch_one(&mut *old_writer)
                .await
                .unwrap(),
            1
        );
        assert_eq!(resumed.history_mode().await.unwrap(), "off");
        let prior_lock_timeout: String = sqlx::query_scalar("SHOW lock_timeout")
            .fetch_one(&resumed.pool)
            .await
            .unwrap();
        assert_ne!(
            prior_lock_timeout, "100ms",
            "SET LOCAL must not leak after timeout rollback"
        );
        old_writer.commit().await.unwrap();
        // A short writer releases only once a single activation is actually
        // queued, proving fairness without retrying activation or timing a
        // wall-clock deadline. Both independent activators still race once.
        let activation_epoch = || async {
            sqlx::query_scalar::<_, i64>("SELECT epoch FROM request_history_activation WHERE id=1")
                .fetch_one(&resumed.pool)
                .await
                .unwrap()
        };
        let before = activation_epoch().await;
        let first_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&resumed.pool)
            .await
            .unwrap();
        let second_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&database.pool)
            .await
            .unwrap();
        let mut short_writer = writers.pool.acquire().await.unwrap();
        let writer_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *short_writer)
            .await
            .unwrap();
        // The writer observes the queue and commits in one implicit PostgreSQL
        // transaction. No client scheduling or network round trips are needed
        // between observing the waiter and releasing the 100 ms barrier.
        let writer_sql = format!(
            r#"DO $writer$
            DECLARE deadline timestamptz := clock_timestamp() + interval '3 seconds';
            BEGIN
                -- This fixture only holds a row lock. Keep its WAL flush off
                -- the path between observing the waiter and releasing the lock.
                SET LOCAL synchronous_commit = off;
                PERFORM id FROM request_history_state WHERE id=1 FOR SHARE;
                PERFORM pg_advisory_xact_lock(pg_backend_pid(), 42);
                WHILE NOT (pg_backend_pid() = ANY(pg_blocking_pids({first_pid}))
                        OR pg_backend_pid() = ANY(pg_blocking_pids({second_pid}))) LOOP
                    IF clock_timestamp() >= deadline THEN
                        RAISE EXCEPTION 'one activation must queue behind the short writer';
                    END IF;
                    PERFORM pg_sleep(0.001);
                END LOOP;
                PERFORM 1;
            END $writer$"#
        );
        let mut observer = admin.acquire().await.unwrap();
        let activate = async {
            // The transaction-local marker is acquired only after FOR SHARE.
            tokio::time::timeout(Duration::from_secs(3), async {
                loop {
                    if sqlx::query_scalar::<_, bool>(
                        "SELECT EXISTS (SELECT 1 FROM pg_locks WHERE pid=$1 AND locktype='advisory' AND granted AND classid=pid::oid AND objid=42 AND objsubid=2)",
                    )
                    .bind(writer_pid)
                    .fetch_one(&mut *observer)
                    .await
                    .unwrap()
                    {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            })
            .await
            .expect("short writer must own the state barrier before activation");
            tokio::join!(
                resumed.history_activate_capture(),
                database.history_activate_capture(),
            )
        };
        let (writer_result, (first_activation, second_activation)) = tokio::join!(
            sqlx::raw_sql(sqlx::AssertSqlSafe(writer_sql)).execute(&mut *short_writer),
            activate,
        );
        writer_result.unwrap();
        drop(short_writer);
        drop(observer);
        assert!(
            matches!(
                (&first_activation, &second_activation),
                (Ok(()), Err(HistoryError::Changed)) | (Err(HistoryError::Changed), Ok(()))
            ),
            "exactly one concurrent activation owns the off-to-shadow transition: first={:?}, second={:?}",
            first_activation
                .as_ref()
                .err()
                .map(HistoryError::safe_diagnostic),
            second_activation
                .as_ref()
                .err()
                .map(HistoryError::safe_diagnostic),
        );
        assert_eq!(activation_epoch().await, before + 1);
        assert_eq!(resumed.history_mode().await.unwrap(), "shadow");
        let after_lock_timeout: String = sqlx::query_scalar("SHOW lock_timeout")
            .fetch_one(&resumed.pool)
            .await
            .unwrap();
        assert_eq!(
            after_lock_timeout, prior_lock_timeout,
            "SET LOCAL must not leak after commit"
        );
        let new_event = Uuid::now_v7();
        let mut new_writer = writers.pool.begin().await.unwrap();
        insert_event(&mut new_writer, new_event).await.unwrap();
        new_writer.commit().await.unwrap();
        assert_eq!(resumed.history_pending_count().await.unwrap(), 1);
        // Activation requires the committed old-transaction horizon before
        // backfill may cover pre-activation writes.
        resumed.wait_for_history_capture_horizon().await;
        while !resumed.history_backfill_done().await.unwrap() {
            resumed.history_backfill_page(64).await.unwrap();
        }
        let captured:i64=sqlx::query_scalar("SELECT COUNT(*) FROM request_history_export WHERE source='event' AND request_id IN ($1,$2)")
            .bind(old_event.to_string()).bind(new_event.to_string()).fetch_one(&resumed.pool).await.unwrap();
        assert_eq!(
            captured, 2,
            "backfill includes pre-activation commits, live capture includes post-activation writes"
        );
        let preinstall_captured: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM request_history_export WHERE source='event' AND request_id=$1",
        )
        .bind(preinstall_event.to_string())
        .fetch_one(&resumed.pool)
        .await
        .unwrap();
        assert_eq!(
            preinstall_captured, 1,
            "untrapped writers commit before their table can be bootstrapped, then backfill covers them"
        );
        assert!(
            resumed.history_bootstrap_capture().await.is_err(),
            "live capture cannot drop/reinstall triggers"
        );
        let mut inspection = resumed.pool.begin().await.unwrap();
        for definition in definitions {
            assert!(definition.matches(&mut inspection).await.unwrap());
        }
        inspection.rollback().await.unwrap();
        resumed.close().await;
        writers.close().await;
        database.close().await;
        admin.close().await;
        fixture.cleanup().await;
    }
}

#[cfg(test)]
#[path = "upstream_change_tests.rs"]
mod upstream_change_tests;

#[cfg(test)]
#[path = "terminal_stats_write_guard_tests.rs"]
mod terminal_stats_write_guard_tests;
