use super::*;
use rust_decimal::Decimal;

struct Fixture {
    database: Database,
    replica: Database,
    admin: AnyPool,
    schema: String,
    replica_name: String,
    key: AuthenticatedKey,
    price: ModelPrice,
}

impl Fixture {
    async fn postgres() -> Option<Self> {
        Self::postgres_with_policy(KeyPolicy::default()).await
    }

    async fn postgres_with_policy(policy: KeyPolicy) -> Option<Self> {
        let Ok(database_url) = std::env::var("MTC_TEST_POSTGRES_URL") else {
            assert!(
                std::env::var_os("CI").is_none(),
                "U02 PostgreSQL regressions require MTC_TEST_POSTGRES_URL in CI"
            );
            return None;
        };
        sqlx::any::install_default_drivers();
        let admin = AnyPoolOptions::new()
            .max_connections(3)
            .connect(&database_url)
            .await
            .unwrap();
        let schema = format!("proxy_owner_{}", Uuid::new_v4().simple());
        let replica_name = format!("{schema}_replica");
        sqlx::query(sqlx::AssertSqlSafe(format!("CREATE SCHEMA {schema}")))
            .execute(&admin)
            .await
            .unwrap();
        let mut url = url::Url::parse(&database_url).unwrap();
        url.query_pairs_mut()
            .append_pair("options", &format!("-csearch_path={schema}"));
        let database = Database::connect_with_max(url.as_str(), 6).await.unwrap();
        database.migrate().await.unwrap();
        url.query_pairs_mut()
            .append_pair("application_name", &replica_name);
        let replica = Database::connect_with_max(url.as_str(), 6).await.unwrap();
        for runtime in [&database, &replica] {
            runtime
                .verify_capabilities(crate::db::capability::CapabilityRole::Gateway)
                .await
                .unwrap()
                .expect("migrated owner runtime must verify capabilities");
        }
        let pepper = b"u02 ordinary owner regression pepper";
        let issued = database
            .create_key(
                CreateKeyInput {
                    tenant_external_id: schema.clone(),
                    principal_external_id: "owner".into(),
                    alias: "owner".into(),
                    currency: "USD".into(),
                    policy,
                    initial_balance: Decimal::ONE,
                    idempotency_key: None,
                },
                pepper,
            )
            .await
            .unwrap();
        let key = database
            .authenticate_key(&issued.key, pepper)
            .await
            .unwrap();
        let price = database
            .upsert_model_price("owner-model", "USD", Decimal::ONE, Decimal::ONE)
            .await
            .unwrap();
        Some(Self {
            database,
            replica,
            admin: admin.into(),
            schema,
            replica_name,
            key,
            price,
        })
    }

    async fn request(&self) -> (ProxyRequestOwner, UsageReservation) {
        let request_id = Uuid::now_v7();
        let reservation = self
            .database
            .start_proxy_request(StartProxyRequest {
                request_id,
                key: &self.key,
                price: &self.price,
                input_token_ceiling: 10,
                output_token_ceiling: 20,
                protocol: "openai",
                model: "owner-model",
                request_object: "inline-json:{}",
                upstream_account_id: None,
                model_route_id: None,
            })
            .await
            .unwrap();
        sqlx::query("UPDATE usage_reservations SET created_at = $1 WHERE id = $2")
            .bind(unix_millis() - 31 * 60 * 1000)
            .bind(reservation.id.to_string())
            .execute(&self.database.pool)
            .await
            .unwrap();
        let owner = ProxyRequestOwner {
            request_id,
            tenant_id: self.key.tenant_id,
            key_id: self.key.key_id,
            reservation_id: reservation.id,
            token: Uuid::now_v7(),
        };
        assert!(
            self.database
                .acquire_proxy_request_owner(&owner)
                .await
                .unwrap()
        );
        (owner, reservation)
    }

    async fn expire(&self, owner: &ProxyRequestOwner) {
        sqlx::query("UPDATE request_records SET proxy_owner_expires_at = 0 WHERE id = $1")
            .bind(owner.request_id.to_string())
            .execute(&self.database.pool)
            .await
            .unwrap();
    }

    async fn assert_once(&self, owner: &ProxyRequestOwner, status: i64, cost: i64) {
        let row = sqlx::query("SELECT status_code, cost_micros, (SELECT COUNT(*) FROM ledger_entries WHERE source = request_records.reservation_id) AS ledgers, (SELECT COUNT(*) FROM request_events WHERE request_id = $1 AND event_kind = 'finished') AS events FROM request_records WHERE id = $1")
            .bind(owner.request_id.to_string()).fetch_one(&self.database.pool).await.unwrap();
        assert_eq!(row.get::<i64, _>("status_code"), status);
        assert_eq!(row.get::<i64, _>("cost_micros"), cost);
        assert_eq!(row.get::<i64, _>("ledgers"), 1);
        assert_eq!(row.get::<i64, _>("events"), 1);
        let row = sqlx::query("SELECT status, actual_micros FROM usage_reservations WHERE id = $1")
            .bind(owner.reservation_id.to_string())
            .fetch_one(&self.database.pool)
            .await
            .unwrap();
        assert_eq!(row.get::<String, _>("status"), "settled");
        assert_eq!(row.get::<i64, _>("actual_micros"), cost);
    }

    async fn wait_for_replica_lock(&self) {
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let waiting: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM pg_stat_activity WHERE application_name = $1 AND wait_event_type = 'Lock'")
                    .bind(&self.replica_name).fetch_one(&self.admin).await.unwrap();
                if waiting != 0 { break; }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }).await.expect("reaper must reach the real PostgreSQL row lock");
    }

    async fn close(self) {
        self.database.pool.close().await;
        self.replica.pool.close().await;
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "DROP SCHEMA {} CASCADE",
            self.schema
        )))
        .execute(&self.admin)
        .await
        .unwrap();
        self.admin.close().await;
    }
}

fn terminal<'a>(
    owner: &ProxyRequestOwner,
    reservation: &'a UsageReservation,
    expired: bool,
) -> FinishProxyRequest<'a> {
    FinishProxyRequest {
        request_id: owner.request_id,
        tenant_id: owner.tenant_id,
        reservation,
        input_token_ceiling: 10,
        output_token_ceiling: 20,
        requested_service_tier: None,
        status_code: if expired { 504 } else { 200 },
        duration_ms: 31 * 60 * 1000,
        usage: if expired {
            TokenUsage::default()
        } else {
            TokenUsage {
                input_tokens: 5,
                output_tokens: 7,
                ..TokenUsage::default()
            }
        },
        usage_basis: Some(if expired {
            crate::model::RequestUsageBasis::NotObserved
        } else {
            crate::model::RequestUsageBasis::ProviderReported
        }),
        error_code: expired.then_some("request_expired"),
        response_object: "inline-json:{}",
        routing_session_id: None,
        routing_terminal_observed_at: None,
        conversation: None,
        terminal_cause: None,
        first_output_ms: None,
        generation_duration_ms: None,
    }
}

#[tokio::test]
async fn postgres_owner_batch_renews_1024_across_partitions_without_waiting_for_a_locked_owner() {
    let Some(fixture) = Fixture::postgres().await else {
        return;
    };
    let db = &fixture.database;
    let owners: Vec<_> = (0..1024)
        .map(|_| ProxyRequestOwner {
            request_id: Uuid::now_v7(),
            tenant_id: fixture.key.tenant_id,
            key_id: fixture.key.key_id,
            reservation_id: Uuid::now_v7(),
            token: Uuid::now_v7(),
        })
        .collect();
    let input = serde_json::to_string(&owners).unwrap();
    sqlx::query("CREATE TABLE request_records_batch_fixture PARTITION OF request_records FOR VALUES FROM (0) TO (86400000)")
        .execute(&db.pool).await.unwrap();
    let now = unix_millis();
    let original_expiry = now + REQUEST_OWNER_LEASE_MILLIS - REQUEST_OWNER_HEARTBEAT_MILLIS;
    sqlx::query(
        "WITH inserted AS (
          INSERT INTO request_records (id,tenant_id,key_id,created_at,protocol,model,input_tokens,
            output_tokens,cost_micros,request_object,reservation_id,currency,proxy_owner_token,proxy_owner_expires_at)
          SELECT o.request_id,o.tenant_id,o.key_id,CASE WHEN row_number() OVER () % 2=0 THEN 1 ELSE $2::bigint END,
            'openai','fixture',0,0,0,'gap://fixture/request',o.reservation_id,'USD',o.token,$3
          FROM jsonb_to_recordset($1::jsonb) AS o(request_id text,tenant_id text,key_id text,reservation_id text,token text)
          RETURNING id,tenant_id,key_id,created_at
        ) INSERT INTO request_record_locators(id,tenant_id,key_id,created_at)
        SELECT id,tenant_id,key_id,created_at FROM inserted",
    ).bind(input).bind(now).bind(original_expiry).execute(&db.pool).await.unwrap();
    let mut gate = db.begin_write_transaction().await.unwrap();
    sqlx::query("SELECT id FROM request_records WHERE id=$1 FOR UPDATE")
        .bind(owners[0].request_id.to_string())
        .fetch_one(&mut *gate)
        .await
        .unwrap();
    let heartbeat = db.independent_persistence_pool_for("early-terminals");
    let start = std::time::Instant::now();
    let first = tokio::time::timeout(
        Duration::from_millis(REQUEST_OWNER_HEARTBEAT_MILLIS as u64),
        heartbeat.renew_proxy_owner_batch(&owners),
    )
    .await
    .expect("real batch must complete within the heartbeat interval")
    .unwrap();
    println!(
        "PG owner heartbeat live={} renewed={} elapsed_ms={}",
        owners.len(),
        first.len(),
        start.elapsed().as_millis()
    );
    assert_eq!(first.len(), owners.len() - 1);
    assert!(
        first
            .iter()
            .all(|(token, status)| *token != owners[0].token && *status == RenewalStatus::Active)
    );
    let (parts, renewed, skipped): (i64, i64, i64) = sqlx::query_as(
        "SELECT COUNT(DISTINCT tableoid), COUNT(*) FILTER (WHERE proxy_owner_expires_at>$1),
         COUNT(*) FILTER (WHERE proxy_owner_expires_at=$1 AND id=$2)
         FROM request_records WHERE tenant_id=$3",
    )
    .bind(original_expiry)
    .bind(owners[0].request_id.to_string())
    .bind(fixture.key.tenant_id.to_string())
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!((parts, renewed, skipped), (2, 1023, 1));
    gate.rollback().await.unwrap();
    let second = heartbeat.renew_proxy_owner_batch(&owners).await.unwrap();
    assert_eq!(second.len(), owners.len());
    assert!(
        second
            .iter()
            .all(|(_, status)| *status == RenewalStatus::Active)
    );
    heartbeat.pool.close().await;
    fixture.close().await;
}

#[tokio::test]
async fn postgres_owner_batch_skips_terminal_locks_and_preserves_fences() {
    let Some(fixture) = Fixture::postgres().await else {
        return;
    };
    let (available, reservation) = fixture.request().await;
    let (locked, _) = fixture.request().await;
    let (expired, _) = fixture.request().await;
    fixture.expire(&expired).await;
    let impostor = ProxyRequestOwner {
        token: Uuid::now_v7(),
        ..available.clone()
    };
    let owners = [
        available.clone(),
        locked.clone(),
        expired.clone(),
        impostor.clone(),
    ];
    let db = &fixture.database;
    assert!(
        db.begin_response_archive_spool(crate::db::ArchiveSpoolIdentity {
            request_id: available.request_id,
            tenant_id: available.tenant_id,
            reservation_id: available.reservation_id,
        })
        .await
        .unwrap()
    );
    sqlx::query("UPDATE response_archive_spools SET expires_at=$1 WHERE request_id=$2")
        .bind(unix_millis() + REQUEST_OWNER_LEASE_MILLIS)
        .bind(available.request_id.to_string())
        .execute(&db.pool)
        .await
        .unwrap();
    let mut gate = db.begin_write_transaction().await.unwrap();
    sqlx::query("SELECT id FROM request_records WHERE id=$1 FOR UPDATE")
        .bind(locked.request_id.to_string())
        .fetch_one(&mut *gate)
        .await
        .unwrap();
    let heartbeat = db.independent_persistence_pool_for("early-terminals");
    // No serving connection can be acquired until this test releases them.
    let mut held = Vec::new();
    for _ in 1..db.pool.options().get_max_connections() {
        held.push(db.pool.acquire().await.unwrap());
    }
    let outcomes = tokio::time::timeout(
        Duration::from_secs(5),
        heartbeat.renew_proxy_owner_batch(&owners),
    )
    .await
    .expect("an unrelated owner must not wait for a terminal row or the serve pool")
    .unwrap();
    assert_eq!(outcomes.len(), 3);
    assert!(outcomes.contains(&(available.token, RenewalStatus::Active)));
    assert!(outcomes.contains(&(expired.token, RenewalStatus::Lost)));
    assert!(outcomes.contains(&(impostor.token, RenewalStatus::Lost)));
    drop(held);
    gate.rollback().await.unwrap();
    let expires: i64 =
        sqlx::query_scalar("SELECT expires_at FROM response_archive_spools WHERE request_id=$1")
            .bind(available.request_id.to_string())
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert!(expires > unix_millis() + REQUEST_OWNER_LEASE_MILLIS);
    assert!(
        heartbeat
            .renew_proxy_owner_batch(&owners)
            .await
            .unwrap()
            .contains(&(locked.token, RenewalStatus::Active))
    );
    assert!(
        db.claim_pending_proxy_settlement(&expired, 10, 20, None)
            .await
            .is_err()
    );
    db.finish_proxy_request(terminal(&available, &reservation, false))
        .await
        .unwrap();
    assert!(
        heartbeat
            .renew_proxy_owner_batch(&owners)
            .await
            .unwrap()
            .contains(&(available.token, RenewalStatus::Finished))
    );
    fixture.assert_once(&available, 200, 12).await;
    heartbeat.pool.close().await;
    fixture.close().await;
}

#[tokio::test]
async fn postgres_live_owner_survives_thirty_minutes_and_dead_owner_is_reaped_once() {
    let Some(fixture) = Fixture::postgres().await else {
        return;
    };
    let (owner, reservation) = fixture.request().await;
    let identity = crate::db::ArchiveSpoolIdentity {
        request_id: owner.request_id,
        tenant_id: owner.tenant_id,
        reservation_id: owner.reservation_id,
    };
    assert!(
        fixture
            .database
            .begin_response_archive_spool(identity)
            .await
            .unwrap()
    );
    sqlx::query("UPDATE response_archive_spools SET expires_at = $1 WHERE request_id = $2")
        .bind(unix_millis() + 10_000)
        .bind(owner.request_id.to_string())
        .execute(&fixture.database.pool)
        .await
        .unwrap();
    assert!(
        fixture
            .database
            .renew_proxy_request_owner(&owner)
            .await
            .unwrap()
    );
    let capture_expires: i64 =
        sqlx::query_scalar("SELECT expires_at FROM response_archive_spools WHERE request_id = $1")
            .bind(owner.request_id.to_string())
            .fetch_one(&fixture.database.pool)
            .await
            .unwrap();
    assert!(capture_expires > unix_millis() + 20 * 60 * 1000);
    let mut wrong_owner = owner.clone();
    wrong_owner.token = Uuid::now_v7();
    assert!(
        !fixture
            .replica
            .renew_proxy_request_owner(&wrong_owner)
            .await
            .unwrap()
    );
    assert!(
        !fixture
            .replica
            .acquire_proxy_request_owner(&wrong_owner)
            .await
            .unwrap()
    );
    assert_eq!(
        fixture
            .replica
            .release_orphaned_reservations(100)
            .await
            .unwrap(),
        0
    );
    assert!(matches!(
        fixture
            .replica
            .finish_orphaned_proxy_request(terminal(&owner, &reservation, true))
            .await,
        Err(AppError::Conflict(_))
    ));
    assert!(matches!(
        fixture
            .database
            .finish_proxy_request(terminal(&owner, &reservation, false))
            .await
            .unwrap(),
        FinishProxyRequestResult::Finished { .. }
    ));
    fixture.assert_once(&owner, 200, 12).await;
    assert!(
        fixture
            .database
            .proxy_request_owner_finished(&owner)
            .await
            .unwrap()
    );
    assert!(
        !fixture
            .replica
            .renew_proxy_request_owner(&owner)
            .await
            .unwrap()
    );

    let (dead, reservation) = fixture.request().await;
    fixture.expire(&dead).await;
    assert_eq!(
        fixture
            .replica
            .release_orphaned_reservations(100)
            .await
            .unwrap(),
        1
    );
    assert!(matches!(
        fixture
            .database
            .finish_proxy_request(terminal(&dead, &reservation, false))
            .await
            .unwrap(),
        FinishProxyRequestResult::AlreadyFinished {
            status_code: 504,
            ..
        }
    ));
    fixture.assert_once(&dead, 504, 0).await;
    assert!(
        !fixture
            .database
            .proxy_request_owner_finished(&dead)
            .await
            .unwrap()
    );
    assert_eq!(
        fixture
            .replica
            .release_orphaned_reservations(100)
            .await
            .unwrap(),
        0
    );
    fixture.close().await;
}

#[tokio::test]
async fn postgres_expired_admission_without_dispatch_does_not_wait_for_orphan_grace() {
    let Some(fixture) = Fixture::postgres().await else {
        return;
    };
    let (owner, reservation) = fixture.request().await;
    sqlx::query("UPDATE usage_reservations SET created_at=$1 WHERE id=$2")
        .bind(unix_millis())
        .bind(reservation.id.to_string())
        .execute(&fixture.database.pool)
        .await
        .unwrap();
    let db = &fixture.replica;
    assert_eq!(db.release_orphaned_reservations(1).await.unwrap(), 0);
    fixture.expire(&owner).await;
    assert_eq!(db.release_orphaned_reservations(1).await.unwrap(), 1);
    assert_eq!(db.release_orphaned_reservations(1).await.unwrap(), 0);
    fixture.assert_once(&owner, 504, 0).await;
    fixture.close().await;
}

#[tokio::test]
async fn postgres_reaper_rechecks_renewal_under_lock_and_races_late_finish_once() {
    let Some(fixture) = Fixture::postgres().await else {
        return;
    };
    let (owner, reservation) = fixture.request().await;
    fixture.expire(&owner).await;
    let mut renewal = fixture.database.begin_write_transaction().await.unwrap();
    sqlx::query("UPDATE request_records SET proxy_owner_expires_at = $1 WHERE id = $2")
        .bind(unix_millis() + REQUEST_OWNER_LEASE_MILLIS)
        .bind(owner.request_id.to_string())
        .execute(&mut *renewal)
        .await
        .unwrap();
    let replica = fixture.replica.clone();
    let reaper = tokio::spawn(async move { replica.release_orphaned_reservations(100).await });
    fixture.wait_for_replica_lock().await;
    renewal.commit().await.unwrap();
    assert_eq!(reaper.await.unwrap().unwrap(), 0);
    fixture
        .database
        .finish_proxy_request(terminal(&owner, &reservation, false))
        .await
        .unwrap();
    fixture.assert_once(&owner, 200, 12).await;

    for _ in 0..4 {
        let (owner, reservation) = fixture.request().await;
        fixture.expire(&owner).await;
        let normal_input = terminal(&owner, &reservation, false);
        let expired_input = terminal(&owner, &reservation, true);
        let (normal, expired) = tokio::join!(
            fixture.database.finish_proxy_request(normal_input),
            fixture.replica.finish_orphaned_proxy_request(expired_input),
        );
        let normal = normal.unwrap();
        let expired = expired.unwrap();
        assert_eq!(
            usize::from(matches!(normal, FinishProxyRequestResult::Finished { .. }))
                + usize::from(matches!(expired, FinishProxyRequestResult::Finished { .. })),
            1
        );
        let (status, cost) = if matches!(normal, FinishProxyRequestResult::Finished { .. }) {
            (200, 12)
        } else {
            (504, 0)
        };
        fixture.assert_once(&owner, status, cost).await;
    }
    fixture.close().await;
}

#[tokio::test]
async fn postgres_metered_admission_writes_started_duty_and_reservation_in_one_statement() {
    let Some(fixture) = Fixture::postgres_with_policy(KeyPolicy {
        enforcement_mode: EnforcementMode::MeteredUnlimited,
        ..KeyPolicy::default()
    })
    .await
    else {
        return;
    };
    sqlx::raw_sql(
        "ALTER TABLE request_started_event_duties ADD COLUMN observed_at timestamptz DEFAULT statement_timestamp();
         ALTER TABLE usage_reservations ADD COLUMN observed_at timestamptz DEFAULT statement_timestamp();",
    )
    .execute(&fixture.database.pool)
    .await
    .unwrap();
    let request_id = Uuid::now_v7();
    let started = fixture
        .database
        .start_proxy_forwarding_admission(
            StartProxyRequest {
                request_id,
                key: &fixture.key,
                price: &fixture.price,
                input_token_ceiling: 10,
                output_token_ceiling: 20,
                protocol: "openai",
                model: "owner-model",
                request_object: "inline-json:{}",
                upstream_account_id: None,
                model_route_id: None,
            },
            None,
            None,
            crate::db::AdmissionOwner::Initialize(None),
        )
        .await
        .unwrap();
    let matched: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM request_started_event_duties d JOIN usage_reservations u
           ON u.id=d.reservation_id AND u.key_id=d.key_id AND u.created_at=d.created_at
         WHERE d.request_id=$1 AND u.id=$2 AND u.status='reserved' AND d.observed_at=u.observed_at",
    )
    .bind(request_id.to_string())
    .bind(started.reservation.id.to_string())
    .fetch_one(&fixture.replica.pool)
    .await
    .unwrap();
    assert_eq!(matched, 1);
    fixture.close().await;
}

#[tokio::test]
async fn postgres_terminal_owner_read_lock_rechecks_pending_without_update_side_effects() {
    let fixture = Fixture::postgres_with_policy(KeyPolicy {
        enforcement_mode: EnforcementMode::MeteredUnlimited,
        ..KeyPolicy::default()
    })
    .await
    .expect("PostgreSQL contract requires MTC_TEST_POSTGRES_URL");
    let (owner, _reservation) = fixture.request().await;
    for statement in [
        "CREATE TABLE terminal_owner_unrelated_old PARTITION OF request_records FOR VALUES FROM (-2000) TO (-1000)",
        "CREATE TABLE terminal_owner_unrelated_new PARTITION OF request_records FOR VALUES FROM (-1000) TO (0)",
        "CREATE TABLE terminal_owner_update_probe (request_id TEXT NOT NULL)",
        "CREATE FUNCTION terminal_owner_update_probe_fn() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO terminal_owner_update_probe VALUES (NEW.id); RETURN NEW; END $$",
        "CREATE TRIGGER terminal_owner_update_probe AFTER UPDATE ON request_records FOR EACH ROW EXECUTE FUNCTION terminal_owner_update_probe_fn()",
    ] {
        sqlx::query(statement)
            .execute(&fixture.database.pool)
            .await
            .unwrap();
    }
    // Run the actual deferred terminal UPDATE, settlement lookup and outbox
    // insert together. Roll back before checking the history-enabled race.
    let mut write = fixture.database.begin_write_transaction().await.unwrap();
    sqlx::query("SET LOCAL plan_cache_mode=force_generic_plan")
        .execute(&mut *write)
        .await
        .unwrap();
    let (matched, created_at) = fixture
        .database
        .lock_request_terminal_owner(
            &mut write,
            owner.request_id,
            owner.tenant_id,
            owner.key_id,
            owner.reservation_id,
            (None, super::TerminalLockScope::Pending),
        )
        .await
        .unwrap();
    assert!(matched.unwrap().submission_started_at.is_none());
    super::super::terminal_stats_write::enqueue_unknown_terminal_stats_write_in_transaction(
        &mut write,
        &owner.request_id.to_string(),
        created_at,
    )
    .await
    .unwrap();
    let terminal = FinishRequest {
        first_output_ms: None,
        generation_duration_ms: None,
        request_id: owner.request_id,
        status_code: 200,
        duration_ms: 1,
        input_tokens: 1,
        cached_input_tokens: 0,
        cache_write_tokens: 0,
        output_tokens: 1,
        service_tier: None,
        cost_micros: 0,
        error_code: None,
        response_object: "gap://owner/response".into(),
    };
    assert!(
        super::super::lifecycle::record_request_finished_with_stats_in_transaction(
            &mut write,
            &terminal,
            unix_millis(),
            None,
        )
        .await
        .unwrap()
    );
    let projection: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM terminal_projection_outbox WHERE request_id=$1 AND status_code=200",
    )
    .bind(owner.request_id.to_string())
    .fetch_one(&mut *write)
    .await
    .unwrap();
    assert_eq!(projection, 1);
    let write_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *write)
        .await
        .unwrap();
    let leaf_families = |pid: i32| {
        sqlx::query_scalar::<_, i64>("WITH leaves AS (SELECT relid FROM pg_partition_tree($2::regclass) WHERE isleaf), families AS (SELECT relid,relid AS owner_leaf FROM leaves UNION ALL SELECT i.indexrelid,l.relid FROM leaves l JOIN pg_index i ON i.indrelid=l.relid) SELECT COUNT(DISTINCT f.owner_leaf)::BIGINT FROM families f JOIN pg_locks p ON p.relation=f.relid WHERE p.pid=$1 AND p.granted")
        .bind(pid).bind(format!("{}.request_records",fixture.schema)).fetch_one(&fixture.admin)
    };
    let written_families = leaf_families(write_pid).await.unwrap();
    assert_eq!(
        written_families, 1,
        "terminal write must prune unrelated leaves"
    );
    write.rollback().await.unwrap();
    fixture.database.history_start().await.unwrap();
    let probe_count = || async {
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM terminal_owner_update_probe")
            .fetch_one(&fixture.database.pool)
            .await
            .unwrap()
    };
    let revision = || async {
        sqlx::query_scalar::<_, i64>("SELECT COALESCE(MAX(revision),0) FROM request_history_export WHERE source='native' AND request_id=$1")
            .bind(owner.request_id.to_string()).fetch_one(&fixture.database.pool).await.unwrap()
    };
    let before_revision = revision().await;
    let mut old = fixture.database.begin_write_transaction().await.unwrap();
    let old_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *old)
        .await
        .unwrap();
    sqlx::query("UPDATE request_records SET completed_at=completed_at WHERE id=$1 AND tenant_id=$2 AND key_id=$3 AND reservation_id=$4 AND completed_at IS NULL")
        .bind(owner.request_id.to_string()).bind(owner.tenant_id.to_string())
        .bind(owner.key_id.to_string()).bind(owner.reservation_id.to_string())
        .execute(&mut *old).await.unwrap();
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM terminal_owner_update_probe")
            .fetch_one(&mut *old)
            .await
            .unwrap(),
        1
    );
    let old_revision: i64 = sqlx::query_scalar("SELECT COALESCE(MAX(revision),0) FROM request_history_export WHERE source='native' AND request_id=$1").bind(owner.request_id.to_string()).fetch_one(&mut *old).await.unwrap();
    assert_eq!(
        old_revision, before_revision,
        "the old lock still writes a tuple but changes no historical fact"
    );
    let old_leaf_families = leaf_families(old_pid).await.unwrap();
    assert!(old_leaf_families >= 3);
    old.rollback().await.unwrap();

    let mut first = fixture.database.begin_write_transaction().await.unwrap();
    sqlx::query("SET LOCAL plan_cache_mode=force_generic_plan")
        .execute(&mut *first)
        .await
        .unwrap();
    let mode: String = sqlx::query_scalar("SHOW plan_cache_mode")
        .fetch_one(&mut *first)
        .await
        .unwrap();
    assert_eq!(mode, "force_generic_plan");
    let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *first)
        .await
        .unwrap();
    let (matched, _) = fixture
        .database
        .lock_request_terminal_owner(
            &mut first,
            owner.request_id,
            owner.tenant_id,
            owner.key_id,
            owner.reservation_id,
            (None, super::TerminalLockScope::Pending),
        )
        .await
        .unwrap();
    assert!(matched.is_some());
    assert_eq!(
        probe_count().await,
        0,
        "SELECT owner lock must not execute UPDATE triggers"
    );
    assert_eq!(revision().await, before_revision);
    let locked_families = leaf_families(pid).await.unwrap();
    println!(
        "TERMINAL_OWNER_LOCK_FAMILIES old={} new={} write={}",
        old_leaf_families, locked_families, written_families
    );
    assert_eq!(
        locked_families, 1,
        "owner SELECT must prune unrelated leaf/index families"
    );

    // A shared receipt scan must move on while the original writer still
    // holds the row. Neither operational nor financial replay can treat the
    // skipped row as a missing owner.
    for scope in [
        super::TerminalLockScope::Any,
        super::TerminalLockScope::Pending,
    ] {
        let mut tx = fixture.replica.begin_write_transaction().await.unwrap();
        let error = tokio::time::timeout(
            Duration::from_secs(5),
            Database::replay_terminal_without_waiting(fixture.replica.lock_request_terminal_owner(
                &mut tx,
                owner.request_id,
                owner.tenant_id,
                owner.key_id,
                owner.reservation_id,
                (None, scope),
            )),
        )
        .await
        .expect("receipt replay must not wait for the live writer")
        .unwrap_err();
        assert!(Database::terminal_replay_busy(&error));
        tx.rollback().await.unwrap();
    }

    let replica = fixture.replica.clone();
    let waiting_owner = owner.clone();
    let waiting = tokio::spawn(async move {
        let mut tx = replica.begin_write_transaction().await.unwrap();
        let result = replica
            .lock_request_terminal_owner(
                &mut tx,
                waiting_owner.request_id,
                waiting_owner.tenant_id,
                waiting_owner.key_id,
                waiting_owner.reservation_id,
                (None, super::TerminalLockScope::Pending),
            )
            .await
            .unwrap()
            .0;
        tx.rollback().await.unwrap();
        result
    });
    fixture.wait_for_replica_lock().await;
    sqlx::query("UPDATE request_records SET completed_at=$1 WHERE id=$2")
        .bind(unix_millis())
        .bind(owner.request_id.to_string())
        .execute(&mut *first)
        .await
        .unwrap();
    first.commit().await.unwrap();
    assert!(
        tokio::time::timeout(Duration::from_secs(5), waiting)
            .await
            .unwrap()
            .unwrap()
            .is_none(),
        "a waiting pending owner must recheck completed_at after the winner commits"
    );
    let after_update_revision = revision().await;
    let mut operational = fixture.database.begin_write_transaction().await.unwrap();
    let replay =
        Database::replay_terminal_without_waiting(fixture.database.lock_request_terminal_owner(
            &mut operational,
            owner.request_id,
            owner.tenant_id,
            owner.key_id,
            owner.reservation_id,
            (None, super::TerminalLockScope::Pending),
        ))
        .await
        .unwrap();
    assert!(
        replay.0.is_none(),
        "completed owners must reach the receipt guard"
    );
    assert!(
        fixture
            .database
            .lock_request_terminal_owner(
                &mut operational,
                owner.request_id,
                owner.tenant_id,
                owner.key_id,
                owner.reservation_id,
                (None, super::TerminalLockScope::Any),
            )
            .await
            .unwrap()
            .0
            .is_some(),
        "operational receipt may lock an already financially completed owner"
    );
    operational.rollback().await.unwrap();
    assert_eq!(probe_count().await, 1);
    assert_eq!(revision().await, after_update_revision);
    let untouched = sqlx::query("SELECT (SELECT status FROM usage_reservations WHERE id=$1) AS reservation_status, (SELECT COUNT(*) FROM ledger_entries WHERE source=$1) AS ledger_count")
        .bind(owner.reservation_id.to_string()).fetch_one(&fixture.database.pool).await.unwrap();
    assert_eq!(untouched.get::<String, _>("reservation_status"), "reserved");
    assert_eq!(untouched.get::<i64, _>("ledger_count"), 0);
    fixture.close().await;
}

#[tokio::test]
async fn postgres_terminal_owner_reads_submission_after_waiting_for_writer() {
    let fixture = Fixture::postgres()
        .await
        .expect("PostgreSQL contract requires MTC_TEST_POSTGRES_URL");
    let (owner, reservation) = fixture.request().await;
    let mut writer = fixture.database.begin_write_transaction().await.unwrap();
    sqlx::query("UPDATE request_records SET submission_started_at=$1 WHERE id=$2")
        .bind(unix_millis())
        .bind(owner.request_id.to_string())
        .execute(&mut *writer)
        .await
        .unwrap();
    let replica = fixture.replica.clone();
    let task = tokio::spawn(async move {
        replica
            .finish_proxy_request(terminal(&owner, &reservation, false))
            .await
    });
    fixture.wait_for_replica_lock().await;
    writer.commit().await.unwrap();
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(5), task).await.unwrap().unwrap(),
        Err(AppError::Conflict(message)) if message.contains("submitted image")
    ));
    fixture.close().await;
}

#[tokio::test]
async fn postgres_terminal_completion_keeps_owner_reads_on_one_leaf_before_settlement() {
    let fixture = Fixture::postgres()
        .await
        .expect("PostgreSQL contract requires MTC_TEST_POSTGRES_URL");
    let (owner, reservation) = fixture.request().await;
    for statement in [
        "CREATE TABLE terminal_path_unrelated_old PARTITION OF request_records FOR VALUES FROM (-2000) TO (-1000)",
        "CREATE TABLE terminal_path_unrelated_new PARTITION OF request_records FOR VALUES FROM (-1000) TO (0)",
        "CREATE FUNCTION gate_terminal_settlement() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF NEW.status='settled' THEN PERFORM pg_advisory_xact_lock(1096,1); END IF; RETURN NEW; END $$",
        "CREATE TRIGGER gate_terminal_settlement BEFORE UPDATE ON usage_reservations FOR EACH ROW EXECUTE FUNCTION gate_terminal_settlement()",
    ] {
        sqlx::query(statement)
            .execute(&fixture.database.pool)
            .await
            .unwrap();
    }
    let mut gate = fixture.admin.begin().await.unwrap();
    sqlx::query("SELECT pg_advisory_xact_lock(1096,1)")
        .execute(&mut *gate)
        .await
        .unwrap();
    let replica = fixture.replica.clone();
    let terminal_owner = owner.clone();
    let task = tokio::spawn(async move {
        replica
            .finish_proxy_request(terminal(&terminal_owner, &reservation, false))
            .await
    });
    fixture.wait_for_replica_lock().await;
    let footprints: Vec<i64> = sqlx::query_scalar("WITH leaves AS (SELECT relid FROM pg_partition_tree($1::regclass) WHERE isleaf), families AS (SELECT relid,relid AS owner_leaf FROM leaves UNION ALL SELECT i.indexrelid,l.relid FROM leaves l JOIN pg_index i ON i.indrelid=l.relid) SELECT COUNT(DISTINCT f.owner_leaf)::BIGINT FROM pg_stat_activity a JOIN pg_locks p ON p.pid=a.pid AND p.granted JOIN families f ON f.relid=p.relation WHERE a.application_name=$2 AND a.wait_event_type='Lock' GROUP BY a.pid")
        .bind(format!("{}.request_records",fixture.schema)).bind(&fixture.replica_name)
        .fetch_all(&fixture.admin).await.unwrap();
    // Always release the blocker and await the real operation before asserting.
    gate.rollback().await.unwrap();
    let result = tokio::time::timeout(Duration::from_secs(10), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(matches!(result, FinishProxyRequestResult::Finished { .. }));
    assert_eq!(
        footprints,
        vec![1],
        "formal terminal path must not reopen unrelated leaf/index families after its owner lock"
    );
    fixture.assert_once(&owner, 200, 12).await;
    fixture.close().await;
}
