use super::*;
use rust_decimal::Decimal;

struct Fixture {
    database: Database,
    contender: Database,
    admin: AnyPool,
    schema: String,
    contender_name: String,
    key: AuthenticatedKey,
    price: ModelPrice,
}

impl Fixture {
    async fn postgres() -> Option<Self> {
        let Ok(database_url) = std::env::var("MTC_TEST_POSTGRES_URL") else {
            assert!(
                std::env::var_os("CI").is_none(),
                "admission lock regressions require PostgreSQL in CI"
            );
            return None;
        };
        sqlx::any::install_default_drivers();
        let admin = AnyPoolOptions::new()
            .max_connections(3)
            .connect(&database_url)
            .await
            .unwrap();
        let schema = format!("admission_lock_{}", Uuid::new_v4().simple());
        let contender_name = format!("{schema}_contender");
        sqlx::query(sqlx::AssertSqlSafe(format!("CREATE SCHEMA {schema}")))
            .execute(&admin)
            .await
            .unwrap();
        let mut url = url::Url::parse(&database_url).unwrap();
        url.query_pairs_mut()
            .append_pair("options", &format!("-csearch_path={schema}"));
        let database = Database::connect_with_max(url.as_str(), 4).await.unwrap();
        database.migrate().await.unwrap();
        url.query_pairs_mut()
            .append_pair("application_name", &contender_name);
        let contender = Database::connect_with_max(url.as_str(), 4).await.unwrap();
        for runtime in [&database, &contender] {
            runtime
                .verify_capabilities(crate::db::capability::CapabilityRole::Gateway)
                .await
                .unwrap()
                .expect("migrated admission runtime must have verified capabilities");
        }
        let pepper = b"admission lock financial regression pepper";
        let issued = database
            .create_key(
                CreateKeyInput {
                    tenant_external_id: schema.clone(),
                    principal_external_id: "member".into(),
                    alias: "admission".into(),
                    currency: "USD".into(),
                    policy: KeyPolicy::default(),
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
            .upsert_model_price("admission-model", "USD", Decimal::ONE, Decimal::ONE)
            .await
            .unwrap();
        Some(Self {
            database,
            contender,
            admin: admin.into(),
            schema,
            contender_name,
            key,
            price,
        })
    }

    async fn wait_until_blocked_by(&self, blocker: i32) {
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let count: i64 = sqlx::query_scalar(
                    "SELECT COUNT(*) FROM pg_stat_activity WHERE application_name = $1 AND wait_event_type = 'Lock' AND $2 = ANY(pg_blocking_pids(pid))",
                )
                .bind(&self.contender_name)
                .bind(blocker)
                .fetch_one(&self.admin)
                .await
                .unwrap();
                if count == 1 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("contender must reach the expected PostgreSQL blocking edge");
    }

    async fn amounts(&self) -> (i64, i64, i64, i64) {
        sqlx::query_as(
            "SELECT a.available_micros, a.reserved_micros, k.settled_lifetime_micros, k.reserved_micros FROM credit_accounts a JOIN key_budget_state k ON k.key_id = $1 WHERE a.id = $2",
        )
        .bind(self.key.key_id.to_string())
        .bind(self.key.account_id.to_string())
        .fetch_one(&self.database.pool)
        .await
        .unwrap()
    }

    async fn close(self) {
        self.database.close().await;
        self.contender.close().await;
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

async fn admit(
    database: &Database,
    key: &AuthenticatedKey,
    price: &ModelPrice,
    request_id: Uuid,
) -> Result<UsageReservation, AppError> {
    database
        .start_proxy_forwarding_request_with_output_limit(
            StartProxyRequest {
                request_id,
                key,
                price,
                input_token_ceiling: 10,
                output_token_ceiling: 20,
                protocol: "openai",
                model: "admission-model",
                request_object: &format!("gap://{request_id}/request"),
                upstream_account_id: None,
                model_route_id: None,
            },
            Some("admission-upstream-model"),
            None,
        )
        .await
}

#[tokio::test]
async fn postgres_blocked_request_insert_does_not_hold_shared_key_budget() {
    let Some(fixture) = Fixture::postgres().await else {
        return;
    };
    // The selected upstream model must be in the INSERT, not a second UPDATE.
    for statement in [
        "CREATE FUNCTION reject_model_rewrite() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'unexpected admission model rewrite'; END $$",
        "CREATE TRIGGER reject_model_rewrite BEFORE UPDATE OF upstream_model ON request_records FOR EACH ROW EXECUTE FUNCTION reject_model_rewrite()",
    ] {
        sqlx::query(statement)
            .execute(&fixture.database.pool)
            .await
            .unwrap();
    }
    let mut blocker = fixture.admin.begin().await.unwrap();
    let blocker_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *blocker)
        .await
        .unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "LOCK TABLE {}.request_records IN SHARE MODE",
        fixture.schema
    )))
    .execute(&mut *blocker)
    .await
    .unwrap();
    let request_id = Uuid::now_v7();
    let contender = fixture.contender.clone();
    let key = fixture.key.clone();
    let price = fixture.price.clone();
    let pending = tokio::spawn(async move { admit(&contender, &key, &price, request_id).await });
    fixture.wait_until_blocked_by(blocker_pid).await;

    // The old ordering holds key_budget_state while stalled on the INSERT,
    // so this independent connection cannot reserve on the same key.
    let other = tokio::time::timeout(
        Duration::from_secs(5),
        fixture
            .database
            .reserve_usage(&fixture.key, &fixture.price, 10, 20),
    )
    .await
    .expect("request-record contention must not monopolize the key budget")
    .unwrap();
    assert_eq!(fixture.amounts().await, (999_970, 30, 0, 30));
    let visible: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM request_record_locators WHERE id = $1")
            .bind(request_id.to_string())
            .fetch_one(&fixture.database.pool)
            .await
            .unwrap();
    assert_eq!(visible, 0, "uncommitted request identity must stay private");

    blocker.rollback().await.unwrap();
    let reservation = pending.await.unwrap().unwrap();
    assert_ne!(reservation.id, other.id);
    assert_eq!(fixture.amounts().await, (999_940, 60, 0, 60));
    let stored: (String, String, String) = sqlx::query_as(
        "SELECT q.currency, q.upstream_model, r.price_snapshot_json FROM request_records q JOIN usage_reservations r ON r.id = q.reservation_id WHERE q.id = $1",
    )
    .bind(request_id.to_string())
    .fetch_one(&fixture.database.pool)
    .await
    .unwrap();
    assert_eq!(stored.0, "USD");
    assert_eq!(stored.1, "admission-upstream-model");
    assert_eq!(
        serde_json::from_str::<Value>(&stored.2)
            .unwrap()
            .get("output_token_limit"),
        Some(&Value::Null)
    );

    assert!(
        admit(&fixture.database, &fixture.key, &fixture.price, request_id)
            .await
            .is_err()
    );
    assert_eq!(fixture.amounts().await, (999_940, 60, 0, 60));
    let (first, replay) = tokio::join!(
        fixture.database.settle_usage(&reservation, 3, 5),
        fixture.contender.settle_usage(&reservation, 3, 5)
    );
    assert_eq!((first.unwrap(), replay.unwrap()), (8, 8));
    assert_eq!(fixture.amounts().await, (999_962, 30, 8, 30));
    let ledgers: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM ledger_entries WHERE source = $1 AND kind = 'usage'",
    )
    .bind(reservation.id.to_string())
    .fetch_one(&fixture.database.pool)
    .await
    .unwrap();
    assert_eq!(ledgers, 1);
    fixture.close().await;
}

#[tokio::test]
async fn postgres_started_duty_work_does_not_hold_shared_key_budget() {
    let Some(fixture) = Fixture::postgres().await else {
        return;
    };
    let mut blocker = fixture.admin.begin().await.unwrap();
    let blocker_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *blocker)
        .await
        .unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "LOCK TABLE {}.request_started_event_duties IN SHARE MODE",
        fixture.schema
    )))
    .execute(&mut *blocker)
    .await
    .unwrap();

    let request_id = Uuid::now_v7();
    let contender = fixture.contender.clone();
    let key = fixture.key.clone();
    let price = fixture.price.clone();
    let pending = tokio::spawn(async move {
        contender
            .start_proxy_forwarding_admission(
                StartProxyRequest {
                    request_id,
                    key: &key,
                    price: &price,
                    input_token_ceiling: 10,
                    output_token_ceiling: 20,
                    protocol: "openai",
                    model: "admission-model",
                    request_object: &format!("gap://{request_id}/request"),
                    upstream_account_id: None,
                    model_route_id: None,
                },
                None,
                None,
                AdmissionOwner::Initialize(None),
            )
            .await
    });
    fixture.wait_until_blocked_by(blocker_pid).await;

    // Started-history preparation and owner initialization are private request
    // work. They must finish before another request queues on the shared key.
    let other = tokio::time::timeout(
        Duration::from_secs(5),
        fixture
            .database
            .reserve_usage(&fixture.key, &fixture.price, 10, 20),
    )
    .await
    .expect("started duty work must not monopolize the shared key budget")
    .unwrap();
    assert_eq!(fixture.amounts().await, (999_970, 30, 0, 30));

    blocker.rollback().await.unwrap();
    let admission = pending.await.unwrap().unwrap();
    assert_ne!(other.id, admission.reservation.id);
    assert_eq!(fixture.amounts().await, (999_940, 60, 0, 60));

    let (first, second) = tokio::join!(
        fixture.database.settle_usage(&other, 3, 5),
        fixture.contender.settle_usage(&admission.reservation, 3, 5)
    );
    assert_eq!((first.unwrap(), second.unwrap()), (8, 8));
    assert_eq!(fixture.amounts().await, (999_984, 0, 16, 0));
    fixture.close().await;
}

#[tokio::test]
async fn postgres_rejected_admission_rolls_back_private_request_and_all_budget_changes() {
    let Some(fixture) = Fixture::postgres().await else {
        return;
    };
    let mut key = fixture.key.clone();
    key.policy.lifetime_budget = Some("0.000029".into());
    let request_id = Uuid::now_v7();
    let error = admit(&fixture.database, &key, &fixture.price, request_id)
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        AppError::LimitExceeded {
            reason: LimitReason::LifetimeBudgetExhausted,
            ..
        }
    ));
    assert_eq!(fixture.amounts().await, (1_000_000, 0, 0, 0));
    for statement in [
        "SELECT COUNT(*) FROM request_record_locators WHERE id = $1",
        "SELECT COUNT(*) FROM request_records WHERE id = $1",
        "SELECT COUNT(*) FROM request_events WHERE request_id = $1",
    ] {
        let rows: i64 = sqlx::query_scalar(statement)
            .bind(request_id.to_string())
            .fetch_one(&fixture.database.pool)
            .await
            .unwrap();
        assert_eq!(rows, 0);
    }
    let reservations: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM usage_reservations WHERE key_id = $1")
            .bind(key.key_id.to_string())
            .fetch_one(&fixture.database.pool)
            .await
            .unwrap();
    assert_eq!(reservations, 0);
    // A rejected private claim must not poison reuse of that server identity.
    admit(&fixture.database, &fixture.key, &fixture.price, request_id)
        .await
        .unwrap();
    assert_eq!(fixture.amounts().await, (999_970, 30, 0, 30));
    fixture.close().await;
}

#[tokio::test]
async fn postgres_resize_waits_for_key_without_blocking_once_only_settlement() {
    let Some(fixture) = Fixture::postgres().await else {
        return;
    };
    let reservation = fixture
        .database
        .reserve_usage(&fixture.key, &fixture.price, 10, 20)
        .await
        .unwrap();
    let mut settlement = fixture.database.begin_write_transaction().await.unwrap();
    let settlement_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *settlement)
        .await
        .unwrap();
    sqlx::query("UPDATE key_budget_state SET updated_at = updated_at WHERE key_id = $1")
        .bind(fixture.key.key_id.to_string())
        .execute(&mut *settlement)
        .await
        .unwrap();

    let contender = fixture.contender.clone();
    let key = fixture.key.clone();
    let price = fixture.price.clone();
    let resizing = reservation.clone();
    let pending = tokio::spawn(async move {
        let mut transaction = contender.begin_write_transaction().await.unwrap();
        let result = resize_usage_reservation_in_transaction(
            &mut transaction,
            &key,
            &price,
            &resizing,
            10,
            40,
            unix_millis(),
        )
        .await;
        transaction.rollback().await.unwrap();
        result
    });
    fixture.wait_until_blocked_by(settlement_pid).await;

    // Previously resize held the reservation before waiting for this key,
    // completing a reservation -> key -> reservation deadlock.
    let charged = tokio::time::timeout(
        Duration::from_secs(5),
        settle_token_usage_in_transaction(
            &mut settlement,
            &reservation,
            &TokenUsage {
                input_tokens: 3,
                output_tokens: 5,
                ..TokenUsage::default()
            },
            unix_millis(),
        ),
    )
    .await
    .expect("a resize waiting for the key must not own the reservation")
    .unwrap();
    assert_eq!(charged, 8);
    settlement.commit().await.unwrap();
    assert!(matches!(pending.await.unwrap(), Err(AppError::Conflict(_))));
    assert_eq!(fixture.amounts().await, (999_992, 0, 8, 0));
    assert_eq!(
        fixture
            .database
            .settle_usage(&reservation, 3, 5)
            .await
            .unwrap(),
        8
    );
    assert_eq!(fixture.amounts().await, (999_992, 0, 8, 0));
    fixture.close().await;
}

#[tokio::test]
async fn postgres_started_draft_known_partition_limits_relations_while_cursor_waits() {
    let Ok(database_url) = std::env::var("MTC_TEST_POSTGRES_URL") else {
        assert!(std::env::var_os("CI").is_none());
        return;
    };
    let admin = sqlx::PgPool::connect(&database_url).await.unwrap();
    let schema = format!("draft_locks_{}", Uuid::new_v4().simple());
    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE SCHEMA {schema}")))
        .execute(&admin)
        .await
        .unwrap();
    let mut url = url::Url::parse(&database_url).unwrap();
    url.query_pairs_mut()
        .append_pair("options", &format!("-csearch_path={schema}"));
    let pool = sqlx::PgPool::connect(url.as_str()).await.unwrap();
    // Publish the catalog before either tested transaction or its observer starts.
    for statement in [
        "CREATE TABLE request_records(id TEXT, tenant_id TEXT, key_id TEXT, created_at BIGINT) PARTITION BY RANGE(created_at)",
        "CREATE TABLE draft_old PARTITION OF request_records FOR VALUES FROM(0) TO(1000)",
        "CREATE TABLE draft_current PARTITION OF request_records FOR VALUES FROM(1000) TO(2000)",
        "CREATE TABLE draft_new PARTITION OF request_records FOR VALUES FROM(2000) TO(3000)",
        "CREATE INDEX ON request_records(id)",
        "INSERT INTO request_records VALUES('request','tenant','key',1500)",
    ] {
        sqlx::query(statement).execute(&pool).await.unwrap();
    }
    let mut counts = Vec::new();
    for bounded in [false, true] {
        let mut blocker = pool.begin().await.unwrap();
        sqlx::query("SELECT pg_advisory_xact_lock($1,$2)")
            .bind(REQUEST_EVENT_CURSOR_LOCK_NAMESPACE)
            .bind(REQUEST_EVENT_CURSOR_LOCK_KEY)
            .execute(&mut *blocker)
            .await
            .unwrap();
        let mut tx = pool.begin().await.unwrap();
        let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *tx)
            .await
            .unwrap();
        let sql = if bounded {
            STARTED_EVENT_DRAFT_SQL.to_owned()
        } else {
            STARTED_EVENT_DRAFT_SQL.replace(" AND created_at = $5", "")
        };
        let row = sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind("event")
            .bind("tenant")
            .bind("key")
            .bind("request")
            .bind(1500_i64)
            .bind("openai")
            .bind("model")
            .fetch_one(&mut *tx)
            .await
            .unwrap();
        assert_eq!(row.try_get::<String, _>("request_id").unwrap(), "request");
        let pending = tokio::spawn(async move {
            sqlx::query("SELECT pg_advisory_xact_lock($1,$2)")
                .bind(REQUEST_EVENT_CURSOR_LOCK_NAMESPACE)
                .bind(REQUEST_EVENT_CURSOR_LOCK_KEY)
                .execute(&mut *tx)
                .await
                .unwrap();
            tx.rollback().await.unwrap();
        });
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let waiting: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE pid=$1 AND wait_event='advisory')")
                    .bind(pid).fetch_one(&pool).await.unwrap();
                if waiting { break; }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }).await.unwrap();
        let relations: Vec<String> = sqlx::query_scalar("SELECT DISTINCT c.relname FROM pg_locks l JOIN pg_class c ON c.oid=l.relation JOIN pg_namespace n ON n.oid=c.relnamespace WHERE l.pid=$1 AND n.nspname=$2 AND l.granted AND l.mode='AccessShareLock' AND c.relname LIKE 'draft_%' ORDER BY c.relname")
            .bind(pid).bind(&schema).fetch_all(&pool).await.unwrap();
        assert!(relations.iter().any(|name| name == "draft_current"));
        if bounded {
            assert!(
                !relations
                    .iter()
                    .any(|name| name.starts_with("draft_old") || name.starts_with("draft_new")),
                "{relations:?}"
            );
        } else {
            assert!(relations.iter().any(|name| name == "draft_old"));
            assert!(relations.iter().any(|name| name == "draft_new"));
        }
        counts.push(relations.len());
        blocker.rollback().await.unwrap();
        pending.await.unwrap();
    }
    assert!(counts[1] < counts[0], "{counts:?}");
    pool.close().await;
    sqlx::query(sqlx::AssertSqlSafe(format!("DROP SCHEMA {schema} CASCADE")))
        .execute(&admin)
        .await
        .unwrap();
    admin.close().await;
}

#[tokio::test]
async fn postgres_admission_model_insert_matches_previous_final_record() {
    let Some(fixture) = Fixture::postgres().await else {
        return;
    };
    let request = NewRequest {
        request_id: Uuid::now_v7(),
        tenant_id: fixture.key.tenant_id,
        key_id: fixture.key.key_id,
        reservation_id: Uuid::now_v7(),
        protocol: "openai".into(),
        model: "admission-model".into(),
        request_object: "gap://fixture/request".into(),
        upstream_account_id: None,
        model_route_id: None,
    };
    let now = unix_millis();
    let mut values = Vec::new();
    for combined in [false, true] {
        let mut tx = fixture.database.begin_write_transaction().await.unwrap();
        if combined {
            insert_request_started_record_with_model_in_transaction(
                &mut tx,
                &request,
                now,
                Some("selected-model"),
            )
            .await
            .unwrap();
        } else {
            insert_request_started_record_in_transaction(&mut tx, &request, now)
                .await
                .unwrap();
            sqlx::query(ADMISSION_UPSTREAM_MODEL_UPDATE)
                .bind("selected-model")
                .bind(request.request_id.to_string())
                .bind(request.reservation_id.to_string())
                .bind(now)
                .execute(&mut *tx)
                .await
                .unwrap();
        }
        let record: String = sqlx::query_scalar(
            "SELECT CAST(to_jsonb(r) AS TEXT) FROM request_records r WHERE id=$1 AND created_at=$2",
        )
        .bind(request.request_id.to_string())
        .bind(now)
        .fetch_one(&mut *tx)
        .await
        .unwrap();
        values.push(serde_json::from_str::<Value>(&record).unwrap());
        tx.rollback().await.unwrap();
    }
    assert_eq!(values[0], values[1]);
    fixture.close().await;
}

#[tokio::test]
async fn postgres_queued_price_reads_share_only_the_pending_checkout() {
    let Some(fixture) = Fixture::postgres().await else {
        return;
    };
    let db = &fixture.database;
    let mut held = Vec::new();
    for _ in 0..db.pool.options().get_max_connections() {
        held.push(db.pool.acquire().await.unwrap());
    }
    let read = |currency| Box::pin(db.model_price_for_admission("admission-model", currency, true));
    let mut first = read("USD");
    let mut next = read("usd");
    let mut other = read("EUR");
    let mut missing = read("eur");
    assert!(futures_util::poll!(&mut first).is_pending());
    assert!(futures_util::poll!(&mut next).is_pending());
    assert!(futures_util::poll!(&mut other).is_pending());
    assert!(futures_util::poll!(&mut missing).is_pending());
    assert_eq!(db.price_reads.lock().unwrap().len(), 2);
    let grant = |id| {
        Box::pin(db.credential_has_authorized_route(
            id,
            fixture.key.tenant_id,
            "admission-model",
            "openai",
        ))
    };
    let mut leader = grant(fixture.key.key_id);
    let mut follower = grant(fixture.key.key_id);
    let mut distinct = grant(Uuid::new_v4());
    assert!(futures_util::poll!(&mut leader).is_pending());
    assert!(futures_util::poll!(&mut follower).is_pending());
    assert!(futures_util::poll!(&mut distinct).is_pending());
    assert_eq!(db.grant_reads.lock().unwrap().len(), 2);
    drop(distinct);
    assert_eq!(db.grant_reads.lock().unwrap().len(), 1);
    drop(first);
    assert!(futures_util::poll!(&mut next).is_pending());
    let mut shared = read("USD");
    assert!(futures_util::poll!(&mut shared).is_pending());
    for connection in held {
        connection.finish();
    }
    assert!(!leader.await.unwrap());
    assert!(matches!(
        futures_util::poll!(&mut follower),
        std::task::Poll::Ready(Ok(false))
    ));
    drop(follower);
    assert!(db.grant_reads.lock().unwrap().is_empty());
    let (price, owner) = next.await.unwrap();
    assert!(matches!(other.await, Err(AppError::UnpricedModel)));
    assert!(matches!(
        futures_util::poll!(&mut missing),
        std::task::Poll::Ready(Err(AppError::UnpricedModel))
    ));
    drop(missing);
    let (copy, follower) = shared.await.unwrap();
    assert_eq!(price.id, copy.id);
    assert!(owner.is_some() && follower.is_none());
    drop(owner);
    assert!(db.price_reads.lock().unwrap().is_empty());
    db.upsert_model_price("admission-model", "USD", Decimal::TWO, Decimal::ONE)
        .await
        .unwrap();
    let updated = db.model_price("admission-model", "USD").await.unwrap();
    assert_ne!(
        price.input_micros_per_million,
        updated.input_micros_per_million
    );
    fixture.close().await;
}

#[tokio::test]
async fn postgres_forwarding_admission_commits_the_initial_owner_with_one_reservation() {
    use std::sync::atomic::Ordering;

    let Some(fixture) = Fixture::postgres().await else {
        return;
    };
    // Observing only the committed row would also pass with a second UPDATE.
    sqlx::raw_sql(
        "CREATE FUNCTION require_inline_owner() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN
            IF NEW.proxy_owner_token IS NULL OR NEW.proxy_owner_expires_at IS NULL THEN
                RAISE EXCEPTION 'missing owner at admission insert';
            END IF;
            RETURN NEW;
         END $$;
         CREATE TRIGGER require_inline_owner BEFORE INSERT ON request_records
         FOR EACH ROW EXECUTE FUNCTION require_inline_owner();",
    )
    .execute(&fixture.contender.pool)
    .await
    .unwrap();
    let diagnostics = fixture.database.pool.diagnostics();
    let returned = diagnostics.return_requested.load(Ordering::Relaxed);
    let transfers = diagnostics.transaction_transfers.load(Ordering::Relaxed);
    let (price, mut checkout) = fixture
        .database
        .model_price_for_admission("admission-model", "USD", true)
        .await
        .unwrap();
    assert_eq!(diagnostics.direct_owned.load(Ordering::Relaxed), 1);
    let request_id = Uuid::now_v7();
    let assignment = (Uuid::now_v7(), Uuid::now_v7());
    let input = || StartProxyRequest {
        request_id,
        key: &fixture.key,
        price: &price,
        input_token_ceiling: 10,
        output_token_ceiling: 20,
        protocol: "openai",
        model: "admission-model",
        request_object: "gap://admission-owner/request",
        upstream_account_id: Some(assignment.0),
        model_route_id: Some(assignment.1),
    };
    let mut observer = fixture.contender.pool.acquire().await.unwrap();
    let before = fixture
        .contender
        .request_owner_now(&mut observer)
        .await
        .unwrap();
    let started = fixture
        .database
        .start_proxy_forwarding_admission(
            input(),
            Some("primary"),
            None,
            AdmissionOwner::Dispatch(&mut checkout),
        )
        .await
        .unwrap();
    assert!(checkout.is_some());
    assert_eq!(diagnostics.direct_owned.load(Ordering::Relaxed), 1);
    assert_eq!(
        diagnostics.return_requested.load(Ordering::Relaxed),
        returned
    );
    assert_eq!(
        diagnostics.transaction_transfers.load(Ordering::Relaxed),
        transfers + 1
    );
    // Saturate the rest of the pool. A fresh read must still reject the
    // nonexistent account without returning to the checkout queue.
    let db = &fixture.database;
    let mut held = Vec::new();
    for _ in 1..db.pool.options().get_max_connections() {
        held.push(db.pool.acquire().await.unwrap());
    }
    let snapshot = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        db.reload_dispatch_snapshot_with(assignment.0, 1, 1, b"test", checkout),
    )
    .await
    .expect("dispatch must use the committed checkout")
    .unwrap();
    assert!(snapshot.is_none());
    assert_eq!(
        diagnostics.return_requested.load(Ordering::Relaxed),
        returned + 1
    );
    for connection in held {
        connection.finish();
    }
    let (owner, _, request_created_at) = started.initial_owner.unwrap();
    assert_eq!(owner.request_id, request_id);
    assert_eq!(owner.reservation_id, started.reservation.id);
    let committed: (String, String, i64, i64, i64) = sqlx::query_as(
        "SELECT reservation_id,proxy_owner_token,proxy_owner_expires_at,r.created_at,(SELECT COUNT(*) FROM request_started_event_duties d WHERE d.request_id=r.id AND d.created_at=r.created_at AND d.tenant_id=r.tenant_id AND d.key_id=r.key_id AND d.reservation_id=r.reservation_id AND d.protocol=r.protocol AND d.model=r.model AND d.request_object=r.request_object) FROM request_records r WHERE id=$1",
    ).bind(request_id.to_string()).fetch_one(&fixture.contender.pool).await.unwrap();
    assert_eq!(committed.0, owner.reservation_id.to_string());
    assert_eq!(committed.1, owner.token.to_string());
    assert_eq!(request_created_at, committed.3);
    let after = fixture
        .contender
        .request_owner_now(&mut observer)
        .await
        .unwrap();
    drop(observer);
    let lease = super::super::owner::REQUEST_OWNER_LEASE_MILLIS;
    assert!((before + lease..=after + lease).contains(&committed.2));
    assert_eq!(committed.4, 1);
    let (currency, legacy): (String, bool) = sqlx::query_as(
        "SELECT r.currency,d.legacy_marker FROM request_records r
         JOIN request_started_event_duties d ON d.request_id=r.id AND d.created_at=r.created_at
         WHERE r.id=$1 AND r.created_at=$2",
    )
    .bind(request_id.to_string())
    .bind(request_created_at)
    .fetch_one(&fixture.contender.pool)
    .await
    .unwrap();
    assert_eq!(currency, fixture.key.currency);
    assert!(!legacy);

    // A second admission for the same request cannot replace the committed
    // owner or reserve more credit on another connection.
    assert!(
        fixture
            .contender
            .start_proxy_forwarding_admission(input(), None, None, AdmissionOwner::Initialize(None))
            .await
            .is_err()
    );
    assert_eq!(fixture.amounts().await, (999_970, 30, 0, 30));
    let dispatch_stage = || async {
        sqlx::query_as::<_, (Option<String>, Option<i64>)>(
            "SELECT in_flight_stage, submission_started_at FROM request_records WHERE id=$1",
        )
        .bind(request_id.to_string())
        .fetch_one(&fixture.contender.pool)
        .await
        .unwrap()
    };
    let initial_stage = dispatch_stage().await;
    let impostor = ProxyRequestOwner {
        token: Uuid::now_v7(),
        ..owner.clone()
    };
    let first = || crate::db::FirstDispatch {
        reservation: &started.reservation,
        price: &price,
        output_limit: None,
        assignment,
        upstream_model: "primary",
    };
    assert!(
        fixture
            .contender
            .claim_dispatch(
                &impostor,
                10,
                20,
                None,
                Some(request_created_at),
                None,
                Some(first()),
            )
            .await
            .is_err()
    );
    assert_eq!(dispatch_stage().await, initial_stage);
    sqlx::query("UPDATE request_records SET proxy_owner_expires_at=0 WHERE id=$1")
        .bind(request_id.to_string())
        .execute(&fixture.contender.pool)
        .await
        .unwrap();
    assert!(
        fixture
            .contender
            .claim_dispatch(
                &owner,
                10,
                20,
                None,
                Some(request_created_at),
                None,
                Some(first()),
            )
            .await
            .is_err()
    );
    assert_eq!(dispatch_stage().await, initial_stage);
    sqlx::query("UPDATE request_records SET proxy_owner_expires_at=$1 WHERE id=$2")
        .bind(committed.2)
        .bind(request_id.to_string())
        .execute(&fixture.contender.pool)
        .await
        .unwrap();
    // Reject a second round trip even if the resulting claim would be identical.
    sqlx::raw_sql(
        "CREATE FUNCTION require_inline_claim() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN
            IF position('UPDATE request_records' in current_query()) = 0 THEN
                RAISE EXCEPTION 'standalone first claim';
            END IF;
            RETURN NEW;
         END $$;
         CREATE TRIGGER require_inline_claim BEFORE INSERT ON pending_proxy_settlements
         FOR EACH ROW EXECUTE FUNCTION require_inline_claim();",
    )
    .execute(&fixture.contender.pool)
    .await
    .unwrap();
    // A command tag is not a commit acknowledgement. Fail at the deferred
    // boundary and require both the stage and the new fence to roll back.
    sqlx::raw_sql(
        "CREATE FUNCTION reject_dispatch_commit() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN RAISE EXCEPTION 'dispatch commit rejected'; END $$;
         CREATE CONSTRAINT TRIGGER reject_dispatch_commit AFTER INSERT ON pending_proxy_settlements
         DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION reject_dispatch_commit();",
    )
    .execute(&fixture.contender.pool)
    .await
    .unwrap();
    assert!(
        fixture
            .contender
            .claim_dispatch(
                &owner,
                10,
                20,
                None,
                Some(request_created_at),
                None,
                Some(first()),
            )
            .await
            .is_err()
    );
    assert_eq!(dispatch_stage().await, initial_stage);
    let claims: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM pending_proxy_settlements WHERE request_id=$1")
            .bind(request_id.to_string())
            .fetch_one(&fixture.contender.pool)
            .await
            .unwrap();
    assert_eq!(claims, 0);
    sqlx::query("DROP TRIGGER reject_dispatch_commit ON pending_proxy_settlements")
        .execute(&fixture.contender.pool)
        .await
        .unwrap();
    // A reservation-only writer must not block the first dispatch while it
    // holds the request lock. Keep the independent lock through claim commit.
    let mut independent = fixture.database.pool.begin().await.unwrap();
    sqlx::query("SELECT id FROM usage_reservations WHERE id=$1 FOR UPDATE")
        .bind(owner.reservation_id.to_string())
        .fetch_one(&mut *independent)
        .await
        .unwrap();
    let checkout = fixture
        .contender
        .completed_read(fixture.contender.pool.acquire().await.unwrap());
    // The rejected commit above can open a transaction to verify its fence.
    // Measure only the successful first dispatch on the supplied checkout.
    let dispatch_pool = fixture.contender.pool.diagnostics();
    let before_dispatch = dispatch_pool.transaction_transfers.load(Ordering::Relaxed);
    let returned = dispatch_pool.return_requested.load(Ordering::Relaxed);
    let initial = tokio::time::timeout(
        Duration::from_secs(3),
        fixture.contender.claim_dispatch(
            &owner,
            10,
            20,
            None,
            Some(request_created_at),
            Some(checkout),
            Some(first()),
        ),
    )
    .await
    .expect("dispatch waited on an independent reservation lock")
    .unwrap();
    assert_eq!(
        dispatch_pool.return_requested.load(Ordering::Relaxed),
        returned + 1
    );
    assert_eq!(
        dispatch_pool.transaction_transfers.load(Ordering::Relaxed),
        before_dispatch,
        "an exact first dispatch must not send a separate BEGIN/COMMIT",
    );
    independent.rollback().await.unwrap();
    let (stored, _) = fixture
        .database
        .interrupted_dispatch(&owner, initial.fence)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored, initial);
    sqlx::query("DROP TRIGGER require_inline_claim ON pending_proxy_settlements")
        .execute(&fixture.contender.pool)
        .await
        .unwrap();
    assert_eq!(
        dispatch_stage().await,
        (Some("upstream_response_headers".to_owned()), None)
    );
    let mut switch = fixture.database.pool.begin().await.unwrap();
    let blocker_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *switch)
        .await
        .unwrap();
    // A candidate can reprice without changing any visible route fields.
    sqlx::query("UPDATE request_records SET upstream_model=upstream_model WHERE id=$1")
        .bind(request_id.to_string())
        .execute(&mut *switch)
        .await
        .unwrap();
    // Change the raw contract snapshot without changing the effective price.
    sqlx::query(
        "UPDATE usage_reservations SET price_snapshot_json=price_snapshot_json || ' ' WHERE id=$1",
    )
    .bind(owner.reservation_id.to_string())
    .execute(&mut *switch)
    .await
    .unwrap();
    let contender = fixture.contender.clone();
    let waiting_owner = owner.clone();
    let waiting = tokio::spawn(async move {
        contender
            .claim_dispatch(
                &waiting_owner,
                10,
                20,
                None,
                Some(request_created_at),
                None,
                Some(crate::db::FirstDispatch {
                    reservation: &started.reservation,
                    price: &price,
                    output_limit: None,
                    assignment,
                    upstream_model: "primary",
                }),
            )
            .await
    });
    fixture.wait_until_blocked_by(blocker_pid).await;
    switch.commit().await.unwrap();
    let switched = waiting.await.unwrap().unwrap();
    assert_ne!(initial.fence, switched.fence);
    let replay = fixture
        .contender
        .claim_pending_proxy_settlement(&owner, 10, 20, None)
        .await
        .unwrap();
    assert_eq!(switched, replay);
    assert_eq!(fixture.amounts().await, (999_970, 30, 0, 30));
    fixture.close().await;
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn postgres_thin_started_admission_commits_while_cursor_held_and_publishes_once() {
    let fixture = Fixture::postgres()
        .await
        .expect("PostgreSQL fixture required");
    let request_id = Uuid::now_v7();
    // Fail once inside the combined financial statement after its key and
    // account updates. PostgreSQL sequences survive rollback, so a successful
    // retry must still leave exactly one reservation and hold.
    sqlx::raw_sql(
        "CREATE SEQUENCE admission_attempt;
         CREATE FUNCTION fail_first_admission() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN
            IF nextval('admission_attempt') = 1 THEN
                RAISE EXCEPTION 'synthetic memory pressure' USING ERRCODE='53200';
            END IF;
            RETURN NEW;
         END $$;
         CREATE TRIGGER fail_first_admission BEFORE INSERT ON usage_reservations
         FOR EACH ROW EXECUTE FUNCTION fail_first_admission();",
    )
    .execute(&fixture.database.pool)
    .await
    .unwrap();
    let mut history = fixture.contender.pool.begin().await.unwrap();
    // A retired writer receipt must not serialize admissions behind its row lock.
    sqlx::query("SELECT singleton FROM request_started_duty_receipt WHERE singleton=1 AND NOT legacy_writers_active FOR UPDATE")
        .fetch_one(&mut *history)
        .await
        .unwrap();
    sqlx::query("LOCK TABLE request_history_state IN ACCESS EXCLUSIVE MODE")
        .execute(&mut *history)
        .await
        .unwrap();
    let mut cursor = fixture.contender.pool.begin().await.unwrap();
    sqlx::query("SELECT pg_advisory_xact_lock($1,$2)")
        .bind(REQUEST_EVENT_CURSOR_LOCK_NAMESPACE)
        .bind(REQUEST_EVENT_CURSOR_LOCK_KEY)
        .execute(&mut *cursor)
        .await
        .unwrap();
    let admission = tokio::time::timeout(
        Duration::from_secs(5),
        fixture.database.start_proxy_forwarding_admission(
            StartProxyRequest {
                request_id,
                key: &fixture.key,
                price: &fixture.price,
                input_token_ceiling: 10,
                output_token_ceiling: 20,
                protocol: "openai",
                model: "admission-model",
                request_object: "gap://synthetic-thin/request",
                upstream_account_id: None,
                model_route_id: None,
            },
            None,
            None,
            AdmissionOwner::Initialize(None),
        ),
    )
    .await
    .expect("admission must not acquire the event cursor")
    .unwrap();
    assert!(admission.initial_owner.is_some());
    assert_eq!(fixture.amounts().await, (999_970, 30, 0, 30));
    let absent:bool=sqlx::query_scalar("SELECT NOT EXISTS(SELECT 1 FROM pg_attribute WHERE attrelid=to_regclass('request_records') AND attname='started_event_pending' AND NOT attisdropped)").fetch_one(&fixture.contender.pool).await.unwrap();
    assert!(
        absent,
        "fresh PostgreSQL requires neither legacy column nor partition index"
    );
    let pending = || async {
        sqlx::query_scalar::<_, i64>(
            "SELECT COUNT(*) FROM request_started_event_duties WHERE request_id=$1",
        )
        .bind(request_id.to_string())
        .fetch_one(&fixture.contender.pool)
        .await
        .unwrap()
    };
    assert_eq!(pending().await, 1);
    let envelope: String = sqlx::query_scalar(
        "SELECT event_envelope_json::text FROM request_started_event_duties WHERE request_id=$1",
    )
    .bind(request_id.to_string())
    .fetch_one(&fixture.contender.pool)
    .await
    .unwrap();
    let deferred: serde_json::Value = serde_json::from_str(&envelope).unwrap();
    assert_eq!(deferred["capture"], "pending");
    let identity = &deferred["pending_proxy_start"]["credential"];
    assert_eq!(identity["key_id"], fixture.key.key_id.to_string());
    assert_eq!(identity["key_alias"], fixture.key.alias);
    history.rollback().await.unwrap();
    let mut probe = fixture.contender.pool.begin().await.unwrap();
    sqlx::query("UPDATE request_history_state SET mode='shadow' WHERE id=1")
        .execute(&mut *probe)
        .await
        .unwrap();
    let prepared =
        prepare_pending_started_in_transaction(&mut probe, &request_id.to_string(), true)
            .await
            .unwrap()
            .unwrap();
    let frozen = serde_json::to_value(prepared).unwrap();
    let draft: crate::db::history_immutable_outbox::EventDraft =
        serde_json::from_value(frozen["draft"].clone()).unwrap();
    let reference = draft.prepare(&mut probe).await.unwrap();
    assert_eq!(frozen, serde_json::to_value(reference).unwrap());
    probe.rollback().await.unwrap();
    sqlx::query("UPDATE key_records SET alias='renamed-after-admission' WHERE id=$1")
        .bind(fixture.key.key_id.to_string())
        .execute(&fixture.database.pool)
        .await
        .unwrap();
    sqlx::query("DELETE FROM request_records WHERE id=$1")
        .bind(request_id.to_string())
        .execute(&fixture.contender.pool)
        .await
        .unwrap();
    fixture
        .database
        .publish_pending_proxy_started_events()
        .await
        .unwrap();
    assert_eq!(
        pending().await,
        1,
        "cursor contention must roll back the claim"
    );
    cursor.rollback().await.unwrap();
    fixture.database.history_start().await.unwrap();
    fixture
        .database
        .publish_pending_proxy_started_events()
        .await
        .unwrap();
    fixture
        .database
        .publish_pending_proxy_started_events()
        .await
        .unwrap();
    assert_eq!(pending().await, 0);
    let count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM request_events WHERE request_id=$1 AND event_kind='started'",
    )
    .bind(request_id.to_string())
    .fetch_one(&fixture.contender.pool)
    .await
    .unwrap();
    assert_eq!(count, 1);
    let alias: String = sqlx::query_scalar(
        "SELECT o.snapshot::jsonb->'payload'->'credential_identity'->>'key_alias'
         FROM request_history_immutable_outbox o JOIN request_events e ON e.event_id=o.request_id
         WHERE o.source='event' AND e.request_id=$1 AND e.event_kind='started'",
    )
    .bind(request_id.to_string())
    .fetch_one(&fixture.database.pool)
    .await
    .unwrap();
    assert_eq!(alias, fixture.key.alias);
    assert_eq!(
        fixture
            .database
            .settle_usage(&admission.reservation, 3, 5)
            .await
            .unwrap(),
        8
    );
    assert_eq!(
        fixture
            .database
            .settle_usage(&admission.reservation, 3, 5)
            .await
            .unwrap(),
        8
    );
    assert_eq!(fixture.amounts().await, (999_992, 0, 8, 0));

    // An old column may remain after all old publishers stop. Physical column
    // existence must not force new markers or an endless compatibility sweep.
    sqlx::query(
        "ALTER TABLE request_records ADD COLUMN started_event_pending BIGINT NOT NULL DEFAULT 0",
    )
    .execute(&fixture.database.pool)
    .await
    .unwrap();
    sqlx::query("UPDATE request_started_duty_receipt SET legacy_column=true,legacy_writers_active=true,legacy_sweep_complete=false")
        .execute(&fixture.database.pool).await.unwrap();
    fixture
        .database
        .retire_legacy_started_publishers()
        .await
        .unwrap();
    for _ in 0..256 {
        fixture
            .database
            .recover_legacy_started_duty_page()
            .await
            .unwrap();
        let complete: bool = sqlx::query_scalar(
            "SELECT legacy_sweep_complete FROM request_started_duty_receipt WHERE singleton=1",
        )
        .fetch_one(&fixture.database.pool)
        .await
        .unwrap();
        if complete {
            break;
        }
    }
    let complete: bool = sqlx::query_scalar(
        "SELECT legacy_sweep_complete FROM request_started_duty_receipt WHERE singleton=1",
    )
    .fetch_one(&fixture.database.pool)
    .await
    .unwrap();
    assert!(complete);
    let second_id = Uuid::now_v7();
    fixture
        .database
        .start_proxy_forwarding_admission(
            StartProxyRequest {
                request_id: second_id,
                key: &fixture.key,
                price: &fixture.price,
                input_token_ceiling: 10,
                output_token_ceiling: 20,
                protocol: "openai",
                model: "admission-model",
                request_object: "gap://synthetic-thin/second",
                upstream_account_id: None,
                model_route_id: None,
            },
            None,
            None,
            AdmissionOwner::Initialize(None),
        )
        .await
        .unwrap();
    let old_marker: i64 =
        sqlx::query_scalar("SELECT started_event_pending FROM request_records WHERE id=$1")
            .bind(second_id.to_string())
            .fetch_one(&fixture.database.pool)
            .await
            .unwrap();
    assert_eq!(old_marker, 0);
    let legacy: bool = sqlx::query_scalar(
        "SELECT legacy_marker FROM request_started_event_duties WHERE request_id=$1",
    )
    .bind(second_id.to_string())
    .fetch_one(&fixture.database.pool)
    .await
    .unwrap();
    assert!(!legacy);
    // Make an accidental rescan fail deterministically instead of inferring it
    // from unchanged row counts. A completed handoff never locks this checkpoint.
    let mut checkpoint = fixture.contender.pool.begin().await.unwrap();
    sqlx::query("LOCK TABLE request_started_duty_scan IN ACCESS EXCLUSIVE MODE")
        .execute(&mut *checkpoint)
        .await
        .unwrap();
    tokio::time::timeout(
        Duration::from_secs(2),
        fixture.database.recover_legacy_started_duty_page(),
    )
    .await
    .expect("completed handoff must not rescan")
    .unwrap();
    checkpoint.rollback().await.unwrap();
    fixture
        .database
        .retire_legacy_started_publishers()
        .await
        .unwrap();
    assert!(
        sqlx::query_scalar::<_, bool>(
            "SELECT legacy_sweep_complete FROM request_started_duty_receipt WHERE singleton=1"
        )
        .fetch_one(&fixture.database.pool)
        .await
        .unwrap(),
        "handoff replay must not restart the sweep"
    );
    fixture.close().await;
}
