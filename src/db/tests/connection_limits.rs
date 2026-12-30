use std::time::Duration;

use sqlx::Row;

use super::super::{Database, TenantSelection};

#[tokio::test]
async fn dedicated_projector_honors_main_and_independent_pool_budgets() {
    let directory = tempfile::tempdir().unwrap();
    let url = format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("projector.db").display()
    );
    let mut config = crate::config::Config::for_test(url);
    let bootstrap = crate::AppState::initialize_for_maintenance(config.clone())
        .await
        .unwrap();
    bootstrap.db.close().await;
    config.database_max_connections = 65;
    config.database_aux_pool_max_connections = 3;
    let state = crate::AppState::initialize_for_role(
        config.clone(),
        crate::config::RuntimeRole::ConversationProjector,
    )
    .await
    .unwrap();
    assert!(!state.config.run_migrations_on_start);
    assert_eq!(state.db.pool.options().get_max_connections(), 65);
    assert_eq!(state.persistence_db.pool.options().get_max_connections(), 3);
    assert_eq!(
        state
            .db
            .gateway_persistence
            .pool
            .options()
            .get_max_connections(),
        1
    );
    state.db.plugin_kv_put(
        "system-settings",
        crate::runtime_settings::KEY,
        br#"{"revision":1,"settings":{"database_max_connections":9,"database_aux_pool_max_connections":5}}"#,
    ).await.unwrap();
    state.runtime_settings.refresh(&state.db).await.unwrap();
    assert_eq!(state.db.pool.options().get_max_connections(), 65);
    assert_eq!(state.db.auxiliary_pool_max_connections(), 3);
    state.db.close().await;
    let restarted = crate::AppState::initialize_for_role(
        config,
        crate::config::RuntimeRole::ConversationProjector,
    )
    .await
    .unwrap();
    assert_eq!(restarted.db.pool.options().get_max_connections(), 9);
    assert_eq!(
        restarted
            .persistence_db
            .pool
            .options()
            .get_max_connections(),
        5
    );
    assert_eq!(restarted.db.auxiliary_pool_max_connections(), 5);
    assert_eq!(restarted.config.database_max_connections, 65);
}

#[derive(Clone, Default)]
struct PoolLogCapture(std::sync::Arc<std::sync::Mutex<Vec<u8>>>);

impl std::io::Write for PoolLogCapture {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<'writer> tracing_subscriber::fmt::MakeWriter<'writer> for PoolLogCapture {
    type Writer = Self;

    fn make_writer(&'writer self) -> Self::Writer {
        self.clone()
    }
}

#[tokio::test]
async fn write_transaction_future_bounds_inline_acquisition_state() {
    let directory = tempfile::tempdir().unwrap();
    let database_url = format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("write-future-layout.db").display()
    );
    let database = Database::connect_with_max(&database_url, 1).await.unwrap();
    let transaction = database.begin_write_transaction();
    let bounded_bytes = std::mem::size_of_val(&transaction);
    let inline = database.pool.begin_with("BEGIN IMMEDIATE");
    let inline_bytes = std::mem::size_of_val(&inline);
    drop(inline);
    // Bound the state embedded by all write callers, independently of the
    // request thread's stack size and SQLx's internal acquisition layout.
    assert!(bounded_bytes <= 256, "write future: {bounded_bytes} bytes");
    assert!(
        bounded_bytes < inline_bytes,
        "write future {bounded_bytes} must isolate inline SQLx acquisition {inline_bytes}"
    );
    transaction.await.unwrap().rollback().await.unwrap();
}

#[tokio::test]
async fn pool_timeout_diagnostics_distinguish_roles_without_exposing_connection_options() {
    use tracing::instrument::WithSubscriber;

    let directory = tempfile::tempdir().unwrap();
    let canary = "private-pool-credential-canary";
    let database_url = format!(
        "sqlite://{}?mode=rwc",
        directory.path().join(format!("{canary}.db")).display()
    );
    let serve = Database::connect_with_max(&database_url, 1).await.unwrap();
    let persistence = serve.independent_persistence_pool();
    let mut archive = serve.clone();
    archive.pool = serve.gateway_persistence.pool.clone();
    archive.pool_role = "gateway_archive";
    for (mut database, role, pool_max, operation) in [
        (serve, "serve", 1, "readiness"),
        (
            persistence,
            "independent_persistence",
            2,
            "write_transaction",
        ),
        (archive, "gateway_archive", 1, "write_transaction"),
    ] {
        database.pool = database
            .pool
            .options()
            .clone()
            .acquire_timeout(Duration::from_millis(20))
            .connect_lazy_with(database.pool.connect_options().as_ref().clone())
            .into();
        let mut held = Vec::new();
        for _connection in 0..pool_max {
            held.push(database.pool.acquire().await.unwrap());
        }
        let capture = PoolLogCapture::default();
        let subscriber = tracing_subscriber::fmt()
            .json()
            .without_time()
            .with_writer(capture.clone())
            .finish();
        async {
            if operation == "readiness" {
                let progress = super::super::DatabaseReadinessProgress::new();
                assert!(matches!(
                    database
                        .acquire_readiness_connection(
                            &progress,
                            super::super::DatabaseReadinessStage::Ping,
                        )
                        .await,
                    Err(sqlx::Error::PoolTimedOut)
                ));
            } else {
                assert!(matches!(
                    database.begin_write_transaction().await,
                    Err(sqlx::Error::PoolTimedOut)
                ));
            }
        }
        .with_subscriber(subscriber)
        .await;
        let output = String::from_utf8(capture.0.lock().unwrap().clone()).unwrap();
        assert!(!output.contains(canary));
        assert!(!output.contains(&database_url));
        let events: Vec<serde_json::Value> = output
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        let fields = events
            .iter()
            .map(|event| &event["fields"])
            .find(|fields| fields["message"] == "database pool acquisition timed out")
            .unwrap();
        assert_eq!(fields["pool_role"], role);
        assert_eq!(fields["operation"], operation);
        assert_eq!(fields["phase"], "acquire");
        assert_eq!(fields["pool_max"], pool_max);
        assert_eq!(fields["pool_size"], pool_max);
        assert_eq!(fields["pool_idle"], 0);
        assert_eq!(fields["pool_in_use"], pool_max);
        assert_eq!(fields["acquire_timeout_ms"], 20);
        assert!(fields["elapsed_ms"].as_u64().unwrap() >= 20);
        drop(held);
        database.pool.close().await;
    }
}

async fn postgres_timeout(database: &Database, setting: &str) -> String {
    sqlx::query("SELECT current_setting($1) AS value")
        .bind(setting)
        .fetch_one(&database.pool)
        .await
        .unwrap()
        .try_get("value")
        .unwrap()
}

#[tokio::test]
async fn postgres_serve_waits_without_statement_or_lock_deadlines_and_migration_keeps_its_profile()
{
    let Ok(database_url) = std::env::var("MTC_TEST_POSTGRES_URL") else {
        eprintln!("MTC_TEST_POSTGRES_URL is unset; skipping PostgreSQL pool timeout contract");
        return;
    };

    let serve = Database::connect_with_max(&database_url, 1).await.unwrap();
    assert_eq!(postgres_timeout(&serve, "statement_timeout").await, "0");
    assert_eq!(postgres_timeout(&serve, "lock_timeout").await, "0");
    assert_eq!(
        postgres_timeout(&serve, "client_connection_check_interval").await,
        "1s"
    );
    assert_eq!(
        postgres_timeout(&serve, "idle_in_transaction_session_timeout").await,
        "30s"
    );
    let persistence = serve.independent_persistence_pool();
    assert_eq!(persistence.pool.size(), 0);
    let held = serve.pool.acquire().await.unwrap();
    let timeout = tokio::time::timeout(
        Duration::from_secs(2),
        postgres_timeout(&persistence, "statement_timeout"),
    )
    .await
    .expect("persistence must not acquire from the occupied forwarding pool");
    assert_eq!(timeout, "0");
    assert_eq!(postgres_timeout(&persistence, "lock_timeout").await, "0");
    drop(held);
    persistence.close().await;

    let mut archive_url = url::Url::parse(&database_url).unwrap();
    archive_url
        .query_pairs_mut()
        .append_pair("options", "-c statement_timeout=42000");
    let archive = Database::connect_for_conversation_projector(archive_url.as_str(), 1, 1)
        .await
        .unwrap();
    assert_eq!(postgres_timeout(&archive, "statement_timeout").await, "42s");
    assert_eq!(postgres_timeout(&archive, "lock_timeout").await, "1s");
    archive.close().await;

    let migration = Database::connect_for_migration(&database_url, 1)
        .await
        .unwrap();
    assert_eq!(
        postgres_timeout(&migration, "statement_timeout").await,
        "15min"
    );
    assert_eq!(postgres_timeout(&migration, "lock_timeout").await, "1min");
    assert_eq!(
        postgres_timeout(&migration, "idle_in_transaction_session_timeout").await,
        "5min"
    );
}

#[tokio::test]
async fn sqlite_roles_use_wal_and_read_through_an_uncommitted_writer() {
    let directory = tempfile::tempdir().unwrap();
    let database_url = format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("role-concurrency.db").display()
    );
    let writer = Database::connect_with_max(&database_url, 2).await.unwrap();
    writer.migrate().await.unwrap();
    let reader = Database::connect_with_max(&database_url, 2).await.unwrap();

    for database in [&writer, &reader] {
        let journal_mode: String = sqlx::query_scalar("PRAGMA journal_mode")
            .fetch_one(&database.pool)
            .await
            .unwrap();
        assert_eq!(journal_mode.to_ascii_lowercase(), "wal");
    }

    let mut transaction = writer.begin_write_transaction().await.unwrap();
    sqlx::query("INSERT INTO tenants (id, external_id, created_at) VALUES ($1, $2, $3)")
        .bind(uuid::Uuid::now_v7().to_string())
        .bind("uncommitted-writer")
        .bind(1_i64)
        .execute(&mut *transaction)
        .await
        .unwrap();

    let visible_rows: i64 = tokio::time::timeout(
        Duration::from_secs(1),
        sqlx::query_scalar("SELECT COUNT(*) FROM tenants").fetch_one(&reader.pool),
    )
    .await
    .expect("WAL readers must not wait for an uncommitted writer")
    .unwrap();
    assert_eq!(visible_rows, 0);
    transaction.rollback().await.unwrap();
}

#[tokio::test]
async fn two_connection_pool_keeps_all_control_pages_bounded_under_concurrent_reads() {
    let directory = tempfile::tempdir().unwrap();
    let database_url = format!(
        "sqlite://{}?mode=rwc",
        directory
            .path()
            .join("control-page-concurrency.db")
            .display()
    );
    // This matches the acceptance harness: it fans 16 concurrent requests
    // across the four global control lists while the lightweight SQLite pool
    // has only two connections.  Keep the fixture above one page so each
    // method must enforce its own hard limit before joins or aggregations.
    let database = Database::connect_with_max(&database_url, 2).await.unwrap();
    database.migrate().await.unwrap();
    let mut transaction = database.pool.begin().await.unwrap();
    for index in 1..=256_u128 {
        let tenant_id = uuid::Uuid::from_u128(index);
        let service_id = uuid::Uuid::from_u128((1_u128 << 64) | index);
        let service_credential_id = uuid::Uuid::from_u128((2_u128 << 64) | index);
        let upstream_id = uuid::Uuid::from_u128((3_u128 << 64) | index);
        let upstream_credential_id = uuid::Uuid::from_u128((4_u128 << 64) | index);
        let route_id = uuid::Uuid::from_u128((5_u128 << 64) | index);
        let created_at = index as i64;

        sqlx::query("INSERT INTO tenants (id, external_id, created_at) VALUES ($1, $2, $3)")
            .bind(tenant_id.to_string())
            .bind(format!("control-page-tenant-{index:03}"))
            .bind(created_at)
            .execute(&mut *transaction)
            .await
            .unwrap();
        sqlx::query(
            "INSERT INTO service_principals (id, name, status, credential_generation, created_at, updated_at) VALUES ($1, $2, 'active', 1, $3, $3)",
        )
        .bind(service_id.to_string())
        .bind(format!("control-page-service-{index:03}"))
        .bind(created_at)
        .execute(&mut *transaction)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO service_credentials (id, service_principal_id, generation, secret_hash, fingerprint, scopes_json, tenant_external_id, created_at) VALUES ($1, $2, 1, $3, $4, '[\"requests:read\"]', NULL, $5)",
        )
        .bind(service_credential_id.to_string())
        .bind(service_id.to_string())
        .bind(vec![0_u8])
        .bind(format!("control-page-fingerprint-{index:03}"))
        .bind(created_at)
        .execute(&mut *transaction)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO upstream_accounts (id, tenant_id, name, driver, auth_kind, config_json, status, credential_generation, created_at, updated_at) VALUES ($1, $2, $3, 'http-json', 'none', '{}', 'active', 1, $4, $4)",
        )
        .bind(upstream_id.to_string())
        .bind(tenant_id.to_string())
        .bind(format!("control-page-upstream-{index:03}"))
        .bind(created_at)
        .execute(&mut *transaction)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO upstream_credentials (id, upstream_account_id, generation, credential_ciphertext, expires_at, created_at) VALUES ($1, $2, 1, 'opaque', NULL, $3)",
        )
        .bind(upstream_credential_id.to_string())
        .bind(upstream_id.to_string())
        .bind(created_at)
        .execute(&mut *transaction)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO model_routes (id, tenant_id, public_model, upstream_account_id, upstream_model, protocol, priority, enabled, created_at, updated_at) VALUES ($1, $2, $3, $4, $5, 'openai', 0, 1, $6, $6)",
        )
        .bind(route_id.to_string())
        .bind(tenant_id.to_string())
        .bind(format!("control-page-model-{index:03}"))
        .bind(upstream_id.to_string())
        .bind(format!("control-page-upstream-model-{index:03}"))
        .bind(created_at)
        .execute(&mut *transaction)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO model_route_upstream_accounts (tenant_id, model_route_id, upstream_account_id, upstream_model, scheduling_weight, created_at, catalog_policy) VALUES ($1, $2, $3, $4, 100, $5, 'explicit_custom')",
        )
        .bind(tenant_id.to_string())
        .bind(route_id.to_string())
        .bind(upstream_id.to_string())
        .bind(format!("control-page-upstream-model-{index:03}"))
        .bind(created_at)
        .execute(&mut *transaction)
        .await
        .unwrap();
    }
    transaction.commit().await.unwrap();

    let tasks = (0..4)
        .flat_map(|_| {
            let tenants = database.clone();
            let service_tokens = database.clone();
            let upstreams = database.clone();
            let routes = database.clone();
            [
                tokio::spawn(async move {
                    tenants
                        .list_tenants_page(None, 1_000_000)
                        .await
                        .map(|page| page.len())
                }),
                tokio::spawn(async move {
                    service_tokens
                        .list_service_tokens_page(None, None, 1_000_000)
                        .await
                        .map(|page| page.len())
                }),
                tokio::spawn(async move {
                    upstreams
                        .list_upstream_accounts_page(None, None, None, 1_000_000)
                        .await
                        .map(|page| {
                            // Every seeded route names the account both as its
                            // direct target and as an eligible association.
                            // Listing must count that route exactly once.
                            if page.iter().all(|account| account.route_count == 1) {
                                page.len()
                            } else {
                                0
                            }
                        })
                }),
                tokio::spawn(async move {
                    routes
                        .list_enriched_model_routes_page(None, None, None, 1_000_000)
                        .await
                        .map(|page| page.len())
                }),
            ]
        })
        .collect::<Vec<_>>();
    let pages = futures_util::future::try_join_all(tasks).await.unwrap();
    assert_eq!(pages.len(), 16);
    for (index, page) in pages.into_iter().enumerate() {
        let family = ["tenants", "service_tokens", "upstreams", "model_routes"][index % 4];
        assert_eq!(
            page.expect("control page read succeeds"),
            100,
            "{family} page in concurrent round {}",
            index / 4
        );
    }
    let mut tenant_cursor = None;
    let mut tenant_ids = std::collections::BTreeSet::new();
    let mut sizes = Vec::new();
    loop {
        let page = database
            .list_tenants_page(tenant_cursor.as_deref(), 1_000_000)
            .await
            .unwrap();
        if page.is_empty() {
            break;
        }
        sizes.push(page.len());
        for row in &page {
            assert!(tenant_ids.insert(row.external_id.clone()));
        }
        tenant_cursor = Some(page.last().unwrap().external_id.clone());
    }
    assert_eq!(sizes, [100, 100, 56]);
    assert_eq!(
        tenant_ids,
        (1..=256)
            .map(|i| format!("control-page-tenant-{i:03}"))
            .collect()
    );
    let far = "control-page-tenant-255";
    let pinned = TenantSelection::Exact(far);
    let tail = TenantSelection::After("control-page-tenant-200");
    let page = database
        .managed_tenants(tail, 1_000_000, false)
        .await
        .unwrap();
    assert_eq!(page.len(), 56);
    assert_eq!(page[0].external_id, "control-page-tenant-201");
    let selected = database.active_tenants(pinned, 100).await.unwrap();
    assert_eq!(selected.len(), 1);
    assert_eq!(selected[0].external_id, far);
    database.set_tenant_archived(far, true, None).await.unwrap();
    assert!(
        database
            .active_tenants(pinned, 100)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        database
            .managed_tenants(pinned, 100, true)
            .await
            .unwrap()
            .is_empty()
    );
    let archived = database.managed_tenants(pinned, 100, false).await.unwrap();
    assert_eq!(archived.len(), 1);
    assert_eq!(archived[0].status, "archived");
    database
        .set_tenant_archived(far, false, None)
        .await
        .unwrap();
    macro_rules! traverse {
        ($identity:ident, $namespace:expr, $method:ident, $limit:expr $(, $scope:expr)?) => {{
            let mut cursor = (None, None);
            let mut ids = std::collections::BTreeSet::new();
            let mut sizes = Vec::new();
            loop {
                let page = database.$method($($scope,)? cursor.0, cursor.1, $limit).await.unwrap();
                if page.is_empty() { break; }
                sizes.push(page.len());
                for row in &page { assert!(ids.insert(row.$identity)); }
                let last = page.last().unwrap();
                cursor = (Some(last.created_at), Some(last.$identity));
            }
            assert_eq!(sizes, [100, 100, 56]);
            assert_eq!(ids, (1..=256_u128).map(|i| uuid::Uuid::from_u128(($namespace << 64) | i)).collect());
        }};
    }
    traverse!(service_id, 1_u128, list_service_tokens_page, 1_000_000);
    traverse!(id, 3_u128, list_upstream_accounts_page, 1_000_000, None);
    let mut cursor = (None, None);
    let mut ids = std::collections::BTreeSet::new();
    let mut sizes = Vec::new();
    loop {
        let page = database
            .list_enriched_model_routes_page(None, cursor.0, cursor.1, 1_000_000)
            .await
            .unwrap();
        if page.is_empty() {
            break;
        }
        sizes.push(page.len());
        for row in &page {
            assert!(ids.insert(row.route.id));
        }
        let last = &page.last().unwrap().route;
        cursor = (Some(last.created_at), Some(last.id));
    }
    assert_eq!(sizes, [100, 100, 56]);
    assert_eq!(
        ids,
        (1..=256_u128)
            .map(|i| uuid::Uuid::from_u128((5_u128 << 64) | i))
            .collect()
    );
}

#[tokio::test]
async fn auxiliary_pool_limit_keeps_independent_pools_and_survives_refresh() {
    let directory = tempfile::tempdir().unwrap();
    let database_url = format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("auxiliary-pools.db").display()
    );
    let database = Database::connect_with_max(&database_url, 2)
        .await
        .unwrap()
        .with_auxiliary_pool_max_connections(1);
    let mut first = database.independent_persistence_pool_for("raw-persistence");
    let second = database.independent_persistence_pool_for("routing-persistence");
    assert_eq!(first.pool.diagnostics().label, "raw-persistence");
    assert_eq!(second.pool.diagnostics().label, "routing-persistence");
    assert_eq!(first.pool.options().get_max_connections(), 1);
    let held = first.pool.acquire().await.unwrap();
    let other = tokio::time::timeout(Duration::from_secs(1), second.pool.acquire())
        .await
        .unwrap()
        .unwrap();
    drop(held);
    drop(other);
    first.close().await;
    first.refresh_closed_persistence_pool();
    assert_eq!(first.pool.diagnostics().label, "raw-persistence");
    assert_eq!(first.pool.options().get_max_connections(), 1);
    first.pool.acquire().await.unwrap();
}

#[tokio::test]
async fn request_pool_wait_survives_timeout_and_cancels_cleanly() {
    let directory = tempfile::tempdir().unwrap();
    let database_url = format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("request-pool-wait.db").display()
    );
    let mut database = Database::connect_with_max(&database_url, 1).await.unwrap();
    database.pool = database
        .pool
        .options()
        .clone()
        .acquire_timeout(Duration::from_millis(20))
        .connect_lazy_with(database.pool.connect_options().as_ref().clone())
        .into();
    // Exercise the PostgreSQL retry policy with a local held connection;
    // the helper only acquires a slot and does not execute backend SQL.
    database.backend = super::super::DatabaseBackend::PostgreSql;
    let held = database.pool.acquire().await.unwrap();
    assert!(
        tokio::time::timeout(
            Duration::from_millis(70),
            database.acquire_request_connection("test"),
        )
        .await
        .is_err()
    );
    drop(held);
    let connection = tokio::time::timeout(
        Duration::from_secs(1),
        database.acquire_request_connection("test"),
    )
    .await
    .unwrap()
    .unwrap();
    drop(connection);
    database.pool.close().await;
    assert!(matches!(
        database.acquire_request_connection("test").await,
        Err(sqlx::Error::PoolClosed)
    ));
}

#[tokio::test]
async fn startup_waits_through_delayed_pool_availability_and_remains_cancellable() {
    let directory = tempfile::tempdir().unwrap();
    let database_url = format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("startup-wait.db").display()
    );
    let database = Database::connect_with_max(&database_url, 1).await.unwrap();
    let pool: super::super::AnyPool = database
        .pool
        .options()
        .clone()
        .acquire_timeout(Duration::from_millis(20))
        .connect_lazy_with(database.pool.connect_options().as_ref().clone())
        .into();
    let held = pool.acquire().await.unwrap();
    assert!(
        tokio::time::timeout(
            Duration::from_millis(70),
            super::super::wait_for_initial_postgres_connection(&pool),
        )
        .await
        .is_err()
    );
    let release = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(70)).await;
        drop(held);
    });
    tokio::time::timeout(
        Duration::from_secs(1),
        super::super::wait_for_initial_postgres_connection(&pool),
    )
    .await
    .unwrap()
    .unwrap();
    release.await.unwrap();
    pool.close().await;
    assert!(matches!(
        super::super::wait_for_initial_postgres_connection(&pool).await,
        Err(sqlx::Error::PoolClosed)
    ));
}

#[tokio::test]
async fn postgres_request_lock_wait_exceeds_ten_seconds_and_can_be_cancelled() {
    let Ok(database_url) = std::env::var("MTC_TEST_POSTGRES_URL") else {
        return;
    };
    let database = Database::connect_with_max(&database_url, 3).await.unwrap();
    let mut holder = database.pool.acquire().await.unwrap();
    let mut waiter_connection = database.pool.acquire().await.unwrap();
    let lock_id = super::super::unix_millis();
    sqlx::query("SELECT pg_advisory_lock($1)")
        .bind(lock_id)
        .execute(&mut *holder)
        .await
        .unwrap();
    let waiter_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *waiter_connection)
        .await
        .unwrap();
    let mut waiting = tokio::spawn(async move {
        let mut connection = waiter_connection;
        let result = sqlx::query("SELECT pg_advisory_lock($1)")
            .bind(lock_id)
            .execute(&mut *connection)
            .await;
        connection.finish();
        result
    });
    assert!(
        tokio::time::timeout(Duration::from_secs(11), &mut waiting)
            .await
            .is_err(),
        "valid remote lock waits must outlive the former ten-second deadline"
    );
    waiting.abort();
    assert!(waiting.await.unwrap_err().is_cancelled());
    // No pg_cancel_backend intervention: production cancellation closes the
    // original socket, and the server checks disconnects during the lock wait.
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let present: bool =
                sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE pid = $1)")
                    .bind(waiter_pid)
                    .fetch_one(&database.pool)
                    .await
                    .unwrap();
            if !present {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("cancelled read backend must exit while its lock remains held");
    sqlx::query("SELECT pg_advisory_unlock($1)")
        .bind(lock_id)
        .execute(&mut *holder)
        .await
        .unwrap();
}
