use super::*;

const ROUTE_SWITCH_SQL_PR422_ABA79EFE: &str = super::forward_114::SQL;

async fn upgrade_contract(database: &Database) {
    database.migrate().await.unwrap();
    let tenant = Uuid::now_v7().to_string();
    sqlx::query("INSERT INTO tenants (id, external_id, created_at) VALUES ($1, $2, 0)")
        .bind(&tenant)
        .bind(&tenant)
        .execute(&database.pool)
        .await
        .unwrap();
    let group = database
        .create_group(
            GroupKind::Provider,
            CreateGroupInput {
                tenant_external_id: tenant.clone(),
                name: "pre-126".into(),
            },
        )
        .await
        .unwrap();
    let (route, _) = database
        .create_routed_model_route(CreateRoutedModelRouteInput {
            context_window: None,
            tenant_external_id: tenant.clone(),
            public_model: "pre-126".into(),
            upstream_model: "pre-126".into(),
            protocol: "openai".into(),
            priority: 0,
            enabled: false,
            upstream_account_ids: vec![],
            upstream_models_by_account: Default::default(),
            custom_model_confirmed_accounts: vec![],
            included_provider_group_ids: vec![group.id],
            excluded_provider_group_ids: vec![],
            route_group_ids: vec![],
            route_group_names: vec![],
            granted_credential_ids: vec![],
            custom_model_confirmed: false,
        })
        .await
        .unwrap();
    let versions: Vec<i64> =
        sqlx::query_scalar("SELECT version FROM schema_migrations ORDER BY version")
            .fetch_all(&database.pool)
            .await
            .unwrap();
    assert!(versions.contains(&116));
    assert!(!versions.contains(&114));
    assert!(versions.contains(&115));
    assert!(versions.contains(&118));
    assert!(versions.contains(&119));
    assert!(versions.contains(&120));
    assert!(versions.contains(&121));
    assert!(versions.contains(&125));
    assert!(versions.contains(&126));
    crate::db::migrations::remove_post153_fixture_schema(database).await;
    for statement in [
        "DROP TABLE session_relationships",
        "DROP TABLE session_thread_parents",
        "DROP INDEX conversation_observations_explicit_session_idx",
        "DROP INDEX request_stats_facts_session_idx",
        "DROP TABLE session_generated_titles",
        "DROP TABLE session_response_summaries",
        "DROP VIEW model_route_eligible_upstream_accounts",
        "DROP TABLE model_route_group_catalog_evidence",
        "ALTER TABLE model_route_included_provider_groups DROP COLUMN catalog_policy",
    ] {
        sqlx::query(statement)
            .execute(&database.pool)
            .await
            .unwrap();
    }
    let (_, original_view) =
        include_str!("../../../migrations/common/0046_route_catalog_policy.sql")
            .split_once("CREATE VIEW ")
            .unwrap();
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!("CREATE VIEW {original_view}")))
        .execute(&database.pool)
        .await
        .unwrap();
    for statement in [
        "DROP TABLE group_allocation_pending",
        "DROP TABLE group_allocation_reservations",
        "DROP TABLE group_allocation_sessions",
        "DROP TABLE group_allocation_usage",
        "DROP TABLE group_allocation_revisions",
        "DROP TABLE plugin_background_action_grants",
        "ALTER TABLE usage_reservations DROP COLUMN tpm_window_applied",
        "DROP TABLE proxy_operational_terminals",
        "DROP TABLE application_plugin_release_resolutions",
        "DROP TABLE plugin_installer_network_snapshots",
        "DROP TABLE plugin_installer_network_preferences",
        "DROP TABLE pending_proxy_settlements",
        "ALTER TABLE request_records DROP COLUMN proxy_owner_token",
        "DROP INDEX request_records_live_owner_expiry_idx",
        "ALTER TABLE request_records DROP COLUMN proxy_owner_expires_at",
        "ALTER TABLE request_records DROP COLUMN cache_known_input_tokens",
        "ALTER TABLE request_records DROP COLUMN cache_known_read_tokens",
        "ALTER TABLE request_stats_facts DROP COLUMN cache_known_input_tokens",
        "ALTER TABLE request_stats_facts DROP COLUMN cache_known_read_tokens",
        "ALTER TABLE request_daily_aggregates DROP COLUMN cache_known_input_tokens",
        "ALTER TABLE request_daily_aggregates DROP COLUMN cache_known_read_tokens",
        "ALTER TABLE request_daily_aggregates DROP COLUMN cache_eligible_requests",
        "ALTER TABLE request_daily_aggregates DROP COLUMN cache_unknown_requests",
        "ALTER TABLE request_daily_aggregates DROP COLUMN cache_reported_read_tokens",
        "ALTER TABLE request_daily_aggregates DROP COLUMN cache_reported_requests",
        "DROP TABLE conversation_semantic_payloads",
        "ALTER TABLE conversation_projection_outbox DROP COLUMN semantic_payload_snapshot_json",
        "DROP TABLE terminal_projection_outbox",
        "DROP TABLE observability_prune_boundaries",
        "ALTER TABLE conversation_projection_outbox DROP COLUMN key_snapshot_json",
        "ALTER TABLE conversation_projection_outbox DROP COLUMN statistics_outcome",
        "ALTER TABLE conversation_projection_outbox DROP COLUMN semantic_snapshot_json",
        "ALTER TABLE conversation_projection_outbox DROP COLUMN terminal_lease_owner",
        "ALTER TABLE conversation_projection_outbox DROP COLUMN terminal_lease_expires_at",
        "DROP TABLE network_proxy_attempt_signals",
        "DROP TABLE network_proxy_selection_policies",
        "DROP TABLE network_proxy_group_members",
        "DROP TABLE network_proxies",
        "ALTER TABLE transport_proxy_groups DROP COLUMN members_normalized",
        "DROP TABLE transport_proxy_bindings",
        "DROP TABLE transport_proxy_groups",
        "DROP TABLE transport_proxy_management_audit",
        "DROP TABLE transport_proxy_management_lock",
        "DROP TABLE upstream_service_probes",
        "DROP TABLE upstream_supplier_availability",
    ] {
        sqlx::query(statement)
            .execute(&database.pool)
            .await
            .unwrap();
    }
    sqlx::query("DROP TABLE upstream_transport_proxy_selections")
        .execute(&database.pool)
        .await
        .unwrap();
    sqlx::query("ALTER TABLE request_records DROP COLUMN terminal_cause_code")
        .execute(&database.pool)
        .await
        .unwrap();
    sqlx::query("ALTER TABLE request_records DROP COLUMN upstream_model")
        .execute(&database.pool)
        .await
        .unwrap();
    sqlx::query("ALTER TABLE upstream_credentials DROP COLUMN oauth_refresh_diagnostic_json")
        .execute(&database.pool)
        .await
        .unwrap();
    sqlx::query("ALTER TABLE upstream_accounts DROP COLUMN notes")
        .execute(&database.pool)
        .await
        .unwrap();
    sqlx::query("DROP TABLE request_egress_attempts")
        .execute(&database.pool)
        .await
        .unwrap();
    sqlx::query("ALTER TABLE request_records DROP COLUMN in_flight_stage")
        .execute(&database.pool)
        .await
        .unwrap();
    sqlx::query("DROP TABLE conversation_media_parts")
        .execute(&database.pool)
        .await
        .unwrap();
    for statement in [
        "DROP INDEX IF EXISTS session_archive_unlinked_recent_idx",
        "DROP INDEX IF EXISTS request_egress_attempts_request_idx",
        "DROP INDEX IF EXISTS conversation_observations_compacted_probe_idx",
    ] {
        sqlx::query(statement)
            .execute(&database.pool)
            .await
            .unwrap();
    }
    for statement in [
        "DROP VIEW request_history_source_ids",
        "DROP TABLE request_history_backfill",
        "DROP TABLE request_history_export",
        "DROP TABLE request_history_state",
    ] {
        sqlx::query(statement)
            .execute(&database.pool)
            .await
            .unwrap();
    }
    sqlx::query("DELETE FROM schema_migrations WHERE version >= 115")
        .execute(&database.pool)
        .await
        .unwrap();
    let maximum: i64 = sqlx::query_scalar("SELECT MAX(version) FROM schema_migrations")
        .fetch_one(&database.pool)
        .await
        .unwrap();
    assert_eq!(maximum, 113);
    let migrations = match database.backend {
        DatabaseBackend::PostgreSql => POSTGRES_MIGRATIONS,
        DatabaseBackend::Sqlite => SQLITE_MIGRATIONS,
    };
    let mut transaction = database.pool.begin().await.unwrap();
    apply_migration_range(&mut transaction, migrations, 116, 116)
        .await
        .unwrap();
    transaction.commit().await.unwrap();
    let applied_at: i64 =
        sqlx::query_scalar("SELECT applied_at FROM schema_migrations WHERE version = 116")
            .fetch_one(&database.pool)
            .await
            .unwrap();
    let late = [
        Migration {
            version: super::forward_114::VERSION,
            name: super::forward_114::NAME,
            sql: ROUTE_SWITCH_SQL_PR422_ABA79EFE,
        },
        Migration {
            version: 115,
            name: "recorded request terminal cause",
            sql: include_str!("../../../migrations/common/0115_request_terminal_cause_code.sql"),
        },
    ];
    let mut transaction = database.pool.begin().await.unwrap();
    apply_migration_range(&mut transaction, &late, 114, 115)
        .await
        .unwrap();
    apply_migration_range(&mut transaction, &late, 114, 115)
        .await
        .unwrap();
    transaction.commit().await.unwrap();
    database.migrate().await.unwrap();
    database.migrate().await.unwrap();
    let replayed_at: i64 =
        sqlx::query_scalar("SELECT applied_at FROM schema_migrations WHERE version = 116")
            .fetch_one(&database.pool)
            .await
            .unwrap();
    assert_eq!(applied_at, replayed_at);
    let mut tail: Vec<i64> = sqlx::query_scalar(
        "SELECT version FROM schema_migrations WHERE version >= 117 ORDER BY version",
    )
    .fetch_all(&database.pool)
    .await
    .unwrap();
    if matches!(database.backend, DatabaseBackend::PostgreSql) {
        // This upgrade installs the authenticated forward replacement, not the
        // old partition-wide SQL. Verify the real catalog before comparing
        // coverage; never manufacture an applied migration 164 receipt.
        let mut transaction = database.pool.begin().await.unwrap();
        assert!(
            super::started_duty::verified(&mut transaction)
                .await
                .unwrap()
        );
        let historical164: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM schema_migrations WHERE version=164")
                .fetch_one(&mut *transaction)
                .await
                .unwrap();
        assert_eq!(historical164, 0);
        transaction.rollback().await.unwrap();
        tail.push(164);
        tail.sort_unstable();
    }
    assert_eq!(
        tail,
        migrations
            .iter()
            .filter(|migration| migration.version >= 117)
            .map(|migration| migration.version)
            .collect::<Vec<_>>()
    );
    let policy: String = sqlx::query_scalar(
        "SELECT catalog_policy FROM model_route_included_provider_groups WHERE model_route_id = $1",
    )
    .bind(route.id.to_string())
    .fetch_one(&database.pool)
    .await
    .unwrap();
    assert_eq!(policy, "required");
    let routing = database.route_routing(route.id, &tenant).await.unwrap();
    assert!(!routing.custom_model_confirmed);
    assert_eq!(routing.included_provider_group_ids, vec![group.id]);
    assert!(routing.candidate_upstream_account_ids.is_empty());
    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM upstream_transport_proxy_selections")
        .fetch_one(&database.pool)
        .await
        .unwrap();
    assert_eq!(count, 0);
    for table in [
        "network_proxies",
        "network_proxy_group_members",
        "network_proxy_selection_policies",
        "network_proxy_attempt_signals",
        "plugin_background_action_grants",
        "upstream_supplier_availability",
    ] {
        let count: i64 =
            sqlx::query_scalar(sqlx::AssertSqlSafe(format!("SELECT COUNT(*) FROM {table}")))
                .fetch_one(&database.pool)
                .await
                .unwrap();
        assert_eq!(count, 0, "{table} rebuilt by migrations 148 through 150");
    }
    sqlx::query("SELECT result_json, last_attempt_json, last_attempt_at, actual_model, credential_generation, transport_revision FROM upstream_service_probes LIMIT 1")
        .fetch_optional(&database.pool)
        .await
        .unwrap();
    sqlx::query("SELECT members_normalized FROM transport_proxy_groups LIMIT 1")
        .fetch_optional(&database.pool)
        .await
        .unwrap();
    sqlx::query("SELECT terminal_cause_code, proxy_owner_token, proxy_owner_expires_at FROM request_records LIMIT 1")
        .fetch_optional(&database.pool)
        .await
        .unwrap();
    sqlx::query("SELECT operation_id FROM ledger_resource_route_switches LIMIT 1")
        .fetch_optional(&database.pool)
        .await
        .unwrap();
    let account = Uuid::now_v7().to_string();
    sqlx::query("INSERT INTO upstream_accounts (id, tenant_id, name, driver, auth_kind, config_json, status, credential_generation, created_at, updated_at) VALUES ($1, $2, 'index-upgrade', 'http-json', 'none', '{}', 'active', 1, 0, 0)")
        .bind(&account).bind(&tenant).execute(&database.pool).await.unwrap();
    sqlx::query("DROP TABLE upstream_transport_proxy_selections")
        .execute(&database.pool)
        .await
        .unwrap();
    sqlx::raw_sql(include_str!(
        "../../../migrations/common/0116_transport_proxy_groups.sql"
    ))
    .execute(&database.pool)
    .await
    .unwrap();
    sqlx::query("INSERT INTO upstream_transport_proxy_selections (account_id, group_version, group_fingerprint, credential_generation, base_index, selected_index, selection_generation) VALUES ($1, 9, 'preserved-fingerprint', 1, 2, 3, 7)")
        .bind(&account).execute(&database.pool).await.unwrap();
    sqlx::query("DELETE FROM schema_migrations WHERE version = 151")
        .execute(&database.pool)
        .await
        .unwrap();
    if matches!(database.backend, DatabaseBackend::PostgreSql) {
        // This second rewind undoes only151, retaining the canonical identity
        // schema. Replay the real owned step before strict full-catalog startup.
        let mut transaction = database.pool.begin().await.unwrap();
        apply_migration_range(&mut transaction, migrations, 151, 151)
            .await
            .unwrap();
        transaction.commit().await.unwrap();
    }
    database.migrate().await.unwrap();
    let saved =
        sqlx::query("SELECT * FROM upstream_transport_proxy_selections WHERE account_id = $1")
            .bind(&account)
            .fetch_one(&database.pool)
            .await
            .unwrap();
    assert_eq!(
        saved.try_get::<String, _>("group_fingerprint").unwrap(),
        "preserved-fingerprint"
    );
    for (column, expected) in [
        ("group_version", 9_i64),
        ("credential_generation", 1),
        ("base_index", 2),
        ("selected_index", 3),
        ("selection_generation", 7),
    ] {
        assert_eq!(saved.try_get::<i64, _>(column).unwrap(), expected);
    }
    sqlx::query("UPDATE upstream_transport_proxy_selections SET base_index = 6, selected_index = 7 WHERE account_id = $1")
        .bind(&account).execute(&database.pool).await.unwrap();
    database.migrate().await.unwrap();
    let selected: i64 = sqlx::query_scalar(
        "SELECT selected_index FROM upstream_transport_proxy_selections WHERE account_id = $1",
    )
    .bind(&account)
    .fetch_one(&database.pool)
    .await
    .unwrap();
    assert_eq!(selected, 7);
    assert!(sqlx::query("UPDATE upstream_transport_proxy_selections SET selected_index = -1 WHERE account_id = $1")
        .bind(&account).execute(&database.pool).await.is_err());
    sqlx::query("DELETE FROM upstream_accounts WHERE id = $1")
        .bind(&account)
        .execute(&database.pool)
        .await
        .unwrap();
    let count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM upstream_transport_proxy_selections WHERE account_id = $1",
    )
    .bind(&account)
    .fetch_one(&database.pool)
    .await
    .unwrap();
    assert_eq!(count, 0);
}

#[test]
fn terminal_stats_write_migration_precedes_routing_snapshot_in_both_registries() {
    for migrations in [SQLITE_MIGRATIONS, POSTGRES_MIGRATIONS] {
        let tail: Vec<i64> = migrations
            .iter()
            .filter(|migration| migration.version >= 117)
            .map(|migration| migration.version)
            .collect();
        assert_eq!(
            tail,
            vec![
                117, 118, 119, 120, 121, 122, 123, 124, 125, 126, 127, 128, 129, 130, 131, 132,
                133, 134, 135, 136, 137, 138, 139, 140, 141, 143, 144, 145, 146, 147, 148, 149,
                150, 151, 152, 153, 154, 155, 156, 157, 158, 159, 160, 161, 162, 163, 164, 165,
                166, 167, 168, 169, 170, 171, 172, 173, 174, 175, 176, 177, 178, 179
            ]
        );
    }
}

#[tokio::test]
async fn sqlite_proxy_group_116_accepts_empty_113_and_later_114_115() {
    let directory = tempfile::tempdir().unwrap();
    let url = format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("proxy-migrations.db").display()
    );
    let database = Database::connect(&url).await.unwrap();
    upgrade_contract(&database).await;
}

#[tokio::test]
async fn postgres_proxy_group_116_accepts_empty_113_and_later_114_115() {
    let Ok(url) = std::env::var("MTC_TEST_POSTGRES_URL") else {
        return;
    };
    let fixture = crate::db::test_support::PostgresTestDatabase::create(&url).await;
    let database = Database::connect(fixture.url()).await.unwrap();
    upgrade_contract(&database).await;
    database.close().await;
    fixture.cleanup().await;
}
