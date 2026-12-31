//! Released Dev source 326462ce89810fd587bc0ebd9ad38634f6817af2.
//! These are synthetic rows in an isolated GHA database, never a Dev connection.
use super::*;
use bytes::Bytes;
use sha2::{Digest, Sha256};

const OLD_IDENTITY169: &str = "CREATE TABLE operator_identity_links (\n    issuer TEXT NOT NULL,\n    subject TEXT NOT NULL,\n    service_principal_id TEXT NOT NULL UNIQUE REFERENCES service_principals(id),\n    PRIMARY KEY (issuer, subject)\n);\n";
const REQUEST_BODY: &[u8] =
    br#"{"messages":[{"role":"user","content":"synthetic preserved question"}]}"#;
const RESPONSE_BODY: &[u8] =
    br#"{"choices":[{"message":{"role":"assistant","content":"synthetic preserved answer"}}]}"#;
const REQUEST_LOCATOR: &str = "legacy169/request.json";
const RESPONSE_LOCATOR: &str = "legacy169/response.json";

fn assert_released_prefix() {
    let mut digest = Sha256::new();
    let mut count = 0;
    for migration in POSTGRES_MIGRATIONS.iter().filter(|m| m.version <= 163) {
        for part in [
            migration.version.to_string().into_bytes(),
            migration.name.as_bytes().to_vec(),
            migration.sql.as_bytes().to_vec(),
        ] {
            digest.update(part);
            digest.update([0]);
        }
        count += 1;
    }
    assert_eq!(count, 161);
    assert_eq!(
        format!("{:x}", digest.finalize()),
        "0a98bf6ffa0e237d67505054d0a5be9e2649204e82edbd2a335d0e8a26cb4bc7",
        "the entire released 1..163 SQL/name prefix must stay byte-identical"
    );
}

pub(super) async fn released_database(database: &Database) {
    released_prefix(database, true).await;
}

pub(super) async fn released_prefix(database: &Database, with_legacy_identity: bool) {
    assert_released_prefix();
    let mut connection = database.pool.acquire().await.unwrap();
    connection.close_on_drop();
    sqlx::query("SELECT pg_advisory_lock(734627102948311)")
        .execute(&mut *connection)
        .await
        .unwrap();
    let mut transaction = connection.begin().await.unwrap();
    sqlx::query("CREATE TABLE schema_migrations(version BIGINT PRIMARY KEY,name TEXT NOT NULL,applied_at BIGINT NOT NULL)")
        .execute(&mut *transaction).await.unwrap();
    // Same real execution and v43 conversion as the released migrator, not a
    // current database downgraded by removing tables or stamping old receipts.
    apply_migration_range(&mut transaction, POSTGRES_MIGRATIONS, i64::MIN, 1)
        .await
        .unwrap();
    // This runtime-owned index was part of released migrate(), outside its SQL registry.
    sqlx::query("CREATE UNIQUE INDEX IF NOT EXISTS upstream_accounts_oauth_session_idx ON upstream_accounts(oauth_session_id) WHERE oauth_session_id IS NOT NULL")
        .execute(&mut *transaction).await.unwrap();
    apply_migration_range(&mut transaction, POSTGRES_MIGRATIONS, 2, 43)
        .await
        .unwrap();
    backfill_routing_grants_from_legacy_policy(&mut transaction)
        .await
        .unwrap();
    apply_migration_range(&mut transaction, POSTGRES_MIGRATIONS, 44, 163)
        .await
        .unwrap();
    if with_legacy_identity {
        apply_migration_range(
            &mut transaction,
            &[Migration {
                version: 169,
                name: "operator_identity_links",
                sql: OLD_IDENTITY169,
            }],
            169,
            169,
        )
        .await
        .unwrap();
    }
    maintain_postgres_partitions(&mut transaction)
        .await
        .unwrap();
    // A real historical daily partition holds the nonempty old request.
    sqlx::query("CREATE TABLE request_records_19700101 PARTITION OF request_records FOR VALUES FROM (0) TO (86400000)")
        .execute(&mut *transaction).await.unwrap();
    transaction.commit().await.unwrap();
    drop(connection);
    // Produce the unique 142 conversion receipt using the real conversion.
    database.convert_sealed_state(&[0; 32]).await.unwrap();
}

pub(super) async fn seed_preserved_business(database: &Database) {
    seed_settled_request(database).await;
    sqlx::query("INSERT INTO operator_identity_links(issuer,subject,service_principal_id) VALUES('https://synthetic.invalid','synthetic-subject','00000000-0000-4000-8000-000000000005')")
        .execute(&database.pool).await.unwrap();
}

pub(super) async fn seed_settled_request(database: &Database) {
    // All IDs, issuer and amounts below are intentionally synthetic. A settled
    // request has its actual reservation, one usage debit and settlement feed;
    // it is not a lone request row that merely claims to have been settled.
    sqlx::raw_sql(r#"
INSERT INTO tenants(id,external_id,created_at) VALUES('00000000-0000-4000-8000-000000000001','legacy169-synthetic',1000);
INSERT INTO principals(id,tenant_id,external_id,created_at) VALUES('00000000-0000-4000-8000-000000000002','00000000-0000-4000-8000-000000000001','synthetic-user',1000);
INSERT INTO credit_accounts(id,tenant_id,principal_id,currency,available_micros,reserved_micros,created_at,updated_at,settlement_sequence) VALUES('00000000-0000-4000-8000-000000000003','00000000-0000-4000-8000-000000000001','00000000-0000-4000-8000-000000000002','USD',900,0,1000,2000,1);
INSERT INTO key_records(id,tenant_id,principal_id,account_id,alias,currency,policy_json,status,credential_generation,created_at,updated_at) VALUES('00000000-0000-4000-8000-000000000004','00000000-0000-4000-8000-000000000001','00000000-0000-4000-8000-000000000002','00000000-0000-4000-8000-000000000003','synthetic-key','USD','{}','active',1,1000,1000);
INSERT INTO service_principals(id,name,status,credential_generation,created_at,updated_at) VALUES('00000000-0000-4000-8000-000000000005','synthetic-operator','active',1,1000,1000);
INSERT INTO model_prices(id,model,currency,input_micros_per_million,output_micros_per_million,source,updated_at) VALUES('00000000-0000-4000-8000-000000000006','synthetic-model','USD',1,1,'synthetic',1000);
INSERT INTO usage_reservations(id,account_id,key_id,price_id,reserved_micros,reserved_tokens,rate_window_start,actual_micros,status,created_at,settled_at,enforcement_mode) VALUES('00000000-0000-4000-8000-000000000007','00000000-0000-4000-8000-000000000003','00000000-0000-4000-8000-000000000004','00000000-0000-4000-8000-000000000006',100,3,1000,100,'settled',1000,2000,'prepaid');
INSERT INTO ledger_entries(id,account_id,key_id,kind,amount_micros,currency,source,idempotency_key,created_at) VALUES('00000000-0000-4000-8000-000000000008','00000000-0000-4000-8000-000000000003','00000000-0000-4000-8000-000000000004','grant',1000,'USD','synthetic-grant','synthetic-grant',1000),('00000000-0000-4000-8000-000000000009','00000000-0000-4000-8000-000000000003','00000000-0000-4000-8000-000000000004','usage',-100,'USD','00000000-0000-4000-8000-000000000007','synthetic-usage',2000);
INSERT INTO request_records(id,tenant_id,key_id,created_at,completed_at,protocol,model,status_code,duration_ms,input_tokens,output_tokens,cost_micros,request_object,response_object,reservation_id) VALUES('00000000-0000-4000-8000-000000000010','00000000-0000-4000-8000-000000000001','00000000-0000-4000-8000-000000000004',1000,2000,'openai-chat','synthetic-model',200,1000,2,1,100,'legacy169/request.json','legacy169/response.json','00000000-0000-4000-8000-000000000007');
INSERT INTO account_settlement_feed(settlement_id,account_id,settlement_sequence,request_id,request_kind,key_id,model,cost_micros,currency,settled_at,completed_at,input_tokens,output_tokens) VALUES('00000000-0000-4000-8000-000000000011','00000000-0000-4000-8000-000000000003',1,'00000000-0000-4000-8000-000000000010','text','00000000-0000-4000-8000-000000000004','synthetic-model',100,'USD',2000,2000,2,1);
INSERT INTO conversation_clusters(id,tenant_id,principal_id,explicit_session_id,created_at,updated_at) VALUES('00000000-0000-4000-8000-000000000012','00000000-0000-4000-8000-000000000001','00000000-0000-4000-8000-000000000002','synthetic-session',1000,2000);
INSERT INTO conversation_observations(id,cluster_id,request_id,key_id,leaf_node_hash,atom_hashes_json,explicit_session_id,created_at,inference_version) VALUES('00000000-0000-4000-8000-000000000013','00000000-0000-4000-8000-000000000012','00000000-0000-4000-8000-000000000010','00000000-0000-4000-8000-000000000004','synthetic-leaf','{"context_prefix_v1":null,"atom_count":0}','synthetic-session',1000,1);
"#).execute(&database.pool).await.unwrap();
}

pub(super) async fn business_snapshot(database: &Database) -> String {
    // Compare complete old business rows, excluding only the real new 164
    // column and the separately verified 170 binding ID. No migration may
    // rewrite an identity, amount, body ref or anchor.
    sqlx::query_scalar("SELECT jsonb_build_object('identity',(SELECT jsonb_agg(to_jsonb(t)-'link_id') FROM operator_identity_links t),'principal',(SELECT jsonb_agg(to_jsonb(t)) FROM service_principals t),'account',(SELECT jsonb_agg(to_jsonb(t)) FROM credit_accounts t),'key',(SELECT jsonb_agg(to_jsonb(t)) FROM key_records t),'reservation',(SELECT jsonb_agg(to_jsonb(t)) FROM usage_reservations t),'ledger',(SELECT jsonb_agg(to_jsonb(t) ORDER BY id) FROM ledger_entries t),'request',(SELECT jsonb_agg(to_jsonb(t)-'started_event_pending') FROM request_records t),'feed',(SELECT jsonb_agg(to_jsonb(t)) FROM account_settlement_feed t),'conversation',(SELECT jsonb_agg(to_jsonb(t)) FROM conversation_observations t))::text")
        .fetch_one(&database.pool).await.unwrap()
}

async fn assert_released_three_column_writer(database: &Database) {
    let principal = Uuid::now_v7().to_string();
    let subject = Uuid::now_v7().to_string();
    let mut transaction = database.pool.begin().await.unwrap();
    sqlx::query("INSERT INTO service_principals(id,name,status,credential_generation,created_at,updated_at) VALUES($1,$1,'active',1,1000,1000)")
        .bind(&principal).execute(&mut *transaction).await.unwrap();
    let inserted = sqlx::query("INSERT INTO operator_identity_links(issuer,subject,service_principal_id) VALUES('https://synthetic.invalid',$1,$2)")
        .bind(&subject).bind(&principal).execute(&mut *transaction).await.unwrap();
    assert_eq!(
        inserted.rows_affected(),
        1,
        "the released three-column writer must remain valid"
    );
    let replay = sqlx::query("INSERT INTO operator_identity_links(issuer,subject,service_principal_id) VALUES('https://synthetic.invalid',$1,$2) ON CONFLICT DO NOTHING")
        .bind(&subject).bind(&principal).execute(&mut *transaction).await.unwrap();
    assert_eq!(replay.rows_affected(), 0);
    // Keep the business preservation snapshot independent of this compatibility probe.
    transaction.rollback().await.unwrap();
}

pub(super) async fn ledger(database: &Database) -> Vec<(i64, String, i64)> {
    sqlx::query_as("SELECT version,name,applied_at FROM schema_migrations ORDER BY version")
        .fetch_all(&database.pool)
        .await
        .unwrap()
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL and the canonical169 convergence entry"]
async fn postgres_legacy_identity169_preserves_released_business_and_resumes_online164() {
    let url = std::env::var("MTC_TEST_POSTGRES_URL").expect("real PG contract requires PostgreSQL");
    let fixture = crate::db::test_support::PostgresTestDatabase::create(&url).await;
    let database = Database::connect_for_migration(fixture.url(), 5)
        .await
        .unwrap();
    released_database(&database).await;
    seed_preserved_business(&database).await;
    let archive = crate::archive::ArchiveStore::memory_for_test();
    archive
        .put(REQUEST_LOCATOR, Bytes::from_static(REQUEST_BODY))
        .await
        .unwrap();
    archive
        .put(RESPONSE_LOCATOR, Bytes::from_static(RESPONSE_BODY))
        .await
        .unwrap();
    let before = business_snapshot(&database).await;
    let old_ledger = ledger(&database).await;
    assert_eq!(old_ledger.len(), 163); // 161 SQL + real Rust142 + old169.
    assert!(
        !old_ledger
            .iter()
            .any(|(version, _, _)| (164..=168).contains(version))
    );
    // Inspect itself must succeed inside a read-only transaction, without
    // table/receipt creation or column preparation.
    let mut inspection = database.pool.begin().await.unwrap();
    sqlx::query("SET TRANSACTION READ ONLY")
        .execute(&mut *inspection)
        .await
        .unwrap();
    let observed = operator_identity_convergence::inspect_locked(
        &mut inspection,
        DatabaseBackend::PostgreSql,
        POSTGRES_MIGRATIONS,
    )
    .await
    .unwrap();
    assert_eq!(
        observed,
        operator_identity_convergence::IdentityLedger::LegacyIdentity169
    );
    inspection.rollback().await.unwrap();
    assert_eq!(ledger(&database).await, old_ledger);
    assert_eq!(business_snapshot(&database).await, before);
    // An unrecognized released receipt must fail before online prepare writes.
    sqlx::query("UPDATE schema_migrations SET name='unrecognized_identity169' WHERE version=169")
        .execute(&database.pool)
        .await
        .unwrap();
    let invalid_ledger = ledger(&database).await;
    assert!(database.migrate().await.is_err());
    assert_eq!(ledger(&database).await, invalid_ledger);
    let prepared: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM pg_attribute WHERE attrelid='request_records'::regclass AND attname='started_event_pending' AND NOT attisdropped)")
        .fetch_one(&database.pool).await.unwrap();
    assert!(
        !prepared,
        "preflight rejection must precede committed online DDL"
    );
    sqlx::query("UPDATE schema_migrations SET name='operator_identity_links' WHERE version=169")
        .execute(&database.pool)
        .await
        .unwrap();
    let identity_oid: i64 =
        sqlx::query_scalar("SELECT 'operator_identity_links'::regclass::oid::bigint")
            .fetch_one(&database.pool)
            .await
            .unwrap();
    {
        // A process may exit after online prepare commits. Exercise that real
        // boundary, then a rolled-back formal 164..168 transaction.
        let mut connection = database.pool.acquire().await.unwrap();
        connection.close_on_drop();
        sqlx::query("SELECT pg_advisory_lock(734627102948311)")
            .execute(&mut *connection)
            .await
            .unwrap();
        online164::prepare(&mut connection).await.unwrap();
        let prepared_oid: i64 =
            sqlx::query_scalar("SELECT 'request_records_started_pending'::regclass::oid::bigint")
                .fetch_one(&mut *connection)
                .await
                .unwrap();
        online164::prepare(&mut connection).await.unwrap();
        assert_released_three_column_writer(&database).await;
        let same_oid: i64 =
            sqlx::query_scalar("SELECT 'request_records_started_pending'::regclass::oid::bigint")
                .fetch_one(&mut *connection)
                .await
                .unwrap();
        assert_eq!(prepared_oid, same_oid);
        let mut transaction = connection.begin().await.unwrap();
        apply_migration_range(&mut transaction, POSTGRES_MIGRATIONS, 164, 168)
            .await
            .unwrap();
        let staged: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM schema_migrations WHERE version BETWEEN 164 AND 168",
        )
        .fetch_one(&mut *transaction)
        .await
        .unwrap();
        assert_eq!(staged, 5);
        // Deliberate SQL failure requires rollback, not an invented stamp.
        let failure = sqlx::query("SELECT 1 / 0")
            .execute(&mut *transaction)
            .await
            .unwrap_err();
        assert_eq!(
            failure
                .as_database_error()
                .and_then(|e| e.code())
                .as_deref(),
            Some("22012")
        );
        transaction.rollback().await.unwrap();
    }
    assert_eq!(ledger(&database).await, old_ledger);
    assert_eq!(business_snapshot(&database).await, before);
    // Production entry owned by operator_oidc_sol. No test-only bridge here.
    database.migrate().await.unwrap();
    assert_eq!(business_snapshot(&database).await, before);
    let after = ledger(&database).await;
    for receipt in old_ledger.iter().filter(|receipt| receipt.0 != 169) {
        assert!(
            after.contains(receipt),
            "released receipt must stay unchanged: {}",
            receipt.0
        );
    }
    let original169 = old_ledger.iter().find(|receipt| receipt.0 == 169).unwrap();
    let audited169: (String, i64) = sqlx::query_as("SELECT source_name,source_applied_at FROM operator_identity_convergence_receipts WHERE source_version=169")
        .fetch_one(&database.pool).await.unwrap();
    assert_eq!(audited169, (original169.1.clone(), original169.2));
    // Canonical169 is executed, not the old receipt renamed as proof of DDL.
    let anchor_exists: bool =
        sqlx::query_scalar("SELECT to_regclass('existing_session_archive_anchors') IS NOT NULL")
            .fetch_one(&database.pool)
            .await
            .unwrap();
    assert!(anchor_exists);
    // 326462ce schema_status counts missing required version numbers, not names.
    // This expresses that exact old readiness predicate, not an old image boot.
    let old_required_versions = POSTGRES_MIGRATIONS
        .iter()
        .filter(|step| step.version <= 163)
        .map(|step| step.version)
        .chain([169]);
    let missing_old = old_required_versions
        .filter(|version| !after.iter().any(|row| row.0 == *version))
        .count();
    assert_eq!(missing_old, 0);
    assert_eq!(after.last().unwrap().0, 179);
    let after_oid: i64 =
        sqlx::query_scalar("SELECT 'operator_identity_links'::regclass::oid::bigint")
            .fetch_one(&database.pool)
            .await
            .unwrap();
    assert_eq!(identity_oid, after_oid);
    assert_released_three_column_writer(&database).await;
    let binding_ids: Vec<(String, String, String)> = sqlx::query_as(
        "SELECT issuer,subject,link_id FROM operator_identity_links ORDER BY issuer,subject",
    )
    .fetch_all(&database.pool)
    .await
    .unwrap();
    assert_eq!(binding_ids.len(), 1);
    assert!(Uuid::parse_str(&binding_ids[0].2).is_ok());
    database.close().await;
    let runtime = Database::connect(fixture.url()).await.unwrap();
    let capability = runtime
        .verify_startup_capabilities(crate::db::capability::CapabilityRole::Worker)
        .await
        .unwrap()
        .expect("converged schema must pass normal strict Worker startup");
    assert_eq!(
        capability.track,
        crate::db::capability::SchemaTrack::StartedDuty { generation: 179 }
    );
    runtime.migrate().await.unwrap();
    assert_eq!(ledger(&runtime).await, after);
    let replay_ids: Vec<(String, String, String)> = sqlx::query_as(
        "SELECT issuer,subject,link_id FROM operator_identity_links ORDER BY issuer,subject",
    )
    .fetch_all(&runtime.pool)
    .await
    .unwrap();
    assert_eq!(replay_ids, binding_ids);
    assert_eq!(business_snapshot(&runtime).await, before);
    assert_eq!(
        archive.get(REQUEST_LOCATOR).await.unwrap().as_ref(),
        REQUEST_BODY
    );
    assert_eq!(
        archive.get(RESPONSE_LOCATOR).await.unwrap().as_ref(),
        RESPONSE_BODY
    );
    runtime.close().await;
    fixture.cleanup().await;
}
