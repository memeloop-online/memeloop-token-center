use super::*;
use sha2::{Digest, Sha256};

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

pub(super) async fn released_prefix(database: &Database) {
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
    maintain_postgres_partitions(&mut transaction)
        .await
        .unwrap();
    // A real historical daily partition holds the nonempty old request.
    sqlx::query("CREATE TABLE request_records_19700101 PARTITION OF request_records FOR VALUES FROM (0) TO (86400000)")
        .execute(&mut *transaction).await.unwrap();
    sqlx::query(INSERT_HISTORICAL_RECEIPT)
        .execute(&mut *transaction)
        .await
        .unwrap();
    transaction.commit().await.unwrap();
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

pub(super) async fn ledger(database: &Database) -> Vec<(i64, String, i64)> {
    sqlx::query_as("SELECT version,name,applied_at FROM schema_migrations ORDER BY version")
        .fetch_all(&database.pool)
        .await
        .unwrap()
}
