use super::*;

async fn key_capture_contract(db: &Database) {
    db.migrate().await.unwrap();
    db.history_start().await.unwrap();
    let pg = matches!(db.backend, DatabaseBackend::PostgreSql);
    // Install the pre-filter UPDATE and PostgreSQL's double-pass INSERT.
    let previous = db
        .history_capture_catalog(true, true, true, true, DependencyCapture::Unlocated)
        .unwrap();
    for event in ["UPDATE", "INSERT"] {
        if !pg && event == "INSERT" {
            continue;
        }
        let definition = previous
            .iter()
            .find(|d| d.table == "key_records" && d.event == event)
            .unwrap();
        if event == "INSERT" {
            assert!(
                definition
                    .body
                    .contains("FROM request_events WHERE key_id = NEW.id")
            );
        }
        sqlx::raw_sql(sqlx::AssertSqlSafe(definition.sql.clone()))
            .execute(&db.pool)
            .await
            .unwrap();
    }
    let oid = "SELECT oid::BIGINT FROM pg_trigger WHERE tgrelid='key_records'::regclass
               AND tgname IN ('history_key_records_insert','history_key_records_update') ORDER BY tgname";
    let before = if pg {
        Some(
            sqlx::query_scalar::<_, i64>(oid)
                .fetch_all(&db.pool)
                .await
                .unwrap(),
        )
    } else {
        None
    };
    db.migrate().await.unwrap();
    db.migrate().await.unwrap();
    if let Some(before) = before {
        assert_eq!(before.len(), 2);
        assert_eq!(
            sqlx::query_scalar::<_, i64>(oid)
                .fetch_all(&db.pool)
                .await
                .unwrap(),
            before
        );
    }
    sqlx::raw_sql(
        "INSERT INTO tenants(id,external_id,created_at) VALUES('tenant','tenant',1);
         INSERT INTO principals(id,tenant_id,external_id,created_at) VALUES('p','tenant','p',1),('q','tenant','q',1);
         INSERT INTO key_records(id,tenant_id,principal_id,account_id,alias,currency,policy_json,status,credential_generation,created_at,updated_at)
            VALUES('key','tenant','p','account','original','USD','{}','active',1,1,1);
         INSERT INTO request_records(id,tenant_id,key_id,created_at,protocol,model,input_tokens,output_tokens,cost_micros,request_object,reservation_id,currency)
            VALUES('request','tenant','key',1,'openai','fixture',0,0,0,'gap://fixture/request','reservation','USD');
         INSERT INTO request_events(event_id,tenant_id,key_id,request_id,event_at,event_kind,protocol,model,input_tokens,output_tokens,cost_micros)
            VALUES('event','tenant','key','request',2,'started','openai','fixture',0,0,0);
         DELETE FROM request_history_export;",
    ).execute(&db.pool).await.unwrap();
    let mut tx = db.pool.begin().await.unwrap();
    sqlx::raw_sql(
        "UPDATE key_records SET policy_json='{\"weekly\":1}',updated_at=2;
         UPDATE key_records SET status='suspended',alias=alias,principal_id=principal_id,updated_at=3;",
    ).execute(&mut *tx).await.unwrap();
    if pg {
        let scans: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM pg_locks WHERE pid=pg_backend_pid()
             AND relation IN ('request_history_source_ids'::regclass,'request_records'::regclass,'request_events'::regclass)",
        ).fetch_one(&mut *tx).await.unwrap();
        assert_eq!(scans, 0);
    }
    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM request_history_export")
        .fetch_one(&mut *tx)
        .await
        .unwrap();
    assert_eq!(count, 0);
    tx.commit().await.unwrap();

    for edit in [
        "UPDATE key_records SET alias='renamed',updated_at=4",
        "UPDATE key_records SET principal_id='q'",
        "UPDATE key_records SET tenant_id='other'",
    ] {
        let revision = db.history_revision().await.unwrap();
        sqlx::query(edit).execute(&db.pool).await.unwrap();
        if pg {
            assert_eq!(db.history_revision().await.unwrap() - revision, 2);
        }
        let count: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM request_history_export WHERE key_id='key' AND
             ((source='native' AND request_id='request') OR (source='event' AND request_id='event'))",
        ).fetch_one(&db.pool).await.unwrap();
        assert_eq!(count, 2);
        sqlx::query("DELETE FROM request_history_export")
            .execute(&db.pool)
            .await
            .unwrap();
    }
    sqlx::raw_sql(
        "INSERT INTO request_events(event_id,tenant_id,key_id,request_id,event_at,event_kind,protocol,model,input_tokens,output_tokens,cost_micros)
            VALUES('moved-event','other','moved','other-request',3,'started','openai','fixture',0,0,0);
         DELETE FROM request_history_export;
         UPDATE key_records SET id='moved' WHERE id='key';",
    ).execute(&db.pool).await.unwrap();
    let ids: Vec<String> =
        sqlx::query_scalar("SELECT request_id FROM request_history_export ORDER BY request_id")
            .fetch_all(&db.pool)
            .await
            .unwrap();
    assert_eq!(ids, ["event", "moved-event", "request"]);

    if pg {
        // Restore the old ID and introduce a key whose only prior source is
        // an event, with neither a request nor a locator. A fresh ID adds none.
        sqlx::raw_sql(
            "INSERT INTO request_events(event_id,tenant_id,key_id,request_id,event_at,event_kind,protocol,model,input_tokens,output_tokens,cost_micros)
                VALUES('early','tenant','late-key','missing',4,'started','openai','fixture',0,0,0);
             DELETE FROM request_history_export;",
        ).execute(&db.pool).await.unwrap();
        let revision = db.history_revision().await.unwrap();
        // A fresh ID must not exempt other rows even in the same INSERT.
        let mut tx = db.pool.begin().await.unwrap();
        let fresh = Database::fresh_credential_id(&mut tx, "key_records")
            .await
            .unwrap();
        sqlx::query(
            "INSERT INTO key_records(id,tenant_id,principal_id,account_id,alias,currency,policy_json,status,credential_generation,created_at,updated_at)
             VALUES ('key','tenant','p','restored','restored','USD','{}','active',1,5,5),
                    ('late-key','tenant','q','late','late','USD','{}','active',1,5,5),
                    ($1,'tenant','q','fresh','fresh','USD','{}','active',1,5,5)",
        ).bind(fresh.to_string()).execute(&mut *tx).await.unwrap();
        tx.commit().await.unwrap();
        let captured: Vec<String> = sqlx::query_scalar(
            "SELECT source || ':' || request_id || ':' || key_id FROM request_history_export ORDER BY request_id",
        ).fetch_all(&db.pool).await.unwrap();
        assert_eq!(
            captured,
            [
                "event:early:late-key",
                "event:event:key",
                "native:request:key"
            ]
        );
        // A second event pass would overwrite the same rows but advance the sequence.
        assert_eq!(db.history_revision().await.unwrap() - revision, 3);
        fresh_credential_contract(db).await;
    }
}

async fn fresh_credential_contract(db: &Database) {
    // Upgrade the immediate predecessor as well as the older double-pass
    // catalog above. A fresh key has no history, so row counts alone cannot
    // distinguish a full scan from a skipped dependency lookup.
    let previous = db
        .history_capture_catalog(
            true,
            true,
            true,
            true,
            DependencyCapture::ChangedEgressAndProjectedKeys,
        )
        .unwrap();
    for definition in previous.into_iter().filter(|d| {
        d.event == "INSERT" && matches!(d.table, "tenants" | "principals" | "key_records")
    }) {
        sqlx::raw_sql(sqlx::AssertSqlSafe(definition.sql))
            .execute(&db.pool)
            .await
            .unwrap();
    }
    db.migrate().await.unwrap();
    // Both public paths insert the credential after its key in the same
    // transaction, while any relation locks from capture would still be held.
    sqlx::raw_sql(
        "CREATE FUNCTION check_fresh_credential() RETURNS trigger LANGUAGE plpgsql AS $$
         DECLARE ledger record;
         BEGIN
           IF EXISTS (SELECT 1 FROM pg_locks WHERE pid=pg_backend_pid() AND
             (relation IN ('request_history_source_ids'::regclass,'request_records'::regclass,
                           'request_events'::regclass,'request_history_export'::regclass)
              OR relation IN (SELECT inhrelid FROM pg_inherits
                              WHERE inhparent IN ('request_records'::regclass,'request_events'::regclass))))
             OR COALESCE(current_setting('mtc.fresh_credential', true),'') <> '' THEN
             RAISE EXCEPTION 'fresh credential touched history or left a marker';
           END IF;
           IF TG_TABLE_NAME='ledger_entries' THEN
             IF EXISTS (SELECT 1 FROM pg_locks WHERE pid=pg_backend_pid()
                        AND relation='ledger_entries'::regclass AND mode='AccessShareLock') THEN
               RAISE EXCEPTION 'unexpected ledger AccessShareLock';
             END IF;
             SELECT * INTO STRICT ledger FROM pg_stat_xact_user_tables WHERE relid='ledger_entries'::regclass;
             IF (ledger.seq_scan=0 AND ledger.idx_tup_fetch=0 AND ledger.n_tup_ins=1
                 AND ledger.n_tup_upd=0 AND ledger.n_tup_del=0) IS NOT TRUE THEN
               RAISE EXCEPTION 'ledger seq_scan=% idx_scan=% idx_tup_fetch=% ins=% upd=% del=%',
                 ledger.seq_scan,ledger.idx_scan,ledger.idx_tup_fetch,ledger.n_tup_ins,ledger.n_tup_upd,ledger.n_tup_del;
             END IF;
           END IF;
           RETURN NULL;
         END $$;
         CREATE TRIGGER check_fresh_credential AFTER INSERT ON key_credentials
         FOR EACH ROW EXECUTE FUNCTION check_fresh_credential();",
    )
    .execute(&db.pool)
    .await
    .unwrap();
    let pepper = b"fresh-credential-test-pepper";
    let issued = db
        .create_key(
            CreateKeyInput {
                tenant_external_id: "fresh-tenant".into(),
                principal_external_id: "fresh-principal".into(),
                alias: "fresh".into(),
                currency: "USD".into(),
                policy: KeyPolicy::default(),
                initial_balance: Decimal::ZERO,
                idempotency_key: None,
            },
            pepper,
        )
        .await
        .unwrap();
    let cloud = db
        .ensure_cloud_credential(
            "fresh-tenant",
            "fresh-principal",
            "USD",
            "memeloop-cloud-principal:fresh",
            pepper,
        )
        .await
        .unwrap();
    assert_ne!(issued.key_id, cloud.key_id);
    if std::env::var("MTC_TEST_CREDENTIAL_HISTORY_COST").as_deref() == Ok("1") {
        funded_credential_cost(db, pepper).await;
    }
}

// PostgreSQL 16's pg_stat_xact_* includes locally pending counters from earlier
// transactions. Flush each fixture backend once, outside the measured operation.
async fn isolate_ledger_counters(db: &Database) {
    let mut held = Vec::new();
    for _ in 0..db.pool.options().get_max_connections() {
        let mut connection = db.pool.acquire().await.unwrap();
        sqlx::query("SELECT pg_stat_force_next_flush()")
            .execute(&mut *connection)
            .await
            .unwrap();
        let clean: bool = sqlx::query_scalar(
            "SELECT seq_scan=0 AND idx_tup_fetch=0 AND n_tup_ins=0 AND n_tup_upd=0 AND n_tup_del=0
             FROM pg_stat_xact_user_tables WHERE relid='ledger_entries'::regclass",
        )
        .fetch_one(&mut *connection)
        .await
        .unwrap();
        assert!(
            clean,
            "ledger counters were not isolated before measurement"
        );
        held.push(connection);
    }
}

async fn funded_credential_cost(db: &Database, pepper: &[u8]) {
    // Count the migrated default and current UTC partitions towards the total.
    // Day zero already contains the pre-upgrade events. Only seed older, disjoint days.
    sqlx::raw_sql(
        "DO $$
         DECLARE days integer;
         BEGIN
           SELECT 137-count(*) INTO days FROM pg_partition_tree('request_events') WHERE isleaf;
           IF days < 1 THEN RAISE EXCEPTION 'unexpected event partition layout'; END IF;
           FOR d IN 1..days LOOP
             EXECUTE format('CREATE TABLE cost_events_%s PARTITION OF request_events
                             FOR VALUES FROM (%s) TO (%s)', d, d*86400000::bigint, (d+1)*86400000::bigint);
           END LOOP;
           INSERT INTO request_events(event_id,tenant_id,key_id,request_id,event_at,event_kind,protocol,model,input_tokens,output_tokens,cost_micros)
             SELECT 'old-'||d,'tenant','key','old-'||d,d*86400000::bigint,'started','openai','fixture',0,0,0
             FROM generate_series(1,days) d;
           INSERT INTO ledger_entries(id,account_id,key_id,kind,amount_micros,currency,source,created_at)
             SELECT 'old-'||d,'restored','key','usage',-1,'USD','old-'||d,d FROM generate_series(1,days) d;
         END $$;
         CREATE CONSTRAINT TRIGGER check_funding AFTER INSERT ON ledger_entries
         DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION check_fresh_credential();",
    ).execute(&db.pool).await.unwrap();

    // An unmarked import must still consult history. The second control
    // reuses the rolled-back ledger ID, but only reads the historical ledger.
    for (probe, expected_locks, expected) in [
        (
            "INSERT INTO key_records(id,tenant_id,principal_id,account_id,alias,currency,policy_json,status,credential_generation,created_at,updated_at)
             VALUES('control','tenant','p','control','control','USD','{}','active',1,6,6) RETURNING 1",
            137,
            "fresh credential touched history or left a marker",
        ),
        (
            "SELECT amount_micros FROM ledger_entries WHERE id='old-1'",
            0,
            "unexpected ledger AccessShareLock",
        ),
    ] {
        let mut tx = db.pool.begin().await.unwrap();
        sqlx::query(probe).fetch_one(&mut *tx).await.unwrap();
        let partitions: i64 = sqlx::query_scalar(
            "SELECT count(DISTINCT relation) FROM pg_locks JOIN pg_inherits ON inhrelid=relation
             WHERE pid=pg_backend_pid() AND inhparent='request_events'::regclass",
        )
        .fetch_one(&mut *tx)
        .await
        .unwrap();
        assert_eq!(partitions, expected_locks);
        sqlx::query(
            "INSERT INTO ledger_entries(id,account_id,key_id,kind,amount_micros,currency,source,created_at)
             VALUES('control','control','control','grant',1,'USD','initial',6)",
        ).execute(&mut *tx).await.unwrap();
        let rejected = tx.commit().await.unwrap_err();
        assert_eq!(rejected.as_database_error().unwrap().message(), expected);
    }

    let revision = db.history_revision().await.unwrap();
    let input = || CreateKeyInput {
        tenant_external_id: "fresh-tenant".into(),
        principal_external_id: "funded-principal".into(),
        alias: "funded".into(),
        currency: "USD".into(),
        policy: KeyPolicy::default(),
        initial_balance: Decimal::ONE,
        idempotency_key: Some("funded-create".into()),
    };
    isolate_ledger_counters(db).await;
    let started = std::time::Instant::now();
    let issued = db
        .create_key_with_source(input(), &[], &[], pepper, "manual")
        .await
        .unwrap();
    let create_ms = started.elapsed().as_millis();
    let replay = db
        .create_key_with_source(input(), &[], &[], pepper, "manual")
        .await
        .unwrap();
    assert!(issued.key_id == replay.key_id && issued.account_id == replay.account_id);
    isolate_ledger_counters(db).await;
    let started = std::time::Instant::now();
    db.grant(issued.account_id, Decimal::ONE, "top-up", "funded-grant")
        .await
        .unwrap();
    let grant_ms = started.elapsed().as_millis();
    assert!(
        db.authenticate_key(&issued.key, pepper)
            .await
            .is_ok_and(|key| key.key_id == issued.key_id && key.account_id == issued.account_id),
        "initial credential did not authenticate as the issued key and account"
    );
    let valid: bool = sqlx::query_scalar(
        "SELECT NOT EXISTS (SELECT 1 FROM key_records WHERE id='control')
           AND NOT EXISTS (SELECT 1 FROM ledger_entries WHERE id='control')
           AND count(*)=2
           AND count(*) FILTER (WHERE l.source='initial' AND l.key_id=$2)=1
           AND count(*) FILTER (WHERE l.source='top-up' AND l.account_usage_micros_snapshot=0)=1
           AND bool_and(l.kind='grant' AND l.amount_micros=1000000 AND l.currency='USD')
         FROM credit_accounts a JOIN ledger_entries l ON l.account_id=a.id
         JOIN account_usage_state s ON s.account_id=a.id
         WHERE a.id=$1 AND a.available_micros=2000000 AND a.reserved_micros=0
           AND s.settled_lifetime_micros=0",
    )
    .bind(issued.account_id.to_string())
    .bind(issued.key_id.to_string())
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert!(valid);
    assert_eq!(db.history_revision().await.unwrap(), revision);
    println!(
        "credential_history_cost passed partitions=137 create_ms={create_ms} grant_ms={grant_ms} history_locks=0 ledger_access_share_locks=0 grants=2"
    );
}

#[tokio::test]
async fn sqlite_key_history_upgrade_and_fanout() {
    let db = Database::connect_with_max("sqlite::memory:", 1)
        .await
        .unwrap();
    key_capture_contract(&db).await;
    db.close().await;
}

#[tokio::test]
#[ignore = "requires the CI PostgreSQL service"]
async fn request_history_real_services_acceptance_key_upgrade_and_fanout() {
    let url = std::env::var("MTC_TEST_POSTGRES_URL").unwrap();
    let fixture = crate::db::test_support::PostgresTestDatabase::create(&url).await;
    let db = Database::connect_with_max(fixture.url(), 2).await.unwrap();
    key_capture_contract(&db).await;
    db.close().await;
    fixture.cleanup().await;
}
