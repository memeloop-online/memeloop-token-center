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
        sqlx::query(
            "INSERT INTO key_records(id,tenant_id,principal_id,account_id,alias,currency,policy_json,status,credential_generation,created_at,updated_at)
             VALUES ('key','tenant','p','restored','restored','USD','{}','active',1,5,5),
                    ('late-key','tenant','q','late','late','USD','{}','active',1,5,5),
                    ('fresh','tenant','q','fresh','fresh','USD','{}','active',1,5,5)",
        ).execute(&db.pool).await.unwrap();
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
    }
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
