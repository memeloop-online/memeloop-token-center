use super::*;

async fn install_function(database: &Database, old: &CaptureDefinition) {
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "CREATE OR REPLACE FUNCTION {}() RETURNS trigger LANGUAGE plpgsql VOLATILE SECURITY INVOKER AS $history${}$history$; COMMENT ON FUNCTION {}() IS '{}';",
        old.name, old.body, old.name, old.manifest
    ))).execute(&database.pool).await.unwrap();
}

#[tokio::test]
#[ignore = "existing CI supplies the real PostgreSQL service"]
async fn request_history_real_services_acceptance_terminal_claim_ignores_export_lock() {
    let postgres = std::env::var("MTC_TEST_POSTGRES_URL").unwrap();
    let admin = sqlx::PgPool::connect(&postgres).await.unwrap();
    let schema = format!("history_terminal_{}", Uuid::now_v7().simple());
    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE SCHEMA {schema}")))
        .execute(&admin)
        .await
        .unwrap();
    let mut url = url::Url::parse(&postgres).unwrap();
    url.query_pairs_mut()
        .append_pair("options", &format!("-csearch_path={schema}"));
    let database = Database::connect_with_max(url.as_str(), 4).await.unwrap();
    database.migrate().await.unwrap();
    sqlx::query("CREATE TABLE request_records_guard_fixture PARTITION OF request_records FOR VALUES FROM (0) TO (86400000)")
        .execute(&database.pool).await.unwrap();
    database.history_start().await.unwrap();
    let old_definitions: Vec<_> = database
        .history_capture_definitions_with_change_guards(true, false)
        .unwrap()
        .into_iter()
        .filter(|d| {
            d.event == "UPDATE"
                && matches!(
                    d.table,
                    "terminal_projection_outbox" | "request_records" | "response_archive_spools"
                )
        })
        .collect();
    for old in &old_definitions {
        install_function(&database, old).await;
    }
    let clones = || async {
        sqlx::query_scalar::<_,i64>("SELECT oid::BIGINT FROM pg_trigger WHERE tgparentid=(SELECT oid FROM pg_trigger WHERE tgrelid='request_records'::regclass AND tgname='history_request_records_update') ORDER BY oid")
            .fetch_all(&database.pool).await.unwrap()
    };
    let before_clones = clones().await;
    assert!(before_clones.len() >= 2);
    // Corrupt only the last manifest. Even the two earlier replacements
    // must be rolled back; unknown catalogs are never overwritten.
    let spool = old_definitions
        .iter()
        .find(|d| d.table == "response_archive_spools")
        .unwrap();
    sqlx::query("COMMENT ON FUNCTION history_response_archive_spools_update() IS 'unknown'")
        .execute(&database.pool)
        .await
        .unwrap();
    assert!(database.history_upgrade_terminal_capture().await.is_err());
    let mut check = database.pool.begin().await.unwrap();
    for old in &old_definitions {
        assert_eq!(
            old.matches(&mut check).await.unwrap(),
            old.table != spool.table
        );
    }
    check.rollback().await.unwrap();
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "COMMENT ON FUNCTION {}() IS '{}'",
        spool.name, spool.manifest
    )))
    .execute(&database.pool)
    .await
    .unwrap();
    let oid: i64 = sqlx::query_scalar("SELECT oid::BIGINT FROM pg_trigger WHERE tgrelid='terminal_projection_outbox'::regclass AND tgname='history_terminal_projection_outbox_update'").fetch_one(&database.pool).await.unwrap();
    database.history_upgrade_terminal_capture().await.unwrap();
    database.install_prior_terminal_capture().await;
    database.history_upgrade_terminal_capture().await.unwrap();
    database.history_upgrade_terminal_capture().await.unwrap();
    // A current migration ledger may still have the last full-fanout
    // functions. Exercise the normal upgrade while shadow is already live.
    for old in database
        .history_capture_catalog(
            true,
            true,
            true,
            true,
            DependencyCapture::FreshCredentialInserts,
        )
        .unwrap()
        .into_iter()
        .filter(|d| {
            matches!(
                d.table,
                "terminal_projection_outbox"
                    | "request_stats_facts"
                    | "request_upstream_transport_diagnostics"
            )
        })
    {
        install_function(&database, &old).await;
    }
    database.migrate().await.unwrap();
    let after: i64 = sqlx::query_scalar("SELECT oid::BIGINT FROM pg_trigger WHERE tgrelid='terminal_projection_outbox'::regclass AND tgname='history_terminal_projection_outbox_update'").fetch_one(&database.pool).await.unwrap();
    assert_eq!(oid, after);
    assert_eq!(before_clones, clones().await);
    let id = Uuid::now_v7().to_string();
    sqlx::query("INSERT INTO request_record_locators (id,tenant_id,key_id,created_at) VALUES ($1,'tenant','key',1)")
        .bind(&id).execute(&database.pool).await.unwrap();
    sqlx::query("INSERT INTO request_records (id,tenant_id,key_id,created_at,protocol,model,input_tokens,output_tokens,cost_micros,request_object,reservation_id,currency) VALUES ($1,'tenant','key',1,'openai','fixture',1,1,1,'gap://fixture/request',$2,'USD')").bind(&id).bind(Uuid::now_v7().to_string()).execute(&database.pool).await.unwrap();
    sqlx::query("INSERT INTO request_records (id,tenant_id,key_id,created_at,protocol,model,input_tokens,output_tokens,cost_micros,request_object,reservation_id,currency) VALUES ($1,'tenant','key',86400001,'openai','fixture',1,1,1,'gap://fixture/request',$2,'USD')").bind(Uuid::now_v7().to_string()).bind(Uuid::now_v7().to_string()).execute(&database.pool).await.unwrap();
    sqlx::query("INSERT INTO terminal_projection_outbox (request_id,reservation_id,tenant_id,key_id,account_id,created_at,completed_at,model,protocol,status_code,error_code,upstream_account_id,model_route_id,duration_ms,input_tokens,output_tokens,cached_input_tokens,cache_write_tokens,generation_units,billing_unit,service_tier,currency,cost_micros,usage_basis,session_id,response_object) VALUES ($1,$2,'tenant','key','account',1,2,'fixture','openai',200,'','','',1,1,1,0,0,0,'','default','USD',1,'provider_reported','session','gap://fixture/response')").bind(&id).bind(Uuid::now_v7().to_string()).execute(&database.pool).await.unwrap();
    let event = Uuid::now_v7().to_string();
    sqlx::query("INSERT INTO request_event_locators (id,tenant_id,key_id,request_id,created_at) VALUES ($1,'tenant','key',$2,1)")
        .bind(&event).bind(&id).execute(&database.pool).await.unwrap();
    sqlx::query("INSERT INTO request_events (event_id,tenant_id,key_id,request_id,event_at,event_kind,protocol,model,input_tokens,output_tokens,cost_micros) VALUES ($1,'tenant','key',$2,1,'started','openai','fixture',0,0,0)")
        .bind(&event).bind(&id).execute(&database.pool).await.unwrap();
    sqlx::query("INSERT INTO response_archive_spools (request_id,tenant_id,reservation_id,state,next_attempt_at,created_at,updated_at,expires_at,cipher_bytes) SELECT id,tenant_id,reservation_id,'capturing',1,1,1,2,1024 FROM request_records WHERE id=$1")
        .bind(&id).execute(&database.pool).await.unwrap();
    let revisions = || async {
        let rows: Vec<i64> = sqlx::query_scalar("SELECT revision FROM request_history_export WHERE (source='native' AND request_id=$1) OR (source='event' AND request_id=$2) ORDER BY source")
            .bind(&id).bind(&event).fetch_all(&database.pool).await.unwrap();
        assert_eq!(rows.len(), 2);
        rows
    };
    let before_rows = revisions().await;
    let before = database.history_revision().await.unwrap();
    let mut blocker = database.pool.begin().await.unwrap();
    sqlx::query("SELECT request_id FROM request_history_export WHERE source='native' AND request_id=$1 FOR UPDATE").bind(&id).fetch_one(&mut *blocker).await.unwrap();
    let owner = Uuid::now_v7();
    let tasks = tokio::time::timeout(
        std::time::Duration::from_secs(3),
        database.claim_terminal_stats_write_tasks(owner, 1),
    )
    .await
    .expect("claim must not wait on history export")
    .unwrap();
    assert_eq!(tasks, vec![Uuid::parse_str(&id).unwrap()]);
    tokio::time::timeout(std::time::Duration::from_secs(3), async {
        let updated = sqlx::query(
            "UPDATE request_records SET proxy_owner_token=$1,proxy_owner_expires_at=3 WHERE tenant_id='tenant'",
        )
        .bind(owner.to_string())
        .execute(&database.pool)
        .await
        .unwrap();
        assert_eq!(updated.rows_affected(),2);
        sqlx::query("UPDATE request_records SET proxy_owner_expires_at=4 WHERE tenant_id='tenant'")
            .execute(&database.pool).await.unwrap();
        sqlx::query(
            "UPDATE response_archive_spools SET expires_at=4,updated_at=3 WHERE request_id=$1",
        )
        .bind(&id)
        .execute(&database.pool)
        .await
        .unwrap();
    })
    .await
    .expect("owner and capture heartbeats must not wait for export");
    blocker.rollback().await.unwrap();
    assert_eq!(database.history_revision().await.unwrap(), before);
    assert_eq!(revisions().await, before_rows);
    let mut previous = before_rows;
    for sql in [
        "UPDATE request_records SET proxy_owner_expires_at=5,model='updated' WHERE id=$1",
        "UPDATE response_archive_spools SET expires_at=6,updated_at=4,state='pending' WHERE request_id=$1",
    ] {
        sqlx::query(sql)
            .bind(&id)
            .execute(&database.pool)
            .await
            .unwrap();
        let current = revisions().await;
        assert!(current.iter().zip(previous).all(|(new, old)| *new > old));
        previous = current;
    }
    sqlx::raw_sql(
        "CREATE TABLE capture_writes (source TEXT);
         CREATE FUNCTION track_write() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN INSERT INTO capture_writes VALUES (NEW.source); RETURN NULL; END $$;
         CREATE TRIGGER track_write AFTER INSERT OR UPDATE ON request_history_export
         FOR EACH ROW EXECUTE FUNCTION track_write();",
    )
    .execute(&database.pool)
    .await
    .unwrap();
    // ORDER BY source gives [event, native]. A fact, the financial ACK and
    // transport details all change the request, never the existing event.
    for sql in [
        "UPDATE terminal_projection_outbox SET cost_micros=2 WHERE request_id=$1",
        "INSERT INTO request_stats_facts (request_id,tenant_id,key_id,created_at,model,protocol,status_class,error_code,upstream_account_id,model_route_id,duration_ms,input_tokens,output_tokens,currency,cost_micros)
         SELECT request_id,tenant_id,key_id,created_at,model,protocol,'success',error_code,upstream_account_id,model_route_id,duration_ms,input_tokens,output_tokens,currency,cost_micros FROM terminal_projection_outbox WHERE request_id=$1",
        "UPDATE terminal_projection_outbox SET projected_at=3 WHERE request_id=$1",
        "INSERT INTO request_upstream_transport_diagnostics (request_id,route_id,upstream_account_id,credential_generation,transport_revision,failure_kind,failure_stage,gateway_pod,failure_domain,observed_at)
         VALUES ($1,'route','account',0,0,'connect','headers','fixture','fixture',42)",
    ] {
        sqlx::query(sql).bind(&id).execute(&database.pool).await.unwrap();
        let current = revisions().await;
        assert_eq!(current[0], previous[0], "{sql}");
        assert!(current[1] > previous[1], "{sql}");
        previous = current;
    }
    let writes: Vec<String> =
        sqlx::query_scalar("SELECT source FROM capture_writes ORDER BY source")
            .fetch_all(&database.pool)
            .await
            .unwrap();
    assert_eq!(writes, ["native"; 4]);
    database.close().await;
    sqlx::query(sqlx::AssertSqlSafe(format!("DROP SCHEMA {schema} CASCADE")))
        .execute(&admin)
        .await
        .unwrap();
    admin.close().await;
}
