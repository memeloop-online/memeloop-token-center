use super::*;
async fn original_native_envelope(
    transaction: &mut Transaction<'_, Any>,
    request_id: &str,
    identity: &AnyRow,
) -> Result<(crate::request_history::HistoryIdentity, Value), AppError> {
    let revision: i64 = identity.try_get("revision")?;
    let terminal = sqlx::query("SELECT * FROM terminal_projection_outbox WHERE request_id=$1")
        .bind(request_id)
        .fetch_optional(&mut **transaction)
        .await?;
    let request =
        sqlx::query("SELECT * FROM request_records WHERE id=$1 AND tenant_id=$2 AND key_id=$3 AND created_at=$4")
            .bind(request_id)
            .bind(identity.try_get::<String, _>("tenant_id")?)
            .bind(identity.try_get::<String, _>("key_id")?)
            .bind(identity.try_get::<i64, _>("created_at")?)
            .fetch_one(&mut **transaction)
            .await?;
    let mut originals = serde_json::Map::new();
    originals.insert("request".into(), original_row(&request)?);
    let mut terminal_original = terminal
        .as_ref()
        .map(original_row)
        .transpose()?
        .unwrap_or(Value::Null);
    if let Some(fields) = terminal_original.as_object_mut() {
        for delivery_field in [
            "lease_owner",
            "lease_expires_at",
            "attempts",
            "projected_at",
            "statistics_outcome",
        ] {
            fields.remove(delivery_field);
        }
    }
    originals.insert("terminal".into(), terminal_original);
    for (name, sql) in [
        (
            "statistics",
            "SELECT * FROM request_stats_facts WHERE request_id=$1",
        ),
        (
            "egress",
            "SELECT * FROM request_egress_attempts WHERE request_id=$1 ORDER BY observed_at,attempt_id",
        ),
        (
            "transport",
            "SELECT * FROM request_upstream_transport_diagnostics WHERE request_id=$1 ORDER BY observed_at,route_id,upstream_account_id",
        ),
        (
            "observations",
            "SELECT * FROM conversation_observations WHERE request_id=$1 ORDER BY cluster_id,key_id",
        ),
    ] {
        let rows = sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(request_id)
            .fetch_all(&mut **transaction)
            .await?;
        originals.insert(
            name.into(),
            Value::Array(rows.iter().map(original_row).collect::<Result<_, _>>()?),
        );
    }
    let tenant: String = identity.try_get("tenant_id")?;
    let key: String = identity.try_get("key_id")?;
    let history_identity = crate::request_history::HistoryIdentity {
        source: "native".into(),
        request_id: parse_uuid(request_id.to_owned())?,
        tenant_id: parse_uuid(tenant.clone())?,
        key_id: parse_uuid(key.clone())?,
        created_at: identity.try_get("created_at")?,
    };
    let payload =
        Database::history_original_view_in_transaction(transaction, &history_identity).await?;
    let (archive, failed_unknown) =
        Database::history_native_archive_in_transaction(transaction, &history_identity).await?;
    let payload_json = serde_json::to_value(&payload)
        .map_err(|_| AppError::storage("history_envelope_serialization"))?;
    let statistics =
        Database::history_statistics_in_transaction(transaction, &history_identity, &payload_json)
            .await?;
    let fact =
        Database::history_analysis_fact_in_transaction(transaction, &history_identity).await?;
    let egress =
        Database::history_egress_in_transaction(transaction, history_identity.request_id).await?;
    let transport =
        Database::history_transport_in_transaction(transaction, history_identity.request_id)
            .await?;
    let observation = sqlx::query("SELECT * FROM conversation_observations WHERE request_id=$1 AND key_id=$2 AND cluster_id=$3")
        .bind(request_id).bind(&key).bind(payload_json["session_context"]["session_id"].as_str())
        .fetch_optional(&mut **transaction).await?;
    let execution = observation
        .as_ref()
        .map(super::requests::conversations::execution_metadata_from_row)
        .transpose()?
        .flatten();
    let structure = observation
        .as_ref()
        .map(super::requests::conversations::execution_structure_from_row)
        .transpose()?
        .flatten();
    let upstream_name: Option<String> = if let Some(upstream) = fact
        .get("upstream_account_id")
        .unwrap_or(&payload_json["upstream_account_id"])
        .as_str()
        .filter(|value| !value.is_empty())
    {
        sqlx::query_scalar("SELECT name FROM upstream_accounts WHERE id=$1")
            .bind(upstream)
            .fetch_optional(&mut **transaction)
            .await?
    } else {
        None
    };
    let filter_cost_micros: Option<i64> =
        if request.try_get::<Option<i64>, _>("completed_at")?.is_some() {
            request.try_get("cost_micros")?
        } else {
            None
        };
    let mut read_model = serde_json::json!({"archive":archive,"fact":fact,"upstream_name":upstream_name,"execution":execution,"structure":structure,"egress_attempts":egress,"transport_diagnostics":transport});
    if failed_unknown {
        read_model["failed_unknown"] = Value::Bool(true);
    }
    let envelope = serde_json::json!({
        "version": 1, "source": "native", "revision": revision,
        "tenant_id": tenant, "key_id": key, "request_id": request_id,
        "created_at": identity.try_get::<i64,_>("created_at")?,
        // This exact immutable archive identity survives source-table retirement.
        "archive_identity": {"tenant_id": tenant, "request_id": request_id},
        "payload": payload, "filter_cost_micros": filter_cost_micros, "statistics": statistics, "read_model": read_model, "originals": originals,
    });
    Ok((history_identity, envelope))
}

async fn assert_native_bytes(
    tx: &mut Transaction<'_, Any>,
    request: &str,
    identity: &AnyRow,
) -> Value {
    let expected = original_native_envelope(tx, request, identity)
        .await
        .unwrap();
    let actual = source_native_envelope_in_transaction(tx, request, identity)
        .await
        .unwrap();
    assert_eq!(actual, expected);
    assert_eq!(
        serde_json::to_string(&actual.1).unwrap(),
        serde_json::to_string(&expected.1).unwrap(),
        "the immutable outbox retry compares serialized snapshots"
    );
    actual.1
}

#[tokio::test]
async fn postgres_native_capture_reuse_is_exactly_equal() {
    let Ok(url) = std::env::var("MTC_TEST_POSTGRES_URL") else {
        return;
    };
    let fixture = crate::db::test_support::PostgresTestDatabase::create(&url).await;
    let db = Database::connect_with_max(fixture.url(), 4).await.unwrap();
    db.migrate().await.unwrap();
    sqlx::query(
        "CREATE TABLE original_previous_day PARTITION OF request_records FOR VALUES FROM (-86400000) TO (0)",
    )
    .execute(&db.pool)
    .await
    .unwrap();
    let request = Uuid::now_v7().to_string();
    let tenant = Uuid::now_v7().to_string();
    let key = Uuid::now_v7().to_string();
    sqlx::query("INSERT INTO request_records(id,tenant_id,key_id,created_at,protocol,model,input_tokens,output_tokens,cost_micros,request_object,reservation_id,currency) VALUES($1,$2,$3,1000,'openai','fixture',1,2,3,'gap://fixture/request',$4,'USD')").bind(&request).bind(&tenant).bind(&key).bind(Uuid::now_v7().to_string()).execute(&db.pool).await.unwrap();
    for observed in [2000_i64, 1000] {
        sqlx::query("INSERT INTO request_upstream_transport_diagnostics(request_id,route_id,upstream_account_id,credential_generation,transport_revision,failure_kind,failure_stage,gateway_pod,gateway_node,failure_domain,observed_at) VALUES($1,$2,$3,1,1,'transport','connect','fixture',NULL,'fixture',$4)")
            .bind(&request).bind(Uuid::now_v7().to_string()).bind(Uuid::now_v7().to_string()).bind(observed).execute(&db.pool).await.unwrap();
    }
    let mut tx = db.begin_write_transaction().await.unwrap();
    sqlx::query("SET LOCAL plan_cache_mode=force_generic_plan")
        .execute(&mut *tx)
        .await
        .unwrap();
    // Both ends of the day miss the row at 1000. A miss runs only the
    // original point read, so later envelope queries cannot mask its locks.
    let misses = sqlx::query(
        "SELECT 1::bigint revision, $1::text tenant_id, $2::text key_id, at_ms AS created_at
         FROM (VALUES (0::bigint), (86399999::bigint)) AS points(at_ms)",
    )
    .bind(&tenant)
    .bind(&key)
    .fetch_all(&mut *tx)
    .await
    .unwrap();
    for miss in &misses {
        assert!(
            optional_native_envelope(&mut tx, &request, miss)
                .await
                .unwrap()
                .is_none()
        );
    }
    let (uses, locked): (Option<i64>, bool) = sqlx::query_as(
        "SELECT (SELECT generic_plans FROM pg_prepared_statements
                 WHERE statement LIKE 'SELECT r.* FROM request_records r WHERE %'),
                EXISTS(SELECT FROM pg_locks WHERE pid=pg_backend_pid() AND granted
                       AND relation='original_previous_day'::regclass)",
    )
    .persistent(false)
    .fetch_one(&mut *tx)
    .await
    .unwrap();
    assert!(!locked);
    if db
        .pool
        .connect_options()
        .database_url
        .query_pairs()
        .filter(|(name, _)| name == "statement-cache-capacity")
        .last()
        .is_none_or(|(_, capacity)| capacity.parse::<usize>().unwrap() != 0)
    {
        assert_eq!(uses, Some(2));
    }
    let identity=sqlx::query("SELECT CAST(1 AS BIGINT) revision,CAST($1 AS TEXT) tenant_id,CAST($2 AS TEXT) key_id,CAST(1000 AS BIGINT) created_at").bind(&tenant).bind(&key).fetch_one(&mut *tx).await.unwrap();
    let after = assert_native_bytes(&mut tx, &request, &identity).await;
    assert!(after["payload"].is_null());
    assert_eq!(
        after["read_model"]["archive"]["view"]["request_id"],
        request
    );
    assert_eq!(
        after["read_model"]["transport_diagnostics"][0]["observed_at"],
        1000
    );
    assert_eq!(
        after["read_model"]["transport_diagnostics"][1]["observed_at"],
        2000
    );
    let route = Uuid::now_v7().to_string();
    let upstream = Uuid::now_v7().to_string();
    sqlx::query("INSERT INTO tenants (id,external_id,created_at) VALUES ($1,$2,1000)")
        .bind(&tenant)
        .bind(Uuid::now_v7().to_string())
        .execute(&mut *tx)
        .await
        .unwrap();
    // The operator view requires a tenant-scoped key or a retained reservation.
    let principal = Uuid::now_v7().to_string();
    assert!(assert_native_bytes(&mut tx, &request, &identity).await["payload"].is_null());
    sqlx::query(
        "INSERT INTO credit_accounts (id,tenant_id,principal_id,currency,available_micros,reserved_micros,created_at,updated_at)
         VALUES ($1,$2,$3,'USD',0,0,1000,1000)",
    ).bind(&key).bind(Uuid::now_v7().to_string()).bind(&principal).execute(&mut *tx).await.unwrap();
    sqlx::query(
        "INSERT INTO usage_reservations(id,account_id,key_id,price_id,reserved_micros,reserved_tokens,rate_window_start,status,created_at)
         SELECT reservation_id,key_id,key_id,$2,0,0,0,'reserved',1000 FROM request_records WHERE id=$1 AND created_at=1000",
    ).bind(&request).bind(Uuid::now_v7().to_string()).execute(&mut *tx).await.unwrap();
    // A reservation for this key in a different tenant is not an identity.
    assert!(assert_native_bytes(&mut tx, &request, &identity).await["payload"].is_null());
    sqlx::query("UPDATE credit_accounts SET tenant_id=$2 WHERE id=$1")
        .bind(&key)
        .bind(&tenant)
        .execute(&mut *tx)
        .await
        .unwrap();
    let retired = assert_native_bytes(&mut tx, &request, &identity).await;
    let credential = &retired["payload"]["credential_identity"];
    assert_eq!(credential["key_alias"], "__retired_credential__");
    assert_eq!(credential["principal_external_id"], "__retired_principal__");
    assert!(retired["read_model"]["archive"]["view"]["credential_identity"].is_null());
    sqlx::query(
        "INSERT INTO principals(id,tenant_id,external_id,created_at) VALUES($1,$2,$1,1000)",
    )
    .bind(&principal)
    .bind(&tenant)
    .execute(&mut *tx)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO key_records(id,tenant_id,principal_id,account_id,alias,currency,policy_json,
         status,credential_generation,created_at,updated_at)
         VALUES($1,$2,$3,$1,'fixture','USD','{}','active',1,1000,1000)",
    )
    .bind(&key)
    .bind(&tenant)
    .bind(&principal)
    .execute(&mut *tx)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO request_stats_facts (request_id,tenant_id,key_id,created_at,model,protocol,
         status_class,error_code,upstream_account_id,model_route_id,duration_ms,input_tokens,
         output_tokens,currency,cost_micros,session_id)
         VALUES ($1,$2,$3,1000,'fixture','openai','success','',$4,$5,10,1,2,'USD',3,'session')",
    )
    .bind(&request)
    .bind(&tenant)
    .bind(&key)
    .bind(&upstream)
    .bind(&route)
    .execute(&mut *tx)
    .await
    .unwrap();
    for (attempt, observed, final_response) in [(1_i64, 1100_i64, 1_i64), (2, 1200, 0)] {
        sqlx::query(
            r#"INSERT INTO request_egress_attempts (request_id,attempt_id,outbound_attempt,
               connect_attempt,route_id,upstream_account_id,credential_generation,transport_revision,
               observed_at,snapshot_json,transport_json,final_response)
               VALUES ($1,$2,$3,1,$4,$5,1,1,$6,'{"kind":"direct"}','{}',$7)"#,
        )
        .bind(&request)
        .bind(Uuid::now_v7().to_string())
        .bind(attempt)
        .bind(&route)
        .bind(&upstream)
        .bind(observed)
        .bind(final_response)
        .execute(&mut *tx)
        .await
        .unwrap();
    }
    let actual = assert_native_bytes(&mut tx, &request, &identity).await;
    assert_eq!(actual["read_model"]["fact"]["route_id"], route);
    let payload = &actual["payload"];
    let archive = &actual["read_model"]["archive"]["view"];
    assert_eq!(payload["egress"]["observed_at"], 1100);
    assert_eq!(payload["credential_identity"]["key_alias"], "fixture");
    assert!(archive["egress"].is_null() && archive["credential_identity"].is_null());
    assert!(payload["completed_at"].is_null() && payload["cost"].is_null());
    assert!(payload["input_tokens"].is_null() && payload["output_tokens"].is_null());
    assert_eq!(payload["archive_state"], "capturing");
    assert_eq!(archive["archive_state"], "gap");

    // The archive and list views intentionally differ in this real capture.
    // Compare both with the old owned JSON decode, including private fields.
    let (mut resolved, canonical) = delivery_views(&actual).unwrap();
    let mut expected: crate::model::RequestArchiveRefs =
        serde_json::from_value(actual["read_model"]["archive"].clone()).unwrap();
    expected.view = serde_json::from_value(payload.clone()).unwrap();
    assert_eq!(
        serde_json::to_vec(&resolved).unwrap(),
        serde_json::to_vec(&expected).unwrap()
    );
    assert!(resolved.view.egress.take().is_some());
    assert_eq!(
        serde_json::to_vec(&canonical).unwrap(),
        serde_json::to_vec(&expected.view).unwrap()
    );

    // Make the request distinguishable from the fact. The facts-first ACK
    // must not expose the latter as history statistics until publication.
    sqlx::query(
        "UPDATE request_records SET completed_at=1010,status_code=200,duration_ms=10,
         input_tokens=41,output_tokens=9,cache_known_read_tokens=0,cost_micros=7
         WHERE id=$1 AND created_at=1000",
    )
    .bind(&request)
    .execute(&mut *tx)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO terminal_projection_outbox
         (request_id,reservation_id,tenant_id,key_id,account_id,created_at,completed_at,
          model,protocol,status_code,error_code,upstream_account_id,model_route_id,
          duration_ms,input_tokens,output_tokens,cached_input_tokens,cache_write_tokens,
          generation_units,billing_unit,service_tier,currency,cost_micros,usage_basis,
          session_id,response_object,account_projected_at,statistics_outcome)
         SELECT id,reservation_id,tenant_id,key_id,key_id,created_at,completed_at,
          model,protocol,status_code,'',$2,$3,duration_ms,1,2,0,0,0,'','default',currency,
          3,'provider_reported','session','gap://fixture/response',1011,'applied'
         FROM request_records WHERE id=$1 AND created_at=1000",
    )
    .bind(&request)
    .bind(&upstream)
    .bind(&route)
    .execute(&mut *tx)
    .await
    .unwrap();
    let pending = assert_native_bytes(&mut tx, &request, &identity).await;
    assert_eq!(pending["statistics"]["input_tokens"], 41);
    assert_eq!(pending["statistics"]["cache_known_read_tokens"], 0);
    assert!(pending["statistics"]["cache_known_input_tokens"].is_null());
    assert_eq!(pending["statistics"]["cost_micros"], 7);
    sqlx::query("UPDATE terminal_projection_outbox SET projected_at=1012 WHERE request_id=$1")
        .bind(&request)
        .execute(&mut *tx)
        .await
        .unwrap();
    let published = assert_native_bytes(&mut tx, &request, &identity).await;
    assert_eq!(published["statistics"]["input_tokens"], 1);
    assert_eq!(published["statistics"]["cost_micros"], 3);
    let other_key = sqlx::query(
        "SELECT 1::bigint revision, $1::text tenant_id, $2::text key_id, 1000::bigint created_at",
    )
    .bind(&tenant)
    .bind(Uuid::now_v7().to_string())
    .fetch_one(&mut *tx)
    .await
    .unwrap();
    assert!(
        optional_native_envelope(&mut tx, &request, &other_key)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        source_native_envelope_in_transaction(&mut tx, &request, &other_key)
            .await
            .is_err()
    );
    tx.rollback().await.unwrap();
}
