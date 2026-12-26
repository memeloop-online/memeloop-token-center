use super::super::*;

#[tokio::test]
async fn sqlite_open_request_keeps_a_recorded_stage_without_rewriting_settlement() {
    let directory = tempfile::tempdir().unwrap();
    let database_url = format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("in-flight-stage.db").display()
    );
    assert_in_flight_stage_contract(&database_url).await;
}

#[tokio::test]
async fn postgres_open_request_keeps_a_recorded_stage_without_rewriting_settlement() {
    let Ok(database_url) = std::env::var("MTC_TEST_POSTGRES_URL") else {
        return;
    };
    let database = assert_in_flight_stage_contract(&database_url).await;
    assert_postgres_in_flight_stage_prunes_unrelated_partitions(&database).await;
}

async fn assert_in_flight_stage_contract(database_url: &str) -> Database {
    let database = Database::connect(database_url).await.unwrap();
    database.migrate().await.unwrap();
    let unique = Uuid::now_v7();
    let pepper = b"in-flight stage contract pepper";
    let issued = database
        .create_key(
            CreateKeyInput {
                tenant_external_id: format!("in-flight-stage-{unique}"),
                principal_external_id: "member".to_owned(),
                alias: "in-flight-stage".to_owned(),
                currency: "USD".to_owned(),
                policy: KeyPolicy::default(),
                initial_balance: Decimal::from(10),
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
    let model = format!("in-flight-stage-{unique}");
    let price = database
        .upsert_model_price(&model, "USD", Decimal::ONE, Decimal::ONE)
        .await
        .unwrap();
    let request_id = Uuid::now_v7();
    let reservation = database
        .start_proxy_request(StartProxyRequest {
            request_id,
            key: &key,
            price: &price,
            input_token_ceiling: 1,
            output_token_ceiling: 1,
            protocol: "openai-responses",
            model: &model,
            request_object: "gap://in-flight-stage/request",
            upstream_account_id: None,
            model_route_id: None,
        })
        .await
        .unwrap();

    let stage_of = |rows: &[RequestView]| {
        rows.iter()
            .find(|row| row.request_id == request_id)
            .map(|row| {
                (
                    row.status_code,
                    row.error_code.clone(),
                    row.in_flight_stage.clone(),
                )
            })
    };
    let admitted = database.list_requests(key.key_id, 20).await.unwrap();
    assert_eq!(stage_of(&admitted), Some((None, None, None)));

    for (tenant_id, key_id, reservation_id) in [
        (Uuid::now_v7(), key.key_id, reservation.id),
        (key.tenant_id, Uuid::now_v7(), reservation.id),
        (key.tenant_id, key.key_id, Uuid::now_v7()),
    ] {
        database
            .record_proxy_in_flight_stage(
                request_id,
                tenant_id,
                key_id,
                reservation_id,
                "upstream_response_headers",
                None,
            )
            .await
            .unwrap();
    }
    database
        .record_proxy_in_flight_stage(
            Uuid::now_v7(),
            key.tenant_id,
            key.key_id,
            reservation.id,
            "upstream_response_headers",
            None,
        )
        .await
        .unwrap();
    let untouched: Option<String> =
        sqlx::query_scalar("SELECT in_flight_stage FROM request_records WHERE id = $1")
            .bind(request_id.to_string())
            .fetch_one(&database.pool)
            .await
            .unwrap();
    assert_eq!(untouched, None);

    if matches!(database.backend, DatabaseBackend::PostgreSql) {
        let request_id_bind = request_id.to_string();
        let created_at: i64 = sqlx::query_scalar(
            "SELECT created_at FROM request_record_locators WHERE id = $1 AND tenant_id = $2 AND key_id = $3",
        )
        .bind(&request_id_bind)
        .bind(key.tenant_id.to_string())
        .bind(key.key_id.to_string())
        .fetch_one(&database.pool)
        .await
        .unwrap();
        let mut row_lock = database.pool.begin().await.unwrap();
        let locked: i32 = sqlx::query_scalar(
            "SELECT 1 FROM request_records WHERE id = $1 AND created_at = $2 FOR NO KEY UPDATE",
        )
        .bind(&request_id_bind)
        .bind(created_at)
        .fetch_one(&mut *row_lock)
        .await
        .unwrap();
        assert_eq!(locked, 1);

        let delivery = (
            request_id,
            key.tenant_id,
            key.key_id,
            reservation.id,
            created_at,
        );
        tokio::time::timeout(
            Duration::from_secs(1),
            database.record_delivery_stages(&[delivery, delivery]),
        )
        .await
        .expect("batched delivery waited for a locked request")
        .unwrap();
        tokio::time::timeout(
            Duration::from_secs(1),
            database.record_proxy_in_flight_stage(
                request_id,
                key.tenant_id,
                key.key_id,
                reservation.id,
                "upstream_response_headers",
                Some(created_at),
            ),
        )
        .await
        .expect("progress observation waited for a locked request row")
        .unwrap();
        let skipped: Option<String> = sqlx::query_scalar(
            "SELECT in_flight_stage FROM request_records WHERE id = $1 AND created_at = $2",
        )
        .bind(&request_id_bind)
        .bind(created_at)
        .fetch_one(&database.pool)
        .await
        .unwrap();
        assert_eq!(skipped, None);
        row_lock.rollback().await.unwrap();

        // All the correct fields exist in the batch, but not in the same row.
        let mut wrong_time = delivery;
        wrong_time.4 += 1;
        let mut wrong_reservation = delivery;
        wrong_reservation.3 = Uuid::now_v7();
        database
            .record_delivery_stages(&[wrong_time, wrong_reservation])
            .await
            .unwrap();
        assert_eq!(
            stage_of(&database.list_requests(key.key_id, 20).await.unwrap()),
            Some((None, None, None))
        );
        database
            .record_delivery_stages(&[wrong_reservation, delivery, delivery])
            .await
            .unwrap();
        assert_eq!(
            stage_of(&database.list_requests(key.key_id, 20).await.unwrap()),
            Some((None, None, Some("response_delivery".to_owned())))
        );
    }

    for stage in [
        "upstream_response_headers",
        "upstream_response_body",
        "response_delivery",
    ] {
        database
            .record_proxy_in_flight_stage(
                request_id,
                key.tenant_id,
                key.key_id,
                reservation.id,
                stage,
                None,
            )
            .await
            .unwrap();
        let listed = database.list_requests(key.key_id, 20).await.unwrap();
        assert_eq!(
            stage_of(&listed),
            Some((None, None, Some(stage.to_owned()))),
            "{stage}"
        );
        let detail = database
            .request_archive_refs(key.key_id, request_id)
            .await
            .unwrap();
        assert_eq!(detail.view.status_code, None, "{stage}");
        assert_eq!(detail.view.error_code, None, "{stage}");
        assert_eq!(
            detail.view.in_flight_stage.as_deref(),
            Some(stage),
            "{stage}"
        );
        let error_code: Option<String> =
            sqlx::query_scalar("SELECT error_code FROM request_records WHERE id = $1")
                .bind(request_id.to_string())
                .fetch_one(&database.pool)
                .await
                .unwrap();
        assert_eq!(
            error_code, None,
            "{stage} must not become a settlement marker"
        );
    }
    assert!(
        database
            .record_proxy_in_flight_stage(
                request_id,
                key.tenant_id,
                key.key_id,
                reservation.id,
                "delivery_prepared",
                None,
            )
            .await
            .is_err()
    );
    // Observation jobs may complete out of order: the older body observation
    // must not move an open request backwards after delivery has begun.
    database
        .record_proxy_in_flight_stage(
            request_id,
            key.tenant_id,
            key.key_id,
            reservation.id,
            "upstream_response_body",
            None,
        )
        .await
        .unwrap();
    let unchanged: Option<String> =
        sqlx::query_scalar("SELECT in_flight_stage FROM request_records WHERE id = $1")
            .bind(request_id.to_string())
            .fetch_one(&database.pool)
            .await
            .unwrap();
    assert_eq!(unchanged.as_deref(), Some("response_delivery"));

    database
        .finish_proxy_request(FinishProxyRequest {
            terminal_cause: Some(crate::model::RequestTerminalCause::UpstreamHttpStatus),
            usage_basis: Some(crate::model::RequestUsageBasis::NotObserved),
            first_output_ms: None,
            generation_duration_ms: None,
            request_id,
            tenant_id: key.tenant_id,
            reservation: &reservation,
            input_token_ceiling: 1,
            output_token_ceiling: 1,
            requested_service_tier: None,
            status_code: 502,
            duration_ms: 1,
            usage: TokenUsage::default(),
            error_code: Some("http_502"),
            response_object: "gap://in-flight-stage/response",
            routing_session_id: None,
            routing_terminal_observed_at: None,
            conversation: None,
        })
        .await
        .unwrap();
    for stage in [
        "upstream_response_headers",
        "upstream_response_body",
        "response_delivery",
    ] {
        database
            .record_proxy_in_flight_stage(
                request_id,
                key.tenant_id,
                key.key_id,
                reservation.id,
                stage,
                None,
            )
            .await
            .unwrap();
    }
    let bind = request_id.to_string();
    let error_code: Option<String> =
        sqlx::query_scalar("SELECT error_code FROM request_records WHERE id = $1")
            .bind(&bind)
            .fetch_one(&database.pool)
            .await
            .unwrap();
    let stage: Option<String> =
        sqlx::query_scalar("SELECT in_flight_stage FROM request_records WHERE id = $1")
            .bind(&bind)
            .fetch_one(&database.pool)
            .await
            .unwrap();
    let status_code: Option<i64> =
        sqlx::query_scalar("SELECT status_code FROM request_records WHERE id = $1")
            .bind(&bind)
            .fetch_one(&database.pool)
            .await
            .unwrap();
    assert_eq!(error_code.as_deref(), Some("http_502"));
    assert_eq!(stage.as_deref(), Some("response_delivery"));
    assert_eq!(status_code, Some(502));
    database
}

async fn assert_postgres_in_flight_stage_prunes_unrelated_partitions(database: &Database) {
    let mut connection = database.pool.acquire().await.unwrap();
    for statement in [
        "CREATE TEMP TABLE request_records (id TEXT, created_at BIGINT, tenant_id TEXT, key_id TEXT, reservation_id TEXT, completed_at BIGINT, in_flight_stage TEXT) PARTITION BY RANGE (created_at)",
        "CREATE TEMP TABLE in_flight_stage_hot PARTITION OF request_records FOR VALUES FROM (1000) TO (2000)",
        "CREATE TEMP TABLE in_flight_stage_unrelated PARTITION OF request_records FOR VALUES FROM (2000) TO (3000)",
        "CREATE TEMP TABLE in_flight_stage_default PARTITION OF request_records DEFAULT",
        "INSERT INTO request_records VALUES ('request', 1500, 'tenant', 'key', 'reservation', NULL, NULL), ('request', 2500, 'tenant', 'key', 'reservation', NULL, NULL), ('request', 3500, 'tenant', 'key', 'reservation', NULL, NULL)",
    ] {
        sqlx::query(statement)
            .execute(&mut *connection)
            .await
            .unwrap();
    }
    let mut transaction = sqlx::Connection::begin(&mut *connection).await.unwrap();
    sqlx::query("SET LOCAL plan_cache_mode = force_generic_plan")
        .execute(&mut *transaction)
        .await
        .unwrap();
    let updated = sqlx::query(sqlx::AssertSqlSafe(
        Database::postgres_in_flight_stage_update_sql_for_test(1500),
    ))
    .bind("upstream_response_body")
    .bind("request")
    .bind("tenant")
    .bind("key")
    .bind("reservation")
    .execute(&mut *transaction)
    .await
    .unwrap();
    assert_eq!(updated.rows_affected(), 1);
    let touched: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM pg_locks l JOIN pg_class c ON c.oid = l.relation
         WHERE l.pid = pg_backend_pid() AND c.relnamespace = pg_my_temp_schema()
           AND (c.relname LIKE 'in_flight_stage_unrelated%' OR c.relname LIKE 'in_flight_stage_default%')",
    )
    .fetch_one(&mut *transaction)
    .await
    .unwrap();
    assert_eq!(touched, 0);
    let stages: Vec<Option<String>> =
        sqlx::query_scalar("SELECT in_flight_stage FROM request_records ORDER BY created_at")
            .fetch_all(&mut *transaction)
            .await
            .unwrap();
    assert_eq!(
        stages,
        [Some("upstream_response_body".to_owned()), None, None]
    );
    transaction.rollback().await.unwrap();
}
