use super::super::*;

const ADMISSION_SNAPSHOT_FAULTS: [(&str, &str, &str); 2] = [
    (
        "admission_snapshot_abort",
        "CREATE TRIGGER admission_snapshot_abort BEFORE INSERT ON request_records WHEN NEW.upstream_model = 'abort-model' BEGIN SELECT RAISE(ABORT, 'snapshot fault'); END",
        "abort-model",
    ),
    (
        "admission_snapshot_ignore",
        "CREATE TRIGGER admission_snapshot_ignore BEFORE INSERT ON request_records WHEN NEW.upstream_model = 'ignore-model' BEGIN SELECT RAISE(IGNORE); END",
        "ignore-model",
    ),
];

async fn assert_admission_snapshot_fault_schema(
    database: &Database,
    mode: EnforcementMode,
    phase: &str,
    installed: bool,
) {
    let actual: Vec<(String, String, String)> = sqlx::query_as(
        "SELECT name, tbl_name, sql FROM sqlite_schema
         WHERE type = 'trigger' AND name LIKE 'admission_snapshot_%'
         ORDER BY name LIMIT 3",
    )
    .fetch_all(&database.pool)
    .await
    .unwrap();
    let expected: Vec<(String, String, String)> = if installed {
        ADMISSION_SNAPSHOT_FAULTS
            .iter()
            .map(|(name, ddl, _)| {
                (
                    (*name).to_owned(),
                    "request_records".to_owned(),
                    (*ddl).to_owned(),
                )
            })
            .collect()
    } else {
        Vec::new()
    };
    assert_eq!(actual, expected, "mode={mode:?}, phase={phase}");
}

async fn forwarding_admission_state(database: &Database, key: &AuthenticatedKey) -> Vec<i64> {
    let row = sqlx::query(
        "SELECT available_micros, reserved_micros,
            (SELECT reserved_micros FROM key_budget_state WHERE key_id = $1) AS key_reserved,
            (SELECT COUNT(*) FROM usage_reservations WHERE key_id = $1) AS reservations,
            (SELECT COUNT(*) FROM request_records WHERE key_id = $1) AS requests,
            (SELECT COUNT(*) FROM request_record_locators WHERE key_id = $1) AS locators,
            (SELECT COALESCE(SUM(requests), 0) FROM rate_limit_windows WHERE key_id = $1) AS rate_requests,
            (SELECT COALESCE(SUM(tokens), 0) FROM rate_limit_windows WHERE key_id = $1) AS rate_tokens
         FROM credit_accounts WHERE id = $2",
    )
    .bind(key.key_id.to_string())
    .bind(key.account_id.to_string())
    .fetch_one(&database.pool)
    .await
    .unwrap();
    (0..8).map(|index| row.get::<i64, _>(index)).collect()
}

#[tokio::test]
async fn forwarding_admission_snapshot_commits_and_failures_roll_back_for_both_modes() {
    for mode in [EnforcementMode::Prepaid, EnforcementMode::MeteredUnlimited] {
        let directory = tempfile::tempdir().unwrap();
        let database_url = format!(
            "sqlite://{}?mode=rwc",
            directory.path().join("forwarding-admission.db").display()
        );
        let database = Database::connect(&database_url).await.unwrap();
        database.migrate().await.unwrap();
        let pepper = b"forwarding admission regression pepper";
        let issued = database
            .create_key(
                CreateKeyInput {
                    tenant_external_id: "forwarding-admission".to_owned(),
                    principal_external_id: "member".to_owned(),
                    alias: "forwarding-admission".to_owned(),
                    currency: "USD".to_owned(),
                    policy: KeyPolicy {
                        enforcement_mode: mode,
                        requests_per_minute: Some(60),
                        max_concurrency: Some(8),
                        ..KeyPolicy::default()
                    },
                    initial_balance: Decimal::TEN,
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
            .upsert_model_price("public-model", "USD", Decimal::ONE, Decimal::ONE)
            .await
            .unwrap();
        let before = forwarding_admission_state(&database, &key).await;
        let request_id = Uuid::now_v7();
        let input = |request_id| StartProxyRequest {
            request_id,
            key: &key,
            price: &price,
            input_token_ceiling: 100,
            output_token_ceiling: 100,
            protocol: "openai",
            model: "public-model",
            request_object: "gap://forwarding-admission/request",
            upstream_account_id: None,
            model_route_id: None,
        };
        let admission_started = std::time::Instant::now();
        let reservation = database
            .start_proxy_forwarding_request(input(request_id), Some("selected-upstream-model"))
            .await
            .unwrap();
        let confirmed = database.last_confirmed_write().unwrap();
        assert!(confirmed >= admission_started);
        let snapshot: (String, i64, i64) = sqlx::query_as(
            "SELECT r.upstream_model, r.created_at, l.created_at
             FROM request_records r JOIN request_record_locators l ON l.id = r.id
             WHERE r.id = $1 AND r.reservation_id = $2",
        )
        .bind(request_id.to_string())
        .bind(reservation.id.to_string())
        .fetch_one(&database.pool)
        .await
        .unwrap();
        assert_eq!(snapshot.0, "selected-upstream-model");
        assert_eq!(snapshot.1, snapshot.2);
        let admitted = forwarding_admission_state(&database, &key).await;
        let reserved = if mode == EnforcementMode::Prepaid {
            200
        } else {
            0
        };
        assert_eq!(admitted[0], before[0] - reserved);
        assert_eq!(admitted[1], before[1] + reserved);
        assert_eq!(admitted[2], before[2] + reserved);
        assert_eq!(&admitted[3..6], &[1, 1, 1]);
        assert_eq!(admitted[6], i64::from(mode == EnforcementMode::Prepaid));
        assert!(matches!(
            database
                .start_proxy_forwarding_request(input(request_id), Some("duplicate-model"))
                .await,
            Err(AppError::BadRequest(_))
        ));
        assert_eq!(forwarding_admission_state(&database, &key).await, admitted);
        assert_admission_snapshot_fault_schema(&database, mode, "before installation", false).await;
        for (_, ddl, _) in ADMISSION_SNAPSHOT_FAULTS {
            sqlx::raw_sql(ddl).execute(&database.pool).await.unwrap();
        }
        assert_admission_snapshot_fault_schema(&database, mode, "after installation", true).await;
        for (name, _, fault_model) in ADMISSION_SNAPSHOT_FAULTS {
            assert_admission_snapshot_fault_schema(&database, mode, name, true).await;
            let mut probe = database.begin_write_transaction().await.unwrap();
            let fired = sqlx::query(
                "INSERT INTO request_records (id, tenant_id, key_id, created_at, protocol, model, request_object, reservation_id, upstream_model, input_tokens, output_tokens, cost_micros) SELECT $1, tenant_id, key_id, created_at, protocol, model, request_object, reservation_id, $2, input_tokens, output_tokens, cost_micros FROM request_records WHERE id = $3 AND created_at = $4",
            )
            .bind(Uuid::now_v7().to_string())
            .bind(fault_model)
            .bind(request_id.to_string())
            .bind(snapshot.1)
            .execute(&mut *probe)
            .await;
            if fault_model == "abort-model" {
                let error = fired.unwrap_err();
                let sqlx::Error::Database(error) = error else {
                    panic!("mode={mode:?}, phase={name}: unexpected fault error {error:?}");
                };
                assert_eq!(
                    error.message(),
                    "snapshot fault",
                    "mode={mode:?}, phase={name}"
                );
            } else {
                assert_eq!(
                    fired.unwrap().rows_affected(),
                    0,
                    "mode={mode:?}, phase={name}: IGNORE must suppress the matching authoritative insert"
                );
            }
            let unchanged: String = sqlx::query_scalar(
                "SELECT upstream_model FROM request_records WHERE id = $1 AND created_at = $2",
            )
            .bind(request_id.to_string())
            .bind(snapshot.1)
            .fetch_one(&mut *probe)
            .await
            .unwrap();
            assert_eq!(unchanged, snapshot.0, "mode={mode:?}, phase={name}");
            probe.rollback().await.unwrap();
            assert!(matches!(
                database
                    .start_proxy_forwarding_request(input(Uuid::now_v7()), Some(fault_model))
                    .await,
                Err(AppError::Capacity {
                    code: "request_record_persist_failed",
                    ..
                })
            ));
            assert_eq!(forwarding_admission_state(&database, &key).await, admitted);
            assert_eq!(database.last_confirmed_write(), Some(confirmed));
            assert_admission_snapshot_fault_schema(&database, mode, name, true).await;
        }
        let mut healthy_probe = database.begin_write_transaction().await.unwrap();
        let healthy_id = Uuid::now_v7();
        let healthy = sqlx::query(
            "INSERT INTO request_records (id, tenant_id, key_id, created_at, protocol, model, request_object, reservation_id, upstream_model, input_tokens, output_tokens, cost_micros) SELECT $1, tenant_id, key_id, created_at, protocol, model, request_object, reservation_id, $2, input_tokens, output_tokens, cost_micros FROM request_records WHERE id = $3 AND created_at = $4",
        )
        .bind(healthy_id.to_string())
        .bind(&snapshot.0)
        .bind(request_id.to_string())
        .bind(snapshot.1)
        .execute(&mut *healthy_probe)
        .await.unwrap();
        assert_eq!(healthy.rows_affected(), 1);
        healthy_probe.rollback().await.unwrap();
        assert_eq!(forwarding_admission_state(&database, &key).await, admitted);
        assert_admission_snapshot_fault_schema(&database, mode, "healthy insert", true).await;
        let persisted: String = sqlx::query_scalar(
            "SELECT upstream_model FROM request_records WHERE id = $1 AND created_at = $2",
        )
        .bind(request_id.to_string())
        .bind(snapshot.1)
        .fetch_one(&database.pool)
        .await
        .unwrap();
        assert_eq!(persisted, snapshot.0);
        database.close().await;
    }
}

struct CompletedSessionRequest<'a> {
    key: &'a AuthenticatedKey,
    price: &'a ModelPrice,
    model: &'a str,
    protocol: &'a str,
    session_id: &'a str,
    model_route_id: Uuid,
    upstream_account_id: Uuid,
    status_code: i64,
    error_code: Option<&'a str>,
}

async fn insert_completed_session_request(database: &Database, input: CompletedSessionRequest<'_>) {
    let CompletedSessionRequest {
        key,
        price,
        model,
        protocol,
        session_id,
        model_route_id,
        upstream_account_id,
        status_code,
        error_code,
    } = input;
    let request_id = Uuid::now_v7();
    let reservation = database
        .start_proxy_request(StartProxyRequest {
            request_id,
            key,
            price,
            input_token_ceiling: 10,
            output_token_ceiling: 10,
            protocol,
            model,
            request_object: "gap://session-transport-avoid/request",
            upstream_account_id: Some(upstream_account_id),
            model_route_id: Some(model_route_id),
        })
        .await
        .unwrap();
    database
        .finish_proxy_request(FinishProxyRequest {
            terminal_cause: None,
            usage_basis: Some(crate::model::RequestUsageBasis::NotObserved),
            first_output_ms: None,
            generation_duration_ms: None,
            request_id,
            tenant_id: key.tenant_id,
            reservation: &reservation,
            input_token_ceiling: 10,
            output_token_ceiling: 10,
            requested_service_tier: None,
            status_code,
            duration_ms: 1,
            usage: TokenUsage::default(),
            error_code,
            response_object: "gap://session-transport-avoid/response",
            routing_session_id: Some(session_id),
            routing_terminal_observed_at: None,
            // This deliberately models deferred/skipped semantic archive.
            // Routing evidence must commit without conversation content.
            conversation: None,
        })
        .await
        .unwrap();
}

#[tokio::test]
async fn synchronous_session_terminal_evidence_is_immediate_and_route_scoped() {
    let directory = tempfile::tempdir().unwrap();
    let database_url = format!(
        "sqlite://{}?mode=rwc",
        directory
            .path()
            .join("session-transport-avoid.db")
            .display()
    );
    let database = Database::connect(&database_url).await.unwrap();
    database.migrate().await.unwrap();
    let pepper = b"session transport avoid test pepper";
    let issued = database
        .create_key(
            CreateKeyInput {
                tenant_external_id: "session-transport-avoid".to_owned(),
                principal_external_id: "member".to_owned(),
                alias: "session-transport-avoid".to_owned(),
                currency: "USD".to_owned(),
                policy: KeyPolicy {
                    enforcement_mode: EnforcementMode::MeteredUnlimited,
                    ..KeyPolicy::default()
                },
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
    let model_a = "session-transport-model-a";
    let model_b = "session-transport-model-b";
    let price_a = database
        .upsert_model_price(model_a, "USD", Decimal::ONE, Decimal::ONE)
        .await
        .unwrap();
    let price_b = database
        .upsert_model_price(model_b, "USD", Decimal::ONE, Decimal::ONE)
        .await
        .unwrap();
    let failed_account = Uuid::now_v7();
    let recovered_account = Uuid::now_v7();
    let failed_route = Uuid::now_v7();
    let recovered_route = Uuid::now_v7();
    let session_id = "explicit-session-transport-avoid";

    insert_completed_session_request(
        &database,
        CompletedSessionRequest {
            key: &key,
            price: &price_a,
            model: model_a,
            protocol: "openai-responses",
            session_id,
            model_route_id: failed_route,
            upstream_account_id: failed_account,
            status_code: 502,
            error_code: Some("upstream_transport_connection_reset"),
        },
    )
    .await;
    assert_eq!(
        database
            .latest_session_transport_route_to_avoid(&key, session_id, model_a, "openai-responses",)
            .await
            .unwrap(),
        Some((failed_route, failed_account))
    );

    // A terminal for another model or protocol cannot change this model's
    // next-request ordering.
    assert_eq!(
        database
            .latest_session_transport_route_to_avoid(&key, session_id, model_b, "openai-responses",)
            .await
            .unwrap(),
        None
    );
    assert_eq!(
        database
            .latest_session_transport_route_to_avoid(&key, session_id, model_a, "openai-chat",)
            .await
            .unwrap(),
        None
    );

    // A success in another session may heal global account health, but cannot
    // erase this session's terminal evidence.
    insert_completed_session_request(
        &database,
        CompletedSessionRequest {
            key: &key,
            price: &price_b,
            model: model_b,
            protocol: "openai-responses",
            session_id: "unrelated-successful-session",
            model_route_id: recovered_route,
            upstream_account_id: recovered_account,
            status_code: 200,
            error_code: None,
        },
    )
    .await;
    assert_eq!(
        database
            .latest_session_transport_route_to_avoid(&key, session_id, model_a, "openai-responses",)
            .await
            .unwrap(),
        Some((failed_route, failed_account))
    );

    // A newer terminal for the same session/model/protocol supersedes the
    // failed route. A non-transport 502 is intentionally not avoidance proof.
    insert_completed_session_request(
        &database,
        CompletedSessionRequest {
            key: &key,
            price: &price_a,
            model: model_a,
            protocol: "openai-responses",
            session_id,
            model_route_id: recovered_route,
            upstream_account_id: failed_account,
            status_code: 502,
            error_code: Some("upstream_invalid_response"),
        },
    )
    .await;
    assert_eq!(
        database
            .latest_session_transport_route_to_avoid(&key, session_id, model_a, "openai-responses",)
            .await
            .unwrap(),
        None
    );

    // Settlement order is not terminal order. A delayed older failure must
    // not replace a newer success that already became observable to the
    // client, even when the old row is inserted last.
    let interleaved_model = "session-transport-interleaved";
    let newer_request = Uuid::now_v7();
    let older_request = Uuid::now_v7();
    let observed_at = unix_millis();
    database
        .record_session_routing_terminal(SessionRoutingTerminalInput {
            key: &key,
            request_id: newer_request,
            explicit_session_id: session_id,
            model: interleaved_model,
            protocol: "openai-responses",
            status_code: 200,
            error_code: None,
            model_route_id: Some(recovered_route),
            upstream_account_id: Some(recovered_account),
            observed_at: observed_at + 2,
        })
        .await
        .unwrap();
    database
        .record_session_routing_terminal(SessionRoutingTerminalInput {
            key: &key,
            request_id: older_request,
            explicit_session_id: session_id,
            model: interleaved_model,
            protocol: "openai-responses",
            status_code: 502,
            error_code: Some("upstream_stream_read_error"),
            model_route_id: Some(failed_route),
            upstream_account_id: Some(failed_account),
            observed_at: observed_at + 1,
        })
        .await
        .unwrap();
    assert_eq!(
        database
            .latest_session_transport_route_to_avoid(
                &key,
                session_id,
                interleaved_model,
                "openai-responses",
            )
            .await
            .unwrap(),
        None
    );

    sqlx::query("UPDATE session_routing_terminals SET expires_at = 0")
        .execute(&database.pool)
        .await
        .unwrap();
    assert_eq!(
        database
            .delete_expired_session_routing_terminals(10)
            .await
            .unwrap(),
        5
    );
}

#[tokio::test]
async fn postgres_late_streaming_parent_atomically_reconciles_committed_child_cluster() {
    let Ok(database_url) = std::env::var("MTC_TEST_POSTGRES_URL") else {
        return;
    };
    let database = Database::connect_with_max(&database_url, 8).await.unwrap();
    database.migrate().await.unwrap();
    let unique = Uuid::now_v7();
    let pepper = b"late streaming parent reconciliation pepper";
    let model = format!("late-streaming-parent-{unique}");
    let price = database
        .upsert_model_price(&model, "USD", Decimal::ONE, Decimal::ONE)
        .await
        .unwrap();
    let tenant_external_id = format!("late-streaming-parent-{unique}");
    let issued = database
        .create_key(
            CreateKeyInput {
                tenant_external_id: tenant_external_id.clone(),
                principal_external_id: "member".to_owned(),
                alias: "late-streaming-parent".to_owned(),
                currency: "USD".to_owned(),
                policy: KeyPolicy {
                    // This fixture deliberately keeps several reservations in flight while it
                    // exercises independent reconciliation and lock-order scenarios below.
                    max_concurrency: Some(16),
                    ..KeyPolicy::default()
                },
                initial_balance: Decimal::TEN,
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
    let legacy_issued = database
        .create_key(
            CreateKeyInput {
                tenant_external_id,
                principal_external_id: "member".to_owned(),
                alias: "late-streaming-parent-legacy".to_owned(),
                currency: "USD".to_owned(),
                policy: KeyPolicy {
                    max_concurrency: Some(8),
                    ..KeyPolicy::default()
                },
                initial_balance: Decimal::TEN,
                idempotency_key: None,
            },
            pepper,
        )
        .await
        .unwrap();
    let legacy_key = database
        .authenticate_key(&legacy_issued.key, pepper)
        .await
        .unwrap();
    let foreign_issued = database
        .create_key(
            CreateKeyInput {
                tenant_external_id: format!("late-streaming-parent-foreign-{unique}"),
                principal_external_id: "member".to_owned(),
                alias: "late-streaming-parent-foreign".to_owned(),
                currency: "USD".to_owned(),
                policy: KeyPolicy {
                    max_concurrency: Some(8),
                    ..KeyPolicy::default()
                },
                initial_balance: Decimal::TEN,
                idempotency_key: None,
            },
            pepper,
        )
        .await
        .unwrap();
    let foreign_key = database
        .authenticate_key(&foreign_issued.key, pepper)
        .await
        .unwrap();
    let parent_request_id = Uuid::now_v7();
    let child_request_id = Uuid::now_v7();
    let foreign_child_request_id = Uuid::now_v7();
    let _parent_reservation = database
        .start_proxy_request(StartProxyRequest {
            request_id: parent_request_id,
            key: &key,
            price: &price,
            input_token_ceiling: 10,
            output_token_ceiling: 10,
            protocol: "openai-responses",
            model: &model,
            request_object: "objects/late-parent",
            upstream_account_id: None,
            model_route_id: None,
        })
        .await
        .unwrap();
    let child_reservation = database
        .start_proxy_request(StartProxyRequest {
            request_id: child_request_id,
            key: &key,
            price: &price,
            input_token_ceiling: 10,
            output_token_ceiling: 10,
            protocol: "openai-responses",
            model: &model,
            request_object: "objects/early-child",
            upstream_account_id: None,
            model_route_id: None,
        })
        .await
        .unwrap();
    let _foreign_child_reservation = database
        .start_proxy_request(StartProxyRequest {
            request_id: foreign_child_request_id,
            key: &foreign_key,
            price: &price,
            input_token_ceiling: 10,
            output_token_ceiling: 10,
            protocol: "openai-responses",
            model: &model,
            request_object: "objects/foreign-early-child",
            upstream_account_id: None,
            model_route_id: None,
        })
        .await
        .unwrap();

    let response_id = format!("resp-late-parent-{unique}");
    let parent_json = serde_json::json!({
        "input": [{"role": "user", "content": "parent request"}]
    });
    let parent_hints = ConversationHints::default();
    // The parent stream has yielded its response id, but its terminal writer
    // has not yet published an observation. Commit the follow-up first; do not
    // hold the parent's shared stats write gate while awaiting the child's
    // exclusive gate in this same task.
    let child_hints = ConversationHints {
        parent_turn_id: Some(response_id.clone()),
        ..ConversationHints::default()
    };
    let child_cluster = database
        .record_conversation_observation(
            &key,
            child_request_id,
            &serde_json::json!({
                "input": [{"role": "user", "content": "child request"}]
            }),
            &child_hints,
            Some("Codex"),
        )
        .await
        .unwrap();
    database
        .finish_proxy_request(FinishProxyRequest {
            terminal_cause: None,
            usage_basis: None,
            first_output_ms: None,
            generation_duration_ms: None,
            request_id: child_request_id,
            tenant_id: key.tenant_id,
            reservation: &child_reservation,
            input_token_ceiling: 10,
            output_token_ceiling: 10,
            requested_service_tier: None,
            status_code: 200,
            duration_ms: 17,
            usage: TokenUsage {
                input_tokens: 3,
                output_tokens: 2,
                ..TokenUsage::default()
            },
            error_code: None,
            response_object: "objects/early-child-response",
            routing_session_id: None,
            routing_terminal_observed_at: None,
            conversation: None,
        })
        .await
        .unwrap();
    let archive_request_id = Uuid::now_v7();
    sqlx::query(
        "INSERT INTO session_archive_unlinked_requests (tenant_id, source, external_request_id, archive_request_id, key_id, principal_id, conversation_cluster_id, source_started_at, protocol, model, status_code, duration_ms, input_tokens, output_tokens, imported_at) VALUES ($1, 'codex', $2, $3, $4, $5, $6, $7, 'openai-responses', $8, 200, 23, 5, 7, $9)",
    )
    .bind(key.tenant_id.to_string())
    .bind(format!("archive-child-{unique}"))
    .bind(archive_request_id.to_string())
    .bind(key.key_id.to_string())
    .bind(key.principal_id.to_string())
    .bind(child_cluster.to_string())
    .bind(unix_millis())
    .bind(&model)
    .bind(unix_millis())
    .execute(&database.pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO session_archive_totals (tenant_id, key_id, session_id, last_activity_at, requests, errors, input_tokens, output_tokens, duration_count, duration_sum_ms) VALUES ($1, $2, $3, $4, 1, 0, 5, 7, 1, 23)",
    )
    .bind(key.tenant_id.to_string())
    .bind(key.key_id.to_string())
    .bind(child_cluster.to_string())
    .bind(unix_millis())
    .execute(&database.pool)
    .await
    .unwrap();
    let foreign_cluster = database
        .record_conversation_observation(
            &foreign_key,
            foreign_child_request_id,
            &serde_json::json!({
                "input": [{"role": "user", "content": "foreign child request"}]
            }),
            &child_hints,
            Some("Codex"),
        )
        .await
        .unwrap();

    let unresolved_before_parent_commit: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM conversation_unresolved_explicit_parents WHERE key_id = $1 AND parent_reference = $2",
    )
    .bind(key.key_id.to_string())
    .bind(&response_id)
    .fetch_one(&database.pool)
    .await
    .unwrap();
    assert_eq!(unresolved_before_parent_commit, 1);
    let visible_child_cluster: String =
        sqlx::query_scalar("SELECT conversation_cluster_id FROM request_records WHERE id = $1")
            .bind(child_request_id.to_string())
            .fetch_one(&database.pool)
            .await
            .unwrap();
    assert_eq!(visible_child_cluster, child_cluster.to_string());

    let mut parent_transaction = database.begin_write_transaction().await.unwrap();
    database
        .record_conversation_observation_in_transaction(
            &mut parent_transaction,
            ConversationObservationInput {
                key: &key,
                request_id: parent_request_id,
                request_json: &parent_json,
                hints: &parent_hints,
                client_name: Some("Codex"),
                // Exercise the durable repair path for an already in-flight
                // terminal writer that did not preclaim the response lock.
                upstream_response_id: None,
                // A delayed terminal writer may acquire its observation clock
                // after the already-issued follow-up. Explicit response
                // identity must remain authoritative over this inversion.
                observed_at: unix_millis().saturating_add(60_000),
                attach_request_record: true,
                content_stored: false,
            },
        )
        .await
        .unwrap();
    let parent_cluster: String = sqlx::query_scalar(
        "SELECT cluster_id FROM conversation_observations WHERE request_id = $1",
    )
    .bind(parent_request_id.to_string())
    .fetch_one(&mut *parent_transaction)
    .await
    .unwrap();
    let legacy_observation_id = Uuid::now_v7();
    let legacy_request_id = Uuid::now_v7();
    sqlx::query(
        "INSERT INTO conversation_observations (id, cluster_id, request_id, key_id, atom_hashes_json, created_at, inference_version) VALUES ($1, $2, $3, $4, '{\"context_prefix_v1\":null,\"atom_count\":0}', $5, 2)",
    )
    .bind(legacy_observation_id.to_string())
    .bind(&parent_cluster)
    .bind(legacy_request_id.to_string())
    .bind(legacy_key.key_id.to_string())
    .bind(unix_millis())
    .execute(&mut *parent_transaction)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO conversation_key_clusters (key_id, cluster_id, explicit_session_id, updated_at, request_count, candidate_edge_count) VALUES ($1, $2, NULL, $3, 1, 0)",
    )
    .bind(legacy_key.key_id.to_string())
    .bind(&parent_cluster)
    .bind(unix_millis())
    .execute(&mut *parent_transaction)
    .await
    .unwrap();

    let visible_parent_observations: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM conversation_observations WHERE request_id = $1")
            .bind(parent_request_id.to_string())
            .fetch_one(&database.pool)
            .await
            .unwrap();
    assert_eq!(visible_parent_observations, 0);

    attach_conversation_upstream_response_in_transaction(
        &mut parent_transaction,
        database.backend,
        parent_request_id,
        &response_id,
    )
    .await
    .unwrap();
    parent_transaction.commit().await.unwrap();

    let memberships: Vec<String> = sqlx::query_scalar(
        "SELECT conversation_cluster_id FROM request_records WHERE id = $1 OR id = $2 ORDER BY id",
    )
    .bind(parent_request_id.to_string())
    .bind(child_request_id.to_string())
    .fetch_all(&database.pool)
    .await
    .unwrap();
    assert_eq!(memberships.len(), 2);
    assert_eq!(memberships[0], memberships[1]);
    assert_ne!(memberships[0], child_cluster.to_string());
    let reconciled: (i64, i64, i64) = sqlx::query_as(
        "SELECT (SELECT COUNT(*) FROM conversation_unresolved_explicit_parents WHERE key_id = $1 AND parent_reference = $2), (SELECT COUNT(*) FROM conversation_edges edge JOIN conversation_observations parent ON parent.id = edge.from_observation_id JOIN conversation_observations child ON child.id = edge.to_observation_id WHERE parent.request_id = $3 AND child.request_id = $4 AND edge.relation_kind = 'continues' AND edge.cluster_id = parent.cluster_id AND edge.cluster_id = child.cluster_id), (SELECT COUNT(*) FROM conversation_clusters WHERE id = $5)",
    )
    .bind(key.key_id.to_string())
    .bind(&response_id)
    .bind(parent_request_id.to_string())
    .bind(child_request_id.to_string())
    .bind(child_cluster.to_string())
    .fetch_one(&database.pool)
    .await
    .unwrap();
    assert_eq!(reconciled, (0, 1, 0));
    let canonical_cluster = &memberships[0];
    let usage_section: (String, i64, i64, i64) = sqlx::query_as(
        "SELECT fact.session_id, (SELECT COUNT(*) FROM session_usage_totals WHERE tenant_id = $1 AND key_id = $2 AND session_id = $3), (SELECT COUNT(*) FROM session_usage_totals WHERE tenant_id = $1 AND key_id = $2 AND session_id = $4), (SELECT requests FROM session_usage_totals WHERE tenant_id = $1 AND key_id = $2 AND session_id = $3)
         FROM request_stats_facts fact WHERE fact.request_id = $5",
    )
    .bind(key.tenant_id.to_string())
    .bind(key.key_id.to_string())
    .bind(canonical_cluster)
    .bind(child_cluster.to_string())
    .bind(child_request_id.to_string())
    .fetch_one(&database.pool)
    .await
    .unwrap();
    assert_eq!(usage_section, (canonical_cluster.clone(), 1, 0, 1));
    let archive_summary: (String, i64, i64, i64, i64) = sqlx::query_as(
        "SELECT conversation_cluster_id, (SELECT COUNT(*) FROM session_archive_totals WHERE tenant_id = $1 AND key_id = $2 AND session_id = $3), (SELECT COUNT(*) FROM session_archive_totals WHERE tenant_id = $1 AND key_id = $2 AND session_id = $4), (SELECT input_tokens FROM session_archive_totals WHERE tenant_id = $1 AND key_id = $2 AND session_id = $3), (SELECT output_tokens FROM session_archive_totals WHERE tenant_id = $1 AND key_id = $2 AND session_id = $3) FROM session_archive_unlinked_requests WHERE archive_request_id = $5",
    )
    .bind(key.tenant_id.to_string())
    .bind(key.key_id.to_string())
    .bind(canonical_cluster)
    .bind(child_cluster.to_string())
    .bind(archive_request_id.to_string())
    .fetch_one(&database.pool)
    .await
    .unwrap();
    assert_eq!(archive_summary, (canonical_cluster.clone(), 1, 0, 5, 7));
    let legacy_summary: (String, i64) = sqlx::query_as(
        "SELECT cluster_id, (SELECT COUNT(*) FROM conversation_key_clusters WHERE key_id = $1 AND cluster_id = $2) FROM conversation_observations WHERE id = $3",
    )
    .bind(legacy_key.key_id.to_string())
    .bind(canonical_cluster)
    .bind(legacy_observation_id.to_string())
    .fetch_one(&database.pool)
    .await
    .unwrap();
    assert_eq!(legacy_summary, (canonical_cluster.clone(), 1));

    database
        .attach_conversation_upstream_response(parent_request_id, &response_id)
        .await
        .unwrap();
    let edge_count_after_replay: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM conversation_edges edge JOIN conversation_observations parent ON parent.id = edge.from_observation_id JOIN conversation_observations child ON child.id = edge.to_observation_id WHERE parent.request_id = $1 AND child.request_id = $2",
    )
    .bind(parent_request_id.to_string())
    .bind(child_request_id.to_string())
    .fetch_one(&database.pool)
    .await
    .unwrap();
    assert_eq!(edge_count_after_replay, 1);
    let foreign_state: (i64, String) = sqlx::query_as(
        "SELECT (SELECT COUNT(*) FROM conversation_unresolved_explicit_parents WHERE key_id = $1 AND parent_reference = $2), conversation_cluster_id FROM request_records WHERE id = $3",
    )
    .bind(foreign_key.key_id.to_string())
    .bind(&response_id)
    .bind(foreign_child_request_id.to_string())
    .fetch_one(&database.pool)
    .await
    .unwrap();
    assert_eq!(foreign_state, (1, foreign_cluster.to_string()));

    // If the parent commits before the child acquires the reference lock, its
    // exact identity remains authoritative even when the parent's observation
    // clock is later than the child's.
    let reverse_parent_request_id = Uuid::now_v7();
    let reverse_child_request_id = Uuid::now_v7();
    for (request_id, object) in [
        (reverse_parent_request_id, "objects/reverse-parent"),
        (reverse_child_request_id, "objects/reverse-child"),
    ] {
        database
            .start_proxy_request(StartProxyRequest {
                request_id,
                key: &key,
                price: &price,
                input_token_ceiling: 10,
                output_token_ceiling: 10,
                protocol: "openai-responses",
                model: &model,
                request_object: object,
                upstream_account_id: None,
                model_route_id: None,
            })
            .await
            .unwrap();
    }
    let reverse_response_id = format!("resp-reverse-parent-{unique}");
    let mut reverse_parent_transaction = database.begin_write_transaction().await.unwrap();
    let reverse_parent_cluster = database
        .record_conversation_observation_in_transaction(
            &mut reverse_parent_transaction,
            ConversationObservationInput {
                key: &key,
                request_id: reverse_parent_request_id,
                request_json: &serde_json::json!({"input": "reverse parent"}),
                hints: &ConversationHints::default(),
                client_name: Some("Codex"),
                upstream_response_id: Some(&reverse_response_id),
                observed_at: unix_millis().saturating_add(120_000),
                attach_request_record: true,
                content_stored: false,
            },
        )
        .await
        .unwrap();
    attach_conversation_upstream_response_in_transaction(
        &mut reverse_parent_transaction,
        database.backend,
        reverse_parent_request_id,
        &reverse_response_id,
    )
    .await
    .unwrap();
    reverse_parent_transaction.commit().await.unwrap();
    let reverse_child_cluster = database
        .record_conversation_observation(
            &key,
            reverse_child_request_id,
            &serde_json::json!({"input": "reverse child"}),
            &ConversationHints {
                parent_turn_id: Some(reverse_response_id.clone()),
                ..ConversationHints::default()
            },
            Some("Codex"),
        )
        .await
        .unwrap();
    assert_eq!(reverse_child_cluster, reverse_parent_cluster);
    let reverse_state: (i64, i64) = sqlx::query_as(
        "SELECT (SELECT COUNT(*) FROM conversation_unresolved_explicit_parents WHERE key_id = $1 AND parent_reference = $2), (SELECT COUNT(*) FROM conversation_edges edge JOIN conversation_observations parent ON parent.id = edge.from_observation_id JOIN conversation_observations child ON child.id = edge.to_observation_id WHERE parent.request_id = $3 AND child.request_id = $4 AND edge.cluster_id = parent.cluster_id AND edge.cluster_id = child.cluster_id)",
    )
    .bind(key.key_id.to_string())
    .bind(&reverse_response_id)
    .bind(reverse_parent_request_id.to_string())
    .bind(reverse_child_request_id.to_string())
    .fetch_one(&database.pool)
    .await
    .unwrap();
    assert_eq!(reverse_state, (0, 1));

    // Generic parent_turn_id references can name a declared turn rather than
    // a Responses response id. Publishing that turn must fire reconciliation.
    let turn_child_request_id = Uuid::now_v7();
    let turn_parent_request_id = Uuid::now_v7();
    for (request_id, object) in [
        (turn_child_request_id, "objects/turn-child"),
        (turn_parent_request_id, "objects/turn-parent"),
    ] {
        database
            .start_proxy_request(StartProxyRequest {
                request_id,
                key: &key,
                price: &price,
                input_token_ceiling: 10,
                output_token_ceiling: 10,
                protocol: "openai-responses",
                model: &model,
                request_object: object,
                upstream_account_id: None,
                model_route_id: None,
            })
            .await
            .unwrap();
    }
    let declared_turn_id = format!("turn-late-parent-{unique}");
    let turn_child_cluster = database
        .record_conversation_observation(
            &key,
            turn_child_request_id,
            &serde_json::json!({"input": "turn child"}),
            &ConversationHints {
                parent_turn_id: Some(declared_turn_id.clone()),
                ..ConversationHints::default()
            },
            Some("Codex"),
        )
        .await
        .unwrap();
    let turn_parent_cluster = database
        .record_conversation_observation(
            &key,
            turn_parent_request_id,
            &serde_json::json!({"input": "turn parent"}),
            &ConversationHints {
                turn_id: Some(declared_turn_id.clone()),
                ..ConversationHints::default()
            },
            Some("Codex"),
        )
        .await
        .unwrap();
    assert_ne!(turn_child_cluster, turn_parent_cluster);
    let turn_state: (String, String, i64, i64) = sqlx::query_as(
        "SELECT child.cluster_id, parent.cluster_id, (SELECT COUNT(*) FROM conversation_unresolved_explicit_parents WHERE key_id = $1 AND parent_reference = $2), (SELECT COUNT(*) FROM conversation_edges edge WHERE edge.from_observation_id = parent.id AND edge.to_observation_id = child.id AND edge.cluster_id = parent.cluster_id AND edge.cluster_id = child.cluster_id) FROM conversation_observations child JOIN conversation_observations parent ON parent.request_id = $3 WHERE child.request_id = $4",
    )
    .bind(key.key_id.to_string())
    .bind(&declared_turn_id)
    .bind(turn_parent_request_id.to_string())
    .bind(turn_child_request_id.to_string())
    .fetch_one(&database.pool)
    .await
    .unwrap();
    assert_eq!(turn_state.0, turn_state.1);
    assert_eq!((turn_state.2, turn_state.3), (0, 1));

    // All references known to one terminal transaction must be locked in one
    // global order. Otherwise P(turn=Z,response=A) and C(parent=A,turn=Z)
    // acquire opposite locks across record and attach and deadlock.
    let ordered_parent_request_id = Uuid::now_v7();
    let ordered_child_request_id = Uuid::now_v7();
    for (request_id, object) in [
        (ordered_parent_request_id, "objects/ordered-parent"),
        (ordered_child_request_id, "objects/ordered-child"),
    ] {
        database
            .start_proxy_request(StartProxyRequest {
                request_id,
                key: &key,
                price: &price,
                input_token_ceiling: 10,
                output_token_ceiling: 10,
                protocol: "openai-responses",
                model: &model,
                request_object: object,
                upstream_account_id: None,
                model_route_id: None,
            })
            .await
            .unwrap();
    }
    let ordered_response_id = format!("a-ordered-response-{unique}");
    let ordered_turn_id = format!("z-ordered-turn-{unique}");
    let ordered_parent_json = serde_json::json!({"input": "ordered parent"});
    let ordered_child_json = serde_json::json!({"input": "ordered child"});
    let ordered_parent_hints = ConversationHints {
        turn_id: Some(ordered_turn_id.clone()),
        ..ConversationHints::default()
    };
    let ordered_child_hints = ConversationHints {
        parent_turn_id: Some(ordered_response_id.clone()),
        turn_id: Some(ordered_turn_id.clone()),
        ..ConversationHints::default()
    };
    let mut ordered_parent_transaction = database.begin_write_transaction().await.unwrap();
    let ordered_parent_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *ordered_parent_transaction)
        .await
        .unwrap();
    let ordered_parent_cluster = database
        .record_conversation_observation_in_transaction(
            &mut ordered_parent_transaction,
            ConversationObservationInput {
                key: &key,
                request_id: ordered_parent_request_id,
                request_json: &ordered_parent_json,
                hints: &ordered_parent_hints,
                client_name: Some("Codex"),
                upstream_response_id: Some(&ordered_response_id),
                observed_at: unix_millis(),
                attach_request_record: true,
                content_stored: false,
            },
        )
        .await
        .unwrap();
    let ordered_child_database = database.clone();
    let ordered_child_key = key.clone();
    let (ordered_child_pid_sender, ordered_child_pid_receiver) = tokio::sync::oneshot::channel();
    let ordered_child = tokio::spawn(async move {
        let mut transaction = ordered_child_database
            .begin_write_transaction()
            .await
            .unwrap();
        let backend_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *transaction)
            .await
            .unwrap();
        ordered_child_pid_sender.send(backend_pid).unwrap();
        let cluster = ordered_child_database
            .record_conversation_observation_in_transaction(
                &mut transaction,
                ConversationObservationInput {
                    key: &ordered_child_key,
                    request_id: ordered_child_request_id,
                    request_json: &ordered_child_json,
                    hints: &ordered_child_hints,
                    client_name: Some("Codex"),
                    upstream_response_id: None,
                    observed_at: unix_millis(),
                    attach_request_record: true,
                    content_stored: false,
                },
            )
            .await
            .unwrap();
        transaction.commit().await.unwrap();
        cluster
    });
    let ordered_child_pid = ordered_child_pid_receiver.await.unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            let blocked_by_parent: bool = sqlx::query_scalar(
                "SELECT EXISTS (SELECT 1 FROM pg_stat_activity activity JOIN pg_locks advisory ON advisory.pid = activity.pid WHERE activity.pid = $1 AND activity.state = 'active' AND activity.wait_event_type = 'Lock' AND activity.wait_event = 'advisory' AND advisory.locktype = 'advisory' AND NOT advisory.granted AND $2 = ANY(pg_blocking_pids(activity.pid)))",
            )
            .bind(ordered_child_pid)
            .bind(ordered_parent_pid)
            .fetch_one(&database.pool)
            .await
            .unwrap();
            if blocked_by_parent {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("child did not wait on the parent's ordered conversation reference locks");
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        attach_conversation_upstream_response_in_transaction(
            &mut ordered_parent_transaction,
            database.backend,
            ordered_parent_request_id,
            &ordered_response_id,
        )
        .await
        .unwrap();
        ordered_parent_transaction.commit().await.unwrap();
    })
    .await
    .expect("parent attach deadlocked after record acquired conversation references");
    let ordered_child_cluster =
        tokio::time::timeout(std::time::Duration::from_secs(10), ordered_child)
            .await
            .expect("child did not resume after parent commit")
            .unwrap();
    assert_eq!(ordered_parent_cluster, ordered_child_cluster);
    let ordered_state: (String, String, i64) = sqlx::query_as(
        "SELECT parent.conversation_cluster_id, child.conversation_cluster_id, (SELECT COUNT(*) FROM conversation_unresolved_explicit_parents WHERE key_id = $1 AND parent_reference = $2) FROM request_records parent JOIN request_records child ON child.id = $3 WHERE parent.id = $4",
    )
    .bind(key.key_id.to_string())
    .bind(&ordered_response_id)
    .bind(ordered_child_request_id.to_string())
    .bind(ordered_parent_request_id.to_string())
    .fetch_one(&database.pool)
    .await
    .unwrap();
    assert_eq!(ordered_state.0, ordered_state.1);
    assert_eq!(ordered_state.2, 0);

    // A response-only observation can later attach that response and reconcile descendants. It
    // must take the statistics advisory lock before its response-reference lock, just like a turn
    // observation, or the two paths can each hold one advisory lock while waiting for the other.
    let response_only_request_id = Uuid::now_v7();
    let response_child_request_id = Uuid::now_v7();
    for (request_id, object) in [
        (response_only_request_id, "objects/response-only-parent"),
        (response_child_request_id, "objects/response-only-child"),
    ] {
        database
            .start_proxy_request(StartProxyRequest {
                request_id,
                key: &key,
                price: &price,
                input_token_ceiling: 10,
                output_token_ceiling: 10,
                protocol: "openai-responses",
                model: &model,
                request_object: object,
                upstream_account_id: None,
                model_route_id: None,
            })
            .await
            .unwrap();
    }
    let response_only_id = format!("response-only-{unique}");
    let response_turn_id = format!("response-child-turn-{unique}");
    let response_database = database.clone();
    let response_key = key.clone();
    let response_id_for_writer = response_only_id.clone();
    let (response_pid_sender, response_pid_receiver) = tokio::sync::oneshot::channel();
    let (response_recorded_sender, response_recorded_receiver) = tokio::sync::oneshot::channel();
    let (attach_sender, attach_receiver) = tokio::sync::oneshot::channel();
    let response_writer = tokio::spawn(async move {
        let mut transaction = response_database.begin_write_transaction().await.unwrap();
        let backend_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *transaction)
            .await
            .unwrap();
        response_pid_sender.send(backend_pid).unwrap();
        let response_json = serde_json::json!({"input": "response-only parent"});
        let response_hints = ConversationHints::default();
        let cluster = response_database
            .record_conversation_observation_in_transaction(
                &mut transaction,
                ConversationObservationInput {
                    key: &response_key,
                    request_id: response_only_request_id,
                    request_json: &response_json,
                    hints: &response_hints,
                    client_name: Some("Codex"),
                    upstream_response_id: Some(&response_id_for_writer),
                    observed_at: unix_millis(),
                    attach_request_record: true,
                    content_stored: false,
                },
            )
            .await
            .unwrap();
        response_recorded_sender.send(()).unwrap();
        attach_receiver.await.unwrap();
        attach_conversation_upstream_response_in_transaction(
            &mut transaction,
            response_database.backend,
            response_only_request_id,
            &response_id_for_writer,
        )
        .await
        .unwrap();
        transaction.commit().await.unwrap();
        cluster
    });
    let response_pid = response_pid_receiver.await.unwrap();
    response_recorded_receiver.await.unwrap();

    let child_database = database.clone();
    let child_key = key.clone();
    let response_id_for_child = response_only_id.clone();
    let (child_pid_sender, child_pid_receiver) = tokio::sync::oneshot::channel();
    let child_writer = tokio::spawn(async move {
        let mut transaction = child_database.begin_write_transaction().await.unwrap();
        let backend_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *transaction)
            .await
            .unwrap();
        child_pid_sender.send(backend_pid).unwrap();
        let child_json = serde_json::json!({"input": "response-only child"});
        let child_hints = ConversationHints {
            parent_turn_id: Some(response_id_for_child),
            turn_id: Some(response_turn_id),
            ..ConversationHints::default()
        };
        let cluster = child_database
            .record_conversation_observation_in_transaction(
                &mut transaction,
                ConversationObservationInput {
                    key: &child_key,
                    request_id: response_child_request_id,
                    request_json: &child_json,
                    hints: &child_hints,
                    client_name: Some("Codex"),
                    upstream_response_id: None,
                    observed_at: unix_millis(),
                    attach_request_record: true,
                    content_stored: false,
                },
            )
            .await
            .unwrap();
        transaction.commit().await.unwrap();
        cluster
    });
    let child_pid = child_pid_receiver.await.unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            let waits_for_response_writer: bool = sqlx::query_scalar(
                "SELECT EXISTS (SELECT 1 FROM pg_stat_activity activity WHERE activity.pid = $1 AND activity.state = 'active' AND activity.wait_event_type = 'Lock' AND activity.wait_event = 'advisory' AND $2 = ANY(pg_blocking_pids(activity.pid)))",
            )
            .bind(child_pid)
            .bind(response_pid)
            .fetch_one(&database.pool)
            .await
            .unwrap();
            if waits_for_response_writer {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("turn observation did not serialize behind the response-only reference ownership");
    attach_sender.send(()).unwrap();
    let response_cluster =
        tokio::time::timeout(std::time::Duration::from_secs(10), response_writer)
            .await
            .expect("response-only attach deadlocked after taking statistics advisory first")
            .unwrap();
    let child_cluster = tokio::time::timeout(std::time::Duration::from_secs(10), child_writer)
        .await
        .expect("turn observation did not resume after response-only attach committed")
        .unwrap();
    assert_eq!(response_cluster, child_cluster);
}

async fn wait_for_postgres_blocker(
    database: &Database,
    blocked_pid: i32,
    blocking_pid: i32,
    message: &'static str,
) {
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            let blocked: bool = sqlx::query_scalar(
                "SELECT EXISTS (SELECT 1 FROM pg_stat_activity activity WHERE activity.pid = $1 AND activity.state = 'active' AND activity.wait_event_type = 'Lock' AND $2 = ANY(pg_blocking_pids(activity.pid)))",
            )
            .bind(blocked_pid)
            .bind(blocking_pid)
            .fetch_one(&database.pool)
            .await
            .unwrap();
            if blocked {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect(message);
}

#[tokio::test]
async fn postgres_online_stats_writers_share_stats_lock_before_session_and_budget_locks() {
    let Ok(database_url) = std::env::var("MTC_TEST_POSTGRES_URL") else {
        return;
    };
    let fixture = crate::db::test_support::PostgresTestDatabase::create(&database_url).await;
    let database_url = fixture.url().to_owned();
    let admin = sqlx::PgPool::connect(&database_url).await.unwrap();
    let schema = format!("online_stats_lock_{}", Uuid::now_v7().simple());
    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE SCHEMA {schema}")))
        .execute(&admin)
        .await
        .unwrap();
    let mut isolated_url = url::Url::parse(&database_url).unwrap();
    isolated_url
        .query_pairs_mut()
        .append_pair("options", &format!("-csearch_path={schema}"));
    let database_url = isolated_url.to_string();
    let database = Database::connect_with_max(&database_url, 8).await.unwrap();
    database.migrate().await.unwrap();
    let actual_schema: String = sqlx::query_scalar("SELECT CAST(current_schema() AS TEXT)")
        .fetch_one(&database.pool)
        .await
        .unwrap();
    assert_eq!(actual_schema, schema);
    let unique = Uuid::now_v7();
    let pepper = b"online stats_write shared lock ordering pepper";
    let model = format!("online-stats_write-lock-{unique}");
    let price = database
        .upsert_model_price(&model, "USD", Decimal::ONE, Decimal::ONE)
        .await
        .unwrap();
    let issued = database
        .create_key(
            CreateKeyInput {
                tenant_external_id: format!("online-stats_write-lock-{unique}"),
                principal_external_id: "member".to_owned(),
                alias: "online-stats_write-lock".to_owned(),
                currency: "USD".to_owned(),
                policy: KeyPolicy {
                    max_concurrency: Some(16),
                    ..KeyPolicy::default()
                },
                initial_balance: Decimal::TEN,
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

    for contender_kind in ["turn", "response", "completed-fact"] {
        let session_id = format!("stats_write-lock-{contender_kind}-{unique}");
        let pending_request_id = Uuid::now_v7();
        let contender_request_id = Uuid::now_v7();
        let pending_reservation = database
            .start_proxy_request(StartProxyRequest {
                request_id: pending_request_id,
                key: &key,
                price: &price,
                input_token_ceiling: 10,
                output_token_ceiling: 10,
                protocol: "openai-responses",
                model: &model,
                request_object: "objects/pending-explicit-session",
                upstream_account_id: None,
                model_route_id: None,
            })
            .await
            .unwrap();
        let contender_reservation = database
            .start_proxy_request(StartProxyRequest {
                request_id: contender_request_id,
                key: &key,
                price: &price,
                input_token_ceiling: 10,
                output_token_ceiling: 10,
                protocol: "openai-responses",
                model: &model,
                request_object: "objects/stats_write-contender",
                upstream_account_id: None,
                model_route_id: None,
            })
            .await
            .unwrap();
        if contender_kind == "completed-fact" {
            database
                .finish_proxy_request(FinishProxyRequest {
                    terminal_cause: None,
                    usage_basis: Some(crate::model::RequestUsageBasis::NotObserved),
                    first_output_ms: None,
                    generation_duration_ms: None,
                    request_id: contender_request_id,
                    tenant_id: key.tenant_id,
                    reservation: &contender_reservation,
                    input_token_ceiling: 10,
                    output_token_ceiling: 10,
                    requested_service_tier: None,
                    status_code: 200,
                    duration_ms: 1,
                    usage: TokenUsage::default(),
                    error_code: None,
                    response_object: "objects/completed-fact-response",
                    routing_session_id: None,
                    routing_terminal_observed_at: None,
                    conversation: None,
                })
                .await
                .unwrap();
        }

        let pause_lock = Uuid::now_v7().as_u128() as i64;
        let suffix = Uuid::now_v7().simple().to_string();
        let function_name = format!("mtc_pause_pending_write_{suffix}");
        let trigger_name = format!("mtc_pause_pending_write_trigger_{suffix}");
        let function = format!(
            "CREATE FUNCTION {function_name}() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF NEW.request_id = '{}' THEN PERFORM pg_advisory_xact_lock({pause_lock}); END IF; RETURN NEW; END $$",
            pending_request_id
        );
        sqlx::query(sqlx::AssertSqlSafe(function))
            .execute(&database.pool)
            .await
            .unwrap();
        let trigger = format!(
            "CREATE TRIGGER {trigger_name} AFTER INSERT ON conversation_observations FOR EACH ROW EXECUTE FUNCTION {function_name}()"
        );
        sqlx::query(sqlx::AssertSqlSafe(trigger))
            .execute(&database.pool)
            .await
            .unwrap();

        let pause_gate =
            crate::db::test_support::connect_verified_archive_worker(&database_url, 1).await;
        let pause_gate_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&pause_gate.pool)
            .await
            .unwrap();
        sqlx::query("SELECT pg_advisory_lock($1)")
            .bind(pause_lock)
            .execute(&pause_gate.pool)
            .await
            .unwrap();

        let pending_database =
            crate::db::test_support::connect_verified_archive_worker(&database_url, 1).await;
        let pending_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&pending_database.pool)
            .await
            .unwrap();
        let pending_key = key.clone();
        let pending_session_id = session_id.clone();
        let mut pending_task = tokio::spawn(async move {
            let request_json = serde_json::json!({"input": "pending explicit session"});
            let hints = ConversationHints {
                session_id: Some(pending_session_id),
                ..ConversationHints::default()
            };
            pending_database
                .finish_proxy_request_deferred(FinishProxyRequest {
                    terminal_cause: None,
                    usage_basis: Some(crate::model::RequestUsageBasis::NotObserved),
                    first_output_ms: None,
                    generation_duration_ms: None,
                    request_id: pending_request_id,
                    tenant_id: pending_key.tenant_id,
                    reservation: &pending_reservation,
                    input_token_ceiling: 10,
                    output_token_ceiling: 10,
                    requested_service_tier: None,
                    status_code: 200,
                    duration_ms: 1,
                    usage: TokenUsage::default(),
                    error_code: None,
                    response_object: "objects/pending-explicit-session-response",
                    routing_session_id: None,
                    routing_terminal_observed_at: None,
                    conversation: Some(ProxyConversationInput {
                        key: &pending_key,
                        request_json: &request_json,
                        hints: &hints,
                        client_name: Some("Codex"),
                        upstream_response_id: None,
                    }),
                })
                .await?;
            let observations: i64 = sqlx::query_scalar(
                "SELECT COUNT(*) FROM conversation_observations WHERE request_id = $1",
            )
            .bind(pending_request_id.to_string())
            .fetch_one(&pending_database.pool)
            .await?;
            assert_eq!(observations, 0, "settlement only enqueues the session body");
            let terminal_owner = Uuid::now_v7();
            assert!(
                pending_database
                    .claim_terminal_stats_write_tasks(terminal_owner, 1)
                    .await?
                    .contains(&pending_request_id)
            );
            assert!(
                pending_database
                    .write_claimed_terminal_stats_task(terminal_owner, pending_request_id)
                    .await?
            );
            let owner = Uuid::now_v7();
            let tasks = pending_database
                .claim_conversation_archive_tasks(owner, 1)
                .await?;
            assert_eq!(tasks[0].request_id, pending_request_id);
            let session = crate::conversation::session_body_from_documents(
                &request_json,
                &serde_json::json!({}),
            );
            let (atoms, nodes) = session.into_prefix();
            assert!(
                pending_database
                    .prepare_session_body_archive(owner, pending_request_id, atoms, &nodes, &[])
                    .await?
            );
            pending_database
                .archive_claimed_conversation_task(owner, pending_request_id)
                .await
        });
        tokio::select! {
            result = &mut pending_task => panic!(
                "{contender_kind}: deferred projector exited before the post-session pause: {result:?}"
            ),
            () = wait_for_postgres_blocker(
                &database,
                pending_pid,
                pause_gate_pid,
                "deferred conversation projector did not reach the post-session pause",
            ) => {}
        }

        let contender_database =
            crate::db::test_support::connect_verified_archive_worker(&database_url, 1).await;
        let contender_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&contender_database.pool)
            .await
            .unwrap();
        let contender_key = key.clone();
        let contender_session_id = session_id.clone();
        let contender_kind = contender_kind.to_owned();
        let contender_task = tokio::spawn(async move {
            let mut transaction = contender_database.begin_write_transaction().await?;
            let request_json = serde_json::json!({"input": "stats_write contender"});
            let hints = ConversationHints {
                session_id: Some(contender_session_id),
                turn_id: (contender_kind == "turn").then(|| "turn-contender".to_owned()),
                ..ConversationHints::default()
            };
            let upstream_response_id =
                (contender_kind == "response").then_some("response-contender");
            contender_database
                .record_conversation_observation_in_transaction(
                    &mut transaction,
                    ConversationObservationInput {
                        key: &contender_key,
                        request_id: contender_request_id,
                        request_json: &request_json,
                        hints: &hints,
                        client_name: Some("Codex"),
                        upstream_response_id,
                        observed_at: unix_millis(),
                        attach_request_record: true,
                        content_stored: false,
                    },
                )
                .await?;
            transaction.commit().await?;
            Ok::<(), AppError>(())
        });
        wait_for_postgres_blocker(
            &database,
            contender_pid,
            pending_pid,
            "stats_write contender did not wait on the pending explicit session",
        )
        .await;

        let unlocked: bool = sqlx::query_scalar("SELECT pg_advisory_unlock($1)")
            .bind(pause_lock)
            .fetch_one(&pause_gate.pool)
            .await
            .unwrap();
        assert!(unlocked);
        let (pending_result, contender_result) =
            tokio::time::timeout(std::time::Duration::from_secs(10), async {
                tokio::join!(pending_task, contender_task)
            })
            .await
            .expect("online stats_write writers exceeded the deadline or returned 55P03");
        assert!(
            pending_result
                .expect("deferred conversation task panicked")
                .expect("deferred conversation projector returned 40P01 or 55P03")
        );
        contender_result
            .expect("stats_write contender task panicked")
            .expect("stats_write contender returned 40P01 or 55P03");

        let drop_trigger = format!("DROP TRIGGER {trigger_name} ON conversation_observations");
        sqlx::query(sqlx::AssertSqlSafe(drop_trigger))
            .execute(&database.pool)
            .await
            .unwrap();
        let drop_function = format!("DROP FUNCTION {function_name}()");
        sqlx::query(sqlx::AssertSqlSafe(drop_function))
            .execute(&database.pool)
            .await
            .unwrap();
    }

    // Reproduce the key_budget_state -> stats / stats -> key_budget_state inversion directly.
    // Shared online ownership lets the key holder re-enter the cohort and release the row; an
    // exclusive online stats lock would deadlock these two transactions.
    let mut key_first = database.begin_write_transaction().await.unwrap();
    let key_first_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *key_first)
        .await
        .unwrap();
    sqlx::query("UPDATE key_budget_state SET updated_at = updated_at WHERE key_id = $1")
        .bind(key.key_id.to_string())
        .execute(&mut *key_first)
        .await
        .unwrap();

    let stats_first_database =
        crate::db::test_support::connect_verified_archive_worker(&database_url, 1).await;
    let stats_first_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&stats_first_database.pool)
        .await
        .unwrap();
    let key_id = key.key_id.to_string();
    let stats_first = tokio::spawn(async move {
        let mut transaction = stats_first_database.begin_write_transaction().await?;
        lock_request_stats_writer_in_transaction(&mut transaction).await?;
        sqlx::query("UPDATE key_budget_state SET updated_at = updated_at WHERE key_id = $1")
            .bind(key_id)
            .execute(&mut *transaction)
            .await?;
        transaction.commit().await?;
        Ok::<(), AppError>(())
    });
    wait_for_postgres_blocker(
        &database,
        stats_first_pid,
        key_first_pid,
        "stats-first transaction did not wait on key_budget_state",
    )
    .await;
    lock_request_stats_writer_in_transaction(&mut key_first)
        .await
        .expect("key-first writer returned 40P01 or 55P03 while joining shared stats ownership");
    key_first.commit().await.unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(10), stats_first)
        .await
        .expect("key-budget/stats writers exceeded the deadline or returned 55P03")
        .expect("stats-first task panicked")
        .expect("stats-first writer returned 40P01 or 55P03");
    database.close().await;
    sqlx::query(sqlx::AssertSqlSafe(format!("DROP SCHEMA {schema} CASCADE")))
        .execute(&admin)
        .await
        .unwrap();
    admin.close().await;
    fixture.cleanup().await;
}

#[tokio::test]
async fn postgres_archive_queue_reconciles_child_stored_before_parent() {
    let Ok(database_url) = std::env::var("MTC_TEST_POSTGRES_URL") else {
        return;
    };
    // Parent reconciliation takes a database-wide stats lock, even for distinct tenants.
    let isolated = crate::db::test_support::PostgresTestDatabase::create(&database_url).await;
    let database = Database::connect_with_max(isolated.url(), 8).await.unwrap();
    database.migrate().await.unwrap();
    let unique = Uuid::now_v7();
    let pepper = b"outbox late parent reconciliation pepper";
    let issued = database
        .create_key(
            CreateKeyInput {
                tenant_external_id: format!("outbox-late-parent-{unique}"),
                principal_external_id: "member".to_owned(),
                alias: "outbox-late-parent".to_owned(),
                currency: "USD".to_owned(),
                policy: KeyPolicy {
                    enforcement_mode: EnforcementMode::MeteredUnlimited,
                    max_concurrency: Some(4),
                    ..KeyPolicy::default()
                },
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
    let model = format!("outbox-late-parent-{unique}");
    let price = database
        .upsert_model_price(&model, "USD", Decimal::ONE, Decimal::ONE)
        .await
        .unwrap();
    let parent_request_id = Uuid::now_v7();
    let child_request_id = Uuid::now_v7();
    let parent_reservation = database
        .start_proxy_request(StartProxyRequest {
            request_id: parent_request_id,
            key: &key,
            price: &price,
            input_token_ceiling: 2,
            output_token_ceiling: 2,
            protocol: "openai-responses",
            model: &model,
            request_object: "objects/outbox-parent",
            upstream_account_id: None,
            model_route_id: None,
        })
        .await
        .unwrap();
    let child_reservation = database
        .start_proxy_request(StartProxyRequest {
            request_id: child_request_id,
            key: &key,
            price: &price,
            input_token_ceiling: 2,
            output_token_ceiling: 2,
            protocol: "openai-responses",
            model: &model,
            request_object: "objects/outbox-child",
            upstream_account_id: None,
            model_route_id: None,
        })
        .await
        .unwrap();
    let response_id = format!("resp-outbox-parent-{unique}");
    let parent_json = serde_json::json!({"input": "outbox parent"});
    let child_json = serde_json::json!({"input": "outbox child"});
    let parent_hints = ConversationHints::default();
    let child_hints = ConversationHints {
        parent_turn_id: Some(response_id.clone()),
        ..ConversationHints::default()
    };
    database
        .finish_proxy_request(FinishProxyRequest {
            terminal_cause: None,
            usage_basis: None,
            first_output_ms: None,
            generation_duration_ms: None,
            request_id: parent_request_id,
            tenant_id: key.tenant_id,
            reservation: &parent_reservation,
            input_token_ceiling: 2,
            output_token_ceiling: 2,
            requested_service_tier: None,
            status_code: 200,
            duration_ms: 5,
            usage: TokenUsage::default(),
            error_code: None,
            response_object: "objects/outbox-parent-response",
            routing_session_id: None,
            routing_terminal_observed_at: None,
            conversation: Some(ProxyConversationInput {
                key: &key,
                request_json: &parent_json,
                hints: &parent_hints,
                client_name: Some("Codex"),
                upstream_response_id: Some(&response_id),
            }),
        })
        .await
        .unwrap();
    database
        .finish_proxy_request(FinishProxyRequest {
            terminal_cause: None,
            usage_basis: None,
            first_output_ms: None,
            generation_duration_ms: None,
            request_id: child_request_id,
            tenant_id: key.tenant_id,
            reservation: &child_reservation,
            input_token_ceiling: 2,
            output_token_ceiling: 2,
            requested_service_tier: None,
            status_code: 200,
            duration_ms: 5,
            usage: TokenUsage::default(),
            error_code: None,
            response_object: "objects/outbox-child-response",
            routing_session_id: None,
            routing_terminal_observed_at: None,
            conversation: Some(ProxyConversationInput {
                key: &key,
                request_json: &child_json,
                hints: &child_hints,
                client_name: Some("Codex"),
                upstream_response_id: None,
            }),
        })
        .await
        .unwrap();

    let projector = Uuid::now_v7();
    let tasks = database
        .claim_conversation_archive_tasks(projector, 32)
        .await
        .unwrap();
    assert!(
        tasks
            .iter()
            .any(|task| task.request_id == parent_request_id)
    );
    assert!(tasks.iter().any(|task| task.request_id == child_request_id));
    for (request_id, document) in [
        (parent_request_id, &parent_json),
        (child_request_id, &child_json),
    ] {
        let (atoms, nodes) =
            crate::conversation::session_body_from_documents(document, &serde_json::json!({}))
                .into_prefix();
        assert!(
            database
                .prepare_session_body_archive(projector, request_id, atoms, &nodes, &[])
                .await
                .unwrap()
        );
    }
    assert!(
        database
            .archive_claimed_conversation_task(projector, child_request_id)
            .await
            .unwrap()
    );
    let child_cluster_before_parent: String =
        sqlx::query_scalar("SELECT conversation_cluster_id FROM request_records WHERE id = $1")
            .bind(child_request_id.to_string())
            .fetch_one(&database.pool)
            .await
            .unwrap();
    let unresolved_before_parent: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM conversation_unresolved_explicit_parents WHERE key_id = $1 AND parent_reference = $2",
    )
    .bind(key.key_id.to_string())
    .bind(&response_id)
    .fetch_one(&database.pool)
    .await
    .unwrap();
    assert_eq!(unresolved_before_parent, 1);
    assert!(
        database
            .archive_claimed_conversation_task(projector, parent_request_id)
            .await
            .unwrap()
    );
    let projected_state: (String, String, i64, i64) = sqlx::query_as(
        "SELECT parent.conversation_cluster_id, child.conversation_cluster_id, (SELECT COUNT(*) FROM conversation_unresolved_explicit_parents WHERE key_id = $1 AND parent_reference = $2), (SELECT COUNT(*) FROM conversation_clusters WHERE id = $3) FROM request_records parent JOIN request_records child ON child.id = $4 WHERE parent.id = $5",
    )
    .bind(key.key_id.to_string())
    .bind(&response_id)
    .bind(&child_cluster_before_parent)
    .bind(child_request_id.to_string())
    .bind(parent_request_id.to_string())
    .fetch_one(&database.pool)
    .await
    .unwrap();
    assert_eq!(projected_state.0, projected_state.1);
    assert_eq!((projected_state.2, projected_state.3), (0, 0));
    database.close().await;
    isolated.cleanup().await;
}

#[tokio::test]
async fn buffered_settlement_enqueues_while_conversation_content_is_locked() {
    let Ok(database_url) = std::env::var("MTC_TEST_POSTGRES_URL") else {
        return;
    };
    let database = Database::connect_with_max(&database_url, 8).await.unwrap();
    database.migrate().await.unwrap();
    let unique = Uuid::now_v7();
    let pepper = b"buffered conversation budget lock pepper";
    let issued = database
        .create_key(
            CreateKeyInput {
                tenant_external_id: format!("buffered-conversation-{unique}"),
                principal_external_id: "member".to_owned(),
                alias: "buffered-conversation".to_owned(),
                currency: "USD".to_owned(),
                policy: KeyPolicy::default(),
                initial_balance: Decimal::TEN,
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
    let model = format!("buffered-conversation-{unique}");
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
            input_token_ceiling: 10,
            output_token_ceiling: 10,
            protocol: "openai",
            model: &model,
            request_object: "objects/blake3/buffered-conversation-request",
            upstream_account_id: None,
            model_route_id: None,
        })
        .await
        .unwrap();
    let request_json = serde_json::json!({"messages": [{
        "role": "user", "content": format!("buffered-content-{unique}")
    }]});
    let atom = extract_atoms(&request_json).remove(0);
    let mut blocker = database.begin_write_transaction().await.unwrap();
    sqlx::query(
        "INSERT INTO semantic_atoms (tenant_id, content_hash, instance_hash, role, kind, content_json, created_at) VALUES ($1, $2, $3, $4, $5, $6, $7)",
    )
    .bind(key.tenant_id.to_string())
    .bind(&atom.content_hash)
    .bind(&atom.instance_hash)
    .bind(&atom.role)
    .bind(&atom.kind)
    .bind(serde_json::to_string(&atom.content).unwrap())
    .bind(unix_millis())
    .execute(&mut *blocker)
    .await
    .unwrap();
    let (response_presealed, release_response_preseal) =
        crate::response_archive_spool::pause_next_request_preseal_for_test(request_id);
    let finish_database = database.clone();
    let mut finish = tokio::spawn(async move {
        use crate::response_archive_spool::{BufferedArchive, BufferedArchivePurpose};
        let body = bytes::Bytes::from_static(b"buffered response");
        let archive = BufferedArchive::new(
            ArchiveSpoolIdentity {
                request_id,
                tenant_id: key.tenant_id,
                reservation_id: reservation.id,
            },
            BufferedArchivePurpose::Response,
            &body,
            pepper,
            false,
        )
        .unwrap();
        let hints = ConversationHints {
            session_id: Some(format!("buffered-session-{unique}")),
            ..ConversationHints::default()
        };
        finish_database
            .finish_proxy_request_with_buffered_archive_and_upstream_attribution(
                FinishProxyRequest {
                    terminal_cause: None,
                    usage_basis: None,
                    first_output_ms: None,
                    generation_duration_ms: None,
                    request_id,
                    tenant_id: key.tenant_id,
                    reservation: &reservation,
                    input_token_ceiling: 10,
                    output_token_ceiling: 10,
                    requested_service_tier: None,
                    status_code: 200,
                    duration_ms: 1,
                    usage: TokenUsage::default(),
                    error_code: None,
                    response_object: "objects/blake3/buffered-conversation-response",
                    routing_session_id: None,
                    routing_terminal_observed_at: None,
                    conversation: Some(ProxyConversationInput {
                        key: &key,
                        request_json: &request_json,
                        hints: &hints,
                        client_name: None,
                        upstream_response_id: None,
                    }),
                },
                &archive,
                ProxyRequestUpstreamAttribution::KeepSelected,
            )
            .await
    });
    tokio::time::timeout(std::time::Duration::from_secs(5), response_presealed)
        .await
        .expect("response ciphertext must be prepared before the terminal transaction")
        .unwrap();
    let (preseal_budget, _) = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        database.spool_transaction(),
    )
    .await
    .expect("response pre-sealing must not hold the archive budget")
    .unwrap();
    preseal_budget.rollback().await.unwrap();
    release_response_preseal.send(()).unwrap();
    let terminal = tokio::time::timeout(std::time::Duration::from_secs(15), &mut finish).await;
    if terminal.is_err() {
        finish.abort();
        let _ = finish.await;
    }
    let budget = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        database.spool_transaction(),
    )
    .await;
    let budget_available = match budget {
        Ok(Ok((transaction, _))) => {
            transaction.rollback().await.unwrap();
            true
        }
        _ => false,
    };
    blocker.rollback().await.unwrap();
    assert!(
        budget_available,
        "settlement releases the archive budget while content remains locked"
    );
    assert!(matches!(
        terminal.unwrap().unwrap().unwrap(),
        FinishProxyRequestResult::Finished { .. }
    ));
    let queued: (i64, i64, i64) = sqlx::query_as(
        "SELECT (SELECT COUNT(*) FROM conversation_projection_outbox WHERE request_id = $1 AND projected_at IS NULL AND lease_owner = 'terminal-v118'), (SELECT COUNT(*) FROM conversation_semantic_payloads WHERE request_id = $1), (SELECT COUNT(*) FROM conversation_observations WHERE request_id = $1)",
    )
    .bind(request_id.to_string())
    .fetch_one(&database.pool)
    .await
    .unwrap();
    assert_eq!(queued, (1, 0, 0));
}

#[tokio::test]
async fn lifecycle_deadline_converges_pending_proxy_request_idempotently() {
    let directory = tempfile::tempdir().unwrap();
    let database_url = format!(
        "sqlite://{}?mode=rwc",
        directory
            .path()
            .join("proxy-lifecycle-deadline.db")
            .display()
    );
    let database = Database::connect(&database_url).await.unwrap();
    database.migrate().await.unwrap();
    let pepper = b"proxy lifecycle deadline test pepper value";
    let issued = database
        .create_key(
            CreateKeyInput {
                tenant_external_id: "proxy-lifecycle-deadline".to_owned(),
                principal_external_id: "member".to_owned(),
                alias: "proxy-lifecycle-deadline".to_owned(),
                currency: "USD".to_owned(),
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
        .upsert_model_price(
            "proxy-lifecycle-deadline",
            "USD",
            Decimal::ONE,
            Decimal::ONE,
        )
        .await
        .unwrap();
    let request_id = Uuid::now_v7();
    let reservation = database
        .start_proxy_request(StartProxyRequest {
            request_id,
            key: &key,
            price: &price,
            input_token_ceiling: 7,
            output_token_ceiling: 11,
            protocol: "openai",
            model: "proxy-lifecycle-deadline",
            request_object: "gap://proxy-lifecycle-deadline/request",
            upstream_account_id: None,
            model_route_id: None,
        })
        .await
        .unwrap();

    assert!(matches!(
        database
            .expire_proxy_lifecycle_deadline(request_id, key.tenant_id, &reservation, 1_230)
            .await
            .unwrap(),
        FinishProxyRequestResult::Finished {
            usage_invalid: false,
            ..
        }
    ));
    assert!(matches!(
        database
            .expire_proxy_lifecycle_deadline(request_id, key.tenant_id, &reservation, 1_240)
            .await
            .unwrap(),
        FinishProxyRequestResult::AlreadyFinished {
            status_code: 504,
            ..
        }
    ));
    let terminal = sqlx::query(
        "SELECT status_code, error_code, input_tokens, output_tokens FROM request_records WHERE id = $1",
    )
    .bind(request_id.to_string())
    .fetch_one(&database.pool)
    .await
    .unwrap();
    assert_eq!(terminal.get::<i64, _>("status_code"), 504);
    assert_eq!(
        terminal.get::<String, _>("error_code"),
        "request_lifecycle_timeout"
    );
    assert_eq!(terminal.get::<i64, _>("input_tokens"), 0);
    assert_eq!(terminal.get::<i64, _>("output_tokens"), 0);

    let delivered_request_id = Uuid::now_v7();
    let delivered_reservation = database
        .start_proxy_request(StartProxyRequest {
            request_id: delivered_request_id,
            key: &key,
            price: &price,
            input_token_ceiling: 7,
            output_token_ceiling: 11,
            protocol: "openai",
            model: "proxy-lifecycle-deadline",
            request_object: "gap://proxy-lifecycle-deadline/delivered-request",
            upstream_account_id: None,
            model_route_id: None,
        })
        .await
        .unwrap();
    database
        .prepare_proxy_delivery(
            delivered_request_id,
            key.tenant_id,
            &delivered_reservation,
            7,
            11,
            None,
        )
        .await
        .unwrap();
    database
        .mark_proxy_delivery_started(delivered_request_id, key.tenant_id, &delivered_reservation)
        .await
        .unwrap();
    assert!(matches!(
        database
            .expire_proxy_lifecycle_deadline(
                delivered_request_id,
                key.tenant_id,
                &delivered_reservation,
                1_230,
            )
            .await
            .unwrap(),
        FinishProxyRequestResult::Finished {
            usage_invalid: false,
            ..
        }
    ));
    let delivered_terminal = sqlx::query(
        "SELECT status_code, error_code, input_tokens, output_tokens FROM request_records WHERE id = $1",
    )
    .bind(delivered_request_id.to_string())
    .fetch_one(&database.pool)
    .await
    .unwrap();
    assert_eq!(delivered_terminal.get::<i64, _>("status_code"), 504);
    assert_eq!(
        delivered_terminal.get::<String, _>("error_code"),
        "request_lifecycle_timeout"
    );
    assert_eq!(delivered_terminal.get::<i64, _>("input_tokens"), 0);
    assert_eq!(delivered_terminal.get::<i64, _>("output_tokens"), 0);
}

#[tokio::test]
async fn concurrent_proxy_starts_serialize_in_sqlite() {
    use std::sync::atomic::Ordering;

    let directory = tempfile::tempdir().unwrap();
    let database_url = format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("proxy-start-race.db").display()
    );
    let database = Database::connect_with_max(&database_url, 8).await.unwrap();
    database.migrate().await.unwrap();
    let pepper = b"proxy start race test pepper value";
    let issued = database
        .create_key(
            CreateKeyInput {
                tenant_external_id: "proxy-start-race".to_owned(),
                principal_external_id: "member".to_owned(),
                alias: "proxy-start-race".to_owned(),
                currency: "USD".to_owned(),
                policy: KeyPolicy {
                    requests_per_minute: Some(100_000),
                    tokens_per_minute: Some(100_000_000),
                    max_concurrency: Some(32),
                    ..KeyPolicy::default()
                },
                initial_balance: Decimal::from(1_000),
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
        .upsert_model_price("start-race-model", "USD", Decimal::ONE, Decimal::ONE)
        .await
        .unwrap();
    // Open every real pool connection before starting the lock race. Holding
    // all checkouts at once prevents warming the same connection eight times.
    let width = database.pool.options().get_max_connections() as usize;
    let connections =
        futures_util::future::try_join_all((0..width).map(|_| database.pool.acquire()))
            .await
            .unwrap();
    for mut connection in connections {
        connection.return_to_pool().await;
    }
    let writer = database.begin_write_transaction().await.unwrap();
    let barrier = std::sync::Arc::new(tokio::sync::Barrier::new(16));
    let mut tasks = Vec::new();
    for _ in 0..16 {
        let database = database.clone();
        let key = key.clone();
        let price = price.clone();
        let barrier = barrier.clone();
        tasks.push(tokio::spawn(async move {
            let request_id = Uuid::now_v7();
            barrier.wait().await;
            database
                .start_proxy_request(StartProxyRequest {
                    request_id,
                    key: &key,
                    price: &price,
                    input_token_ceiling: 100,
                    output_token_ceiling: 100,
                    protocol: "openai",
                    model: "start-race-model",
                    request_object: "objects/blake3/start-race-request",
                    upstream_account_id: None,
                    model_route_id: None,
                })
                .await
        }));
    }
    // One slot holds the writer. Observe seven concurrent BEGINs and nine
    // queued checkouts, then release before awaiting any admission.
    let pool = database.pool.diagnostics();
    let contended = tokio::time::timeout(database.pool.options().get_acquire_timeout(), async {
        while tasks.iter().all(|task| !task.is_finished()) {
            let beginning = pool.begin_inflight.load(Ordering::Relaxed);
            if beginning == width - 1 && beginning + pool.snapshot().0 == tasks.len() {
                return true;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        false
    })
    .await;
    writer.commit().await.unwrap();
    for result in futures_util::future::join_all(tasks).await {
        result.unwrap().unwrap();
    }
    assert!(
        contended.expect("SQLite contenders did not reach BEGIN within the pool budget"),
        "an admission completed before the competing writer released"
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM usage_reservations")
            .fetch_one(&database.pool)
            .await
            .unwrap(),
        16
    );
}

async fn archive_queued_lifecycle_body(
    database: &Database,
    request_id: Uuid,
    request: &serde_json::Value,
) {
    let row = sqlx::query(
        "SELECT o.observed_at, r.completed_at, o.request_json, (SELECT COUNT(*) FROM conversation_semantic_payloads WHERE request_id = o.request_id) AS payloads, (SELECT COUNT(*) FROM conversation_observations WHERE request_id = o.request_id) AS observations FROM conversation_projection_outbox o JOIN request_records r ON r.id = o.request_id WHERE o.request_id = $1 AND o.projected_at IS NULL",
    )
    .bind(request_id.to_string())
    .fetch_one(&database.pool)
    .await
    .unwrap();
    assert_eq!(
        row.get::<i64, _>("observed_at"),
        row.get::<i64, _>("completed_at")
    );
    assert_eq!(row.get::<i64, _>("observations"), 0);
    assert_eq!(row.get::<i64, _>("payloads"), 0);
    let queued_request: serde_json::Value =
        serde_json::from_str(&row.get::<String, _>("request_json")).unwrap();
    assert_eq!(
        queued_request,
        serde_json::json!({}),
        "SQL outbox must not retain dialogue text"
    );
    let owner = Uuid::now_v7();
    let tasks = database
        .claim_conversation_archive_tasks(owner, 32)
        .await
        .unwrap();
    assert!(tasks.iter().any(|task| task.request_id == request_id));
    let body = crate::conversation::session_body_from_documents(request, &serde_json::json!({}));
    let (atoms, nodes) = body.into_prefix();
    assert!(
        database
            .prepare_session_body_archive(owner, request_id, atoms, &nodes, &[])
            .await
            .unwrap()
    );
    assert!(
        database
            .archive_claimed_conversation_task(owner, request_id)
            .await
            .unwrap()
    );
    assert!(
        !database
            .archive_claimed_conversation_task(owner, request_id)
            .await
            .unwrap()
    );
    let leaf: String = sqlx::query_scalar(
        "SELECT leaf_node_hash FROM conversation_observations WHERE request_id = $1",
    )
    .bind(request_id.to_string())
    .fetch_one(&database.pool)
    .await
    .unwrap();
    assert_eq!(leaf, nodes.last().unwrap().node_hash);
}

#[tokio::test]
async fn proxy_lifecycle_is_atomic_fault_safe_and_exactly_replayable() {
    let directory = tempfile::tempdir().unwrap();
    let database_url = format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("proxy-lifecycle-atomic.db").display()
    );
    let database = Database::connect_with_max(&database_url, 4).await.unwrap();
    database.migrate().await.unwrap();
    let pepper = b"proxy lifecycle atomic test pepper value";
    let issued = database
        .create_key(
            CreateKeyInput {
                tenant_external_id: "proxy-atomic".to_owned(),
                principal_external_id: "member".to_owned(),
                alias: "proxy-atomic".to_owned(),
                currency: "USD".to_owned(),
                policy: KeyPolicy {
                    tokens_per_minute: Some(100_000),
                    max_concurrency: Some(8),
                    ..KeyPolicy::default()
                },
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
    let price = database
        .upsert_model_price("atomic-model", "USD", Decimal::ONE, Decimal::ONE)
        .await
        .unwrap();
    let request_id = Uuid::now_v7();
    let request_digest = "a".repeat(64);
    let staging_request = format!("staging://blake3/{request_digest}");
    let archived_request = format!("staging/proxy/{request_id}/request.bin");
    let reservation = database
        .start_proxy_request(StartProxyRequest {
            request_id,
            key: &key,
            price: &price,
            input_token_ceiling: 100,
            output_token_ceiling: 100,
            protocol: "openai",
            model: "atomic-model",
            request_object: &staging_request,
            upstream_account_id: None,
            model_route_id: None,
        })
        .await
        .unwrap();
    assert_eq!(
        database
            .attach_proxy_request_archive(
                request_id,
                key.tenant_id,
                reservation.id,
                &staging_request,
                &archived_request,
            )
            .await
            .unwrap(),
        AttachProxyArchiveResult::Attached
    );
    assert_eq!(
        database
            .attach_proxy_request_archive(
                request_id,
                key.tenant_id,
                reservation.id,
                &staging_request,
                &archived_request,
            )
            .await
            .unwrap(),
        AttachProxyArchiveResult::AlreadyAttached
    );
    assert_eq!(
        sqlx::query_scalar::<_, String>("SELECT status FROM usage_reservations WHERE id = $1")
            .bind(reservation.id.to_string())
            .fetch_one(&database.pool)
            .await
            .unwrap(),
        "reserved"
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT COUNT(*) FROM conversation_observations WHERE request_id = $1"
        )
        .bind(request_id.to_string())
        .fetch_one(&database.pool)
        .await
        .unwrap(),
        0,
        "lineage must not exist before the terminal transaction"
    );

    assert!(matches!(
        database
            .start_proxy_request(StartProxyRequest {
                request_id,
                key: &key,
                price: &price,
                input_token_ceiling: 100,
                output_token_ceiling: 100,
                protocol: "openai",
                model: "atomic-model",
                request_object: "objects/blake3/duplicate",
                upstream_account_id: None,
                model_route_id: None,
            })
            .await,
        Err(AppError::BadRequest(_))
    ));
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM usage_reservations")
            .fetch_one(&database.pool)
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT COUNT(*) FROM usage_reservations WHERE key_id = $1 AND status = 'reserved'"
        )
        .bind(key.key_id.to_string())
        .fetch_one(&database.pool)
        .await
        .unwrap(),
        1
    );

    // Test-only SQL safety boundary: `request_id` is a typed UUID generated in this test and its
    // Display representation cannot contain SQL syntax. SQLite does not allow a bind parameter
    // in a persisted trigger definition.
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "CREATE TRIGGER proxy_terminal_fault BEFORE INSERT ON request_stats_facts WHEN NEW.request_id = '{}' BEGIN SELECT RAISE(ABORT, 'proxy terminal fault'); END",
        request_id
    )))
        .execute(&database.pool)
        .await
        .unwrap();
    let request_json = serde_json::json!({
        "model": "atomic-model",
        "input": [{"role": "user", "content": "atomic terminal"}]
    });
    let hints = ConversationHints {
        session_id: Some("atomic-session".to_owned()),
        ..ConversationHints::default()
    };
    let usage = TokenUsage {
        input_tokens: 10,
        output_tokens: 5,
        ..TokenUsage::default()
    };
    let finish = || FinishProxyRequest {
        terminal_cause: None,
        usage_basis: None,
        first_output_ms: None,
        generation_duration_ms: None,
        request_id,
        tenant_id: key.tenant_id,
        reservation: &reservation,
        input_token_ceiling: 100,
        output_token_ceiling: 100,
        requested_service_tier: None,
        status_code: 200,
        duration_ms: 12,
        usage: usage.clone(),
        error_code: None,
        response_object: "objects/blake3/atomic-response",
        routing_session_id: None,
        routing_terminal_observed_at: None,
        conversation: Some(ProxyConversationInput {
            key: &key,
            request_json: &request_json,
            hints: &hints,
            client_name: Some("codex"),
            upstream_response_id: Some("resp-atomic"),
        }),
    };
    database
        .prepare_proxy_delivery(request_id, key.tenant_id, &reservation, 100, 100, None)
        .await
        .unwrap();
    // Preparation must be gated by all terminal owner checks, not merely a
    // caller-provided tenant/key. Invalid pending-owner attempts cannot leave
    // hidden immutable content behind even though the final transaction fails.
    for invalid_owner in 0..11 {
        let mut forged_reservation = reservation.clone();
        let mut forged_key = key.clone();
        let mut invalid = finish();
        match invalid_owner {
            0 => {
                forged_reservation.id = Uuid::now_v7();
                invalid.reservation = &forged_reservation;
            }
            1 => {
                forged_reservation.account_id = Uuid::now_v7();
                invalid.reservation = &forged_reservation;
            }
            2 => invalid.input_token_ceiling += 1,
            3 => invalid.tenant_id = Uuid::now_v7(),
            4 => {
                forged_key.key_id = Uuid::now_v7();
                invalid.conversation.as_mut().unwrap().key = &forged_key;
            }
            5 => {
                forged_key.tenant_id = Uuid::now_v7();
                invalid.conversation.as_mut().unwrap().key = &forged_key;
            }
            6 => invalid.request_id = Uuid::now_v7(),
            7 => {
                invalid.input_token_ceiling += 1;
                invalid.output_token_ceiling -= 1;
            }
            8 => invalid.requested_service_tier = Some("priority"),
            9 => {
                forged_key.principal_id = Uuid::now_v7();
                invalid.conversation.as_mut().unwrap().key = &forged_key;
            }
            10 => {
                forged_key.account_id = Uuid::now_v7();
                invalid.conversation.as_mut().unwrap().key = &forged_key;
            }
            _ => unreachable!(),
        }
        assert!(database.finish_proxy_request(invalid).await.is_err());
        let content: (i64, i64) = sqlx::query_as(
            "SELECT (SELECT COUNT(*) FROM semantic_atoms), (SELECT COUNT(*) FROM context_nodes)",
        )
        .fetch_one(&database.pool)
        .await
        .unwrap();
        assert_eq!(content, (0, 0), "invalid owner case {invalid_owner}");
    }
    assert!(database.finish_proxy_request(finish()).await.is_err());
    let rollback = sqlx::query(
            "SELECT r.status AS reservation_status, q.completed_at, q.status_code, (SELECT COUNT(*) FROM ledger_entries l WHERE l.source = r.id) AS ledger_count, (SELECT COUNT(*) FROM request_stats_facts f WHERE f.request_id = q.id) AS fact_count, (SELECT COUNT(*) FROM conversation_observations o WHERE o.request_id = q.id) AS observation_count FROM usage_reservations r JOIN request_records q ON q.reservation_id = r.id WHERE r.id = $1",
        )
        .bind(reservation.id.to_string())
        .fetch_one(&database.pool)
        .await
        .unwrap();
    assert_eq!(rollback.get::<String, _>("reservation_status"), "reserved");
    assert_eq!(rollback.get::<Option<i64>, _>("completed_at"), None);
    assert_eq!(rollback.get::<Option<i64>, _>("status_code"), None);
    for field in ["ledger_count", "fact_count", "observation_count"] {
        assert_eq!(rollback.get::<i64, _>(field), 0, "{field}");
    }
    sqlx::query("DROP TRIGGER proxy_terminal_fault")
        .execute(&database.pool)
        .await
        .unwrap();

    assert!(matches!(
        database.finish_proxy_request(finish()).await.unwrap(),
        FinishProxyRequestResult::Finished {
            usage_invalid: false,
            ..
        }
    ));
    assert!(matches!(
        database.finish_proxy_request(finish()).await.unwrap(),
        FinishProxyRequestResult::AlreadyFinished {
            status_code: 200,
            ..
        }
    ));
    archive_queued_lifecycle_body(&database, request_id, &request_json).await;
    let committed = sqlx::query(
            "SELECT r.status AS reservation_status, q.status_code, q.input_tokens, q.output_tokens, (SELECT COUNT(*) FROM ledger_entries l WHERE l.source = r.id) AS ledger_count, (SELECT COUNT(*) FROM request_stats_facts f WHERE f.request_id = q.id) AS fact_count, (SELECT COUNT(*) FROM request_daily_aggregates) AS aggregate_count, (SELECT COUNT(*) FROM request_events e WHERE e.request_id = q.id AND e.event_kind = 'finished') AS finished_events, (SELECT COUNT(*) FROM conversation_observations o WHERE o.request_id = q.id AND o.upstream_response_id = 'resp-atomic') AS observation_count FROM usage_reservations r JOIN request_records q ON q.reservation_id = r.id WHERE r.id = $1",
        )
        .bind(reservation.id.to_string())
        .fetch_one(&database.pool)
        .await
        .unwrap();
    assert_eq!(committed.get::<String, _>("reservation_status"), "settled");
    assert_eq!(committed.get::<i64, _>("status_code"), 200);
    assert_eq!(committed.get::<i64, _>("input_tokens"), 10);
    assert_eq!(committed.get::<i64, _>("output_tokens"), 5);
    for field in [
        "ledger_count",
        "fact_count",
        "aggregate_count",
        "finished_events",
        "observation_count",
    ] {
        assert_eq!(committed.get::<i64, _>(field), 1, "{field}");
    }
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT COUNT(*) FROM usage_reservations WHERE key_id = $1 AND status = 'reserved'"
        )
        .bind(key.key_id.to_string())
        .fetch_one(&database.pool)
        .await
        .unwrap(),
        0,
        "a successful terminal replay must release active concurrency exactly once"
    );

    let invalid_request_id = Uuid::now_v7();
    let invalid_reservation = database
        .start_proxy_request(StartProxyRequest {
            request_id: invalid_request_id,
            key: &key,
            price: &price,
            input_token_ceiling: 10,
            output_token_ceiling: 10,
            protocol: "openai",
            model: "atomic-model",
            request_object: "objects/blake3/invalid-usage-request",
            upstream_account_id: None,
            model_route_id: None,
        })
        .await
        .unwrap();
    assert!(matches!(
        database
            .finish_proxy_request(FinishProxyRequest {
                terminal_cause: None,
                usage_basis: None,
                first_output_ms: None,
                generation_duration_ms: None,
                request_id: invalid_request_id,
                tenant_id: key.tenant_id,
                reservation: &invalid_reservation,
                input_token_ceiling: 10,
                output_token_ceiling: 10,
                requested_service_tier: None,
                status_code: 200,
                duration_ms: 1,
                usage: TokenUsage {
                    input_tokens: 1_000_000_001,
                    output_tokens: 1,
                    ..TokenUsage::default()
                },
                error_code: None,
                response_object: "objects/blake3/untrusted-invalid-usage-response",
                routing_session_id: None,
                routing_terminal_observed_at: None,
                conversation: None,
            })
            .await
            .unwrap(),
        FinishProxyRequestResult::Finished {
            cost_micros: 0,
            usage_invalid: true
        }
    ));
    let invalid_terminal = sqlx::query(
            "SELECT status_code, error_code, input_tokens, output_tokens, cost_micros, response_object FROM request_records WHERE id = $1",
        )
        .bind(invalid_request_id.to_string())
        .fetch_one(&database.pool)
        .await
        .unwrap();
    assert_eq!(invalid_terminal.get::<i64, _>("status_code"), 502);
    assert_eq!(
        invalid_terminal.get::<String, _>("error_code"),
        "upstream_invalid_usage"
    );
    assert_eq!(invalid_terminal.get::<i64, _>("input_tokens"), 0);
    assert_eq!(invalid_terminal.get::<i64, _>("output_tokens"), 0);
    assert_eq!(invalid_terminal.get::<i64, _>("cost_micros"), 0);
    assert!(
        !invalid_terminal
            .get::<String, _>("response_object")
            .contains("untrusted-invalid-usage-response")
    );

    let expensive_price = database
        .upsert_model_price_tier(
            "full-contract-model",
            "USD",
            "default",
            Decimal::ONE,
            Decimal::ONE,
            Decimal::from(100),
            Decimal::ONE,
            false,
        )
        .await
        .unwrap();
    let delivered_request_id = Uuid::now_v7();
    let delivered_reservation = database
        .start_proxy_request(StartProxyRequest {
            request_id: delivered_request_id,
            key: &key,
            price: &expensive_price,
            input_token_ceiling: 10,
            output_token_ceiling: 2,
            protocol: "openai",
            model: "full-contract-model",
            request_object: "objects/blake3/delivered-failure-request",
            upstream_account_id: None,
            model_route_id: None,
        })
        .await
        .unwrap();
    let delivered = database
        .finish_proxy_request(FinishProxyRequest {
            terminal_cause: None,
            usage_basis: Some(crate::model::RequestUsageBasis::NotObserved),
            first_output_ms: None,
            generation_duration_ms: None,
            request_id: delivered_request_id,
            tenant_id: key.tenant_id,
            reservation: &delivered_reservation,
            input_token_ceiling: 10,
            output_token_ceiling: 2,
            requested_service_tier: None,
            status_code: 502,
            duration_ms: 1,
            usage: TokenUsage::default(),
            error_code: Some("upstream_incomplete_response"),
            response_object: "objects/blake3/delivered-failure-response",
            routing_session_id: None,
            routing_terminal_observed_at: None,
            conversation: None,
        })
        .await
        .unwrap();
    assert!(matches!(
        delivered,
        FinishProxyRequestResult::Finished {
            cost_micros,
            usage_invalid: false
        } if cost_micros == 0
    ));
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT actual_micros FROM usage_reservations WHERE id = $1")
            .bind(delivered_reservation.id.to_string())
            .fetch_one(&database.pool)
            .await
            .unwrap(),
        0,
        "an unobserved delivery failure must not promote its reservation to actual cost"
    );

    database
        .upsert_model_price_tier(
            "tier-contract-model",
            "USD",
            "default",
            Decimal::ONE,
            Decimal::ONE,
            Decimal::ONE,
            Decimal::ONE,
            false,
        )
        .await
        .unwrap();
    database
        .upsert_model_price_tier(
            "tier-contract-model",
            "USD",
            "flex",
            Decimal::from(2),
            Decimal::from(2),
            Decimal::from(2),
            Decimal::from(2),
            false,
        )
        .await
        .unwrap();
    let tiered_price = database
        .upsert_model_price_tier(
            "tier-contract-model",
            "USD",
            "priority",
            Decimal::from(100),
            Decimal::from(100),
            Decimal::from(100),
            Decimal::from(100),
            false,
        )
        .await
        .unwrap();
    let flex_request_id = Uuid::now_v7();
    let flex_reservation = database
        .start_proxy_request(StartProxyRequest {
            request_id: flex_request_id,
            key: &key,
            price: &tiered_price,
            input_token_ceiling: 10,
            output_token_ceiling: 2,
            protocol: "openai",
            model: "tier-contract-model",
            request_object: "objects/blake3/flex-delivered-request",
            upstream_account_id: None,
            model_route_id: None,
        })
        .await
        .unwrap();
    assert!(flex_reservation.reserved_micros > 24);
    assert!(matches!(
        database
            .finish_proxy_request(FinishProxyRequest {
                terminal_cause: None,
                usage_basis: Some(crate::model::RequestUsageBasis::NotObserved),
                first_output_ms: None,
                generation_duration_ms: None,
                request_id: flex_request_id,
                tenant_id: key.tenant_id,
                reservation: &flex_reservation,
                input_token_ceiling: 10,
                output_token_ceiling: 2,
                requested_service_tier: Some("flex"),
                status_code: 502,
                duration_ms: 1,
                usage: TokenUsage::default(),
                error_code: Some("upstream_incomplete_response"),
                response_object: "objects/blake3/flex-delivered-response",
                routing_session_id: None,
                routing_terminal_observed_at: None,
                conversation: None,
            })
            .await
            .unwrap(),
        FinishProxyRequestResult::Finished {
            cost_micros: 0,
            usage_invalid: false,
        }
    ));
}

#[tokio::test]
async fn concurrent_proxy_terminal_owners_settle_and_link_once() {
    let directory = tempfile::tempdir().unwrap();
    let database_url = format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("proxy-terminal-race.db").display()
    );
    let database = Database::connect_with_max(&database_url, 8).await.unwrap();
    database.migrate().await.unwrap();
    let pepper = b"proxy terminal race test pepper value";
    let issued = database
        .create_key(
            CreateKeyInput {
                tenant_external_id: "proxy-race".to_owned(),
                principal_external_id: "member".to_owned(),
                alias: "proxy-race".to_owned(),
                currency: "USD".to_owned(),
                policy: KeyPolicy {
                    tokens_per_minute: Some(100_000),
                    max_concurrency: Some(8),
                    ..KeyPolicy::default()
                },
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
    let price = database
        .upsert_model_price("race-model", "USD", Decimal::ONE, Decimal::ONE)
        .await
        .unwrap();
    let request_id = Uuid::now_v7();
    let reservation = database
        .start_proxy_request(StartProxyRequest {
            request_id,
            key: &key,
            price: &price,
            input_token_ceiling: 100,
            output_token_ceiling: 100,
            protocol: "openai",
            model: "race-model",
            request_object: "objects/blake3/race-request",
            upstream_account_id: None,
            model_route_id: None,
        })
        .await
        .unwrap();
    let barrier = std::sync::Arc::new(tokio::sync::Barrier::new(6));
    let mut tasks = Vec::new();
    let request_json = serde_json::json!({
        "model": "race-model",
        "messages": [{"role": "user", "content": "race"}]
    });
    for _ in 0..6 {
        let database = database.clone();
        let key = key.clone();
        let reservation = reservation.clone();
        let barrier = barrier.clone();
        let request_json = request_json.clone();
        tasks.push(tokio::spawn(async move {
            let hints = ConversationHints::default();
            barrier.wait().await;
            database
                .finish_proxy_request(FinishProxyRequest {
                    terminal_cause: None,
                    usage_basis: None,
                    first_output_ms: None,
                    generation_duration_ms: None,
                    request_id,
                    tenant_id: key.tenant_id,
                    reservation: &reservation,
                    input_token_ceiling: 100,
                    output_token_ceiling: 100,
                    requested_service_tier: None,
                    status_code: 200,
                    duration_ms: 1,
                    usage: TokenUsage {
                        input_tokens: 7,
                        output_tokens: 3,
                        ..TokenUsage::default()
                    },
                    error_code: None,
                    response_object: "objects/blake3/race-response",
                    routing_session_id: None,
                    routing_terminal_observed_at: None,
                    conversation: Some(ProxyConversationInput {
                        key: &key,
                        request_json: &request_json,
                        hints: &hints,
                        client_name: None,
                        upstream_response_id: Some("resp-race"),
                    }),
                })
                .await
        }));
    }
    let mut winners = 0;
    let mut replays = 0;
    for task in tasks {
        match task.await.unwrap().unwrap() {
            FinishProxyRequestResult::Finished { .. } => winners += 1,
            FinishProxyRequestResult::AlreadyFinished { .. } => replays += 1,
        }
    }
    assert_eq!(winners, 1);
    assert_eq!(replays, 5);
    archive_queued_lifecycle_body(&database, request_id, &request_json).await;
    let counts = sqlx::query(
            "SELECT (SELECT COUNT(*) FROM ledger_entries WHERE source = $1) AS ledger_count, (SELECT COUNT(*) FROM request_stats_facts WHERE request_id = $2) AS fact_count, (SELECT COUNT(*) FROM conversation_observations WHERE request_id = $3) AS observation_count, (SELECT COUNT(*) FROM request_events WHERE request_id = $4 AND event_kind = 'finished') AS event_count",
        )
        .bind(reservation.id.to_string())
        .bind(request_id.to_string())
        .bind(request_id.to_string())
        .bind(request_id.to_string())
        .fetch_one(&database.pool)
        .await
        .unwrap();
    for field in [
        "ledger_count",
        "fact_count",
        "observation_count",
        "event_count",
    ] {
        assert_eq!(counts.get::<i64, _>(field), 1, "{field}");
    }
}

#[tokio::test]
async fn terminal_upstream_attribution_uses_only_dispatched_candidates() {
    let directory = tempfile::tempdir().unwrap();
    let database_url = format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("proxy-attribution.db").display()
    );
    let database = Database::connect(&database_url).await.unwrap();
    database.migrate().await.unwrap();
    let pepper = b"proxy attribution test pepper value";
    let issued = database
        .create_key(
            CreateKeyInput {
                tenant_external_id: "proxy-attribution".to_owned(),
                principal_external_id: "member".to_owned(),
                alias: "proxy-attribution".to_owned(),
                currency: "USD".to_owned(),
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
        .upsert_model_price("proxy-attribution", "USD", Decimal::ONE, Decimal::ONE)
        .await
        .unwrap();

    let selected_account = Uuid::now_v7();
    let selected_route = Uuid::now_v7();
    let no_dispatch_request = Uuid::now_v7();
    let no_dispatch_reservation = database
        .start_proxy_forwarding_request(
            StartProxyRequest {
                request_id: no_dispatch_request,
                key: &key,
                price: &price,
                input_token_ceiling: 10,
                output_token_ceiling: 10,
                protocol: "openai",
                model: "proxy-attribution",
                request_object: "gap://proxy-attribution/no-dispatch-request",
                upstream_account_id: Some(selected_account),
                model_route_id: Some(selected_route),
            },
            Some("selected-model"),
        )
        .await
        .unwrap();
    database
        .finish_proxy_request_with_archive_staging_and_upstream_attribution(
            FinishProxyRequest {
                terminal_cause: None,
                usage_basis: None,
                first_output_ms: None,
                generation_duration_ms: None,
                request_id: no_dispatch_request,
                tenant_id: key.tenant_id,
                reservation: &no_dispatch_reservation,
                input_token_ceiling: 10,
                output_token_ceiling: 10,
                requested_service_tier: None,
                status_code: 503,
                duration_ms: 1,
                usage: TokenUsage::default(),
                error_code: Some("upstream_unavailable"),
                response_object: "gap://proxy-attribution/no-dispatch-response",
                routing_session_id: None,
                routing_terminal_observed_at: None,
                conversation: None,
            },
            None,
            ProxyRequestUpstreamAttribution::LastDispatched(None),
        )
        .await
        .unwrap();
    let no_dispatch = sqlx::query(
        "SELECT upstream_account_id, model_route_id, upstream_model FROM request_records WHERE id = $1",
    )
    .bind(no_dispatch_request.to_string())
    .fetch_one(&database.pool)
    .await
    .unwrap();
    assert_eq!(
        no_dispatch.get::<Option<String>, _>("upstream_account_id"),
        None
    );
    assert_eq!(no_dispatch.get::<Option<String>, _>("model_route_id"), None);
    assert_eq!(no_dispatch.get::<Option<String>, _>("upstream_model"), None);

    let dispatched_account = Uuid::now_v7();
    let dispatched_route = Uuid::now_v7();
    let failover_request = Uuid::now_v7();
    let failover_reservation = database
        .start_proxy_forwarding_request(
            StartProxyRequest {
                request_id: failover_request,
                key: &key,
                price: &price,
                input_token_ceiling: 10,
                output_token_ceiling: 10,
                protocol: "openai",
                model: "proxy-attribution",
                request_object: "gap://proxy-attribution/failover-request",
                upstream_account_id: Some(selected_account),
                model_route_id: Some(selected_route),
            },
            Some("standby-model"),
        )
        .await
        .unwrap();
    database
        .finish_proxy_request_with_archive_staging_and_upstream_attribution(
            FinishProxyRequest {
                terminal_cause: None,
                usage_basis: None,
                first_output_ms: None,
                generation_duration_ms: None,
                request_id: failover_request,
                tenant_id: key.tenant_id,
                reservation: &failover_reservation,
                input_token_ceiling: 10,
                output_token_ceiling: 10,
                requested_service_tier: None,
                status_code: 503,
                duration_ms: 1,
                usage: TokenUsage::default(),
                error_code: Some("upstream_connection"),
                response_object: "gap://proxy-attribution/failover-response",
                routing_session_id: None,
                routing_terminal_observed_at: None,
                conversation: None,
            },
            None,
            ProxyRequestUpstreamAttribution::LastDispatched(Some((
                dispatched_account,
                dispatched_route,
                "dispatched-model".into(),
            ))),
        )
        .await
        .unwrap();
    let failover = sqlx::query(
        "SELECT upstream_account_id, model_route_id, upstream_model FROM request_records WHERE id = $1",
    )
    .bind(failover_request.to_string())
    .fetch_one(&database.pool)
    .await
    .unwrap();
    assert_eq!(
        failover.get::<Option<String>, _>("upstream_account_id"),
        Some(dispatched_account.to_string())
    );
    assert_eq!(
        failover.get::<Option<String>, _>("model_route_id"),
        Some(dispatched_route.to_string())
    );
    assert_eq!(
        failover.get::<String, _>("upstream_model"),
        "dispatched-model"
    );
}
