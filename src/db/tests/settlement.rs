use super::super::*;
use crate::conversation::ConversationHints;
use sqlx::Connection;

#[test]
fn responses_auto_tier_alias_settles_against_the_admitted_default_contract() {
    let usage = TokenUsage {
        input_tokens: 10_008,
        output_tokens: 13,
        service_tier: Some("auto".to_owned()),
        ..TokenUsage::default()
    };

    let omitted = normalize_proxy_usage(&usage, 44_471, 4_096, None).unwrap();
    assert_eq!(omitted.service_tier, None);

    let default = normalize_proxy_usage(&usage, 44_471, 4_096, Some("default")).unwrap();
    assert_eq!(default.service_tier.as_deref(), Some("default"));

    assert!(normalize_proxy_usage(&usage, 44_471, 4_096, Some("flex")).is_err());
    let explicit_auto = normalize_proxy_usage(&usage, 44_471, 4_096, Some("auto")).unwrap();
    assert_eq!(explicit_auto.service_tier.as_deref(), Some("auto"));
}

#[tokio::test]
async fn metered_failure_releases_budget_and_concurrency_without_consuming_tpm() {
    let directory = tempfile::tempdir().unwrap();
    let database_url = format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("metered-failure.db").display()
    );
    let database = Database::connect(&database_url).await.unwrap();
    database.migrate().await.unwrap();
    let pepper = b"metered request settlement pepper over thirty-two bytes";
    let issued = database
        .create_key(
            CreateKeyInput {
                tenant_external_id: "metered-failure".to_owned(),
                principal_external_id: "member".to_owned(),
                alias: "metered-failure".to_owned(),
                currency: "USD".to_owned(),
                policy: KeyPolicy {
                    tokens_per_minute: Some(1),
                    max_concurrency: Some(1),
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
    let window_start = unix_millis() / 60_000 * 60_000;
    sqlx::query(
        "INSERT INTO rate_limit_windows (key_id, window_start, requests, tokens) VALUES ($1, $2, 0, 1)",
    )
    .bind(key.key_id.to_string())
    .bind(window_start)
    .execute(&database.pool)
    .await
    .unwrap();
    let price = database
        .upsert_generation_price("metered-model", "USD", "second", Decimal::new(25, 2))
        .await
        .unwrap();
    let request_id = Uuid::now_v7();
    let reservation = database
        .start_metered_synchronous_request(StartMeteredSynchronousRequest {
            request_id,
            key: &key,
            price: &price,
            unit_ceiling: 2,
            protocol: "audio-transcription",
            model: "metered-model",
            request_object: "metadata-only-json:{}",
            upstream_account_id: None,
            model_route_id: None,
        })
        .await
        .unwrap();
    let admitted = database.key_limit_snapshot(key.key_id).await.unwrap();
    assert_eq!(admitted.tpm.used, 1);
    assert_eq!(admitted.concurrency.active, 1);
    assert_eq!(admitted.reserved_balance, "0.5");

    database
        .finish_metered_synchronous_request(FinishMeteredSynchronousRequest {
            request_id,
            tenant_id: key.tenant_id,
            reservation: &reservation,
            unit_ceiling: 2,
            billed_units: 0,
            generation_duration_ms: Some(1_500),
            status_code: 502,
            duration_ms: 5,
            error_code: Some("upstream_failed"),
            response_object: "metadata-only-json:{}",
        })
        .await
        .unwrap();
    let settled = database.key_limit_snapshot(key.key_id).await.unwrap();
    assert_eq!(settled.tpm.used, 1);
    assert_eq!(settled.concurrency.active, 0);
    assert_eq!(settled.reserved_balance, "0");
    assert_eq!(settled.available_balance, "10");
    let request = database
        .request_archive_refs(key.key_id, request_id)
        .await
        .unwrap()
        .view;
    assert!(request.usage.tokens.is_none());
    assert_eq!(
        request.usage.generation.unwrap().billed_units,
        Some(0),
        "failed metered requests settle zero units without token fallback"
    );
}

#[tokio::test]
async fn sqlite_generation_terminal_settlement_holds_the_writer_slot_until_refund_commit() {
    let directory = tempfile::tempdir().unwrap();
    let database_url = format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("generation-settlement.db").display()
    );
    let database = Database::connect_with_max(&database_url, 4).await.unwrap();
    database.migrate().await.unwrap();
    let pepper = b"generation settlement pepper over thirty-two bytes";
    let issued = database
        .create_key(
            CreateKeyInput {
                tenant_external_id: "generation-settlement".to_owned(),
                principal_external_id: "member".to_owned(),
                alias: "generation-settlement".to_owned(),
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
    let upstream = database
        .create_upstream_account(
            CreateUpstreamAccountInput {
                tenant_external_id: "generation-settlement".to_owned(),
                name: "generation-settlement".to_owned(),
                driver: "comfyui".to_owned(),
                config: serde_json::json!({"base_url": "http://127.0.0.1:1"}),
                credential: UpstreamCredential::None,
                oauth_session_id: None,
                oauth_driver: None,
                oauth_refresh_url: None,
            },
            pepper,
        )
        .await
        .unwrap();
    let price = database
        .upsert_generation_price("generation-settlement", "USD", "job", Decimal::new(25, 2))
        .await
        .unwrap();
    let reservation = database
        .reserve_usage(&key, &price.reservation_price().unwrap(), 0, 1)
        .await
        .unwrap();
    let reservation_id = reservation.id;
    let job = database
        .create_generation_job(CreateGenerationJobInput {
            job_id: Uuid::now_v7(),
            key: key.clone(),
            upstream_account_id: upstream.id,
            reservation,
            public_model: "generation-settlement".to_owned(),
            upstream_model: "workflow-v1".to_owned(),
            driver: "comfyui".to_owned(),
            request_object: "objects/blake3/generation-settlement".to_owned(),
            estimated_units: 1,
            billing_unit: price.billing_unit.clone(),
            micros_per_unit: price.micros_per_unit,
        })
        .await
        .unwrap();
    let worker_id = "generation-settlement-worker";
    database
        .claim_generation_job(worker_id)
        .await
        .unwrap()
        .expect("queued generation");

    // The Cucumber contract verifies that Seedance receives one DELETE. Start this lower-level
    // fixture at the following boundary: upstream accepted that DELETE, but its terminal refund
    // has not been committed yet.
    let (read_tx, read_rx) = tokio::sync::oneshot::channel();
    let (release_finish_tx, release_finish_rx) = tokio::sync::oneshot::channel();
    let finish_database = database.clone();
    let job_id = job.job_id;
    let finish = tokio::spawn(async move {
        finish_database
            .finish_generation_job_before_write_for_test(
                FinishGenerationJobInput {
                    job_id,
                    worker_id,
                    status: "cancelled",
                    billed_units: 0,
                    error_code: Some("cancelled_by_user"),
                    assets: &[],
                    staged_assets: None,
                },
                async move {
                    read_tx.send(()).unwrap();
                    release_finish_rx.await.unwrap();
                },
            )
            .await
    });
    read_rx.await.unwrap();

    let mut writer_connection = database.pool.acquire().await.unwrap();
    let competing_writer = writer_connection.begin_with("BEGIN IMMEDIATE");
    tokio::pin!(competing_writer);
    assert!(
        futures_util::poll!(&mut competing_writer).is_pending(),
        "the terminal transaction must own the SQLite writer slot before its first write"
    );

    release_finish_tx.send(()).unwrap();
    assert_eq!(finish.await.unwrap().unwrap(), 0);
    let mut competing_writer = competing_writer.await.unwrap();
    sqlx::query("UPDATE generation_jobs SET updated_at = updated_at WHERE id = $1")
        .bind(job_id.to_string())
        .execute(&mut *competing_writer)
        .await
        .unwrap();
    competing_writer.commit().await.unwrap();

    let terminal = database.generation_job(key.key_id, job_id).await.unwrap();
    assert_eq!(terminal.status, "cancelled");
    assert_eq!(terminal.error_code.as_deref(), Some("cancelled_by_user"));
    assert_eq!(
        database.key_view(&key).await.unwrap().available_balance,
        "10"
    );
    let usage_entries = database
        .list_account_ledger(key.account_id, 100)
        .await
        .unwrap()
        .into_iter()
        .filter(|entry| entry.kind == "usage" && entry.source == reservation_id.to_string())
        .collect::<Vec<_>>();
    assert_eq!(usage_entries.len(), 1);
    assert_eq!(usage_entries[0].amount, "0");

    assert_eq!(
        database
            .finish_generation_job(FinishGenerationJobInput {
                job_id,
                worker_id,
                status: "cancelled",
                billed_units: 0,
                error_code: Some("cancelled_by_user"),
                assets: &[],
                staged_assets: None,
            })
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        database
            .list_account_ledger(key.account_id, 100)
            .await
            .unwrap()
            .into_iter()
            .filter(|entry| entry.kind == "usage" && entry.source == reservation_id.to_string())
            .count(),
        1,
        "an exact terminal replay must not refund twice"
    );
}

#[tokio::test]
async fn rate_window_cleanup_is_composite_keyed_and_bounded() {
    let directory = tempfile::tempdir().unwrap();
    let database_url = format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("rate-window-cleanup.db").display()
    );
    let database = Database::connect(&database_url).await.unwrap();
    database.migrate().await.unwrap();
    let old = unix_millis().saturating_sub(3 * 86_400_000);
    sqlx::query("INSERT INTO rate_limit_windows (key_id, window_start, requests, tokens) VALUES ('b', $1, 1, 1), ('a', $2, 1, 1), ('c', $3, 1, 1), ('current', $4, 1, 1)")
            .bind(old)
            .bind(old)
            .bind(old.saturating_add(1))
            .bind(unix_millis())
            .execute(&database.pool)
            .await
            .unwrap();
    assert_eq!(database.delete_expired_rate_windows(2).await.unwrap(), 2);
    let remaining =
        sqlx::query("SELECT key_id FROM rate_limit_windows ORDER BY window_start, key_id")
            .fetch_all(&database.pool)
            .await
            .unwrap()
            .into_iter()
            .map(|row| row.get::<String, _>("key_id"))
            .collect::<Vec<_>>();
    assert_eq!(remaining, vec!["c", "current"]);
}

#[tokio::test]
async fn concurrent_budget_reservations_and_settlement_replays_are_exact() {
    let directory = tempfile::tempdir().unwrap();
    let database_url = format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("budget-concurrency.db").display()
    );
    let database = Database::connect_with_max(&database_url, 8).await.unwrap();
    database.migrate().await.unwrap();
    let pepper = b"a budget test pepper longer than thirty-two bytes";
    let issued = database
        .create_key(
            CreateKeyInput {
                tenant_external_id: "budget-concurrency".to_owned(),
                principal_external_id: "member".to_owned(),
                alias: "budget-concurrency".to_owned(),
                currency: "USD".to_owned(),
                policy: KeyPolicy {
                    tokens_per_minute: Some(10_000),
                    daily_budget: Some("0.001".to_owned()),
                    weekly_budget: Some("0.001".to_owned()),
                    lifetime_budget: Some("0.001".to_owned()),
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
    let price = database
        .upsert_model_price("budget-concurrency", "USD", Decimal::ZERO, Decimal::ONE)
        .await
        .unwrap();
    let barrier = std::sync::Arc::new(tokio::sync::Barrier::new(2));
    let mut tasks = Vec::new();
    for _ in 0..2 {
        let database = database.clone();
        let key = key.clone();
        let price = price.clone();
        let barrier = barrier.clone();
        tasks.push(tokio::spawn(async move {
            barrier.wait().await;
            database.reserve_usage(&key, &price, 0, 600).await
        }));
    }
    let mut reservation = None;
    let mut rejected = 0;
    for task in tasks {
        match task.await.unwrap() {
            Ok(value) => reservation = Some(value),
            Err(AppError::LimitExceeded { .. }) => rejected += 1,
            result => panic!("unexpected reservation result: {result:?}"),
        }
    }
    assert_eq!(rejected, 1);
    let reservation = reservation.unwrap();
    let barrier = std::sync::Arc::new(tokio::sync::Barrier::new(8));
    let mut tasks = Vec::new();
    for _ in 0..8 {
        let database = database.clone();
        let reservation = reservation.clone();
        let barrier = barrier.clone();
        tasks.push(tokio::spawn(async move {
            barrier.wait().await;
            database.settle_usage(&reservation, 0, 700).await
        }));
    }
    for task in tasks {
        assert_eq!(task.await.unwrap().unwrap(), 700);
    }
    let state = sqlx::query(
        "SELECT settled_lifetime_micros, reserved_micros FROM key_budget_state WHERE key_id = $1",
    )
    .bind(issued.key_id.to_string())
    .fetch_one(&database.pool)
    .await
    .unwrap();
    assert_eq!(state.get::<i64, _>("settled_lifetime_micros"), 700);
    assert_eq!(state.get::<i64, _>("reserved_micros"), 0);
    let ledger_count: i64 = sqlx::query(
        "SELECT COUNT(*) AS count FROM ledger_entries WHERE key_id = $1 AND kind = 'usage'",
    )
    .bind(issued.key_id.to_string())
    .fetch_one(&database.pool)
    .await
    .unwrap()
    .get("count");
    assert_eq!(ledger_count, 1);
}

#[tokio::test]
async fn metered_usage_write_is_exactly_once_and_skips_prepaid_hot_rows() {
    let directory = tempfile::tempdir().unwrap();
    let database_url = format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("metered-stats_write.db").display()
    );
    let database = Database::connect(&database_url).await.unwrap();
    database.migrate().await.unwrap();
    let pepper = b"a metered stats_write test pepper longer than thirty-two bytes";
    let issued = database
        .create_key(
            CreateKeyInput {
                tenant_external_id: "metered-stats_write".to_owned(),
                principal_external_id: "member".to_owned(),
                alias: "metered-stats_write".to_owned(),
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
    database
        .grant(
            issued.account_id,
            Decimal::ONE,
            "metered-stats_write-grant",
            "metered-stats_write-grant",
        )
        .await
        .unwrap();
    let price = database
        .upsert_model_price("metered-stats_write", "USD", Decimal::ONE, Decimal::ONE)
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
            protocol: "openai",
            model: "metered-stats_write",
            request_object: "gap://metered-stats_write/request",
            upstream_account_id: None,
            model_route_id: None,
        })
        .await
        .unwrap();
    sqlx::query("DELETE FROM account_usage_state WHERE account_id = $1")
        .bind(issued.account_id.to_string())
        .execute(&database.pool)
        .await
        .unwrap();
    assert!(matches!(
        database.settle_usage(&reservation, 1, 1).await,
        Err(AppError::Conflict(_))
    ));
    let pending: (String, i64, i64) = sqlx::query_as(
        "SELECT status, (SELECT COUNT(*) FROM ledger_entries WHERE source = $1 AND kind = 'usage'),
         (SELECT COUNT(*) FROM metered_usage_projection_outbox WHERE reservation_id = $1)
         FROM usage_reservations WHERE id = $1",
    )
    .bind(reservation.id.to_string())
    .fetch_one(&database.pool)
    .await
    .unwrap();
    assert_eq!(pending, ("reserved".into(), 0, 0));
    sqlx::query("INSERT INTO account_usage_state (account_id,settled_lifetime_micros,updated_at) VALUES ($1,0,$2)")
        .bind(issued.account_id.to_string())
        .bind(unix_millis())
        .execute(&database.pool)
        .await
        .unwrap();
    let request_json = serde_json::json!({"input": [{"role": "user", "content": "metered"}]});
    let hints = ConversationHints {
        session_id: Some("metered-stats_write-session".to_owned()),
        session_name: Some("Projected session".to_owned()),
        agent_id: Some("codex-worker".to_owned()),
        task_kind: Some("background".to_owned()),
        ..ConversationHints::default()
    };
    database
        .finish_proxy_request(FinishProxyRequest {
            terminal_cause: None,
            usage_basis: None,
            first_output_ms: None,
            generation_duration_ms: None,
            request_id,
            tenant_id: key.tenant_id,
            reservation: &reservation,
            input_token_ceiling: 1,
            output_token_ceiling: 1,
            requested_service_tier: None,
            status_code: 200,
            duration_ms: 12,
            usage: TokenUsage {
                input_tokens: 1,
                output_tokens: 1,
                ..TokenUsage::default()
            },
            error_code: None,
            response_object: "gap://metered-stats_write/response",
            routing_session_id: None,
            routing_terminal_observed_at: None,
            conversation: Some(ProxyConversationInput {
                key: &key,
                request_json: &request_json,
                hints: &hints,
                client_name: None,
                upstream_response_id: None,
            }),
        })
        .await
        .unwrap();
    let reversal = database
        .reverse_grant(
            issued.account_id,
            "metered-stats_write-grant",
            "metered-stats_write-reversal",
            "metered-stats_write-reversal-before-worker",
        )
        .await
        .unwrap_err();
    assert!(matches!(reversal, AppError::BadRequest(_)));
    assert!(
        database
            .request_events_after("metered-stats_write", 0, None, 500)
            .await
            .unwrap()
            .iter()
            .all(|event| event.event_kind != "projected"),
        "the session change event must not be visible before stats_write commits"
    );

    // Project conversation first to force the cross-queue order in which the
    // session projector has already stored this fact before the metered
    // statistics projector acknowledges its own task.
    let conversation_projector = Uuid::now_v7();
    let conversation_tasks = database
        .claim_conversation_archive_tasks(conversation_projector, 32)
        .await
        .unwrap();
    assert_eq!(conversation_tasks.len(), 1);
    let atoms = crate::conversation::extract_atoms(&request_json);
    let nodes = crate::conversation::build_prefix(&atoms);
    assert!(
        database
            .prepare_session_body_archive(conversation_projector, request_id, atoms, &nodes, &[])
            .await
            .unwrap()
    );
    assert!(
        database
            .archive_claimed_conversation_task(conversation_projector, request_id)
            .await
            .unwrap()
    );
    assert!(
        !database
            .archive_claimed_conversation_task(conversation_projector, request_id)
            .await
            .unwrap(),
        "an acknowledged task must not project or publish twice"
    );
    let events = database
        .request_events_after("metered-stats_write", 0, None, 500)
        .await
        .unwrap();
    let projected = events
        .iter()
        .filter(|event| event.event_kind == "projected")
        .collect::<Vec<_>>();
    assert_eq!(projected.len(), 1);
    let projected = projected[0];
    assert_eq!(projected.request_id, request_id);
    assert_eq!(projected.status_code, Some(200));
    let context = projected.session_context.as_ref().unwrap();
    assert_eq!(context.association, RequestSessionAssociation::Confirmed);
    assert_eq!(context.session_name.as_deref(), Some("Projected session"));
    assert_eq!(context.agent_id.as_deref(), Some("codex-worker"));
    assert_eq!(context.task_kind.as_deref(), Some("background"));
    let public_event = serde_json::to_value(projected).unwrap();
    for forbidden in [
        "request_body",
        "response_body",
        "request_object",
        "response_object",
    ] {
        assert!(public_event.get(forbidden).is_none());
    }

    sqlx::query(
        "UPDATE account_usage_state SET settled_lifetime_micros = $1 WHERE account_id = $2",
    )
    .bind(i64::MAX - 1)
    .bind(issued.account_id.to_string())
    .execute(&database.pool)
    .await
    .unwrap();
    let first_owner = Uuid::now_v7();
    let projector = Uuid::now_v7();
    let tasks = database
        .claim_metered_usage_write_tasks(first_owner, 32)
        .await
        .unwrap();
    assert_eq!(tasks.len(), 1);
    assert_eq!(tasks[0].reservation_id, reservation.id);
    assert!(
        database
            .claim_metered_usage_write_tasks(projector, 32)
            .await
            .unwrap()
            .is_empty()
    );
    sqlx::query(
        "UPDATE metered_usage_projection_outbox SET lease_expires_at = 1 WHERE reservation_id = $1",
    )
    .bind(reservation.id.to_string())
    .execute(&database.pool)
    .await
    .unwrap();
    assert_eq!(
        database
            .claim_metered_usage_write_tasks(projector, 32)
            .await
            .unwrap(),
        tasks
    );
    assert!(
        !database
            .apply_claimed_metered_usage_task(first_owner, reservation.id)
            .await
            .unwrap()
    );
    let overflow = database
        .apply_claimed_metered_usage_task(projector, reservation.id)
        .await
        .unwrap_err();
    assert!(matches!(overflow, AppError::Conflict(_)));
    let overflow_state: (i64, String, i64) = sqlx::query_as(
        "SELECT
            (SELECT settled_lifetime_micros FROM account_usage_state WHERE account_id = $1),
            (SELECT typeof(settled_lifetime_micros) FROM account_usage_state WHERE account_id = $2),
            (SELECT COUNT(*) FROM metered_usage_projection_outbox WHERE reservation_id = $3 AND projected_at IS NULL)",
    )
    .bind(issued.account_id.to_string())
    .bind(issued.account_id.to_string())
    .bind(reservation.id.to_string())
    .fetch_one(&database.pool)
    .await
    .unwrap();
    assert_eq!(overflow_state, (i64::MAX - 1, "integer".to_owned(), 1));
    sqlx::query("UPDATE account_usage_state SET settled_lifetime_micros = 0 WHERE account_id = $1")
        .bind(issued.account_id.to_string())
        .execute(&database.pool)
        .await
        .unwrap();
    assert!(
        database
            .apply_claimed_metered_usage_task(projector, reservation.id)
            .await
            .unwrap()
    );
    assert!(
        !database
            .apply_claimed_metered_usage_task(projector, reservation.id)
            .await
            .unwrap()
    );
    assert!(
        database
            .claim_metered_usage_write_tasks(Uuid::now_v7(), 32)
            .await
            .unwrap()
            .is_empty()
    );

    let stats_write: (i64, i64, i64, i64, i64, i64, i64, i64, i64) = sqlx::query_as(
        "SELECT
            (SELECT COUNT(*) FROM metered_usage_projection_outbox WHERE reservation_id = $1 AND projected_at IS NOT NULL),
            (SELECT COALESCE(SUM(requests), 0) FROM usage_daily_aggregates WHERE key_id = $2),
            (SELECT COALESCE(SUM(requests), 0) FROM request_daily_aggregates WHERE key_id = $3),
            (SELECT COALESCE(SUM(requests), 0) FROM usage_analysis_hourly WHERE key_id = $4 AND source_kind = 'request'),
            (SELECT COALESCE(SUM(requests), 0) FROM usage_analysis_daily WHERE key_id = $5 AND source_kind = 'request'),
            (SELECT COALESCE(SUM(requests), 0) FROM session_usage_totals WHERE key_id = $6),
            (SELECT settled_lifetime_micros FROM key_budget_state WHERE key_id = $7),
            (SELECT settled_lifetime_micros FROM account_usage_state WHERE account_id = $8),
            (SELECT available_micros FROM credit_accounts WHERE id = $9)",
    )
    .bind(reservation.id.to_string())
    .bind(key.key_id.to_string())
    .bind(key.key_id.to_string())
    .bind(key.key_id.to_string())
    .bind(key.key_id.to_string())
    .bind(key.key_id.to_string())
    .bind(key.key_id.to_string())
    .bind(issued.account_id.to_string())
    .bind(issued.account_id.to_string())
    .fetch_one(&database.pool)
    .await
    .unwrap();
    assert_eq!(stats_write, (1, 1, 1, 1, 1, 1, 0, 2, 2_000_000));
}

#[tokio::test]
async fn maintenance_releases_old_unlinked_reservations() {
    let directory = tempfile::tempdir().unwrap();
    let database_url = format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("orphan-reservation.db").display()
    );
    let database = Database::connect(&database_url).await.unwrap();
    database.migrate().await.unwrap();
    let pepper = b"a downstream key pepper longer than thirty-two bytes";
    let issued = database
        .create_key(
            CreateKeyInput {
                tenant_external_id: "tenant".to_owned(),
                principal_external_id: "member".to_owned(),
                alias: "orphan-test".to_owned(),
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
        .upsert_model_price("orphan-model", "USD", Decimal::ZERO, Decimal::ONE)
        .await
        .unwrap();
    let reservation = database
        .reserve_usage(&key, &price, 0, 1_000)
        .await
        .unwrap();
    assert_eq!(reservation.reserved_micros, 1_000);
    let reserved_account =
        sqlx::query("SELECT available_micros, reserved_micros FROM credit_accounts WHERE id = $1")
            .bind(issued.account_id.to_string())
            .fetch_one(&database.pool)
            .await
            .unwrap();
    assert_eq!(reserved_account.get::<i64, _>("available_micros"), 999_000);
    assert_eq!(reserved_account.get::<i64, _>("reserved_micros"), 1_000);
    sqlx::query("UPDATE usage_reservations SET created_at = $1 WHERE id = $2")
        .bind(unix_millis().saturating_sub(31 * 60 * 1_000))
        .bind(reservation.id.to_string())
        .execute(&database.pool)
        .await
        .unwrap();

    assert_eq!(
        database.release_orphaned_reservations(100).await.unwrap(),
        1
    );
    let reservation_row =
        sqlx::query("SELECT status, actual_micros FROM usage_reservations WHERE id = $1")
            .bind(reservation.id.to_string())
            .fetch_one(&database.pool)
            .await
            .unwrap();
    assert_eq!(reservation_row.get::<String, _>("status"), "settled");
    assert_eq!(reservation_row.get::<i64, _>("actual_micros"), 0);
    let account_row =
        sqlx::query("SELECT available_micros, reserved_micros FROM credit_accounts WHERE id = $1")
            .bind(issued.account_id.to_string())
            .fetch_one(&database.pool)
            .await
            .unwrap();
    assert_eq!(account_row.get::<i64, _>("available_micros"), 1_000_000);
    assert_eq!(account_row.get::<i64, _>("reserved_micros"), 0);

    let linked_reservation = database
        .reserve_usage(&key, &price, 0, 1_000)
        .await
        .unwrap();
    let linked_request_id = Uuid::now_v7();
    database
        .record_request_started(NewRequest {
            request_id: linked_request_id,
            key_id: key.key_id,
            tenant_id: key.tenant_id,
            protocol: "openai".to_owned(),
            model: "orphan-model".to_owned(),
            request_object: format!("gap://{linked_request_id}/request"),
            reservation_id: linked_reservation.id,
            upstream_account_id: None,
            model_route_id: None,
        })
        .await
        .unwrap();
    sqlx::query("UPDATE usage_reservations SET created_at = $1 WHERE id = $2")
        .bind(unix_millis().saturating_sub(31 * 60 * 1_000))
        .bind(linked_reservation.id.to_string())
        .execute(&database.pool)
        .await
        .unwrap();
    assert_eq!(
        database.release_orphaned_reservations(100).await.unwrap(),
        1
    );
    let expired_request = sqlx::query(
        "SELECT status_code, error_code, completed_at FROM request_records WHERE id = $1",
    )
    .bind(linked_request_id.to_string())
    .fetch_one(&database.pool)
    .await
    .unwrap();
    assert_eq!(expired_request.get::<i64, _>("status_code"), 504);
    assert_eq!(
        expired_request.get::<String, _>("error_code"),
        "request_expired"
    );
    assert!(
        expired_request
            .get::<Option<i64>, _>("completed_at")
            .is_some()
    );

    let overage_reservation = database
        .reserve_usage(&key, &price, 0, 1_000)
        .await
        .unwrap();
    assert_eq!(
        database
            .settle_usage(&overage_reservation, 0, 2_000)
            .await
            .unwrap(),
        2_000
    );
    let overage_account =
        sqlx::query("SELECT available_micros, reserved_micros FROM credit_accounts WHERE id = $1")
            .bind(issued.account_id.to_string())
            .fetch_one(&database.pool)
            .await
            .unwrap();
    assert_eq!(overage_account.get::<i64, _>("available_micros"), 998_000);
    assert_eq!(overage_account.get::<i64, _>("reserved_micros"), 0);

    let capped_reservation = database
        .reserve_usage(&key, &price, 0, 1_000)
        .await
        .unwrap();
    assert!(matches!(
        database
            .settle_usage(&capped_reservation, 0, 2_000_000_000)
            .await,
        Err(AppError::BadRequest(_))
    ));
    assert_eq!(
        database
            .settle_usage(&capped_reservation, 0, 1_000_000_000)
            .await
            .unwrap(),
        998_000
    );
    let capped_account =
        sqlx::query("SELECT available_micros, reserved_micros FROM credit_accounts WHERE id = $1")
            .bind(issued.account_id.to_string())
            .fetch_one(&database.pool)
            .await
            .unwrap();
    assert_eq!(capped_account.get::<i64, _>("available_micros"), 0);
    assert_eq!(capped_account.get::<i64, _>("reserved_micros"), 0);
}

#[tokio::test]
async fn settlement_cannot_cross_a_hard_lifetime_budget() {
    let directory = tempfile::tempdir().unwrap();
    let database_url = format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("settlement-budget.db").display()
    );
    let database = Database::connect(&database_url).await.unwrap();
    database.migrate().await.unwrap();
    let pepper = b"a downstream key pepper longer than thirty-two bytes";
    let issued = database
        .create_key(
            CreateKeyInput {
                tenant_external_id: "budget-tenant".to_owned(),
                principal_external_id: "budget-member".to_owned(),
                alias: "hard-budget".to_owned(),
                currency: "USD".to_owned(),
                policy: KeyPolicy {
                    allowed_models: vec!["budget-model".to_owned()],
                    lifetime_budget: Some("0.0015".to_owned()),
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
    let price = database
        .upsert_model_price("budget-model", "USD", Decimal::ZERO, Decimal::ONE)
        .await
        .unwrap();
    let reservation = database
        .reserve_usage(&key, &price, 0, 1_000)
        .await
        .unwrap();

    assert_eq!(
        database.settle_usage(&reservation, 0, 2_000).await.unwrap(),
        1_500
    );
    assert!(matches!(
        database.reserve_usage(&key, &price, 0, 1).await,
        Err(AppError::LimitExceeded { .. })
    ));
    let account =
        sqlx::query("SELECT available_micros, reserved_micros FROM credit_accounts WHERE id = $1")
            .bind(issued.account_id.to_string())
            .fetch_one(&database.pool)
            .await
            .unwrap();
    assert_eq!(account.get::<i64, _>("available_micros"), 998_500);
    assert_eq!(account.get::<i64, _>("reserved_micros"), 0);
}

#[tokio::test]
async fn settlement_uses_cache_and_service_tier_price_snapshots() {
    let directory = tempfile::tempdir().unwrap();
    let database_url = format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("tier-pricing.db").display()
    );
    let database = Database::connect(&database_url).await.unwrap();
    database.migrate().await.unwrap();
    let pepper = b"a downstream key pepper longer than thirty-two bytes";
    let issued = database
        .create_key(
            CreateKeyInput {
                tenant_external_id: "tier-tenant".to_owned(),
                principal_external_id: "tier-member".to_owned(),
                alias: "tier-pricing".to_owned(),
                currency: "USD".to_owned(),
                policy: KeyPolicy {
                    tokens_per_minute: Some(2_000_000),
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
    database
        .upsert_model_price_tier(
            "tier-model",
            "USD",
            "default",
            Decimal::ONE,
            Decimal::new(1, 1),
            Decimal::TWO,
            Decimal::from(3),
            false,
        )
        .await
        .unwrap();
    let price = database
        .upsert_model_price_tier(
            "tier-model",
            "USD",
            "priority",
            Decimal::from(5),
            Decimal::from(5),
            Decimal::from(5),
            Decimal::from(6),
            false,
        )
        .await
        .unwrap();
    let reservation = database
        .reserve_usage(&key, &price, 300_000, 100_000)
        .await
        .unwrap();
    assert_eq!(reservation.reserved_micros, 2_100_000);
    assert_eq!(reservation.price_tiers.len(), 2);
    let snapshot: String =
        sqlx::query("SELECT price_snapshot_json FROM usage_reservations WHERE id = $1")
            .bind(reservation.id.to_string())
            .fetch_one(&database.pool)
            .await
            .unwrap()
            .try_get("price_snapshot_json")
            .unwrap();
    assert!(snapshot.contains("cached_input_micros_per_million"));

    let cost = database
        .settle_token_usage(
            &reservation,
            &TokenUsage {
                input_tokens: 100_000,
                cached_input_tokens: 100_000,
                cache_write_tokens: 100_000,
                output_tokens: 100_000,
                service_tier: Some("default".to_owned()),
                cache_coverage: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(cost, 610_000);

    let conservative = database
        .reserve_usage(&key, &price, 300_000, 100_000)
        .await
        .unwrap();
    let cost = database
        .settle_token_usage(
            &conservative,
            &TokenUsage {
                input_tokens: 100_000,
                cached_input_tokens: 100_000,
                cache_write_tokens: 100_000,
                output_tokens: 100_000,
                service_tier: Some("flex".to_owned()),
                cache_coverage: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(
        cost, 2_100_000,
        "unknown response tiers use snapshot maxima"
    );
}

#[tokio::test]
#[ignore = "requires MTC_TEST_POSTGRES_URL"]
async fn postgres_metered_admission_defers_started_cursor_for_independent_accounts() {
    let url = std::env::var("MTC_TEST_POSTGRES_URL").expect("MTC_TEST_POSTGRES_URL");
    let isolated = crate::db::test_support::PostgresTestDatabase::create(&url).await;
    let db = Database::connect(isolated.url()).await.unwrap();
    db.migrate().await.unwrap();
    let pepper = b"metered cursor isolation synthetic pepper";
    let price = db
        .upsert_generation_price("cursor-audio", "USD", "second", Decimal::ONE)
        .await
        .unwrap();
    let mut keys = Vec::new();
    for index in 0..2 {
        let issued = db
            .create_key(
                CreateKeyInput {
                    tenant_external_id: format!("metered-cursor-{index}"),
                    principal_external_id: "fixture".into(),
                    alias: "fixture".into(),
                    currency: "USD".into(),
                    policy: KeyPolicy::default(),
                    initial_balance: Decimal::TEN,
                    idempotency_key: None,
                },
                pepper,
            )
            .await
            .unwrap();
        keys.push(db.authenticate_key(&issued.key, pepper).await.unwrap());
    }
    let mut gate = db.begin_write_transaction().await.unwrap();
    allocate_request_event_cursor(
        &mut gate,
        unix_millis(),
        &keys[0].tenant_id.to_string(),
        &keys[0].key_id.to_string(),
        &Uuid::now_v7().to_string(),
    )
    .await
    .unwrap();
    let mut ids = Vec::new();
    for key in &keys {
        let id = Uuid::now_v7();
        tokio::time::timeout(
            std::time::Duration::from_secs(3),
            db.start_metered_synchronous_request(StartMeteredSynchronousRequest {
                request_id: id,
                key,
                price: &price,
                unit_ceiling: 1,
                protocol: "audio-transcription",
                model: "cursor-audio",
                request_object: "metadata-only-json:{}",
                upstream_account_id: None,
                model_route_id: None,
            }),
        )
        .await
        .expect("history cursor cannot block independent financial admission")
        .unwrap();
        let pending: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM request_started_event_duties WHERE request_id=$1",
        )
        .bind(id.to_string())
        .fetch_one(&db.pool)
        .await
        .unwrap();
        assert_eq!(pending, 1);
        let limits = db.key_limit_snapshot(key.key_id).await.unwrap();
        assert_eq!(limits.reserved_balance, "1");
        assert_eq!(limits.available_balance, "9");
        ids.push(id);
    }
    gate.rollback().await.unwrap();
    db.publish_pending_proxy_started_events().await.unwrap();
    db.publish_pending_proxy_started_events().await.unwrap();
    for id in ids {
        let count: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM request_events WHERE request_id=$1 AND event_kind='started'",
        )
        .bind(id.to_string())
        .fetch_one(&db.pool)
        .await
        .unwrap();
        assert_eq!(count, 1);
    }
    db.close().await;
    isolated.cleanup().await;
}
