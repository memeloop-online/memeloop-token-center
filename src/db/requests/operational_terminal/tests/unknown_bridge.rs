use super::*;

fn stats_window() -> StatsFilter {
    let now = unix_millis();
    StatsFilter {
        from_created_at: Some(now - 60 * 60 * 1_000),
        to_created_at: Some(now + 60 * 60 * 1_000),
        ..StatsFilter::default()
    }
}

pub(super) async fn drain_terminal(fixture: &Fixture) {
    let owner = Uuid::now_v7();
    let tasks = fixture
        .database
        .claim_terminal_stats_write_tasks(owner, 32)
        .await
        .unwrap();
    assert!(tasks.contains(&fixture.claim.request_id));
    for request_id in tasks {
        assert!(
            fixture
                .database
                .write_claimed_terminal_stats_task(owner, request_id)
                .await
                .unwrap()
        );
        assert!(
            !fixture
                .database
                .write_claimed_terminal_stats_task(owner, request_id)
                .await
                .unwrap()
        );
    }
}

#[tokio::test]
async fn sqlite_unknown_bridge_preserves_failures_and_replaces_financial_facts_once() {
    for metered in [false, true] {
        for unknown_first in [false, true] {
            for project_first in [false, true] {
                correction_contract(
                    Fixture::sqlite().await,
                    metered,
                    unknown_first,
                    project_first,
                )
                .await;
            }
        }
    }
}

#[tokio::test]
async fn postgres_unknown_bridge_preserves_failures_and_replaces_financial_facts_once() {
    for metered in [false, true] {
        for unknown_first in [false, true] {
            for project_first in [false, true] {
                let Some(fixture) = Fixture::postgres().await else {
                    return;
                };
                correction_contract(fixture, metered, unknown_first, project_first).await;
            }
        }
    }
}

async fn correction_contract(
    mut fixture: Fixture,
    metered: bool,
    unknown_first: bool,
    project_first: bool,
) {
    if metered {
        let mut replacement = Fixture::create_with_mode(
            fixture.database.clone(),
            fixture.isolated.take(),
            "operational-test",
            EnforcementMode::MeteredUnlimited,
        )
        .await;
        replacement.directory = fixture.directory.take();
        fixture = replacement;
    }
    let request_id = fixture.claim.request_id;
    let receipt_id = Uuid::now_v7();
    // Keep unlinked cases and exercise an already-linked zero placeholder
    // through the same real receipt replay and statistics replacement.
    let thread = (project_first && !unknown_first).then(|| Uuid::now_v7().to_string());
    if let Some(id) = &thread {
        fixture
            .database
            .record_conversation_observation(
                &fixture.key,
                request_id,
                &serde_json::json!({}),
                &crate::conversation::ConversationHints {
                    session_id: Some(id.clone()),
                    labels: [(
                        "mtc_session_identity_source".into(),
                        "body:metadata.thread_id".into(),
                    )]
                    .into(),
                    ..Default::default()
                },
                Some("Codex"),
            )
            .await
            .unwrap();
    }
    let check_usage = async |count: i64, failed_unknown: i64| {
        let Some(id) = &thread else { return };
        for key in [Some(fixture.key.key_id), None] {
            let usage = fixture
                .database
                .resolve_session_threads(fixture.key.tenant_id, key, std::slice::from_ref(id), true)
                .await
                .unwrap();
            let row = &usage["thread_usage"][0];
            assert_eq!(row["observed_requests"], 1);
            assert_eq!(row["failed_unknown_requests"], failed_unknown);
            assert_eq!(row["requests"], count);
            assert_eq!(row["input_tokens"], count * 5);
            assert_eq!(row["output_tokens"], count * 7);
            assert_eq!(row["last_activity_at"].is_null(), count == 0);
        }
    };
    let status = match (metered, unknown_first, project_first) {
        (false, false, false) => 413,
        (false, false, true) => 429,
        (false, true, false) => 499,
        (false, true, true) => 503,
        (true, false, false) => 504,
        (true, false, true) => 200,
        (true, true, false) => 502,
        (true, true, true) => 408,
    };
    let mut terminal = fixture.operational(status);
    if matches!(status, 408 | 504) {
        terminal.error_code = Some("upstream_timeout".into());
        terminal.terminal_cause = Some("upstream_read_timeout".into());
    }
    if unknown_first {
        fixture
            .database
            .mark_pending_proxy_settlement_unknown(&fixture.claim)
            .await
            .unwrap();
        let count: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM terminal_projection_outbox WHERE request_id = $1",
        )
        .bind(request_id.to_string())
        .fetch_one(&fixture.database.pool)
        .await
        .unwrap();
        assert_eq!(count, 0);
    }
    fixture.record(receipt_id, &terminal).await.unwrap();
    check_usage(0, 0).await;
    fixture
        .database
        .mark_pending_proxy_settlement_unknown(&fixture.claim)
        .await
        .unwrap();
    fixture.record(receipt_id, &terminal).await.unwrap();
    let mut forged = fixture.claim.clone();
    forged.fence = Uuid::now_v7();
    assert!(
        fixture
            .database
            .mark_pending_proxy_settlement_unknown(&forged)
            .await
            .is_err()
    );
    let stale_owner = Uuid::now_v7();
    if project_first {
        drain_terminal(&fixture).await;
        if thread.is_some() {
            let check_unknown = async |expected: bool| {
                check_usage(0, i64::from(expected)).await;
                let mut tx = fixture.database.pool.begin().await.unwrap();
                let identity = sqlx::query("SELECT tenant_id, key_id, request_created_at AS created_at, CAST(1 AS BIGINT) AS revision FROM proxy_operational_terminals WHERE request_id=$1")
                    .bind(request_id.to_string()).fetch_one(&mut *tx).await.unwrap();
                let (_, envelope) =
                    crate::db::history_immutable_outbox::source_native_envelope_in_transaction(
                        &mut tx,
                        &request_id.to_string(),
                        &identity,
                    )
                    .await
                    .unwrap();
                assert_eq!(
                    envelope["read_model"]["failed_unknown"].as_bool(),
                    expected.then_some(true)
                );
                tx.rollback().await.unwrap();
            };
            if status >= 400 {
                // Change one authority field at a time, then restore the real
                // claim before the late financial receipt replaces the zero fact.
                let owner = fixture.claim.owner_token;
                let fence = fixture.claim.fence;
                let digest = fixture.claim.contract_digest.as_str();
                let other_digest = blake3::hash(b"other contract").to_hex();
                for (token, generation, contract, expected) in [
                    (Uuid::now_v7(), fence, digest, false),
                    (owner, forged.fence, digest, false),
                    (owner, fence, other_digest.as_str(), false),
                    (owner, fence, digest, true),
                ] {
                    let changed = sqlx::query(
                        "UPDATE pending_proxy_settlements SET owner_token=$1, fence=$2,
                         contract_digest=$3 WHERE request_id=$4",
                    )
                    .bind(token.to_string())
                    .bind(generation.to_string())
                    .bind(contract)
                    .bind(request_id.to_string())
                    .execute(&fixture.database.pool)
                    .await
                    .unwrap();
                    assert_eq!(changed.rows_affected(), 1);
                    check_unknown(expected).await;
                }
            } else {
                check_unknown(false).await;
            }
        }
        let stats = fixture
            .database
            .stats_filtered(fixture.key.key_id, stats_window())
            .await
            .unwrap();
        assert_eq!(stats.summary.total_requests, 1);
        assert_eq!(stats.summary.failed_requests, 1);
        assert_eq!(stats.summary.total_cost, None);
        assert!(stats.summary.costs.is_empty());
        let cost_filtered = fixture
            .database
            .stats_filtered(
                fixture.key.key_id,
                StatsFilter {
                    max_cost_micros: Some(0),
                    ..stats_window()
                },
            )
            .await
            .unwrap();
        assert_eq!(cost_filtered.summary.total_requests, 0);
        let unknown = sqlx::query("SELECT q.completed_at, q.usage_basis, p.state, r.status, r.actual_micros, (SELECT COUNT(*) FROM metered_usage_projection_outbox m WHERE m.reservation_id = r.id) AS metered, (SELECT COUNT(*) FROM ledger_entries l WHERE l.source = r.id) AS ledgers FROM request_records q JOIN pending_proxy_settlements p ON p.request_id = q.id JOIN usage_reservations r ON r.id = p.reservation_id WHERE q.id = $1")
            .bind(request_id.to_string()).fetch_one(&fixture.database.pool).await.unwrap();
        assert_eq!(unknown.get::<Option<i64>, _>("completed_at"), None);
        assert_eq!(unknown.get::<Option<String>, _>("usage_basis"), None);
        assert_eq!(unknown.get::<String, _>("state"), "pending");
        assert_eq!(unknown.get::<String, _>("status"), "reserved");
        assert_eq!(unknown.get::<Option<i64>, _>("actual_micros"), None);
        assert_eq!(unknown.get::<i64, _>("metered"), 0);
        assert_eq!(unknown.get::<i64, _>("ledgers"), 0);
    } else {
        assert!(
            fixture
                .database
                .claim_terminal_stats_write_tasks(stale_owner, 32)
                .await
                .unwrap()
                .contains(&request_id)
        );
    }
    fixture.finish(receipt_id).await.unwrap();
    fixture.finish(receipt_id).await.unwrap();
    check_usage(0, 0).await;
    let awaiting_stats = fixture
        .database
        .stats_filtered(fixture.key.key_id, stats_window())
        .await
        .unwrap();
    assert_eq!(awaiting_stats.summary.total_requests, 1);
    assert_eq!(awaiting_stats.summary.failed_requests, 1);
    assert_eq!(
        awaiting_stats.summary.total_cost.as_deref(),
        Some("0.000012")
    );
    for (max_cost, expected_requests) in [(0, 0), (12, 1)] {
        let filtered = fixture
            .database
            .stats_filtered(
                fixture.key.key_id,
                StatsFilter {
                    max_cost_micros: Some(max_cost),
                    ..stats_window()
                },
            )
            .await
            .unwrap();
        assert_eq!(filtered.summary.total_requests, expected_requests);
    }
    assert!(
        !fixture
            .database
            .write_claimed_terminal_stats_task(stale_owner, request_id)
            .await
            .unwrap()
    );
    drain_terminal(&fixture).await;
    check_usage(1, 0).await;
    fixture.record(receipt_id, &terminal).await.unwrap();
    assert!(
        fixture
            .database
            .claim_terminal_stats_write_tasks(Uuid::now_v7(), 32)
            .await
            .unwrap()
            .is_empty()
    );
    let fact = sqlx::query("SELECT status_class, error_code, cost_micros, input_tokens, output_tokens FROM request_stats_facts WHERE request_id = $1")
        .bind(request_id.to_string()).fetch_one(&fixture.database.pool).await.unwrap();
    assert_eq!(fact.get::<String, _>("status_class"), "failure");
    assert_eq!(
        fact.get::<String, _>("error_code"),
        terminal.error_code.unwrap()
    );
    assert_eq!(fact.get::<i64, _>("cost_micros"), 12);
    assert_eq!(fact.get::<i64, _>("input_tokens"), 5);
    assert_eq!(fact.get::<i64, _>("output_tokens"), 7);
    for table in [
        "usage_daily_aggregates",
        "request_daily_aggregates",
        "usage_analysis_hourly",
        "usage_analysis_daily",
        "session_usage_totals",
        "session_usage_hourly",
        "session_usage_daily",
    ] {
        let statement = format!(
            "SELECT CAST(SUM(requests) AS BIGINT) AS requests, CAST(SUM(cost_micros) AS BIGINT) AS cost FROM {table} WHERE key_id = $1"
        );
        let totals = sqlx::query(sqlx::AssertSqlSafe(statement))
            .bind(fixture.key.key_id.to_string())
            .fetch_one(&fixture.database.pool)
            .await
            .unwrap();
        assert_eq!(totals.get::<i64, _>("requests"), 1, "{table}");
        assert_eq!(totals.get::<i64, _>("cost"), 12, "{table}");
    }
    let lifetime: i64 = sqlx::query_scalar(
        "SELECT settled_lifetime_micros FROM account_usage_state WHERE account_id = $1",
    )
    .bind(fixture.key.account_id.to_string())
    .fetch_one(&fixture.database.pool)
    .await
    .unwrap();
    assert_eq!(lifetime, 12);
    let events: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM request_events WHERE request_id = $1 AND event_kind = 'finished'",
    )
    .bind(request_id.to_string())
    .fetch_one(&fixture.database.pool)
    .await
    .unwrap();
    assert_eq!(events, 1);
    let stats = fixture
        .database
        .stats_filtered(fixture.key.key_id, stats_window())
        .await
        .unwrap();
    assert_eq!(stats.summary.total_requests, 1);
    assert_eq!(stats.summary.successful_requests, 0);
    assert_eq!(stats.summary.failed_requests, 1);
    assert_eq!(stats.summary.pending_requests, 0);
    assert_eq!(stats.summary.total_cost.as_deref(), Some("0.000012"));
    fixture.close().await;
}

#[tokio::test]
async fn sqlite_statistics_keep_inflight_and_unprojected_failures_separate() {
    inflight_and_unprojected_failures_contract(Fixture::sqlite().await).await;
}

#[tokio::test]
async fn postgres_statistics_keep_inflight_and_unprojected_failures_separate() {
    let Some(fixture) = Fixture::postgres().await else {
        return;
    };
    inflight_and_unprojected_failures_contract(fixture).await;
}

async fn inflight_and_unprojected_failures_contract(fixture: Fixture) {
    for status in [None, Some("pending")] {
        let filter = StatsFilter {
            status: status.map(str::to_owned),
            ..stats_window()
        };
        let pending = fixture
            .database
            .stats_filtered(fixture.key.key_id, filter.clone())
            .await
            .unwrap();
        assert_eq!(pending.summary.total_requests, 1);
        assert_eq!(pending.summary.pending_requests, 1);
        assert_eq!(pending.summary.successful_requests, 0);
        assert_eq!(pending.summary.failed_requests, 0);
        assert_eq!(pending.summary.total_cost, None);
        assert!(pending.summary.costs.is_empty());
        for bucket in pending.by_day.iter().chain(&pending.by_model) {
            assert_eq!(bucket.cost, None);
            assert!(bucket.costs.is_empty());
        }
        for (minimum, maximum) in [(Some(0), None), (None, Some(0))] {
            let priced = fixture
                .database
                .stats_filtered(
                    fixture.key.key_id,
                    StatsFilter {
                        min_cost_micros: minimum,
                        max_cost_micros: maximum,
                        ..filter.clone()
                    },
                )
                .await
                .unwrap();
            assert_eq!(priced.summary.total_requests, 0);
        }
    }
    for (status_code, error_code) in [
        (Some(499), "client_cancelled"),
        (None, "upstream_timeout"),
        (Some(413), "request_body_too_large"),
        (Some(429), "rate_limited"),
        (Some(502), "upstream_read"),
        (Some(503), "upstream_unavailable"),
        (Some(504), "upstream_timeout"),
        (Some(200), "upstream_stream_read_error"),
    ] {
        sqlx::query("UPDATE request_records SET status_code = $1, error_code = $2, duration_ms = 42 WHERE id = $3")
            .bind(status_code)
            .bind(error_code)
            .bind(fixture.claim.request_id.to_string())
            .execute(&fixture.database.pool)
            .await
            .unwrap();
        for status in [None, Some("error"), Some("pending"), Some("success")] {
            for duration in [None, Some(42)] {
                let filter = StatsFilter {
                    status: status.map(str::to_owned),
                    min_duration_ms: duration,
                    max_duration_ms: duration,
                    ..stats_window()
                };
                let expected = i64::from(status.is_none() || status == Some("error"));
                let stats = fixture
                    .database
                    .stats_filtered(fixture.key.key_id, filter.clone())
                    .await
                    .unwrap();
                assert_eq!(stats.summary.total_requests, expected, "{status_code:?}");
                assert_eq!(stats.summary.failed_requests, expected);
                assert_eq!(stats.summary.successful_requests, 0);
                assert_eq!(stats.summary.pending_requests, 0);
                if expected == 1 {
                    assert_eq!(stats.summary.total_cost, None);
                    assert!(stats.summary.costs.is_empty());
                }
                for (minimum, maximum) in [(Some(0), None), (None, Some(0))] {
                    let priced = fixture
                        .database
                        .stats_filtered(
                            fixture.key.key_id,
                            StatsFilter {
                                min_cost_micros: minimum,
                                max_cost_micros: maximum,
                                ..filter.clone()
                            },
                        )
                        .await
                        .unwrap();
                    assert_eq!(priced.summary.total_requests, 0);
                }
            }
        }
    }
    fixture.assert_unsettled().await;
    fixture.close().await;
}

#[tokio::test]
async fn sqlite_unknown_bridge_recovers_existing_annotations() {
    recovery_contract(Fixture::sqlite().await).await;
}

#[tokio::test]
async fn postgres_unknown_bridge_recovers_existing_annotations() {
    let Some(fixture) = Fixture::postgres().await else {
        return;
    };
    recovery_contract(fixture).await;
}

async fn recovery_contract(fixture: Fixture) {
    fixture
        .record(Uuid::now_v7(), &fixture.operational(499))
        .await
        .unwrap();
    sqlx::query("UPDATE pending_proxy_settlements SET unknown_reason = 'authoritative_usage_unavailable' WHERE request_id = $1")
        .bind(fixture.claim.request_id.to_string()).execute(&fixture.database.pool).await.unwrap();
    fixture
        .database
        .recover_unknown_terminal_stats_writes(None)
        .await
        .unwrap();
    drain_terminal(&fixture).await;
    let stats = fixture
        .database
        .stats_filtered(fixture.key.key_id, stats_window())
        .await
        .unwrap();
    assert_eq!(stats.summary.total_requests, 1);
    assert_eq!(stats.summary.failed_requests, 1);
    assert_eq!(stats.summary.total_cost, None);
    fixture.close().await;
}

#[tokio::test]
async fn sqlite_unknown_bridge_keeps_tenants_and_currencies_separate() {
    isolation_contract(Fixture::sqlite().await).await;
}

#[tokio::test]
async fn postgres_unknown_bridge_keeps_tenants_and_currencies_separate() {
    let Some(fixture) = Fixture::postgres().await else {
        return;
    };
    isolation_contract(fixture).await;
}

async fn isolation_contract(fixture: Fixture) {
    let foreign = Fixture::create_with_currency(
        fixture.database.clone(),
        None,
        "foreign-tenant",
        EnforcementMode::MeteredUnlimited,
        "CNY",
    )
    .await;
    assert_eq!(fixture.key.currency, "USD");
    assert_eq!(foreign.key.currency, "CNY");
    assert_ne!(fixture.key.tenant_id, foreign.key.tenant_id);
    for current in [&fixture, &foreign] {
        let terminal = current.operational(499);
        let (recorded, marked) = tokio::join!(
            current.record(Uuid::now_v7(), &terminal),
            current
                .database
                .mark_pending_proxy_settlement_unknown(&current.claim),
        );
        recorded.unwrap();
        marked.unwrap();
    }
    drain_terminal(&fixture).await;
    fixture.finish(Uuid::now_v7()).await.unwrap();
    drain_terminal(&fixture).await;
    let global = fixture
        .database
        .global_operator_stats_filtered(stats_window())
        .await
        .unwrap();
    assert_eq!(global.summary.total_requests, 2);
    assert_eq!(global.summary.failed_requests, 2);
    assert_eq!(global.summary.total_cost, None);
    assert_eq!(global.summary.costs.len(), 1);
    assert_eq!(global.summary.costs[0].currency, "USD");
    let own = fixture
        .database
        .operator_stats_filtered("operational-test", stats_window())
        .await
        .unwrap();
    assert_eq!(own.summary.total_requests, 1);
    assert_eq!(own.summary.total_cost.as_deref(), Some("0.000012"));
    let unknown = fixture
        .database
        .stats_filtered(foreign.key.key_id, stats_window())
        .await
        .unwrap();
    assert_eq!(unknown.summary.total_requests, 1);
    assert_eq!(unknown.summary.failed_requests, 1);
    assert_eq!(unknown.summary.total_cost, None);
    assert!(unknown.summary.costs.is_empty());
    let actual: Option<i64> =
        sqlx::query_scalar("SELECT actual_micros FROM usage_reservations WHERE id = $1")
            .bind(foreign.reservation.id.to_string())
            .fetch_one(&fixture.database.pool)
            .await
            .unwrap();
    assert_eq!(actual, None);
    fixture.close().await;
}
