use super::*;
use crate::db::test_support::PostgresTestDatabase;
use crate::model::RequestUsageBasis;
use rust_decimal::Decimal;

pub(crate) struct Fixture {
    isolated: PostgresTestDatabase,
    pub(crate) database: Database,
    key: AuthenticatedKey,
    price: ModelPrice,
    pub(crate) owner: ProxyRequestOwner,
    pub(crate) reservation: UsageReservation,
}

impl Fixture {
    pub(crate) async fn postgres(mode: EnforcementMode) -> Option<Self> {
        let Ok(url) = std::env::var("MTC_TEST_POSTGRES_URL") else {
            assert!(
                std::env::var_os("CI").is_none(),
                "PostgreSQL required in CI"
            );
            return None;
        };
        let isolated = PostgresTestDatabase::create(&url).await;
        let database = Database::connect_with_max(isolated.url(), 6).await.unwrap();
        database.migrate().await.unwrap();
        let pepper = b"pending settlement regression pepper";
        let issued = database
            .create_key(
                CreateKeyInput {
                    tenant_external_id: "receipt-test".into(),
                    principal_external_id: "member".into(),
                    alias: "receipt-test".into(),
                    currency: "USD".into(),
                    policy: KeyPolicy {
                        enforcement_mode: mode,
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
            .upsert_model_price("receipt-model", "USD", Decimal::ONE, Decimal::ONE)
            .await
            .unwrap();
        let request_id = Uuid::now_v7();
        let reservation = database
            .start_proxy_request(StartProxyRequest {
                request_id,
                key: &key,
                price: &price,
                input_token_ceiling: 10,
                output_token_ceiling: 20,
                protocol: "openai",
                model: "receipt-model",
                request_object: "gap://receipt/request",
                upstream_account_id: None,
                model_route_id: None,
            })
            .await
            .unwrap();
        let owner = ProxyRequestOwner {
            request_id,
            tenant_id: key.tenant_id,
            key_id: key.key_id,
            reservation_id: reservation.id,
            token: Uuid::now_v7(),
        };
        assert!(database.acquire_proxy_request_owner(&owner).await.unwrap());
        Some(Self {
            isolated,
            database,
            key,
            price,
            owner,
            reservation,
        })
    }

    pub(crate) async fn assign_component(&self) -> (i64, (Uuid, Uuid)) {
        let assignment = (Uuid::now_v7(), Uuid::now_v7());
        let created = sqlx::query_scalar("UPDATE request_records SET upstream_account_id=$1,model_route_id=$2 WHERE id=$3 RETURNING created_at")
            .bind(assignment.0.to_string()).bind(assignment.1.to_string())
            .bind(self.owner.request_id.to_string()).fetch_one(&self.database.pool).await.unwrap();
        (created, assignment)
    }

    pub(crate) fn component_switch(
        &self,
        assignment: (Uuid, Uuid),
    ) -> SwitchProxyCandidateInput<'_> {
        SwitchProxyCandidateInput {
            request_id: self.owner.request_id,
            tenant_id: self.owner.tenant_id,
            key: &self.key,
            price: &self.price,
            reservation: &self.reservation,
            input_token_ceiling: 40,
            output_token_ceiling: 20,
            output_token_limit: None,
            upstream_model: "receipt-model",
            expected_assignment: assignment,
            next_assignment: assignment,
        }
    }

    async fn claim(&self) -> PendingProxySettlementClaim {
        self.database
            .claim_pending_proxy_settlement(&self.owner, 10, 20, None)
            .await
            .unwrap()
    }

    async fn additional_claim(&self) -> PendingProxySettlementClaim {
        let price = self
            .database
            .upsert_model_price("receipt-model", "USD", Decimal::ONE, Decimal::ONE)
            .await
            .unwrap();
        let request_id = Uuid::now_v7();
        let reservation = self
            .database
            .start_proxy_request(StartProxyRequest {
                request_id,
                key: &self.key,
                price: &price,
                input_token_ceiling: 10,
                output_token_ceiling: 20,
                protocol: "openai",
                model: "receipt-model",
                request_object: "gap://receipt/additional-request",
                upstream_account_id: None,
                model_route_id: None,
            })
            .await
            .unwrap();
        let owner = ProxyRequestOwner {
            request_id,
            tenant_id: self.key.tenant_id,
            key_id: self.key.key_id,
            reservation_id: reservation.id,
            token: Uuid::now_v7(),
        };
        assert!(
            self.database
                .acquire_proxy_request_owner(&owner)
                .await
                .unwrap()
        );
        self.database
            .claim_pending_proxy_settlement(&owner, 10, 20, None)
            .await
            .unwrap()
    }

    fn terminal(&self) -> FinishProxyRequest<'_> {
        FinishProxyRequest {
            terminal_cause: None,
            usage_basis: Some(RequestUsageBasis::ProviderReported),
            first_output_ms: Some(2),
            generation_duration_ms: Some(7),
            request_id: self.owner.request_id,
            tenant_id: self.key.tenant_id,
            reservation: &self.reservation,
            input_token_ceiling: 10,
            output_token_ceiling: 20,
            requested_service_tier: None,
            status_code: 200,
            duration_ms: 10,
            usage: TokenUsage {
                input_tokens: 5,
                output_tokens: 7,
                ..TokenUsage::default()
            },
            error_code: None,
            response_object: "gap://receipt/response",
            routing_session_id: None,
            routing_terminal_observed_at: None,
            conversation: None,
        }
    }

    fn conversation_terminal<'a>(
        &'a self,
        key: &'a AuthenticatedKey,
        body: &'a Value,
        hints: &'a ConversationHints,
    ) -> FinishProxyRequest<'a> {
        let mut input = self.terminal();
        input.conversation = Some(ProxyConversationInput {
            key,
            request_json: body,
            hints,
            client_name: Some("receipt-regression"),
            upstream_response_id: Some("provider-response"),
        });
        input
    }

    async fn finish(
        &self,
        claim: &PendingProxySettlementClaim,
        receipt_id: Uuid,
    ) -> Result<PendingProxySettlementAck, AppError> {
        self.database
            .finish_pending_proxy_settlement(
                claim,
                receipt_id,
                PendingProxySettlementEvidence::ProviderReported,
                self.terminal(),
                ProxyRequestUpstreamAttribution::KeepSelected,
            )
            .await
    }

    pub(crate) async fn assert_pending(&self) {
        let row = sqlx::query("SELECT p.state, p.receipt_id, r.status, q.completed_at, (SELECT COUNT(*) FROM ledger_entries WHERE source = r.id) AS ledgers FROM pending_proxy_settlements p JOIN usage_reservations r ON r.id = p.reservation_id JOIN request_records q ON q.id = p.request_id WHERE p.request_id = $1")
            .bind(self.owner.request_id.to_string()).fetch_one(&self.database.pool).await.unwrap();
        assert_eq!(row.get::<String, _>("state"), "pending");
        assert!(row.get::<Option<String>, _>("receipt_id").is_none());
        assert_eq!(row.get::<String, _>("status"), "reserved");
        assert!(row.get::<Option<i64>, _>("completed_at").is_none());
        assert_eq!(row.get::<i64, _>("ledgers"), 0);
    }

    pub(crate) async fn assert_applied_once(&self, cost: i64) {
        let row = sqlx::query("SELECT p.state, r.actual_micros, (SELECT COUNT(*) FROM ledger_entries WHERE source = r.id) AS ledgers, (SELECT COUNT(*) FROM terminal_projection_outbox WHERE request_id = p.request_id) AS outboxes FROM pending_proxy_settlements p JOIN usage_reservations r ON r.id = p.reservation_id WHERE p.request_id = $1")
            .bind(self.owner.request_id.to_string()).fetch_one(&self.database.pool).await.unwrap();
        assert_eq!(row.get::<String, _>("state"), "applied");
        assert_eq!(row.get::<i64, _>("actual_micros"), cost);
        assert_eq!(row.get::<i64, _>("ledgers"), 1);
        assert_eq!(row.get::<i64, _>("outboxes"), 1);
    }

    pub(crate) async fn close(self) {
        self.database.close().await;
        self.isolated.cleanup().await;
    }
}

fn recovery_terminal() -> PendingProxyOperationalTerminal {
    PendingProxyOperationalTerminal {
        status_code: 499,
        error_code: Some("client_cancelled".into()),
        terminal_cause: Some("client_disconnected".into()),
        stage: Some("response_delivery".into()),
        completed_at: unix_millis(),
        duration_ms: 0,
        first_output_ms: None,
        generation_duration_ms: None,
        response_object: "gap://recovery-page/response".into(),
    }
}

#[tokio::test]
async fn operational_recovery_cursor_survives_unknown_updates_and_bounds_each_page() {
    let Some(f) = Fixture::postgres(EnforcementMode::Prepaid).await else {
        return;
    };
    let claims = [
        f.claim().await,
        f.additional_claim().await,
        f.additional_claim().await,
    ];
    let terminal = recovery_terminal();
    for (index, claim) in claims.iter().enumerate() {
        f.database
            .record_pending_proxy_operational_terminal(
                claim,
                Uuid::now_v7(),
                &terminal,
                ProxyRequestUpstreamAttribution::KeepSelected,
            )
            .await
            .unwrap();
        sqlx::query("UPDATE pending_proxy_settlements SET updated_at = $1 WHERE request_id = $2")
            .bind((index + 1) as i64)
            .bind(claim.request_id.to_string())
            .execute(&f.database.pool)
            .await
            .unwrap();
    }

    let mut scan = PendingProxySettlementRecoveryScan {
        after: None,
        upper: Some(1_000),
    };
    let first = f
        .database
        .pending_proxy_settlement_operational_recovery_page(1, &mut scan)
        .await
        .unwrap();
    assert_eq!((first.scanned, first.candidates.len()), (1, 1));
    assert_eq!(first.candidates[0].claim.request_id, claims[0].request_id);

    f.database
        .mark_pending_proxy_settlement_unknown(&claims[0])
        .await
        .unwrap();
    let marked_at: i64 = sqlx::query_scalar(
        "SELECT updated_at FROM pending_proxy_settlements WHERE request_id = $1",
    )
    .bind(claims[0].request_id.to_string())
    .fetch_one(&f.database.pool)
    .await
    .unwrap();
    f.database
        .mark_pending_proxy_settlement_unknown(&claims[0])
        .await
        .unwrap();
    let unchanged: i64 = sqlx::query_scalar(
        "SELECT updated_at FROM pending_proxy_settlements WHERE request_id = $1",
    )
    .bind(claims[0].request_id.to_string())
    .fetch_one(&f.database.pool)
    .await
    .unwrap();
    assert_eq!(unchanged, marked_at);

    for expected in &claims[1..] {
        let page = f
            .database
            .pending_proxy_settlement_operational_recovery_page(1, &mut scan)
            .await
            .unwrap();
        assert_eq!((page.scanned, page.candidates.len()), (1, 1));
        assert_eq!(page.candidates[0].claim.request_id, expected.request_id);
    }
    let exhausted = f
        .database
        .pending_proxy_settlement_operational_recovery_page(1, &mut scan)
        .await
        .unwrap();
    assert_eq!(exhausted.scanned, 0);
    assert!(exhausted.candidates.is_empty());
    f.close().await;
}

// Exercise the non-deferred caller separately: pending receipts deliberately
// force deferred stats write and therefore must not acquire this gate at all.
async fn assert_synchronous_terminal_has_one_stats_gate(mode: EnforcementMode) {
    let f = Fixture::postgres(mode)
        .await
        .expect("PostgreSQL fixture required");
    crate::db::stats_lock::REQUEST_STATS_WRITER_QUERIES_FOR_TEST
        .scope(std::cell::Cell::new(0), async {
            f.database.finish_proxy_request(f.terminal()).await.unwrap();
            crate::db::stats_lock::REQUEST_STATS_WRITER_QUERIES_FOR_TEST.with(|count| {
                assert_eq!(
                    count.get(),
                    1,
                    "synchronous terminal reuses its first stats gate"
                );
            });
        })
        .await;
    let before: (i64, i64, i64) = sqlx::query_as(
        "SELECT (SELECT COUNT(*) FROM ledger_entries WHERE source=$1 AND kind='usage'),
                (SELECT COUNT(*) FROM request_stats_facts WHERE request_id=$2),
                (SELECT actual_micros FROM usage_reservations WHERE id=$1 AND status='settled')",
    )
    .bind(f.reservation.id.to_string())
    .bind(f.owner.request_id.to_string())
    .fetch_one(&f.database.pool)
    .await
    .unwrap();
    assert_eq!(before, (1, 1, 12));
    f.database.finish_proxy_request(f.terminal()).await.unwrap();
    let after: (i64, i64, i64) = sqlx::query_as(
        "SELECT (SELECT COUNT(*) FROM ledger_entries WHERE source=$1 AND kind='usage'),
                (SELECT COUNT(*) FROM request_stats_facts WHERE request_id=$2),
                (SELECT actual_micros FROM usage_reservations WHERE id=$1 AND status='settled')",
    )
    .bind(f.reservation.id.to_string())
    .bind(f.owner.request_id.to_string())
    .fetch_one(&f.database.pool)
    .await
    .unwrap();
    assert_eq!(after, before);
    f.close().await;
}

#[tokio::test]
async fn interrupted_dispatch_requires_the_exact_owner_and_fence() {
    let Some(f) = Fixture::postgres(EnforcementMode::MeteredUnlimited).await else {
        return;
    };
    let fence = Uuid::now_v7();
    let (claim, resized) = f
        .database
        .claim_dispatch_with_fence(
            &f.owner,
            10,
            20,
            None,
            None,
            None,
            DispatchPlan::Current,
            fence,
        )
        .await
        .unwrap();
    assert!(resized.is_none());
    let created: i64 = sqlx::query_scalar("SELECT created_at FROM request_records WHERE id=$1")
        .bind(f.owner.request_id.to_string())
        .fetch_one(&f.database.pool)
        .await
        .unwrap();
    assert!(matches!(
        f.database
            .finish_unobserved_proxy_request(
                f.owner.request_id,
                f.key.tenant_id,
                &f.reservation,
                10,
                (499, "request_cancelled"),
                Some(created),
            )
            .await,
        Err(AppError::Conflict(_))
    ));
    for (owner, other_fence) in [
        (f.owner.clone(), Uuid::now_v7()),
        (
            ProxyRequestOwner {
                token: Uuid::now_v7(),
                ..f.owner.clone()
            },
            fence,
        ),
        (
            ProxyRequestOwner {
                tenant_id: Uuid::now_v7(),
                ..f.owner.clone()
            },
            fence,
        ),
    ] {
        assert!(
            f.database
                .interrupted_dispatch(&owner, other_fence)
                .await
                .unwrap()
                .is_none()
        );
    }
    let (registered, reservation) = f
        .database
        .interrupted_dispatch(&f.owner, fence)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(registered, claim);
    assert_eq!(reservation.id, f.reservation.id);
    assert_eq!(reservation.reserved_tokens, f.reservation.reserved_tokens);
    // Simulate a lost commit acknowledgement without replaying registration.
    let confirm = |digest| {
        f.database.confirm_dispatch_commit(
            &f.owner,
            fence,
            digest,
            false,
            sqlx::Error::PoolTimedOut,
        )
    };
    let (confirmed, resized) = confirm(&claim.contract_digest).await.unwrap();
    assert_eq!(confirmed, claim);
    assert!(resized.is_none());
    assert_eq!(
        confirm("different-contract")
            .await
            .unwrap_err()
            .diagnostic_category(),
        "database_pool_exhausted"
    );
    f.assert_pending().await;
    f.close().await;
}

#[tokio::test]
async fn interrupted_dispatch_waits_for_the_switch_before_reading_its_fence() {
    use std::time::Duration;

    let Some(f) = Fixture::postgres(EnforcementMode::Prepaid).await else {
        return;
    };
    let original = f.claim().await;
    for commit in [false, true] {
        let mut writer = f.database.begin_write_transaction().await.unwrap();
        let blocker: i32 = sqlx::query_scalar(
            "SELECT pg_backend_pid() FROM request_records WHERE id=$1 FOR NO KEY UPDATE",
        )
        .bind(f.owner.request_id.to_string())
        .fetch_one(&mut *writer)
        .await
        .unwrap();
        let fence = Uuid::now_v7();
        let mut lookup = Box::pin(f.database.interrupted_dispatch(&f.owner, fence));
        // Only the request is locked. A lookup which takes a claim snapshot
        // before that lock is released would miss the committed fence.
        tokio::select! {
            early = &mut lookup => panic!("lookup bypassed the request lock: {early:?}"),
            result = tokio::time::timeout(Duration::from_secs(5), async {
                loop {
                    let blocked: i64 = sqlx::query_scalar(
                        "SELECT COUNT(*) FROM pg_stat_activity WHERE wait_event_type='Lock' AND $1=ANY(pg_blocking_pids(pid))",
                    )
                    .bind(blocker)
                    .fetch_one(&f.database.pool)
                    .await
                    .unwrap();
                    if blocked > 0 {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            }) => result.expect("lookup never waited for the switching request"),
        }
        sqlx::query("UPDATE pending_proxy_settlements SET fence=$1 WHERE request_id=$2")
            .bind(fence.to_string())
            .bind(f.owner.request_id.to_string())
            .execute(&mut *writer)
            .await
            .unwrap();
        if commit {
            writer.commit().await.unwrap();
        } else {
            writer.rollback().await.unwrap();
        }
        let found = lookup.await.unwrap();
        assert_eq!(found.map(|(claim, _)| claim.fence), commit.then_some(fence));
        let previous = f
            .database
            .interrupted_dispatch(&f.owner, original.fence)
            .await
            .unwrap();
        assert_eq!(previous.is_some(), !commit);
    }
    f.assert_pending().await;
    f.close().await;
}

#[tokio::test]
async fn first_switch_rolls_back_a_stale_owner_and_recovers_the_committed_price_and_hold() {
    let Some(f) = Fixture::postgres(EnforcementMode::Prepaid).await else {
        return;
    };
    let (created, original) = f.assign_component().await;
    let next = (Uuid::now_v7(), Uuid::now_v7());
    let price = f
        .database
        .upsert_model_price("standby", "USD", Decimal::from(2), Decimal::from(3))
        .await
        .unwrap();
    let switch = || {
        DispatchPlan::Switch(SwitchProxyCandidateInput {
            price: &price,
            upstream_model: "standby",
            next_assignment: next,
            ..f.component_switch(original)
        })
    };
    let stale = ProxyRequestOwner {
        token: Uuid::now_v7(),
        ..f.owner.clone()
    };
    assert!(matches!(
        f.database
            .claim_dispatch_with_fence(
                &stale,
                40,
                20,
                None,
                Some(created),
                None,
                switch(),
                Uuid::now_v7()
            )
            .await,
        Err(AppError::Conflict(_))
    ));
    // The same assignment CAS and original hold must still be usable.
    let fence = Uuid::now_v7();
    let (claim, resized) = f
        .database
        .claim_dispatch_with_fence(&f.owner, 40, 20, None, Some(created), None, switch(), fence)
        .await
        .unwrap();
    let (recovered, reservation) = f
        .database
        .confirm_dispatch_commit(
            &f.owner,
            fence,
            &claim.contract_digest,
            true,
            sqlx::Error::PoolTimedOut,
        )
        .await
        .unwrap();
    assert_eq!(claim, recovered);
    assert_eq!(
        (claim.input_token_ceiling, claim.output_token_ceiling),
        (40, 20)
    );
    for hold in [resized.unwrap(), reservation.unwrap()] {
        assert_eq!(hold.id, f.reservation.id);
        assert_eq!(hold.reserved_tokens, 60);
        assert_eq!(hold.reserved_micros, 140);
        assert_eq!(
            hold.input_micros_per_million,
            price.input_micros_per_million
        );
        assert_eq!(
            hold.output_micros_per_million,
            price.output_micros_per_million
        );
    }
    f.assert_pending().await;
    f.close().await;
}

#[tokio::test]
async fn pending_claim_survives_owner_expiry_and_rejects_zero_orphan_and_split_writers() {
    let Some(f) = Fixture::postgres(EnforcementMode::Prepaid).await else {
        return;
    };
    let claim = f.claim().await;
    assert_eq!(f.claim().await, claim);
    let delivery_marker: Option<String> =
        sqlx::query_scalar("SELECT error_code FROM request_records WHERE id = $1")
            .bind(f.owner.request_id.to_string())
            .fetch_one(&f.database.pool)
            .await
            .unwrap();
    assert!(delivery_marker.is_none(), "claim is not delivery evidence");
    sqlx::query("UPDATE request_records SET proxy_owner_expires_at = 0 WHERE id = $1")
        .bind(f.owner.request_id.to_string())
        .execute(&f.database.pool)
        .await
        .unwrap();
    // An expired lease alone cannot release an admission with a dispatch claim.
    assert_eq!(
        f.database.release_orphaned_reservations(10).await.unwrap(),
        0
    );
    sqlx::query("UPDATE usage_reservations SET created_at = $1 WHERE id = $2")
        .bind(unix_millis() - 31 * 60 * 1000)
        .bind(f.reservation.id.to_string())
        .execute(&f.database.pool)
        .await
        .unwrap();
    f.database
        .mark_pending_proxy_settlement_unknown(&claim)
        .await
        .unwrap();
    assert!(
        f.database
            .interrupted_dispatch(&f.owner, claim.fence)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        f.database.release_orphaned_reservations(10).await.unwrap(),
        0
    );
    // Models the reaper that selected a row before claim registration and only
    // reached the request CAS afterwards.
    let mut orphan = f.terminal();
    orphan.usage = TokenUsage::default();
    orphan.status_code = 504;
    orphan.usage_basis = Some(RequestUsageBasis::NotObserved);
    orphan.error_code = Some("request_expired");
    assert!(matches!(
        f.database
            .finish_orphaned_proxy_request(orphan.clone())
            .await,
        Err(AppError::Conflict(_))
    ));
    assert!(matches!(
        f.database.finish_proxy_request(orphan).await,
        Err(AppError::Conflict(_))
    ));
    assert!(matches!(
        f.database.settle_usage(&f.reservation, 0, 0).await,
        Err(AppError::Conflict(_))
    ));
    f.assert_pending().await;

    // Durable replay needs the persisted claim, not a still-live process lease.
    let receipt = Uuid::now_v7();
    let ack = crate::db::stats_lock::REQUEST_STATS_WRITER_QUERIES_FOR_TEST
        .scope(std::cell::Cell::new(0), async {
            let ack = f.finish(&claim, receipt).await.unwrap();
            crate::db::stats_lock::REQUEST_STATS_WRITER_QUERIES_FOR_TEST.with(|count| {
                assert_eq!(count.get(), 0, "pending receipts defer stats stats_write");
            });
            ack
        })
        .await;
    assert_eq!(ack.cost_micros, 12);
    assert_eq!(f.finish(&claim, receipt).await.unwrap(), ack);
    assert!(matches!(
        f.finish(&claim, Uuid::now_v7()).await,
        Err(AppError::Conflict(_))
    ));
    let mut changed = f.terminal();
    changed.duration_ms += 1;
    assert!(matches!(
        f.database
            .finish_pending_proxy_settlement(
                &claim,
                receipt,
                PendingProxySettlementEvidence::ProviderReported,
                changed,
                ProxyRequestUpstreamAttribution::KeepSelected
            )
            .await,
        Err(AppError::Conflict(_))
    ));
    f.assert_applied_once(12).await;
    f.close().await;
    assert_synchronous_terminal_has_one_stats_gate(EnforcementMode::Prepaid).await;
}

#[tokio::test]
async fn receipt_ack_failure_rolls_back_money_and_terminal_outbox_before_concurrent_replay() {
    let Some(f) = Fixture::postgres(EnforcementMode::Prepaid).await else {
        return;
    };
    let claim = f.claim().await;
    let receipt = Uuid::now_v7();
    sqlx::raw_sql("CREATE FUNCTION reject_receipt_ack() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'injected receipt ack failure'; END $$; CREATE TRIGGER reject_receipt_ack BEFORE UPDATE ON pending_proxy_settlements FOR EACH ROW WHEN (NEW.state = 'applied') EXECUTE FUNCTION reject_receipt_ack();")
        .execute(&f.database.pool).await.unwrap();
    assert!(f.finish(&claim, receipt).await.is_err());
    f.assert_pending().await;
    let outboxes: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM terminal_projection_outbox WHERE request_id = $1")
            .bind(f.owner.request_id.to_string())
            .fetch_one(&f.database.pool)
            .await
            .unwrap();
    assert_eq!(outboxes, 0);
    sqlx::query("DROP TRIGGER reject_receipt_ack ON pending_proxy_settlements")
        .execute(&f.database.pool)
        .await
        .unwrap();
    let (first, second) = tokio::join!(f.finish(&claim, receipt), f.finish(&claim, receipt));
    assert_eq!(first.unwrap(), second.unwrap());
    f.assert_applied_once(12).await;
    f.close().await;
}

#[tokio::test]
async fn receipt_authority_rejects_foreign_contract_and_invalid_or_unobserved_usage() {
    let Some(f) = Fixture::postgres(EnforcementMode::MeteredUnlimited).await else {
        return;
    };
    let claim = f.claim().await;
    let mut wrong_owner = f.owner.clone();
    wrong_owner.token = Uuid::now_v7();
    assert!(matches!(
        f.database
            .claim_pending_proxy_settlement(&wrong_owner, 10, 20, None)
            .await,
        Err(AppError::Conflict(_))
    ));
    let mut wrong_claim = claim.clone();
    wrong_claim.fence = Uuid::now_v7();
    assert!(matches!(
        f.finish(&wrong_claim, Uuid::now_v7()).await,
        Err(AppError::Conflict(_))
    ));
    wrong_claim = claim.clone();
    wrong_claim.tenant_id = Uuid::now_v7();
    let mut foreign = f.terminal();
    foreign.tenant_id = wrong_claim.tenant_id;
    assert!(matches!(
        f.database
            .finish_pending_proxy_settlement(
                &wrong_claim,
                Uuid::now_v7(),
                PendingProxySettlementEvidence::ProviderReported,
                foreign,
                ProxyRequestUpstreamAttribution::KeepSelected
            )
            .await,
        Err(AppError::Conflict(_))
    ));
    wrong_claim = claim.clone();
    wrong_claim.input_token_ceiling = 11;
    wrong_claim.output_token_ceiling = 19;
    let mut altered = f.terminal();
    altered.input_token_ceiling = 11;
    altered.output_token_ceiling = 19;
    assert!(matches!(
        f.database
            .finish_pending_proxy_settlement(
                &wrong_claim,
                Uuid::now_v7(),
                PendingProxySettlementEvidence::ProviderReported,
                altered,
                ProxyRequestUpstreamAttribution::KeepSelected
            )
            .await,
        Err(AppError::Conflict(_))
    ));
    let mut invalid = f.terminal();
    invalid.usage.input_tokens = -1;
    assert!(matches!(
        f.database
            .finish_pending_proxy_settlement(
                &claim,
                Uuid::now_v7(),
                PendingProxySettlementEvidence::ProviderReported,
                invalid,
                ProxyRequestUpstreamAttribution::KeepSelected
            )
            .await,
        Err(AppError::Conflict(_))
    ));
    let mut unknown = f.terminal();
    unknown.usage = TokenUsage::default();
    unknown.usage_basis = Some(RequestUsageBasis::NotObserved);
    assert!(matches!(
        f.database
            .finish_pending_proxy_settlement(
                &claim,
                Uuid::now_v7(),
                PendingProxySettlementEvidence::ProviderReported,
                unknown,
                ProxyRequestUpstreamAttribution::KeepSelected
            )
            .await,
        Err(AppError::Conflict(_))
    ));
    f.assert_pending().await;
    let ack = crate::db::stats_lock::REQUEST_STATS_WRITER_QUERIES_FOR_TEST
        .scope(std::cell::Cell::new(0), async {
            let ack = f.finish(&claim, Uuid::now_v7()).await.unwrap();
            crate::db::stats_lock::REQUEST_STATS_WRITER_QUERIES_FOR_TEST.with(|count| {
                assert_eq!(count.get(), 0, "pending receipts defer stats stats_write");
            });
            ack
        })
        .await;
    assert_eq!(ack.cost_micros, 12);
    f.assert_applied_once(12).await;
    f.close().await;
    assert_synchronous_terminal_has_one_stats_gate(EnforcementMode::MeteredUnlimited).await;
}

#[tokio::test]
async fn applied_receipt_ack_requires_the_complete_persisted_conversation_key_snapshot() {
    let Some(f) = Fixture::postgres(EnforcementMode::Prepaid).await else {
        return;
    };
    let claim = f.claim().await;
    let receipt = Uuid::now_v7();
    let body = serde_json::json!({"messages":[{"role":"user","content":"receipt snapshot"}]});
    let hints = ConversationHints::default();
    let ack = f
        .database
        .finish_pending_proxy_settlement(
            &claim,
            receipt,
            PendingProxySettlementEvidence::ProviderReported,
            f.conversation_terminal(&f.key, &body, &hints),
            ProxyRequestUpstreamAttribution::KeepSelected,
        )
        .await
        .unwrap();
    let stored: String = sqlx::query_scalar(
        "SELECT key_snapshot_json FROM conversation_projection_outbox WHERE request_id = $1",
    )
    .bind(f.owner.request_id.to_string())
    .fetch_one(&f.database.pool)
    .await
    .unwrap();
    // All persisted snapshot components, plus all immutable identity fields.
    for field in [
        "account_id",
        "alias",
        "currency",
        "credential_generation",
        "policy",
        "key_id",
        "tenant_id",
        "principal_id",
    ] {
        let mut changed = f.key.clone();
        match field {
            "account_id" => changed.account_id = Uuid::now_v7(),
            "alias" => changed.alias.push_str("-changed"),
            "currency" => changed.currency = "EUR".into(),
            "credential_generation" => changed.credential_generation += 1,
            "policy" => {
                changed.policy.requests_per_minute =
                    Some(changed.policy.requests_per_minute.unwrap_or(0) + 1);
            }
            "key_id" => changed.key_id = Uuid::now_v7(),
            "tenant_id" => changed.tenant_id = Uuid::now_v7(),
            "principal_id" => changed.principal_id = Uuid::now_v7(),
            _ => unreachable!(),
        }
        assert!(
            matches!(
                f.database
                    .finish_pending_proxy_settlement(
                        &claim,
                        receipt,
                        PendingProxySettlementEvidence::ProviderReported,
                        f.conversation_terminal(&changed, &body, &hints),
                        ProxyRequestUpstreamAttribution::KeepSelected,
                    )
                    .await,
                Err(AppError::Conflict(_))
            ),
            "changed {field} must not receive deletion authority"
        );
    }
    let replay = f
        .database
        .finish_pending_proxy_settlement(
            &claim,
            receipt,
            PendingProxySettlementEvidence::ProviderReported,
            f.conversation_terminal(&f.key, &body, &hints),
            ProxyRequestUpstreamAttribution::KeepSelected,
        )
        .await
        .unwrap();
    assert_eq!(replay, ack);
    let after: String = sqlx::query_scalar(
        "SELECT key_snapshot_json FROM conversation_projection_outbox WHERE request_id = $1",
    )
    .bind(f.owner.request_id.to_string())
    .fetch_one(&f.database.pool)
    .await
    .unwrap();
    assert_eq!(after, stored);
    f.assert_applied_once(12).await;
    f.close().await;
}

#[tokio::test]
async fn receipt_claim_requires_persisted_price_and_never_uses_caller_price_fallback() {
    let Some(f) = Fixture::postgres(EnforcementMode::Prepaid).await else {
        return;
    };
    let snapshot: String =
        sqlx::query_scalar("SELECT price_snapshot_json FROM usage_reservations WHERE id = $1")
            .bind(f.reservation.id.to_string())
            .fetch_one(&f.database.pool)
            .await
            .unwrap();
    for invalid in [None, Some("{}")] {
        sqlx::query("UPDATE usage_reservations SET price_snapshot_json = $1 WHERE id = $2")
            .bind(invalid)
            .bind(f.reservation.id.to_string())
            .execute(&f.database.pool)
            .await
            .unwrap();
        assert!(matches!(
            f.database
                .claim_pending_proxy_settlement(&f.owner, 10, 20, None)
                .await,
            Err(AppError::Conflict(_))
        ));
    }
    let claims: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM pending_proxy_settlements WHERE request_id = $1")
            .bind(f.owner.request_id.to_string())
            .fetch_one(&f.database.pool)
            .await
            .unwrap();
    assert_eq!(claims, 0);
    sqlx::query("UPDATE usage_reservations SET price_snapshot_json = $1 WHERE id = $2")
        .bind(&snapshot)
        .bind(f.reservation.id.to_string())
        .execute(&f.database.pool)
        .await
        .unwrap();
    let claim = f.claim().await;
    sqlx::query("UPDATE usage_reservations SET price_snapshot_json = NULL WHERE id = $1")
        .bind(f.reservation.id.to_string())
        .execute(&f.database.pool)
        .await
        .unwrap();
    assert!(matches!(
        f.finish(&claim, Uuid::now_v7()).await,
        Err(AppError::Conflict(_))
    ));
    f.assert_pending().await;
    sqlx::query("UPDATE usage_reservations SET price_snapshot_json = $1 WHERE id = $2")
        .bind(&snapshot)
        .bind(f.reservation.id.to_string())
        .execute(&f.database.pool)
        .await
        .unwrap();
    let mut caller_price = f.reservation.clone();
    caller_price.input_micros_per_million = 0;
    caller_price.output_micros_per_million = 0;
    caller_price.price_tiers = vec![ModelPriceTier {
        service_tier: "default".into(),
        input_micros_per_million: 0,
        cached_input_micros_per_million: 0,
        cache_write_micros_per_million: 0,
        output_micros_per_million: 0,
        source: "caller-mutation".into(),
    }];
    let mut input = f.terminal();
    input.reservation = &caller_price;
    let receipt = Uuid::now_v7();
    let ack = f
        .database
        .finish_pending_proxy_settlement(
            &claim,
            receipt,
            PendingProxySettlementEvidence::ProviderReported,
            input,
            ProxyRequestUpstreamAttribution::KeepSelected,
        )
        .await
        .unwrap();
    assert_eq!(
        ack.cost_micros, 12,
        "persisted rates win over supplied rates/tiers"
    );
    assert_eq!(f.finish(&claim, receipt).await.unwrap(), ack);
    f.assert_applied_once(12).await;
    f.close().await;
}

#[tokio::test]
async fn dispatch_reuses_the_only_snapshot_checkout_and_returns_it_on_rejection() {
    use std::sync::atomic::Ordering;
    use std::time::Duration;

    let Some(f) = Fixture::postgres(EnforcementMode::MeteredUnlimited).await else {
        return;
    };
    let pepper = b"pending settlement regression pepper";
    let account = f
        .database
        .create_upstream_account(
            crate::db::CreateUpstreamAccountInput {
                tenant_external_id: "receipt-test".into(),
                name: "dispatch-account".into(),
                driver: "http-json".into(),
                config: serde_json::json!({"base_url":"http://127.0.0.1:1"}),
                credential: crate::provider::UpstreamCredential::None,
                oauth_session_id: None,
                oauth_driver: None,
                oauth_refresh_url: None,
            },
            pepper,
        )
        .await
        .unwrap();
    let (revision, generation): (i64, i64) = sqlx::query_as(
        "SELECT updated_at, credential_generation FROM upstream_accounts WHERE id = $1",
    )
    .bind(account.id.to_string())
    .fetch_one(&f.database.pool)
    .await
    .unwrap();
    let db = Database::connect_with_max(f.isolated.url(), 1)
        .await
        .unwrap();
    let diagnostics = db.pool.diagnostics();
    let returned = diagnostics.return_requested.load(Ordering::Relaxed);
    let transferred = diagnostics.transaction_transfers.load(Ordering::Relaxed);
    let detached = diagnostics.cancel_detached.load(Ordering::Relaxed);
    let snapshot = || db.reload_dispatch_snapshot(account.id, revision, generation, pepper);
    let (_, checkout) = snapshot().await.unwrap().unwrap();
    assert_eq!(diagnostics.direct_owned.load(Ordering::Relaxed), 1);
    assert!(
        db.claim_dispatch(&f.owner, -1, 20, None, None, checkout, None)
            .await
            .is_err()
    );
    assert_eq!(diagnostics.direct_owned.load(Ordering::Relaxed), 0);
    assert_eq!(
        diagnostics.return_requested.load(Ordering::Relaxed),
        returned + 1
    );
    let (_, checkout) = tokio::time::timeout(Duration::from_secs(5), snapshot())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let claim = tokio::time::timeout(
        Duration::from_secs(5),
        db.claim_dispatch(&f.owner, 10, 20, None, None, checkout, None),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(
        diagnostics.transaction_transfers.load(Ordering::Relaxed),
        transferred + 1
    );
    assert_eq!(
        diagnostics.return_requested.load(Ordering::Relaxed),
        returned + 1
    );
    assert_eq!(
        diagnostics.cancel_detached.load(Ordering::Relaxed),
        detached
    );
    assert_eq!(diagnostics.direct_owned.load(Ordering::Relaxed), 0);
    assert_eq!(f.claim().await, claim);

    // Hold the only checkout while readers queue. Cancel the first reader
    // before SQL and require its replacement to finish all peers without
    // giving up the connection it will transfer to settlement.
    let (_, held) = snapshot().await.unwrap().unwrap();
    let mut cancelled = Box::pin(snapshot());
    let mut owner = Box::pin(snapshot());
    let mut follower = Box::pin(snapshot());
    let mut wrong_key = Box::pin(db.reload_dispatch_snapshot(
        account.id,
        revision,
        generation,
        b"different dispatch credential key",
    ));
    assert!(futures_util::poll!(&mut cancelled).is_pending());
    assert!(futures_util::poll!(&mut owner).is_pending());
    assert!(futures_util::poll!(&mut follower).is_pending());
    assert!(futures_util::poll!(&mut wrong_key).is_pending());
    drop(cancelled);
    assert!(futures_util::poll!(&mut owner).is_pending());
    assert!(futures_util::poll!(&mut follower).is_pending());
    assert!(futures_util::poll!(&mut wrong_key).is_pending());
    let mut stale_revision =
        Box::pin(db.reload_dispatch_snapshot(account.id, revision + 1, generation, pepper));
    let mut stale_generation =
        Box::pin(db.reload_dispatch_snapshot(account.id, revision, generation + 1, pepper));
    assert!(futures_util::poll!(&mut stale_revision).is_pending());
    assert!(futures_util::poll!(&mut stale_generation).is_pending());
    {
        let pending = db.pool.dispatch_reads.lock().unwrap();
        assert_eq!(pending.len(), 3);
        assert_eq!(
            pending[&(account.id, revision, generation)].receiver_count(),
            2
        );
    }
    drop(stale_revision);
    drop(stale_generation);
    drop(held);
    let (leader, peer, invalid) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(owner, follower, wrong_key)
    })
    .await
    .unwrap();
    let (_, checkout) = leader.unwrap().unwrap();
    assert!(checkout.is_some());
    assert!(peer.unwrap().unwrap().1.is_none());
    assert!(invalid.is_err());
    assert!(db.pool.dispatch_reads.lock().unwrap().is_empty());
    drop(checkout);

    sqlx::query("UPDATE upstream_credentials SET revoked_at = 1 WHERE upstream_account_id = $1")
        .bind(account.id.to_string())
        .execute(&f.database.pool)
        .await
        .unwrap();
    assert!(snapshot().await.unwrap().is_none());
    db.close().await;
    f.close().await;
}

#[test]
fn dispatch_statement_reuses_only_the_same_utc_partition() {
    let midnight = dispatch_partition(0).unwrap();
    assert_eq!(dispatch_partition(86_399_999).unwrap(), midnight);
    assert_ne!(dispatch_partition(86_400_000).unwrap(), midnight);
    assert_ne!(dispatch_partition(-1).unwrap(), midnight);
    assert!(dispatch_partition(i64::MAX).is_none());
}

#[tokio::test]
async fn dispatch_rejects_a_stale_request_locator_without_replacing_the_claim() {
    let Some(f) = Fixture::postgres(EnforcementMode::MeteredUnlimited).await else {
        return;
    };
    let claim = f.claim().await;
    let persisted_created_at: i64 =
        sqlx::query_scalar("SELECT created_at FROM request_records WHERE id = $1")
            .bind(f.owner.request_id.to_string())
            .fetch_one(&f.database.pool)
            .await
            .unwrap();
    for (column, original) in [("tenant_id", f.owner.tenant_id), ("key_id", f.owner.key_id)] {
        let change = format!("UPDATE request_record_locators SET {column} = $2 WHERE id = $1");
        sqlx::query(sqlx::AssertSqlSafe(change.clone()))
            .bind(f.owner.request_id.to_string())
            .bind(Uuid::new_v4().to_string())
            .execute(&f.database.pool)
            .await
            .unwrap();
        assert!(matches!(
            f.database
                .claim_pending_proxy_settlement(&f.owner, 10, 20, None)
                .await,
            Err(AppError::Conflict(_))
        ));
        sqlx::query(sqlx::AssertSqlSafe(change))
            .bind(f.owner.request_id.to_string())
            .bind(original.to_string())
            .execute(&f.database.pool)
            .await
            .unwrap();
        assert_eq!(f.claim().await, claim);
    }
    sqlx::query("UPDATE request_record_locators SET created_at = created_at + 1 WHERE id = $1")
        .bind(f.owner.request_id.to_string())
        .execute(&f.database.pool)
        .await
        .unwrap();
    assert!(matches!(
        f.database
            .claim_pending_proxy_settlement(&f.owner, 10, 20, None)
            .await,
        Err(AppError::Conflict(_))
    ));
    assert!(matches!(
        f.database
            .claim_dispatch(
                &f.owner,
                10,
                20,
                None,
                Some(persisted_created_at),
                None,
                None,
            )
            .await,
        Err(AppError::Conflict(_))
    ));
    sqlx::query("UPDATE request_record_locators SET created_at = created_at - 1 WHERE id = $1")
        .bind(f.owner.request_id.to_string())
        .execute(&f.database.pool)
        .await
        .unwrap();
    assert!(matches!(
        f.database
            .claim_dispatch(
                &f.owner,
                10,
                20,
                None,
                Some(persisted_created_at + 1),
                None,
                None,
            )
            .await,
        Err(AppError::Conflict(_))
    ));
    assert_eq!(
        f.database
            .claim_dispatch(
                &f.owner,
                10,
                20,
                None,
                Some(persisted_created_at),
                None,
                None,
            )
            .await
            .unwrap(),
        claim
    );
    f.assert_pending().await;
    f.close().await;
}

#[tokio::test]
async fn first_dispatch_rolls_back_invalid_ceilings_and_corrects_stale_terms_before_commit() {
    let Some(f) = Fixture::postgres(EnforcementMode::MeteredUnlimited).await else {
        return;
    };
    let created_at: i64 = sqlx::query_scalar("SELECT created_at FROM request_records WHERE id=$1")
        .bind(f.owner.request_id.to_string())
        .fetch_one(&f.database.pool)
        .await
        .unwrap();
    let price = f
        .database
        .model_price("receipt-model", "USD")
        .await
        .unwrap();
    let stale = || FirstDispatch {
        reservation: &f.reservation,
        price: &price,
        output_limit: Some(19),
        assignment: (Uuid::now_v7(), Uuid::now_v7()),
        upstream_model: "stale",
    };
    let dispatch = |output| {
        f.database.claim_dispatch(
            &f.owner,
            10,
            output,
            None,
            Some(created_at),
            None,
            Some(stale()),
        )
    };
    assert!(matches!(dispatch(19).await, Err(AppError::Conflict(_))));
    let count: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM pending_proxy_settlements WHERE request_id=$1")
            .bind(f.owner.request_id.to_string())
            .fetch_one(&f.database.pool)
            .await
            .unwrap();
    assert_eq!(count, 0);
    let claim = dispatch(20).await.unwrap();
    assert_eq!(claim, f.claim().await);
    assert_eq!(claim, dispatch(20).await.unwrap());
    f.assert_pending().await;
    f.close().await;
}

#[tokio::test]
async fn same_price_candidate_change_fences_the_previous_receipt() {
    let Some(f) = Fixture::postgres(EnforcementMode::Prepaid).await else {
        return;
    };
    let old_claim = f.claim().await;
    // The selected upstream model changes without changing the reservation
    // identity, ceilings or price. It still needs a distinct receipt authority.
    sqlx::query("UPDATE request_records SET upstream_model = 'next-candidate-model' WHERE id = $1")
        .bind(f.owner.request_id.to_string())
        .execute(&f.database.pool)
        .await
        .unwrap();
    assert!(matches!(
        f.finish(&old_claim, Uuid::now_v7()).await,
        Err(AppError::Conflict(_))
    ));
    let new_claim = f.claim().await;
    assert_ne!(old_claim.fence, new_claim.fence);
    assert_ne!(old_claim.contract_digest, new_claim.contract_digest);
    assert!(matches!(
        f.finish(&old_claim, Uuid::now_v7()).await,
        Err(AppError::Conflict(_))
    ));
    f.assert_pending().await;
    f.finish(&new_claim, Uuid::now_v7()).await.unwrap();
    f.assert_applied_once(12).await;
    f.close().await;
}

#[tokio::test]
async fn explicit_non_execution_is_required_for_a_zero_usage_receipt() {
    let Some(f) = Fixture::postgres(EnforcementMode::Prepaid).await else {
        return;
    };
    let claim = f.claim().await;
    let mut rejection = f.terminal();
    rejection.status_code = 503;
    rejection.error_code = Some("upstream_rejected_before_execution");
    rejection.usage = TokenUsage::default();
    rejection.usage_basis = Some(RequestUsageBasis::NotObserved);
    let receipt = Uuid::now_v7();
    let ack = f
        .database
        .finish_pending_proxy_settlement(
            &claim,
            receipt,
            PendingProxySettlementEvidence::ConfirmedNotExecuted,
            rejection.clone(),
            ProxyRequestUpstreamAttribution::KeepSelected,
        )
        .await
        .unwrap();
    let replay = f
        .database
        .finish_pending_proxy_settlement(
            &claim,
            receipt,
            PendingProxySettlementEvidence::ConfirmedNotExecuted,
            rejection,
            ProxyRequestUpstreamAttribution::KeepSelected,
        )
        .await
        .unwrap();
    assert_eq!(ack, replay);
    assert_eq!(ack.cost_micros, 0);
    f.assert_applied_once(0).await;
    f.close().await;
}
