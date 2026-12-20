use super::*;
use rust_decimal::Decimal;

const OLD_NAMESPACE: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const CURRENT_NAMESPACE: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";

struct Fixture {
    directory: tempfile::TempDir,
    database: Database,
    archive: crate::archive::ArchiveStore,
    key: AuthenticatedKey,
    reservation: UsageReservation,
    claim: crate::db::PendingProxySettlementClaim,
}

impl Fixture {
    async fn new() -> Self {
        let directory = tempfile::tempdir().unwrap();
        let database = Database::connect(&format!(
            "sqlite://{}?mode=rwc",
            directory.path().join("pending-recovery.db").display()
        ))
        .await
        .unwrap();
        database.migrate().await.unwrap();
        let pepper = b"pending recovery regression pepper";
        let issued = database
            .create_key(
                crate::db::CreateKeyInput {
                    tenant_external_id: "pending-recovery".into(),
                    principal_external_id: "member".into(),
                    alias: "pending-recovery".into(),
                    currency: "USD".into(),
                    policy: crate::model::KeyPolicy::default(),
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
            .upsert_model_price("recovery-model", "USD", Decimal::ONE, Decimal::ONE)
            .await
            .unwrap();
        let request_id = Uuid::now_v7();
        let reservation = database
            .start_proxy_request(crate::db::StartProxyRequest {
                request_id,
                key: &key,
                price: &price,
                input_token_ceiling: 10,
                output_token_ceiling: 20,
                protocol: "openai",
                model: "recovery-model",
                request_object: "gap://recovery/request",
                upstream_account_id: None,
                model_route_id: None,
            })
            .await
            .unwrap();
        let owner = crate::db::ProxyRequestOwner {
            request_id,
            tenant_id: key.tenant_id,
            key_id: key.key_id,
            reservation_id: reservation.id,
            token: Uuid::now_v7(),
        };
        assert!(database.acquire_proxy_request_owner(&owner).await.unwrap());
        let claim = database
            .claim_pending_proxy_settlement(&owner, 10, 20, None)
            .await
            .unwrap();
        Self {
            directory,
            database,
            archive: crate::archive::ArchiveStore::memory_for_test(),
            key,
            reservation,
            claim,
        }
    }

    fn snapshot(
        &self,
        status_code: i64,
        error_code: Option<&str>,
        terminal_cause: Option<crate::model::RequestTerminalCause>,
        usage_basis: crate::model::RequestUsageBasis,
        usage: TokenUsage,
        transport_not_delivered: bool,
    ) -> Snapshot {
        let response_object = format!("gap://{}/response", self.claim.request_id);
        let input = FinishProxyRequest {
            terminal_cause,
            usage_basis: Some(usage_basis),
            first_output_ms: None,
            generation_duration_ms: None,
            request_id: self.claim.request_id,
            tenant_id: self.claim.tenant_id,
            reservation: &self.reservation,
            input_token_ceiling: self.claim.input_token_ceiling,
            output_token_ceiling: self.claim.output_token_ceiling,
            requested_service_tier: Some(&self.claim.requested_service_tier),
            status_code,
            duration_ms: 10,
            usage,
            error_code,
            response_object: &response_object,
            routing_session_id: None,
            routing_terminal_observed_at: None,
            conversation: None,
        };
        let mut snapshot = Snapshot::capture(
            input,
            ProxyRequestUpstreamAttribution::KeepSelected,
            None,
            false,
            "buffered_response_ready",
        );
        snapshot.claim = Some(self.claim.clone());
        snapshot.transport_not_delivered = transport_not_delivered;
        snapshot
    }

    async fn record_operational(&self, snapshot: &Snapshot) -> String {
        let ack = self
            .database
            .record_pending_proxy_operational_terminal(
                &self.claim,
                snapshot.receipt_id,
                snapshot.operational_terminal.as_ref().unwrap(),
                snapshot.attribution(),
            )
            .await
            .unwrap();
        let expected = snapshot.operational_digest().unwrap();
        assert_eq!(ack.operational_digest, expected);
        expected
    }

    async fn store_receipt(&self, namespace: &str, snapshot: &Snapshot) {
        self.store_receipt_at(namespace, snapshot.receipt_id, snapshot)
            .await;
    }

    async fn store_receipt_at(
        &self,
        namespace: &str,
        location_receipt_id: Uuid,
        snapshot: &Snapshot,
    ) {
        let location = format!(
            "terminal-receipts/v1/{namespace}/{}.json",
            location_receipt_id
        );
        self.archive
            .put(&location, serde_json::to_vec(snapshot).unwrap().into())
            .await
            .unwrap();
    }

    async fn recover_page(
        &self,
    ) -> (
        PendingProxySettlementRecoveryReport,
        crate::db::PendingProxySettlementRecoveryScan,
    ) {
        let journal = Journal::with_archive(
            self.directory.path().join(CURRENT_NAMESPACE),
            self.database.clone(),
            self.archive.clone(),
        );
        journal.stop_for_test().await;
        let mut scan = crate::db::PendingProxySettlementRecoveryScan::default();
        let report = journal
            .recover_pending_proxy_settlements_page(&self.database, 100, &mut scan)
            .await
            .unwrap();
        (report, scan)
    }

    async fn financial(&self) -> (String, Option<String>, String, Option<i64>, i64, i64) {
        let mut transaction = self.database.begin_write_transaction().await.unwrap();
        let financial = sqlx::query_as(
            "SELECT p.state,p.unknown_reason,r.status,r.actual_micros,(SELECT COUNT(*) FROM ledger_entries l WHERE l.source=p.reservation_id),(SELECT COUNT(*) FROM terminal_projection_outbox o WHERE o.request_id=p.request_id) FROM pending_proxy_settlements p JOIN usage_reservations r ON r.id=p.reservation_id WHERE p.request_id=$1",
        )
        .bind(self.claim.request_id.to_string())
        .fetch_one(&mut *transaction)
        .await
        .unwrap();
        transaction.commit().await.unwrap();
        financial
    }

    async fn completed_at(&self) -> Option<i64> {
        let mut transaction = self.database.begin_write_transaction().await.unwrap();
        let completed_at =
            sqlx::query_scalar("SELECT completed_at FROM request_records WHERE id=$1")
                .bind(self.claim.request_id.to_string())
                .fetch_one(&mut *transaction)
                .await
                .unwrap();
        transaction.commit().await.unwrap();
        completed_at
    }
}

fn provider_usage() -> TokenUsage {
    TokenUsage {
        input_tokens: 5,
        output_tokens: 7,
        ..TokenUsage::default()
    }
}

#[tokio::test]
async fn late_conversation_receipt_after_settlement_only_restores_the_missing_task() {
    let fixture = Fixture::new().await;
    let mut snapshot = fixture.snapshot(
        200,
        None,
        None,
        crate::model::RequestUsageBasis::ProviderReported,
        provider_usage(),
        false,
    );
    snapshot.conversation_state = ConversationState::Pending;
    snapshot.conversation = Some(OwnedConversation::capture_owned(
        &fixture.key,
        serde_json::json!({}),
        &crate::conversation::ConversationHints {
            session_id: Some("late-session".into()),
            ..Default::default()
        },
        None,
        None,
    ));
    fixture.record_operational(&snapshot).await;
    fixture
        .database
        .finish_pending_proxy_settlement(
            &fixture.claim,
            snapshot.receipt_id,
            crate::db::PendingProxySettlementEvidence::ProviderReported,
            snapshot.terminal().unwrap(),
            snapshot.attribution(),
        )
        .await
        .unwrap();
    let before = fixture.financial().await;
    let journal = Journal::with_archive(
        fixture.directory.path().join(CURRENT_NAMESPACE),
        fixture.database.clone(),
        fixture.archive.clone(),
    );
    journal.stop_for_test().await;
    let mut scan = crate::db::PendingProxySettlementRecoveryScan::default();
    for expected in [0, 1, 0] {
        if expected == 1 {
            fixture.store_receipt(OLD_NAMESPACE, &snapshot).await;
        }
        assert_eq!(
            journal
                .recover_applied_conversations_page(&fixture.database, 2, &mut scan)
                .await
                .unwrap(),
            expected
        );
    }
    let mut tx = fixture.database.begin_write_transaction().await.unwrap();
    let hints: String = sqlx::query_scalar(
        "SELECT hints_json FROM conversation_projection_outbox WHERE request_id=$1",
    )
    .bind(fixture.claim.request_id.to_string())
    .fetch_one(&mut *tx)
    .await
    .unwrap();
    tx.commit().await.unwrap();
    assert_eq!(
        serde_json::from_str::<crate::conversation::ConversationHints>(&hints)
            .unwrap()
            .session_id
            .as_deref(),
        Some("late-session")
    );
    assert_eq!(fixture.financial().await, before);
}

#[tokio::test]
async fn provider_receipt_in_previous_namespace_settles_exactly_once() {
    let fixture = Fixture::new().await;
    let snapshot = fixture.snapshot(
        200,
        None,
        None,
        crate::model::RequestUsageBasis::ProviderReported,
        provider_usage(),
        false,
    );
    fixture.record_operational(&snapshot).await;
    fixture.store_receipt(OLD_NAMESPACE, &snapshot).await;

    let (report, scan) = fixture.recover_page().await;
    assert_eq!((report.scanned, report.settled), (1, 1));
    assert!(fixture.completed_at().await.is_some());
    let financial = fixture.financial().await;
    assert_eq!(financial.0, "applied");
    assert_eq!(financial.2, "settled");
    assert_eq!(financial.3, Some(12));
    assert_eq!((financial.4, financial.5), (1, 1));

    let journal = Journal::with_archive(
        fixture.directory.path().join(CURRENT_NAMESPACE),
        fixture.database.clone(),
        fixture.archive.clone(),
    );
    journal.stop_for_test().await;
    let mut retry = scan;
    let repeated = journal
        .recover_pending_proxy_settlements_page(&fixture.database, 100, &mut retry)
        .await
        .unwrap();
    assert_eq!(repeated, PendingProxySettlementRecoveryReport::default());
    let after = fixture.financial().await;
    assert_eq!((after.4, after.5), (1, 1));
}

#[tokio::test]
async fn confirmed_non_execution_requires_explicit_transport_evidence_for_zero_settlement() {
    let fixture = Fixture::new().await;
    let snapshot = fixture.snapshot(
        502,
        Some("upstream_unavailable"),
        None,
        crate::model::RequestUsageBasis::NotObserved,
        TokenUsage::default(),
        true,
    );
    fixture.record_operational(&snapshot).await;
    fixture.store_receipt(OLD_NAMESPACE, &snapshot).await;

    let (report, _) = fixture.recover_page().await;
    assert_eq!((report.scanned, report.settled), (1, 1));
    let financial = fixture.financial().await;
    assert_eq!(financial.0, "applied");
    assert_eq!(financial.2, "settled");
    assert_eq!(financial.3, Some(0));
    assert_eq!((financial.4, financial.5), (1, 1));
    assert!(fixture.completed_at().await.is_some());
}

#[tokio::test]
async fn non_authoritative_unobserved_terminals_remain_pending_with_reserved_capacity() {
    for (status, error, cause) in [
        (
            499,
            "client_cancelled",
            crate::model::RequestTerminalCause::ClientDisconnected,
        ),
        (
            402,
            "http_402",
            crate::model::RequestTerminalCause::UpstreamHttpStatus,
        ),
        (
            502,
            "upstream_stream_read_error",
            crate::model::RequestTerminalCause::StreamReadError,
        ),
    ] {
        let fixture = Fixture::new().await;
        let snapshot = fixture.snapshot(
            status,
            Some(error),
            Some(cause),
            crate::model::RequestUsageBasis::NotObserved,
            TokenUsage::default(),
            false,
        );
        fixture.record_operational(&snapshot).await;
        fixture.store_receipt(OLD_NAMESPACE, &snapshot).await;

        let (report, _) = fixture.recover_page().await;
        assert_eq!((report.scanned, report.awaiting_evidence), (1, 1));
        let financial = fixture.financial().await;
        assert_eq!(financial.0, "pending");
        assert_eq!(
            financial.1.as_deref(),
            Some("authoritative_usage_unavailable")
        );
        assert_eq!(financial.2, "reserved");
        assert_eq!(financial.3, None);
        assert_eq!((financial.4, financial.5), (0, 1));
        assert!(fixture.completed_at().await.is_none());

        let (repeat, _) = fixture.recover_page().await;
        assert_eq!(repeat.awaiting_evidence, 1);
        let after = fixture.financial().await;
        assert_eq!((after.4, after.5), (0, 1));
    }
}

#[tokio::test]
async fn missing_or_conflicting_receipt_never_settles() {
    let fixture = Fixture::new().await;
    let snapshot = fixture.snapshot(
        200,
        None,
        None,
        crate::model::RequestUsageBasis::ProviderReported,
        provider_usage(),
        false,
    );
    let operational_digest = fixture.record_operational(&snapshot).await;

    let (missing, _) = fixture.recover_page().await;
    assert_eq!((missing.scanned, missing.missing_receipt), (1, 1));
    let pending = fixture.financial().await;
    assert_eq!(pending.0, "pending");
    assert_eq!(
        pending.1.as_deref(),
        Some("authoritative_usage_unavailable")
    );
    assert_eq!((pending.4, pending.5), (0, 1));
    assert!(fixture.completed_at().await.is_none());

    fixture.store_receipt(OLD_NAMESPACE, &snapshot).await;
    let mut transaction = fixture.database.begin_write_transaction().await.unwrap();
    sqlx::query("UPDATE proxy_operational_terminals SET operational_digest = 'mismatch' WHERE request_id = $1")
        .bind(fixture.claim.request_id.to_string())
        .execute(&mut *transaction)
        .await
        .unwrap();
    transaction.commit().await.unwrap();
    let (digest, _) = fixture.recover_page().await;
    assert_eq!((digest.scanned, digest.incompatible_receipt), (1, 1));
    assert_eq!(fixture.financial().await.0, "pending");
    let mut transaction = fixture.database.begin_write_transaction().await.unwrap();
    sqlx::query(
        "UPDATE proxy_operational_terminals SET operational_digest = $1 WHERE request_id = $2",
    )
    .bind(&operational_digest)
    .bind(fixture.claim.request_id.to_string())
    .execute(&mut *transaction)
    .await
    .unwrap();
    transaction.commit().await.unwrap();

    let mut wrong_fence = snapshot.clone();
    wrong_fence.claim.as_mut().unwrap().fence = Uuid::now_v7();
    fixture.store_receipt(OLD_NAMESPACE, &wrong_fence).await;
    let (fence, _) = fixture.recover_page().await;
    assert_eq!((fence.scanned, fence.incompatible_receipt), (1, 1));
    assert_eq!(fixture.financial().await.0, "pending");

    let mut wrong_receipt = snapshot.clone();
    wrong_receipt.receipt_id = Uuid::now_v7();
    fixture
        .store_receipt_at(OLD_NAMESPACE, snapshot.receipt_id, &wrong_receipt)
        .await;
    let (identity, _) = fixture.recover_page().await;
    assert_eq!((identity.scanned, identity.incompatible_receipt), (1, 1));
    assert_eq!(fixture.financial().await.0, "pending");

    fixture.store_receipt(OLD_NAMESPACE, &snapshot).await;
    let (recovered, _) = fixture.recover_page().await;
    assert_eq!((recovered.scanned, recovered.settled), (1, 1));
    let after = fixture.financial().await;
    assert_eq!(after.0, "applied");
    assert_eq!(after.3, Some(12));
    assert_eq!((after.4, after.5), (1, 1));
}
