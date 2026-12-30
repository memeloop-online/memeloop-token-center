use super::*;
use rust_decimal::Decimal;

const OLD_NAMESPACE: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const CURRENT_NAMESPACE: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";

impl Journal {
    async fn recover_pending_proxy_settlements_page(
        &self,
        database: &Database,
        limit: i64,
        scan: &mut crate::db::PendingProxySettlementRecoveryScan,
    ) -> Result<PendingProxySettlementRecoveryReport, crate::error::AppError> {
        let mut report = PendingProxySettlementRecoveryReport::default();
        self.recover_periodic_page(
            database,
            limit,
            scan,
            &mut RecoveryWaiters::new(),
            &mut report,
        )
        .await?;
        Ok(report)
    }
}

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
        Self::with_limits(8, 2).await
    }

    async fn with_limits(main: u32, auxiliary: u32) -> Self {
        Self::with_selection(main, auxiliary, None).await
    }

    async fn with_selection(
        main: u32,
        auxiliary: u32,
        selected: Option<(Uuid, Uuid, &str)>,
    ) -> Self {
        let directory = tempfile::tempdir().unwrap();
        let database = Database::connect_with_max_and_auxiliary(
            &format!(
                "sqlite://{}?mode=rwc",
                directory.path().join("pending-recovery.db").display()
            ),
            main,
            auxiliary,
        )
        .await
        .unwrap();
        database.migrate().await.unwrap();
        Self::admit(directory, database, "pending-recovery", selected).await
    }

    async fn admit(
        directory: tempfile::TempDir,
        database: Database,
        tenant: &str,
        selected: Option<(Uuid, Uuid, &str)>,
    ) -> Self {
        let pepper = b"pending recovery regression pepper";
        let issued = database
            .create_key(
                crate::db::CreateKeyInput {
                    tenant_external_id: tenant.into(),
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
        if let Some((account, route, model)) = selected {
            let mut tx = database.begin_write_transaction().await.unwrap();
            sqlx::query(
                "UPDATE request_records SET upstream_account_id=$1, model_route_id=$2, upstream_model=$3 WHERE id=$4",
            )
            .bind(account.to_string())
            .bind(route.to_string())
            .bind(model)
            .bind(request_id.to_string())
            .execute(&mut *tx)
            .await
            .unwrap();
            tx.commit().await.unwrap();
        }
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
                snapshot.attribution.clone(),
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
        self.store_wire(
            namespace,
            location_receipt_id,
            serde_json::to_vec(snapshot).unwrap(),
        )
        .await;
    }

    async fn store_wire(&self, namespace: &str, location_receipt_id: Uuid, wire: Vec<u8>) {
        let location = format!(
            "terminal-receipts/v1/{namespace}/{}.json",
            location_receipt_id
        );
        self.archive.put(&location, wire.into()).await.unwrap();
    }

    fn journal(&self) -> Arc<Journal> {
        Journal::with_background(
            self.directory.path().join(CURRENT_NAMESPACE),
            self.database.clone(),
            self.archive.clone(),
            None,
        )
    }

    async fn recover_page(
        &self,
    ) -> (
        PendingProxySettlementRecoveryReport,
        crate::db::PendingProxySettlementRecoveryScan,
    ) {
        let journal = self.journal();
        assert!(journal.refresh_namespaces(&self.archive).await);
        let mut scan = crate::db::PendingProxySettlementRecoveryScan::default();
        let first = journal
            .recover_pending_proxy_settlements_page(&self.database, 100, &mut scan)
            .await
            .unwrap();
        if first.deferred == 0 {
            return (first, scan);
        }
        assert_eq!((first.deferred, first.settled), (1, 0));
        assert!(!journal.refresh_namespaces(&self.archive).await);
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

async fn pinned_fixture(history: &[&str]) -> Fixture {
    let mut fixture = Fixture::new().await;
    let mut config = crate::config::Config::for_test("sqlite::memory:".to_owned());
    config.terminal_namespace = Some(CURRENT_NAMESPACE.to_owned().try_into().unwrap());
    config.terminal_history_namespaces = history
        .iter()
        .map(|name| name.to_string().try_into().unwrap())
        .collect();
    fixture.archive = crate::archive::ArchiveStore::from_config(&config)
        .await
        .unwrap();
    fixture
}

#[tokio::test]
async fn early_replay_only_drains_explicit_history_directories() {
    let fixture = pinned_fixture(&[OLD_NAMESPACE, "second"]).await;
    let root = fixture.directory.path().join("early-terminals");
    let journal = crate::early_request::Journal::with_background(
        root.join(CURRENT_NAMESPACE),
        fixture.archive.terminal_scope(),
        fixture.database.clone(),
        false,
    );
    let now = crate::db::unix_millis();
    for name in [OLD_NAMESPACE, "second", "other-database"] {
        let record = crate::db::EarlyRequestTerminal {
            request_id: Uuid::now_v7(),
            tenant_id: fixture.claim.tenant_id,
            key_id: fixture.claim.key_id,
            created_at: now,
            completed_at: now,
            duration_ms: 0,
            protocol: "openai".into(),
            model: "recovery-model".into(),
            status_code: 503,
            error_code: "no_authorized_upstream_candidate".into(),
        };
        write_compact_receipt(
            &root.join(name),
            &serde_json::to_vec(&record).unwrap(),
            record.request_id,
        )
        .await
        .unwrap();
    }
    journal.drain_for_test().await;
    for (name, count) in [(OLD_NAMESPACE, 0), ("second", 0), ("other-database", 1)] {
        assert_eq!(std::fs::read_dir(root.join(name)).unwrap().count(), count);
    }
    #[cfg(unix)]
    {
        let foreign = root.join("other-database");
        let history = root.join(OLD_NAMESPACE);
        std::fs::rename(&history, root.join("empty")).unwrap();
        std::os::unix::fs::symlink(&foreign, &history).unwrap();
        journal.drain_for_test().await;
        let file = std::fs::read_dir(&foreign)
            .unwrap()
            .next()
            .unwrap()
            .unwrap();
        assert!(
            crate::terminal_journal::read_copy(&history.join(file.file_name()), u64::MAX)
                .await
                .is_err()
        );
    }
}

#[tokio::test]
async fn pinned_receipt_scope_excludes_other_databases_without_history() {
    let fixture = pinned_fixture(&[]).await;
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
    assert_eq!(
        fixture
            .archive
            .terminal_receipt_namespaces(CURRENT_NAMESPACE)
            .await
            .unwrap(),
        [CURRENT_NAMESPACE]
    );
    assert!(fixture.archive.terminal_receipts(OLD_NAMESPACE).is_err());
    assert!(
        fixture
            .archive
            .terminal_receipt_at(OLD_NAMESPACE, snapshot.receipt_id)
            .await
            .is_err()
    );
    let (report, _) = fixture.recover_page().await;
    assert_eq!((report.missing_receipt, report.settled), (1, 0));
    assert_eq!(fixture.financial().await.4, 0);
}

#[tokio::test]
async fn pinned_history_checks_remote_and_disk_before_settling() {
    let fixture = pinned_fixture(&[OLD_NAMESPACE, "second"]).await;
    let snapshot = fixture.snapshot(
        200,
        None,
        None,
        crate::model::RequestUsageBasis::ProviderReported,
        provider_usage(),
        false,
    );
    fixture.record_operational(&snapshot).await;
    let mut conflict = snapshot.clone();
    conflict.claim.as_mut().unwrap().fence = Uuid::now_v7();
    fixture.store_receipt("other-database", &conflict).await;
    fixture.store_receipt(OLD_NAMESPACE, &snapshot).await;
    fixture.store_receipt("second", &conflict).await;
    fixture.store_receipt(CURRENT_NAMESPACE, &snapshot).await;
    let journal = fixture.journal();
    for _ in 0..2 {
        journal.refresh_namespaces(&fixture.archive).await;
        assert!(
            journal
                .current_archive_snapshot(&fixture.archive, snapshot.receipt_id, None)
                .await
                .is_err()
        );
    }
    assert_eq!(fixture.financial().await.4, 0);
    let (report, _) = fixture.recover_page().await;
    assert_eq!((report.incompatible_receipt, report.settled), (1, 0));
    fixture.store_receipt("second", &snapshot).await;
    let dir = fixture.directory.path().join("second");
    tokio::fs::create_dir_all(&dir).await.unwrap();
    let path = dir.join(format!("{}.json", snapshot.receipt_id));
    tokio::fs::write(&path, serde_json::to_vec(&conflict).unwrap())
        .await
        .unwrap();
    let (report, _) = fixture.recover_page().await;
    assert_eq!((report.incompatible_receipt, report.settled), (1, 0));
    assert!(path.exists());
    assert_eq!(fixture.financial().await.4, 0);
    tokio::fs::write(&path, serde_json::to_vec(&snapshot).unwrap())
        .await
        .unwrap();
    let (report, _) = fixture.recover_page().await;
    assert_eq!(report.settled, 1);
    assert_eq!(fixture.financial().await.4, 1);
}

#[tokio::test]
async fn pinned_history_recovers_local_only_receipt_by_database_id() {
    let fixture = pinned_fixture(&[OLD_NAMESPACE, "second"]).await;
    let snapshot = fixture.snapshot(
        200,
        None,
        None,
        crate::model::RequestUsageBasis::ProviderReported,
        provider_usage(),
        false,
    );
    fixture.record_operational(&snapshot).await;
    let dir = fixture.directory.path().join("second");
    #[cfg(unix)]
    {
        let foreign = fixture.directory.path().join("other-database");
        write_compact_receipt(
            &foreign,
            &serde_json::to_vec(&snapshot).unwrap(),
            snapshot.receipt_id,
        )
        .await
        .unwrap();
        std::os::unix::fs::symlink(&foreign, &dir).unwrap();
        let (report, _) = fixture.recover_page().await;
        assert_eq!((report.deferred, report.settled), (1, 0));
        assert_eq!(fixture.financial().await.4, 0);
        std::fs::remove_file(&dir).unwrap();
    }
    write_compact_receipt(
        &dir,
        &serde_json::to_vec(&snapshot).unwrap(),
        snapshot.receipt_id,
    )
    .await
    .unwrap();
    let journal = fixture.journal();
    let mut scan = Default::default();
    for round in 0..2 {
        if round == 1 {
            // Even an identical additional copy changes the observed source set.
            write_compact_receipt(
                &fixture.directory.path().join(OLD_NAMESPACE),
                &serde_json::to_vec(&snapshot).unwrap(),
                snapshot.receipt_id,
            )
            .await
            .unwrap();
        }
        journal.refresh_namespaces(&fixture.archive).await;
        let report = journal
            .recover_pending_proxy_settlements_page(&fixture.database, 100, &mut scan)
            .await
            .unwrap();
        assert_eq!((report.deferred, report.settled), (1, 0));
        assert_eq!(fixture.financial().await.4, 0);
    }
    journal.refresh_namespaces(&fixture.archive).await;
    let report = journal
        .recover_pending_proxy_settlements_page(&fixture.database, 100, &mut scan)
        .await
        .unwrap();
    assert_eq!(report.settled, 1);
    assert_eq!(fixture.financial().await.4, 1);
}

fn provider_usage() -> TokenUsage {
    TokenUsage {
        input_tokens: 5,
        output_tokens: 7,
        ..TokenUsage::default()
    }
}

#[tokio::test]
async fn drain_requires_the_bound_original_but_not_a_future_coverage_ack() {
    use crate::gateway_body::request_spool::{request_body_object_key, request_body_staging_key};

    let fixture = Fixture::new().await;
    let db = &fixture.database;
    let writer = crate::archive::ArchiveStore::writer_memory_for_test();
    let request = fixture.claim.request_id;
    let bare = request_body_object_key(&request.to_string()).unwrap();
    let key = writer
        .select_staging_key(request_body_staging_key(&bare).unwrap())
        .unwrap();
    let source = format!("{}/body.json", key.canonical_prefix());
    assert_ne!(source, bare);
    let bind = async |locator: &str| {
        let mut tx = db.begin_write_transaction().await.unwrap();
        sqlx::query("UPDATE request_records SET request_object=$1 WHERE id=$2")
            .bind(locator)
            .bind(request.to_string())
            .execute(&mut *tx)
            .await
            .unwrap();
        tx.commit().await.unwrap();
    };
    writer.put(&bare, "wrong store".into()).await.unwrap();
    let journal = Journal::with_background(
        fixture.directory.path().join(CURRENT_NAMESPACE),
        db.clone(),
        writer.clone(),
        Some(RuntimeRole::Gateway),
    );
    let snapshot = fixture.snapshot(
        200,
        None,
        None,
        crate::model::RequestUsageBasis::ProviderReported,
        provider_usage(),
        false,
    );
    let seed = OwnedConversation::capture_owned(
        &fixture.key,
        serde_json::json!({}),
        &Default::default(),
        None,
        None,
    );
    journal.register_claim(fixture.claim.clone(), true);
    let id = journal.submit_with_preparation(snapshot, (), Some(seed), async { None });
    let mut drain = Box::pin(journal.drain());
    assert!(futures_util::poll!(&mut drain).is_pending());
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let progress = journal.progress.notified();
            {
                let pending = journal.pending.lock().unwrap();
                let entry = pending
                    .get(&id)
                    .expect("bare sibling cannot release the receipt");
                if entry.applied
                    && !entry.running
                    && entry.durable
                    && entry.published_revision == Some(entry.snapshot_revision)
                {
                    assert!(entry.conversation_pending && !entry.conversation_enqueued);
                    break;
                }
            }
            progress.await;
        }
    })
    .await
    .unwrap();
    assert!(futures_util::poll!(&mut drain).is_pending());
    let before = fixture.financial().await;
    assert_eq!((before.3, before.4, before.5), (Some(12), 1, 1));
    let (_, wire) = writer
        .terminal_receipt_at(CURRENT_NAMESPACE, id)
        .await
        .unwrap()
        .expect("missing original must retain durable evidence");
    // The first operational ACK observed a gap. Do not pin it across retries.
    writer.put(&source, "{}".into()).await.unwrap();
    bind(&source).await;
    tokio::time::timeout(Duration::from_secs(5), drain)
        .await
        .expect("exact source must release the journal without a coverage worker");
    assert!(!journal.contains_receipt_for_test(id));
    // Replay the actual pending wire after the write default moves. Only the
    // operational transaction can supply the original cache identity again.
    drop(journal);
    let tenant = fixture.claim.tenant_id;
    let old = writer
        .put_tenant_content(tenant, "{}".into())
        .await
        .unwrap();
    let frozen = writer.frozen_reader_for_test(true);
    let replacement = Journal::with_background(
        fixture.directory.path().join(CURRENT_NAMESPACE),
        db.clone(),
        frozen.clone(),
        None,
    );
    let receipt: Snapshot = serde_json::from_slice(&wire).unwrap();
    assert_eq!(receipt.receipt_id, id);
    assert!(matches!(
        receipt.conversation_state,
        ConversationState::Pending
    ));
    let replay = async || Box::pin(replacement.recover_one(db, receipt.clone(), Vec::new())).await;
    assert!(replay().await);
    // Promotion may replace the SQL locator while the receipt is outstanding.
    // Equal bytes in another store do not prove this request's published root.
    let current = frozen
        .put_tenant_content(tenant, "{}".into())
        .await
        .unwrap();
    assert_eq!(old.blake3_digest, current.blake3_digest);
    assert_ne!(old.object_locator, current.object_locator);
    frozen
        .publish_raw_capture(tenant, request, "request", &current)
        .await
        .unwrap();
    bind(&old.object_locator).await;
    assert!(!replay().await);
    bind(&current.object_locator).await;
    assert!(replay().await);
    let missing_key = frozen
        .select_staging_key(request_body_staging_key(&bare).unwrap())
        .unwrap();
    let missing = format!("{}/body.json", missing_key.canonical_prefix());
    assert_ne!(missing, source);
    bind(&missing).await;
    assert!(!frozen.source_object_exists(&missing).await.unwrap());
    assert!(
        !replay().await,
        "a published root alone cannot stand in for missing staging"
    );
    let identity = crate::db::ArchiveSpoolIdentity {
        tenant_id: tenant,
        request_id: request,
        reservation_id: fixture.claim.reservation_id,
    };
    db.record_request_source(identity, &missing, 2, *blake3::hash(b"{}").as_bytes(), true)
        .await
        .unwrap();
    assert!(replay().await);
    let receipt_binding = async |locator: &str, length: i64, digest: &str| {
        let mut tx = db.begin_write_transaction().await.unwrap();
        sqlx::query("UPDATE request_archive_spools SET bound_locator=$1,body_byte_count=$2,body_blake3=$3 WHERE request_id=$4")
            .bind(locator).bind(length).bind(digest).bind(request.to_string())
            .execute(&mut *tx).await.unwrap();
        tx.commit().await.unwrap();
    };
    receipt_binding(&source, 2, &current.blake3_digest).await;
    assert!(
        !replay().await,
        "same path in the former cache is not the bound source"
    );
    receipt_binding(&missing, 3, &current.blake3_digest).await;
    assert!(!replay().await, "wrong receipt length");
    let wrong_digest = blake3::hash(b"[]").to_hex().to_string();
    receipt_binding(&missing, 2, &wrong_digest).await;
    assert!(!replay().await, "wrong receipt digest");
    receipt_binding(&missing, 2, &current.blake3_digest).await;
    assert!(replay().await);
    assert_eq!(fixture.financial().await, before);
    assert!(!db.conversation_source_archived(request).await.unwrap());
    assert_eq!(frozen.get(&source).await.unwrap().as_ref(), b"{}");
    let mut tx = db.begin_write_transaction().await.unwrap();
    let count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM conversation_projection_outbox
         WHERE request_id=$1 AND tenant_id=$2 AND key_id=$3 AND projected_at IS NULL",
    )
    .bind(request.to_string())
    .bind(fixture.claim.tenant_id.to_string())
    .bind(fixture.claim.key_id.to_string())
    .fetch_one(&mut *tx)
    .await
    .unwrap();
    assert_eq!(count, 1, "the original body obligation survives drain");
    sqlx::query(
        "UPDATE conversation_projection_outbox SET semantic_snapshot_json=NULL WHERE request_id=$1",
    )
    .bind(request.to_string())
    .execute(&mut *tx)
    .await
    .unwrap();
    tx.commit().await.unwrap();
    assert!(
        !replay().await,
        "a NULL snapshot alone is not a reopened obligation"
    );
}

fn legacy_v1(snapshot: &Snapshot, keep_selected: bool) -> serde_json::Value {
    let mut wire = serde_json::to_value(snapshot).unwrap();
    wire.as_object_mut().unwrap().remove("attribution");
    wire["keep_selected"] = keep_selected.into();
    wire["last_dispatched"] = serde_json::Value::Null;
    wire
}

fn legacy_empty_dispatch_digest(snapshot: &Snapshot, keep_selected: bool) -> String {
    let attribution = if keep_selected {
        serde_json::json!({"kind": "keep_selected"})
    } else {
        serde_json::json!({"kind": "last_dispatched", "ids": null})
    };
    let previous = serde_json::to_vec(&serde_json::json!({
        "version": 1, "claim": snapshot.claim, "receipt_id": snapshot.receipt_id,
        "terminal": snapshot.operational_terminal, "attribution": attribution,
    }))
    .unwrap();
    blake3::hash(&previous).to_hex().to_string()
}

async fn legacy_undelivered_fixture() -> (Fixture, Snapshot) {
    let selected = (Uuid::now_v7(), Uuid::now_v7(), "selected-model");
    let fixture = Fixture::with_selection(8, 2, Some(selected)).await;
    let mut snapshot = fixture.snapshot(
        503,
        Some("upstream_unavailable"),
        None,
        crate::model::RequestUsageBasis::NotObserved,
        TokenUsage::default(),
        true,
    );
    snapshot.attribution = ProxyRequestUpstreamAttribution::LastDispatched(None);
    let terminal = snapshot.operational_terminal.as_ref().unwrap();
    // The old writer stored NULL dispatched IDs without clearing the
    // request's frozen selection. The current registration API clears it.
    let mut tx = fixture.database.begin_write_transaction().await.unwrap();
    let inserted = sqlx::query(
        "INSERT INTO proxy_operational_terminals (
            request_id,request_created_at,tenant_id,key_id,account_id,reservation_id,owner_token,
            fence,contract_digest,receipt_id,operational_digest,status_code,error_code,stage,
            completed_at,duration_ms,response_object,recorded_at,upstream_account_id,model_route_id)
         SELECT p.request_id,q.created_at,p.tenant_id,p.key_id,p.account_id,p.reservation_id,
            p.owner_token,p.fence,p.contract_digest,$1,$2,$3,$4,$5,$6,$7,$8,$6,NULL,NULL
         FROM pending_proxy_settlements p JOIN request_records q ON q.id=p.request_id
         WHERE p.request_id=$9 AND q.upstream_account_id=$10 AND q.model_route_id=$11 AND q.upstream_model=$12",
    )
    .bind(snapshot.receipt_id.to_string())
    .bind(legacy_empty_dispatch_digest(&snapshot, false))
    .bind(terminal.status_code)
    .bind(&terminal.error_code)
    .bind(&terminal.stage)
    .bind(terminal.completed_at)
    .bind(terminal.duration_ms)
    .bind(&terminal.response_object)
    .bind(snapshot.request_id.to_string())
    .bind(selected.0.to_string())
    .bind(selected.1.to_string())
    .bind(selected.2)
    .execute(&mut *tx)
    .await
    .unwrap();
    assert_eq!(inserted.rows_affected(), 1);
    tx.commit().await.unwrap();
    (fixture, snapshot)
}

#[tokio::test]
async fn only_legacy_undelivered_can_clear_the_frozen_selection_and_settle_zero_once() {
    let (fixture, snapshot) = legacy_undelivered_fixture().await;
    let mut unknown = legacy_v1(&snapshot, false);
    unknown["transport_not_delivered"] = false.into();
    fixture
        .store_wire(
            CURRENT_NAMESPACE,
            snapshot.receipt_id,
            serde_json::to_vec(&unknown).unwrap(),
        )
        .await;
    let (waiting, _) = fixture.recover_page().await;
    assert_eq!((waiting.awaiting_evidence, waiting.settled), (1, 0));

    // A current receipt with identical digest cannot opt into the old guard.
    fixture.store_receipt(CURRENT_NAMESPACE, &snapshot).await;
    let (blocked, _) = fixture.recover_page().await;
    assert_eq!((blocked.deferred, blocked.settled), (1, 0));
    let pending = fixture.financial().await;
    assert_eq!(pending.0, "pending");
    assert_eq!((pending.3, pending.4), (None, 0));

    let legacy = serde_json::to_vec(&legacy_v1(&snapshot, false)).unwrap();
    fixture
        .store_wire(CURRENT_NAMESPACE, snapshot.receipt_id, legacy)
        .await;
    let (recovered, _) = fixture.recover_page().await;
    assert_eq!((recovered.scanned, recovered.settled), (1, 1));
    assert_eq!(fixture.recover_page().await.0.settled, 0);
    let applied = fixture.financial().await;
    assert_eq!(applied.0, "applied");
    assert_eq!(applied.2, "settled");
    assert_eq!((applied.3, applied.4, applied.5), (Some(0), 1, 1));
    let mut tx = fixture.database.begin_write_transaction().await.unwrap();
    let cleared: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM request_records WHERE id=$1 AND completed_at IS NOT NULL
         AND upstream_account_id IS NULL AND model_route_id IS NULL AND upstream_model IS NULL",
    )
    .bind(snapshot.request_id.to_string())
    .fetch_one(&mut *tx)
    .await
    .unwrap();
    assert_eq!(cleared, 1);
    tx.commit().await.unwrap();
}

#[tokio::test]
async fn legacy_undelivered_rechecks_frozen_terms_identity_and_digest_after_scan() {
    let (fixture, snapshot) = legacy_undelivered_fixture().await;
    let candidate = fixture
        .database
        .pending_proxy_settlement_operational_recovery_page(100, &mut Default::default())
        .await
        .unwrap()
        .candidates
        .pop()
        .unwrap();
    let wire = serde_json::to_vec(&legacy_v1(&snapshot, false)).unwrap();
    let verified = recovery_snapshot(&wire, &candidate).unwrap();
    assert_eq!(
        verified.legacy_undelivered_digest,
        Some(candidate.operational_digest.clone())
    );
    let current = serde_json::to_vec(&snapshot).unwrap();
    let RecoveryReceipt::Ready(mixed) = verified_recovery_snapshot(
        vec![wire.into(), current.into()],
        &candidate,
        true,
        &mut Vec::new(),
    ) else {
        panic!("equivalent dispatch receipts should normalize together");
    };
    assert!(mixed.legacy_undelivered_digest.is_none());
    let request_id = snapshot.request_id.to_string();
    let mut tx = fixture.database.begin_write_transaction().await.unwrap();
    let contract: String = sqlx::query_scalar(
        "SELECT contract_json FROM pending_proxy_settlements WHERE request_id=$1",
    )
    .bind(&request_id)
    .fetch_one(&mut *tx)
    .await
    .unwrap();
    tx.commit().await.unwrap();
    let update = async |sql: &'static str, value: &str| {
        let mut tx = fixture.database.begin_write_transaction().await.unwrap();
        let updated = sqlx::query(sql)
            .bind(value)
            .bind(&request_id)
            .execute(&mut *tx)
            .await
            .unwrap();
        assert_eq!(updated.rows_affected(), 1);
        tx.commit().await.unwrap();
    };
    let settle = async || {
        fixture
            .database
            .finish_pending_proxy_settlement_with_legacy_proof(
                &candidate.claim,
                verified.receipt_id,
                crate::db::PendingProxySettlementEvidence::ConfirmedNotExecuted,
                verified.terminal().unwrap(),
                verified.attribution.clone(),
                verified.legacy_undelivered_digest.as_deref(),
            )
            .await
    };
    for (sql, original) in [
        (
            "UPDATE request_records SET upstream_model=$1 WHERE id=$2",
            "selected-model".to_owned(),
        ),
        (
            "UPDATE pending_proxy_settlements SET contract_json=$1 WHERE request_id=$2",
            contract,
        ),
        (
            "UPDATE proxy_operational_terminals SET owner_token=$1 WHERE request_id=$2",
            candidate.claim.owner_token.to_string(),
        ),
        (
            "UPDATE proxy_operational_terminals SET operational_digest=$1 WHERE request_id=$2",
            candidate.operational_digest,
        ),
    ] {
        update(sql, "{}").await;
        assert!(
            matches!(settle().await, Err(crate::error::AppError::Conflict(_))),
            "{sql}"
        );
        let pending = fixture.financial().await;
        assert_eq!(pending.0, "pending");
        assert_eq!((pending.3, pending.4), (None, 0));
        assert!(fixture.completed_at().await.is_none());
        update(sql, &original).await;
    }
    let ack = settle().await.unwrap();
    assert_eq!(ack.cost_micros, 0);
    assert_eq!(settle().await.unwrap(), ack);
    let applied = fixture.financial().await;
    assert_eq!((applied.3, applied.4, applied.5), (Some(0), 1, 1));
}

#[tokio::test]
async fn legacy_v1_empty_dispatch_preserves_both_digests_and_unknown_usage() {
    for keep_selected in [true, false] {
        let fixture = Fixture::new().await;
        let mut snapshot = fixture.snapshot(
            502,
            Some("upstream_unavailable"),
            None,
            crate::model::RequestUsageBasis::NotObserved,
            TokenUsage::default(),
            false,
        );
        if !keep_selected {
            snapshot.attribution = ProxyRequestUpstreamAttribution::LastDispatched(None);
        }
        // Recreate the digest input used by the original v1 writer.
        assert_eq!(
            fixture.record_operational(&snapshot).await,
            legacy_empty_dispatch_digest(&snapshot, keep_selected)
        );
        let wire = serde_json::to_vec(&legacy_v1(&snapshot, keep_selected)).unwrap();
        assert!(serde_json::from_slice::<Snapshot>(&wire).is_err());
        fixture
            .store_wire(OLD_NAMESPACE, snapshot.receipt_id, wire)
            .await;
        for _ in 0..2 {
            let (page, _) = fixture.recover_page().await;
            assert_eq!(
                (
                    page.awaiting_evidence,
                    page.incompatible_receipt,
                    page.settled
                ),
                (1, 0, 0)
            );
            let financial = fixture.financial().await;
            assert_eq!(financial.0, "pending");
            assert_eq!(financial.2, "reserved");
            assert_eq!((financial.3, financial.4), (None, 0));
        }
    }
}

#[tokio::test]
async fn discovery_waiters_exclude_io_errors_and_leave_overflow_to_periodic_recovery() {
    let (fixture, _) = legacy_undelivered_fixture().await;
    let mut candidate = fixture
        .database
        .pending_proxy_settlement_operational_recovery_page(1, &mut Default::default())
        .await
        .unwrap()
        .candidates
        .pop()
        .unwrap();
    let mut waiting = RecoveryWaiters::new();
    let mut report = PendingProxySettlementRecoveryReport::default();
    let pending = crate::error::AppError::storage("terminal_receipt_discovery_pending");
    let io = crate::error::AppError::storage("terminal_receipt_read_failed");
    report.defer_source::<1>(&mut waiting, candidate.clone(), &io);
    assert!(waiting.is_empty());
    let key = (candidate.receipt_id, candidate.claim.request_id);
    candidate.unknown_reason = Some("not authority".into());
    report.defer_source::<1>(&mut waiting, candidate.clone(), &pending);
    candidate.claim.request_id = Uuid::now_v7();
    report.defer_source::<1>(&mut waiting, candidate, &pending);
    assert_eq!(
        (waiting.len(), report.deferred, report.discovery_overflow),
        (1, 3, 1)
    );
    assert!(waiting[&key].unknown_reason.is_none());
}

#[tokio::test]
async fn exact_rechecks_retain_failed_batches_and_reject_replaced_authority() {
    let (fixture, _) = legacy_undelivered_fixture().await;
    let original = fixture
        .database
        .pending_proxy_settlement_operational_recovery_page(1, &mut Default::default())
        .await
        .unwrap()
        .candidates
        .pop()
        .unwrap();
    let mut queue = RecoveryQueue::default();
    // Two batches with one live request at the tail. A failed first query
    // must neither pop the tail nor block it behind a retry.
    for n in 1..2 * RECOVERY_BATCH_SIZE {
        let mut expired = original.clone();
        expired.receipt_id = Uuid::from_u128(n as u128);
        expired.claim.request_id = Uuid::from_u128(n as u128);
        queue
            .waiting
            .insert((expired.receipt_id, expired.claim.request_id), expired);
    }
    let key = (original.receipt_id, original.claim.request_id);
    queue.waiting.insert(key, original.clone());
    queue.schedule_inventory();
    let mut report = PendingProxySettlementRecoveryReport::default();
    let fail = Arc::new(|size: Option<usize>| {
        assert_eq!(size, Some(RECOVERY_BATCH_SIZE));
        Err(crate::error::AppError::internal("test_exact_read_failed"))
    });
    assert!(
        crate::db::test_support::SETTLEMENT_READ
            .scope(fail, queue.recheck_batch(&fixture.database, &mut report))
            .await
            .is_err()
    );
    queue.schedule_inventory();
    assert_eq!(queue.waiting.len(), 2 * RECOVERY_BATCH_SIZE);
    assert_eq!(queue.ready.len(), 2 * RECOVERY_BATCH_SIZE);
    let live = queue
        .recheck_batch(&fixture.database, &mut report)
        .await
        .unwrap();
    assert_eq!(live.len(), 1);
    assert_eq!(live[0].claim, original.claim);
    assert_eq!(report.scanned, RECOVERY_BATCH_SIZE as u64);
    assert!(
        queue
            .recheck_batch(&fixture.database, &mut report)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(report.scanned, RECOVERY_BATCH_SIZE as u64);
    assert!(queue.waiting.is_empty() && queue.ready.is_empty() && queue.queued.is_empty());

    let mut replaced = [original.clone(), original.clone(), original];
    replaced[0].claim.fence = Uuid::now_v7();
    replaced[1].receipt_id = Uuid::now_v7();
    replaced[2].operational_digest.push('0');
    assert!(
        fixture
            .database
            .recheck_pending_proxy_settlements(&[&replaced[0], &replaced[1], &replaced[2]])
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn worker_observes_staggered_v1_handoffs_past_a_failed_cursor_without_rescanning() {
    async fn wait(journal: &Journal, ready: impl Fn(&ReceiptDiscovery) -> bool) {
        while !ready(&journal.receipt_discovery.lock().unwrap()) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    let fixture = Fixture::new().await;
    let second = Fixture::admit(
        tempfile::tempdir().unwrap(),
        fixture.database.clone(),
        "pending-recovery-b",
        None,
    )
    .await;
    let store = async |request: &Fixture| {
        let snapshot = request.snapshot(
            200,
            None,
            None,
            crate::model::RequestUsageBasis::ProviderReported,
            provider_usage(),
            false,
        );
        assert_eq!(
            request.record_operational(&snapshot).await,
            legacy_empty_dispatch_digest(&snapshot, true)
        );
        fixture
            .store_wire(
                CURRENT_NAMESPACE,
                snapshot.receipt_id,
                serde_json::to_vec(&legacy_v1(&snapshot, true)).unwrap(),
            )
            .await;
        snapshot.receipt_id
    };
    let ids = [store(&fixture).await, store(&second).await];
    // Both requests precede more than two pages of unrelated pending rows
    // without operational evidence. Fail page two with the cursor past B.
    let mut tx = fixture.database.begin_write_transaction().await.unwrap();
    let tail = sqlx::query(
        "WITH RECURSIVE tail(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM tail WHERE n<205)
         INSERT INTO pending_proxy_settlements
         (request_id,tenant_id,key_id,account_id,reservation_id,owner_token,fence,contract_digest,contract_json,state,created_at,updated_at)
         SELECT 'tail-'||n,tenant_id,key_id,account_id,'tail-'||n,owner_token,fence,contract_digest,contract_json,state,created_at,
                (SELECT MAX(updated_at) FROM pending_proxy_settlements)
         FROM pending_proxy_settlements CROSS JOIN tail WHERE request_id=$1",
    )
    .bind(fixture.claim.request_id.to_string())
    .execute(&mut *tx)
    .await
    .unwrap();
    assert_eq!(tail.rows_affected(), 205);
    tx.commit().await.unwrap();
    let reads = Arc::new(Mutex::new(Vec::new()));
    let trace = reads.clone();
    let on_read = Arc::new(move |batch: Option<usize>| {
        let mut trace = trace.lock().unwrap();
        trace.push(batch);
        if trace.len() == 2 && batch.is_none() {
            return Err(crate::error::AppError::internal("test_cursor_read_failed"));
        }
        Ok(())
    });
    let journal = fixture.journal();
    assert!(journal.refresh_namespaces(&fixture.archive).await);
    let inventory = journal.complete_namespaces().unwrap();
    for id in ids {
        let sources = journal
            .verified_archive_sources(&fixture.archive, id, &inventory, ReceiptPath::Orphan)
            .await
            .unwrap();
        assert!(serde_json::from_slice::<Snapshot>(&sources[0].1).is_err());
    }
    let (stop, shutdown) = tokio::sync::watch::channel(false);
    let recovery =
        journal.run_settlement_recovery(&fixture.database, Duration::from_secs(300), shutdown);
    let discovery = async {
        wait(&journal, |d| {
            ids.iter()
                .all(|id| d.probes.get(id) == Some(&Probe::DatabaseWaiting))
        })
        .await;
        for (id, request) in ids.into_iter().zip([&fixture, &second]) {
            journal.defer_probe_to_database(id, inventory.generation);
            // B hands off only after A's exact probe, in the same generation.
            wait(&journal, |d| {
                d.pending
                    .get(&id)
                    .is_some_and(|entry| entry.path == ReceiptPath::Database && entry.seen)
            })
            .await;
            let pending = request.financial().await;
            assert_eq!((pending.1, pending.3, pending.4), (None, None, 0));
        }
        assert_eq!(
            journal.complete_namespaces().unwrap().generation,
            inventory.generation
        );
        // Identical names, new complete generation. Stop only after the
        // second probe consumes the observation; the in-flight page must finish.
        assert!(!journal.refresh_namespaces(&fixture.archive).await);
        wait(&journal, |d| d.pending.is_empty()).await;
        stop.send(true).unwrap();
    };
    tokio::time::timeout(Duration::from_secs(10), async {
        tokio::join!(
            crate::db::test_support::SETTLEMENT_READ.scope(on_read, recovery),
            discovery
        );
    })
    .await
    .expect("a fresh discovery must wake pending DB recovery");
    assert_eq!(
        *reads.lock().unwrap(),
        [None, None, Some(1), Some(1), Some(2)]
    );
    let applied = [fixture.financial().await, second.financial().await];
    for row in &applied {
        assert_eq!(row.0, "applied");
        assert_eq!((row.3, row.4, row.5), (Some(12), 1, 1));
    }
    assert_eq!(fixture.recover_page().await.0.settled, 0);
    assert_eq!(
        [fixture.financial().await, second.financial().await],
        applied
    );
}

#[tokio::test]
async fn legacy_v1_pinned_copy_requires_unambiguous_attribution_and_exact_evidence() {
    let fixture = pinned_fixture(&[OLD_NAMESPACE]).await;
    let snapshot = fixture.snapshot(
        200,
        None,
        None,
        crate::model::RequestUsageBasis::ProviderReported,
        provider_usage(),
        false,
    );
    fixture.record_operational(&snapshot).await;
    fixture.store_receipt(CURRENT_NAMESPACE, &snapshot).await;
    let legacy = legacy_v1(&snapshot, true);
    let mut pair = legacy_v1(&snapshot, false);
    pair["last_dispatched"] = serde_json::json!([Uuid::now_v7(), Uuid::now_v7()]);
    let mut mixed = legacy.clone();
    mixed["attribution"] = serde_json::json!({"kind": "keep_selected"});
    let mut wrong_claim = legacy.clone();
    wrong_claim["claim"]["fence"] = serde_json::json!(Uuid::now_v7());
    let mut wrong_status = legacy.clone();
    wrong_status["status_code"] = 201.into();
    let mut wrong_ceiling = legacy.clone();
    wrong_ceiling["input_token_ceiling"] = 11.into();
    for (wire, reason) in [
        (pair, ReceiptMismatch::LegacyDispatchWithoutModel),
        (mixed, ReceiptMismatch::Decode),
        (wrong_claim, ReceiptMismatch::Claim),
        (wrong_status, ReceiptMismatch::OperationalFields),
        (wrong_ceiling, ReceiptMismatch::InvalidTerminal),
        (
            legacy_v1(&snapshot, false),
            ReceiptMismatch::OperationalDigest,
        ),
    ] {
        fixture
            .store_wire(
                OLD_NAMESPACE,
                snapshot.receipt_id,
                serde_json::to_vec(&wire).unwrap(),
            )
            .await;
        let (page, _) = fixture.recover_page().await;
        assert_eq!((page.incompatible_receipt, page.settled), (1, 0));
        assert_eq!(page.incompatible_by_reason[&reason], 1);
        let financial = fixture.financial().await;
        assert_eq!(financial.0, "pending");
        assert_eq!((financial.3, financial.4), (None, 0));
    }

    let wire = serde_json::to_string(&legacy).unwrap();
    let mut incomplete = legacy;
    incomplete
        .as_object_mut()
        .unwrap()
        .remove("last_dispatched");
    assert_eq!(
        legacy_recovery_snapshot(&serde_json::to_vec(&incomplete).unwrap()).err(),
        Some(ReceiptMismatch::Decode)
    );
    let duplicate = wire.replacen('{', r#"{"keep_selected":false,"#, 1);
    assert_eq!(
        legacy_recovery_snapshot(duplicate.as_bytes()).err(),
        Some(ReceiptMismatch::Decode)
    );
    fixture
        .store_wire(OLD_NAMESPACE, snapshot.receipt_id, wire.into_bytes())
        .await;
    assert_eq!(fixture.recover_page().await.0.settled, 1);
    assert_eq!(fixture.recover_page().await.0.settled, 0);
    let financial = fixture.financial().await;
    assert_eq!((financial.3, financial.4), (Some(12), 1));
}

#[tokio::test]
async fn blocked_worker_checkout_does_not_consume_live_terminal_capacity() {
    let fixture = Fixture::with_limits(1, 1).await;
    let main = &fixture.database;
    let journal = Journal::with_background(
        fixture.directory.path().join(CURRENT_NAMESPACE),
        main.independent_persistence_pool_for("pending-terminals"),
        fixture.archive.clone(),
        None,
    );
    // Hold the only checkout, not a SQLite write transaction.
    let _held = main
        .acquire_readiness_connection(
            &crate::db::DatabaseReadinessProgress::new(),
            crate::db::DatabaseReadinessStage::Ping,
        )
        .await
        .unwrap();
    let snapshot = fixture.snapshot(
        200,
        None,
        None,
        crate::model::RequestUsageBasis::ProviderReported,
        provider_usage(),
        false,
    );
    let mut other = snapshot.clone();
    other.receipt_id = Uuid::now_v7();
    other.request_id = Uuid::now_v7();
    other.claim.as_mut().unwrap().request_id = other.request_id;
    let other_id = other.receipt_id;
    let mut worker = Box::pin(journal.recover_one(main, other, Vec::new()));
    assert!(futures_util::poll!(&mut worker).is_pending());
    assert!(journal.contains_receipt_for_test(other_id));

    journal.register_claim(fixture.claim.clone(), false);
    let id = journal.submit_with_preparation(snapshot, (), None, async { None });
    tokio::time::timeout(
        Duration::from_secs(5),
        journal.record_operational_receipt(&journal.database, id),
    )
    .await
    .expect("worker checkout must not gate the live pool")
    .unwrap();
    assert!(
        journal.pending.lock().unwrap()[&id]
            .writes
            .operational
            .initialized()
    );
    assert!(journal.contains_receipt_for_test(other_id));
}

#[tokio::test]
async fn cancelled_recovery_releases_only_its_residency_and_replays_once() {
    let fixture = Fixture::with_limits(1, 1).await;
    let journal = fixture.journal();
    let snapshot = fixture.snapshot(
        200,
        None,
        None,
        crate::model::RequestUsageBasis::ProviderReported,
        provider_usage(),
        false,
    );
    let id = snapshot.receipt_id;
    fixture.store_receipt(CURRENT_NAMESPACE, &snapshot).await;
    let held = fixture
        .database
        .acquire_readiness_connection(
            &crate::db::DatabaseReadinessProgress::new(),
            crate::db::DatabaseReadinessStage::Ping,
        )
        .await
        .unwrap();
    let mut first = Box::pin(journal.recover_one(&fixture.database, snapshot.clone(), Vec::new()));
    assert!(futures_util::poll!(&mut first).is_pending());
    assert!(journal.contains_receipt_for_test(id));
    drop(first);
    assert!(!journal.contains_receipt_for_test(id));
    assert!(
        fixture
            .archive
            .source_object_exists(&journal.receipt_location(id))
            .await
            .unwrap()
    );
    drop(held);
    assert!(
        journal
            .recover_one(&fixture.database, snapshot, Vec::new())
            .await
    );
    assert!(!journal.contains_receipt_for_test(id));
    let financial = fixture.financial().await;
    assert_eq!(financial.0, "applied");
    assert_eq!((financial.4, financial.5), (1, 1));
}

#[test]
fn control_keeps_local_recovery_without_background_archive_enumeration() {
    use RecoveryLane::*;
    assert_eq!(RecoveryLane::for_role(RuntimeRole::Control), &[LocalOnly]);
    for role in [RuntimeRole::Gateway, RuntimeRole::Worker, RuntimeRole::All] {
        assert_eq!(RecoveryLane::for_role(role), &[Local, Namespaces, Orphans]);
    }
    assert!(RecoveryLane::for_role(RuntimeRole::ConversationProjector).is_empty());
}

#[tokio::test]
async fn control_discovers_only_for_valid_local_work_and_worker_cannot_settle_it_again() {
    let fixture = Fixture::new().await;
    let control = fixture.journal();
    let worker = fixture.journal();
    let mut local = ControlScan::default();
    let snapshot = fixture.snapshot(
        200,
        None,
        None,
        crate::model::RequestUsageBasis::ProviderReported,
        provider_usage(),
        false,
    );
    fixture.record_operational(&snapshot).await;
    tokio::fs::create_dir_all(&control.directory).await.unwrap();
    let path = control
        .directory
        .join(format!("{}.json", snapshot.receipt_id));
    tokio::fs::write(&path, b"invalid").await.unwrap();
    tokio::time::timeout(
        Duration::from_secs(5),
        crate::archive::ArchiveStore::with_stalled_receipt_lists(async {
            assert!(
                !control
                    .recover_local_pass(&fixture.database, Some(&mut local))
                    .await
            );
        }),
    )
    .await
    .expect("invalid cache triggered archive discovery");
    assert_eq!(control.receipt_discovery.lock().unwrap().started, 0);

    tokio::fs::write(&path, serde_json::to_vec(&snapshot).unwrap())
        .await
        .unwrap();
    assert!(
        !control
            .recover_local_pass(&fixture.database, Some(&mut local))
            .await
    );
    assert_eq!(control.receipt_discovery.lock().unwrap().started, 1);
    assert_eq!(fixture.financial().await.4, 0);
    assert!(path.exists());
    // A worker can already have observed the pending row before the
    // inherited local receipt is recovered by the control process.
    worker.refresh_namespaces(&fixture.archive).await;
    let mut scan = crate::db::PendingProxySettlementRecoveryScan::default();
    let page = worker
        .recover_pending_proxy_settlements_page(&fixture.database, 100, &mut scan)
        .await
        .unwrap();
    assert_eq!((page.deferred, page.settled), (1, 0));
    assert!(
        control
            .recover_local_pass(&fixture.database, Some(&mut local))
            .await
    );
    assert!(!path.exists());
    assert!(
        !control
            .recover_local_pass(&fixture.database, Some(&mut local))
            .await
    );
    assert_eq!(control.receipt_discovery.lock().unwrap().started, 2);
    worker.refresh_namespaces(&fixture.archive).await;
    let repeat = worker
        .recover_pending_proxy_settlements_page(&fixture.database, 100, &mut scan)
        .await
        .unwrap();
    assert_eq!(repeat, PendingProxySettlementRecoveryReport::default());
    let after = fixture.financial().await;
    assert_eq!((after.3, after.4, after.5), (Some(12), 1, 1));
}

#[tokio::test]
async fn control_renews_expired_inventory_in_place_and_resumes_after_failed_refresh() {
    for fail_refresh in [false, true] {
        let fixture = Fixture::new().await;
        let control = fixture.journal();
        let mut scan = ControlScan::default();
        tokio::fs::create_dir_all(&control.directory).await.unwrap();
        let mut snapshot = fixture.snapshot(
            200,
            None,
            None,
            crate::model::RequestUsageBasis::ProviderReported,
            provider_usage(),
            false,
        );
        for _ in 0..4 {
            snapshot.receipt_id = Uuid::now_v7();
            tokio::fs::write(
                control
                    .directory
                    .join(format!("{}.json", snapshot.receipt_id)),
                serde_json::to_vec(&snapshot).unwrap(),
            )
            .await
            .unwrap();
        }
        tokio::time::pause();
        {
            let pass = control.recover_local_pass(&fixture.database, Some(&mut scan));
            tokio::pin!(pass);
            // Poll between file reads; the pass retains its actual ReadDir.
            // No assumption about filesystem iteration order is required.
            let mut expired = false;
            let mut failed = false;
            loop {
                if let std::task::Poll::Ready(progressed) = futures_util::poll!(&mut pass) {
                    assert!(!progressed);
                    break;
                }
                let (count, started) = {
                    let state = control.receipt_discovery.lock().unwrap();
                    (state.pending.len(), state.started)
                };
                if !expired && count == 1 {
                    tokio::time::advance(RECOVERY_MAX_INTERVAL).await;
                    expired = true;
                } else if fail_refresh && !failed && started == 2 {
                    // A LIST completing outside its freshness window cannot
                    // authorize any GETs. The lane must back off at this file.
                    tokio::time::advance(RECOVERY_MAX_INTERVAL).await;
                    failed = true;
                }
                tokio::task::yield_now().await;
            }
            assert!(expired);
            assert_eq!(failed, fail_refresh);
        }
        tokio::time::resume();
        assert_eq!(control.receipt_discovery.lock().unwrap().started, 2);
        assert_eq!(scan.resume.is_some(), fail_refresh);
        if fail_refresh {
            assert_eq!(control.receipt_discovery.lock().unwrap().pending.len(), 1);
            assert!(
                !control
                    .recover_local_pass(&fixture.database, Some(&mut scan))
                    .await
            );
            assert!(scan.resume.is_none());
        }
        let state = control.receipt_discovery.lock().unwrap();
        assert_eq!(state.started, 2 + u64::from(fail_refresh));
        assert_eq!(state.pending.len(), 4);
        assert_eq!(
            state
                .pending
                .values()
                .filter(|item| item.started == 1)
                .count(),
            1
        );
    }
}

#[tokio::test]
async fn stalled_namespace_refresh_does_not_block_current_or_historical_exact_replay() {
    for namespace in [CURRENT_NAMESPACE, OLD_NAMESPACE] {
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
        fixture.store_receipt(namespace, &snapshot).await;
        let journal = fixture.journal();
        assert!(journal.refresh_namespaces(&fixture.archive).await);
        let first = journal
            .recover_pending_proxy_settlements_page(&fixture.database, 100, &mut Default::default())
            .await
            .unwrap();
        assert_eq!(first.deferred, 1);
        assert!(!journal.refresh_namespaces(&fixture.archive).await);
        crate::archive::ArchiveStore::with_stalled_receipt_lists(async {
            let mut scan = crate::db::PendingProxySettlementRecoveryScan::default();
            tokio::select! {
                biased;
                _ = journal.refresh_namespaces(&fixture.archive) => panic!("LIST did not stall"),
                page = journal.recover_pending_proxy_settlements_page(&fixture.database, 100, &mut scan) => {
                    assert_eq!(page.unwrap().settled, 1);
                },
                _ = tokio::time::sleep(Duration::from_secs(5)) => panic!("exact replay waited for LIST"),
            }
        }).await;
        let financial = fixture.financial().await;
        assert_eq!((financial.3, financial.4, financial.5), (Some(12), 1, 1));
    }
}

#[tokio::test]
async fn cold_discovery_defers_replay_but_not_new_publications_or_db_pages() {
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
    let journal = fixture.journal();
    tokio::fs::create_dir_all(&journal.directory).await.unwrap();
    tokio::fs::write(
        journal
            .directory
            .join(format!("{}.json", snapshot.receipt_id)),
        serde_json::to_vec(&snapshot).unwrap(),
    )
    .await
    .unwrap();
    let mut live = snapshot.clone();
    live.receipt_id = Uuid::now_v7();
    let mut scan = crate::db::PendingProxySettlementRecoveryScan::default();
    crate::archive::ArchiveStore::with_stalled_receipt_lists(async {
        tokio::select! {
            biased;
            _ = journal.refresh_namespaces(&fixture.archive) => panic!("discovery stopped"),
            () = async {
                assert!(journal.current_archive_snapshot(&fixture.archive, snapshot.receipt_id, None).await.is_err());
                assert!(!journal.recover_local(&fixture.database).await);
                let mut waiting = RecoveryWaiters::new();
                let mut page = PendingProxySettlementRecoveryReport::default();
                journal.recover_periodic_page(&fixture.database, 100, &mut scan, &mut waiting, &mut page).await.unwrap();
                assert_eq!((page.scanned, page.deferred, page.missing_receipt), (1, 1, 0));
                assert!(waiting.contains_key(&(snapshot.receipt_id, fixture.claim.request_id)));
                assert!(journal.publish_receipt(&live, None).await.is_some());
            } => {},
            _ = tokio::time::sleep(Duration::from_secs(5)) => panic!("foreground work waited for LIST"),
        }
    }).await;
    assert!(
        fixture
            .archive
            .terminal_receipt_at(CURRENT_NAMESPACE, snapshot.receipt_id)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        fixture
            .archive
            .terminal_receipt_at(CURRENT_NAMESPACE, live.receipt_id)
            .await
            .unwrap()
            .is_some()
    );
    let before = fixture.financial().await;
    assert_eq!((before.1, before.3, before.4), (None, None, 0));
    assert!(journal.refresh_namespaces(&fixture.archive).await);
    let gap = journal
        .recover_pending_proxy_settlements_page(&fixture.database, 100, &mut scan)
        .await
        .unwrap();
    assert_eq!((gap.deferred, gap.settled), (1, 0));
    assert_eq!(fixture.financial().await.4, 0);
    // Even with an identical namespace list, a later successful discovery
    // followed by fresh exact reads permits local-only recovery exactly once.
    assert!(!journal.refresh_namespaces(&fixture.archive).await);
    let recovered = journal
        .recover_pending_proxy_settlements_page(&fixture.database, 100, &mut scan)
        .await
        .unwrap();
    assert_eq!(recovered.settled, 1);
    let repeated = journal
        .recover_pending_proxy_settlements_page(&fixture.database, 100, &mut scan)
        .await
        .unwrap();
    assert_eq!(repeated, PendingProxySettlementRecoveryReport::default());
    let financial = fixture.financial().await;
    assert_eq!((financial.3, financial.4, financial.5), (Some(12), 1, 1));
}

#[tokio::test]
async fn expired_inventory_cannot_publish_local_over_conflicting_historical_amount() {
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
    let journal = fixture.journal();
    assert!(journal.refresh_namespaces(&fixture.archive).await);
    let mut historical = snapshot.clone();
    historical.usage.input_tokens += 1;
    fixture.store_receipt(OLD_NAMESPACE, &historical).await;
    tokio::fs::create_dir_all(&journal.directory).await.unwrap();
    let path = journal
        .directory
        .join(format!("{}.json", snapshot.receipt_id));
    tokio::fs::write(&path, serde_json::to_vec(&snapshot).unwrap())
        .await
        .unwrap();
    let cold = fixture.journal();
    assert!(!cold.recover_local(&fixture.database).await);
    assert!(
        fixture
            .archive
            .terminal_receipt_at(CURRENT_NAMESPACE, snapshot.receipt_id)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(fixture.financial().await.4, 0);
    tokio::time::pause();
    tokio::time::advance(RECOVERY_MAX_INTERVAL).await;
    tokio::time::resume();
    let mut scan = crate::db::PendingProxySettlementRecoveryScan::default();
    assert!(!journal.recover_local(&fixture.database).await);
    let expired = journal
        .recover_pending_proxy_settlements_page(&fixture.database, 100, &mut scan)
        .await
        .unwrap();
    assert_eq!((expired.deferred, expired.missing_receipt), (1, 0));
    assert!(journal.refresh_namespaces(&fixture.archive).await);
    assert!(!journal.recover_local(&fixture.database).await);
    let gap = journal
        .recover_pending_proxy_settlements_page(&fixture.database, 100, &mut scan)
        .await
        .unwrap();
    assert_eq!(gap.deferred, 1);
    journal.refresh_namespaces(&fixture.archive).await;
    let conflict = journal
        .recover_pending_proxy_settlements_page(&fixture.database, 100, &mut scan)
        .await
        .unwrap();
    assert_eq!(conflict.incompatible_receipt, 1);
    assert!(path.exists());
    assert!(
        fixture
            .archive
            .terminal_receipt_at(CURRENT_NAMESPACE, snapshot.receipt_id)
            .await
            .unwrap()
            .is_none()
    );
    let financial = fixture.financial().await;
    assert_eq!(
        (financial.0.as_str(), financial.3, financial.4),
        ("pending", None, 0)
    );
    fixture.store_receipt(OLD_NAMESPACE, &snapshot).await;
    let retry = journal
        .recover_pending_proxy_settlements_page(&fixture.database, 100, &mut scan)
        .await
        .unwrap();
    assert_eq!(retry.deferred, 1);
    // The same generation already probed the conflict. The next observes
    // the repair and a subsequent discovery covers that observation.
    for expected in [0, 1, 0] {
        journal.refresh_namespaces(&fixture.archive).await;
        let page = journal
            .recover_pending_proxy_settlements_page(&fixture.database, 100, &mut scan)
            .await
            .unwrap();
        assert_eq!(page.settled, expected);
    }
    let after = fixture.financial().await;
    assert_eq!((after.3, after.4, after.5), (Some(12), 1, 1));
}

#[tokio::test]
async fn fresh_inventory_miss_cannot_hide_a_new_conflicting_namespace() {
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
    let journal = fixture.journal();
    assert!(journal.refresh_namespaces(&fixture.archive).await);
    let mut historical = snapshot.clone();
    historical.usage.input_tokens += 1;
    fixture.store_receipt(OLD_NAMESPACE, &historical).await;
    tokio::fs::create_dir_all(&journal.directory).await.unwrap();
    let path = journal
        .directory
        .join(format!("{}.json", snapshot.receipt_id));
    tokio::fs::write(&path, serde_json::to_vec(&snapshot).unwrap())
        .await
        .unwrap();
    let mut scan = crate::db::PendingProxySettlementRecoveryScan::default();
    crate::archive::ArchiveStore::with_stalled_receipt_lists(async {
        tokio::select! {
            biased;
            _ = journal.refresh_namespaces(&fixture.archive) => panic!("LIST did not stall"),
            () = async {
                assert!(!journal.recover_local(&fixture.database).await);
                for _ in 0..2 {
                    let page = journal.recover_pending_proxy_settlements_page(&fixture.database, 100, &mut scan).await.unwrap();
                    assert_eq!((page.deferred, page.settled, page.missing_receipt), (1, 0, 0));
                }
            } => {},
            _ = tokio::time::sleep(Duration::from_secs(5)) => panic!("gap triggered an inline LIST"),
        }
    }).await;
    assert_eq!(fixture.financial().await.4, 0);
    assert!(journal.refresh_namespaces(&fixture.archive).await);
    assert!(!journal.recover_local(&fixture.database).await);
    let page = journal
        .recover_pending_proxy_settlements_page(&fixture.database, 100, &mut scan)
        .await
        .unwrap();
    assert_eq!((page.incompatible_receipt, page.settled), (1, 0));
    assert!(path.exists());
    assert!(
        fixture
            .archive
            .terminal_receipt_at(CURRENT_NAMESPACE, snapshot.receipt_id)
            .await
            .unwrap()
            .is_none()
    );
    let after = fixture.financial().await;
    assert_eq!((after.0.as_str(), after.3, after.4), ("pending", None, 0));
}

#[test]
fn only_a_discovery_started_after_observation_covers_unchanged_evidence() {
    let mut gaps = ReceiptDiscovery {
        started: 2,
        ..Default::default()
    };
    let first = Uuid::now_v7();
    let second = Uuid::now_v7();
    let local = blake3::hash(b"local");
    let other = blake3::hash(b"other");
    let path = ReceiptPath::Local;
    assert!(!gaps.verified(first, local, 1, path));
    assert!(!gaps.verified(first, local, 2, path));
    assert!(!gaps.verified(second, other, 2, path));
    gaps.started = 3;
    assert!(gaps.verified(first, local, 3, path));
    assert!(gaps.verified(second, other, 3, path));
    assert!(!gaps.verified(first, local, 3, path));
    gaps.started = 4;
    assert!(!gaps.verified(first, blake3::hash(b"changed"), 4, path));
}

#[test]
fn bounded_window_rechecks_every_receipt_despite_a_repeating_oversized_prefix() {
    let path = ReceiptPath::Database;
    for reverse in [false, true] {
        let mut window = DiscoveryWindow::<2>::default();
        let mut ids = (1..=11).map(Uuid::from_u128).collect::<Vec<_>>();
        if reverse {
            ids.reverse();
        }
        let mut passed = std::collections::HashSet::new();
        for generation in 1..=48 {
            window.started = generation;
            // Do not remove successful IDs: unknown receipts at the front
            // of a real scan may stay in the durable queue indefinitely.
            for &id in &ids {
                if window.claim(id, generation, path)
                    && window.verified(id, blake3::hash(id.as_bytes()), generation, path)
                {
                    assert!(generation > 1);
                    passed.insert(id);
                }
                assert!(window.pending.len() <= 2);
                assert!(window.probes.len() <= 2);
            }
            window.finish_pass(path);
        }
        assert_eq!(passed.len(), ids.len());
    }
}

#[test]
fn full_window_preserves_slow_rechecks_and_reclaims_only_after_source_pass() {
    let mut window = DiscoveryWindow::<1> {
        started: 1,
        ..Default::default()
    };
    let retained = Uuid::from_u128(1);
    let other = Uuid::from_u128(2);
    let digest = blake3::hash(b"receipt");
    let path = ReceiptPath::Orphan;
    assert!(!window.verified(retained, digest, 1, path));
    window.finish_pass(path);
    for generation in 2..=10 {
        window.started = generation;
        assert!(!window.claim(other, generation, ReceiptPath::Database));
        window.finish_pass(ReceiptPath::Database);
    }
    assert!(window.claim(retained, 10, path));
    assert!(window.verified(retained, digest, 10, path));
    assert!(window.claim(other, 10, path));
    assert!(!window.verified(other, digest, 10, path));
    window.finish_pass(path);
    assert!(window.pending.contains_key(&other));
    window.finish_pass(path);
    assert!(window.pending.is_empty());
}

#[tokio::test]
async fn current_hit_requires_later_discovery_and_detects_new_conflicting_namespace() {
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
    fixture.store_receipt(CURRENT_NAMESPACE, &snapshot).await;
    let journal = fixture.journal();
    tokio::fs::create_dir_all(&journal.directory).await.unwrap();
    let path = journal
        .directory
        .join(format!("{}.json", snapshot.receipt_id));
    tokio::fs::write(&path, serde_json::to_vec(&snapshot).unwrap())
        .await
        .unwrap();
    let mut scan = crate::db::PendingProxySettlementRecoveryScan::default();
    assert!(journal.refresh_namespaces(&fixture.archive).await);
    let first = journal
        .recover_pending_proxy_settlements_page(&fixture.database, 100, &mut scan)
        .await
        .unwrap();
    assert_eq!((first.deferred, first.settled), (1, 0));
    let mut other = snapshot.clone();
    other.usage.input_tokens += 1;
    fixture.store_receipt(OLD_NAMESPACE, &other).await;
    assert!(!journal.recover_local(&fixture.database).await);
    assert!(
        !journal
            .recover_archive(&fixture.archive, &fixture.database)
            .await
    );
    assert_eq!(fixture.financial().await.4, 0);

    assert!(journal.refresh_namespaces(&fixture.archive).await);
    assert!(
        !journal
            .recover_archive(&fixture.archive, &fixture.database)
            .await
    );
    assert!(!journal.recover_local(&fixture.database).await);
    let conflict = journal
        .recover_pending_proxy_settlements_page(&fixture.database, 100, &mut scan)
        .await
        .unwrap();
    assert_eq!((conflict.incompatible_receipt, conflict.settled), (1, 0));
    assert!(path.exists());
    assert_eq!(fixture.financial().await.4, 0);
    fixture.store_receipt(OLD_NAMESPACE, &snapshot).await;
    for expected in [0, 1, 0] {
        assert!(!journal.refresh_namespaces(&fixture.archive).await);
        let page = journal
            .recover_pending_proxy_settlements_page(&fixture.database, 100, &mut scan)
            .await
            .unwrap();
        assert_eq!(page.settled, expected);
    }
    let after = fixture.financial().await;
    assert_eq!((after.3, after.4, after.5), (Some(12), 1, 1));
}

#[tokio::test]
async fn orphan_stream_continues_after_item_error_and_rechecks_known_tail_after_terminal_error() {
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
    fixture.store_receipt(CURRENT_NAMESPACE, &snapshot).await;
    let journal = fixture.journal();
    for terminal_error in [false, true] {
        journal.refresh_namespaces(&fixture.archive).await;
        let mut entries = vec![Err(crate::error::AppError::NotFound)];
        if !terminal_error {
            entries.push(Ok((journal.receipt_location(snapshot.receipt_id), None)));
        }
        assert!(
            !journal
                .recover_orphan_stream(
                    &fixture.archive,
                    &fixture.database,
                    futures_util::stream::iter(entries)
                )
                .await
        );
        assert_eq!(fixture.financial().await.4, i64::from(terminal_error));
    }
}

#[test]
fn exact_probe_claims_are_per_receipt_and_generation() {
    let mut discovery = ReceiptDiscovery::default();
    let id = Uuid::now_v7();
    assert!(discovery.claim(id, 1, ReceiptPath::Local));
    assert!(!discovery.claim(id, 1, ReceiptPath::Database));
    assert!(!discovery.claim(id, 1, ReceiptPath::Orphan));
    assert!(discovery.claim(Uuid::now_v7(), 1, ReceiptPath::Database));
    assert!(discovery.claim(id, 2, ReceiptPath::Database));
    assert!(!discovery.claim(id, 1, ReceiptPath::Local));
    assert!(!discovery.claim(id, 2, ReceiptPath::Orphan));
}

#[tokio::test]
async fn conflicting_exact_copies_cannot_race_the_orphan_scan_or_local_cache() {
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
    fixture.store_receipt(CURRENT_NAMESPACE, &snapshot).await;
    let mut other = snapshot.clone();
    other.usage.input_tokens += 1;
    fixture.store_receipt(OLD_NAMESPACE, &other).await;
    let journal = fixture.journal();
    let mut scan = crate::db::PendingProxySettlementRecoveryScan::default();
    let cold = journal
        .recover_pending_proxy_settlements_page(&fixture.database, 100, &mut scan)
        .await
        .unwrap();
    assert_eq!((cold.deferred, cold.missing_receipt), (1, 0));
    assert!(fixture.financial().await.1.is_none());
    assert!(journal.refresh_namespaces(&fixture.archive).await);
    assert!(
        !journal
            .recover_archive(&fixture.archive, &fixture.database)
            .await
    );
    tokio::fs::create_dir_all(&journal.directory).await.unwrap();
    tokio::fs::write(
        journal
            .directory
            .join(format!("{}.json", snapshot.receipt_id)),
        serde_json::to_vec(&snapshot).unwrap(),
    )
    .await
    .unwrap();
    assert!(!journal.recover_local(&fixture.database).await);
    let (page, _) = fixture.recover_page().await;
    assert_eq!(page.incompatible_receipt, 1);
    assert_eq!(
        page.incompatible_by_reason[&ReceiptMismatch::ConflictingCopies],
        1
    );
    let financial = fixture.financial().await;
    assert_eq!((financial.0.as_str(), financial.4), ("pending", 0));
}

#[tokio::test]
async fn split_receipts_require_matching_evidence_before_exactly_once_settlement() {
    async fn projection(fixture: &Fixture) -> (String, i64, i64, i64) {
        let mut tx = fixture.database.begin_write_transaction().await.unwrap();
        let row = sqlx::query_as(
            "SELECT usage_basis, input_tokens, output_tokens, cost_micros
             FROM terminal_projection_outbox WHERE request_id=$1 AND reservation_id=$2",
        )
        .bind(fixture.claim.request_id.to_string())
        .bind(fixture.claim.reservation_id.to_string())
        .fetch_one(&mut *tx)
        .await
        .unwrap();
        tx.commit().await.unwrap();
        row
    }

    let mut fixture = Fixture::new().await;
    fixture.archive = crate::archive::ArchiveStore::bound_object_memory_for_test();
    let snapshot = fixture.snapshot(
        200,
        None,
        None,
        crate::model::RequestUsageBasis::ProviderReported,
        provider_usage(),
        false,
    );
    let id = snapshot.receipt_id;
    fixture.record_operational(&snapshot).await;
    let baseline = fixture.financial().await;
    assert_eq!((baseline.3, baseline.4), (None, 0));
    let journal = fixture.journal();
    assert!(journal.publish_receipt(&snapshot, None).await.is_some());
    assert!(
        !fixture
            .archive
            .source_object_exists(&journal.receipt_location(id))
            .await
            .unwrap()
    );
    let mut conflict = snapshot.clone();
    conflict.usage.input_tokens += 1;
    fixture.store_receipt(CURRENT_NAMESPACE, &conflict).await;
    assert!(journal.refresh_namespaces(&fixture.archive).await);
    assert!(
        !journal
            .recover_archive(&fixture.archive, &fixture.database)
            .await
    );
    assert!(!journal.recover_local(&fixture.database).await);
    let (blocked, _) = fixture.recover_page().await;
    assert_eq!((blocked.incompatible_receipt, blocked.settled), (1, 0));
    // Unknown usage has a projection, not a charge.
    let before = fixture.financial().await;
    assert_eq!((before.3, before.4, before.5), (None, 0, 1));
    assert_eq!(projection(&fixture).await, ("not_observed".into(), 0, 0, 0));
    assert_eq!(
        fixture
            .archive
            .terminal_receipt_sources(CURRENT_NAMESPACE, &[], id)
            .await
            .unwrap()
            .len(),
        2
    );

    fixture.store_receipt(CURRENT_NAMESPACE, &snapshot).await;
    let (recovered, _) = fixture.recover_page().await;
    assert_eq!(recovered.settled, 1);
    assert!(
        fixture
            .archive
            .terminal_receipt_sources(CURRENT_NAMESPACE, &[], id)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(fixture.recover_page().await.0.settled, 0);
    let after = fixture.financial().await;
    assert_eq!((after.3, after.4, after.5), (Some(12), 1, 1));
    assert_eq!(
        projection(&fixture).await,
        ("provider_reported".into(), 5, 7, 12)
    );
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
    assert_eq!(
        digest.incompatible_by_reason[&ReceiptMismatch::OperationalDigest],
        1
    );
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
    assert_eq!(fence.incompatible_by_reason[&ReceiptMismatch::Claim], 1);
    assert_eq!(fixture.financial().await.0, "pending");

    let mut wrong_receipt = snapshot.clone();
    wrong_receipt.receipt_id = Uuid::now_v7();
    fixture
        .store_receipt_at(OLD_NAMESPACE, snapshot.receipt_id, &wrong_receipt)
        .await;
    let (identity, _) = fixture.recover_page().await;
    assert_eq!((identity.scanned, identity.incompatible_receipt), (1, 1));
    assert_eq!(
        identity.incompatible_by_reason[&ReceiptMismatch::Identity],
        1
    );
    assert_eq!(fixture.financial().await.0, "pending");

    fixture.store_receipt(OLD_NAMESPACE, &snapshot).await;
    let (recovered, _) = fixture.recover_page().await;
    assert_eq!((recovered.scanned, recovered.settled), (1, 1));
    let after = fixture.financial().await;
    assert_eq!(after.0, "applied");
    assert_eq!(after.3, Some(12));
    assert_eq!((after.4, after.5), (1, 1));
}
