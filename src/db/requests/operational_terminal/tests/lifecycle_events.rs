use super::*;

async fn pending_started(fixture: &Fixture, id: &str, reservation: &str) -> i64 {
    let sql = if matches!(fixture.database.backend, DatabaseBackend::PostgreSql) {
        "SELECT COUNT(*) FROM request_started_event_duties WHERE request_id=$1 AND reservation_id=$2"
    } else {
        "SELECT started_event_pending FROM request_records WHERE id=$1 AND reservation_id=$2"
    };
    sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
        .bind(id)
        .bind(reservation)
        .fetch_one(&fixture.database.pool)
        .await
        .unwrap()
}

async fn rearm_started(fixture: &Fixture, tx: &mut Transaction<'_, Any>) {
    let id = fixture.claim.request_id.to_string();
    if matches!(fixture.database.backend, DatabaseBackend::PostgreSql) {
        let row = sqlx::query("SELECT created_at,protocol,model,request_object FROM request_records WHERE id=$1 AND tenant_id=$2 AND key_id=$3 AND reservation_id=$4 FOR UPDATE")
            .bind(&id).bind(fixture.key.tenant_id.to_string()).bind(fixture.key.key_id.to_string())
            .bind(fixture.reservation.id.to_string()).fetch_one(&mut **tx).await.unwrap();
        let request = NewRequest {
            request_id: fixture.claim.request_id,
            tenant_id: fixture.key.tenant_id,
            key_id: fixture.key.key_id,
            reservation_id: fixture.reservation.id,
            protocol: row.try_get("protocol").unwrap(),
            model: row.try_get("model").unwrap(),
            request_object: row.try_get("request_object").unwrap(),
            upstream_account_id: None,
            model_route_id: None,
        };
        crate::db::requests::started_duty::enqueue(
            tx,
            &request,
            row.try_get("created_at").unwrap(),
        )
        .await
        .unwrap();
    } else {
        sqlx::query("UPDATE request_records SET started_event_pending=1 WHERE id=$1")
            .bind(&id)
            .execute(&mut **tx)
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn sqlite_lifecycle_events_do_not_wait_for_archive_or_financial_write() {
    lifecycle_events_contract(Fixture::sqlite().await).await;
}

#[tokio::test]
async fn postgres_lifecycle_events_do_not_wait_for_archive_or_financial_write() {
    if let Some(fixture) = Fixture::postgres().await {
        lifecycle_events_contract(fixture).await;
    }
}

async fn lifecycle_events_contract(fixture: Fixture) {
    let archive_gate = fixture
        .database
        .saturate_gateway_persistence_for_test()
        .await;
    let price = fixture
        .database
        .upsert_model_price("operational-model", "USD", Decimal::ONE, Decimal::ONE)
        .await
        .unwrap();
    let mut cursor_gate = if matches!(fixture.database.backend, DatabaseBackend::PostgreSql) {
        let mut tx = fixture.database.begin_write_transaction().await.unwrap();
        sqlx::query("SELECT pg_advisory_xact_lock($1, $2)")
            .bind(0x4d54_4345_i32)
            .bind(1_i32)
            .execute(&mut *tx)
            .await
            .unwrap();
        Some(tx)
    } else {
        None
    };
    let request_id = Uuid::now_v7();
    let reservation = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        fixture.database.start_proxy_forwarding_request(
            StartProxyRequest {
                request_id,
                key: &fixture.key,
                price: &price,
                input_token_ceiling: 10,
                output_token_ceiling: 20,
                protocol: "openai",
                model: "operational-model",
                request_object: "gap://blocked-archive/request",
                upstream_account_id: None,
                model_route_id: None,
            },
            None,
        ),
    )
    .await
    .expect("admission cannot wait for archive permits")
    .unwrap();
    let pending = pending_started(
        &fixture,
        &request_id.to_string(),
        &reservation.id.to_string(),
    )
    .await;
    assert_eq!(
        pending, 1,
        "admission commits its durable publication obligation"
    );
    let reserved: String =
        sqlx::query_scalar("SELECT status FROM usage_reservations WHERE id = $1")
            .bind(reservation.id.to_string())
            .fetch_one(&fixture.database.pool)
            .await
            .unwrap();
    assert_eq!(reserved, "reserved");
    if let Some(tx) = cursor_gate.take() {
        tx.rollback().await.unwrap();
    }
    // The obligation survives admission; the existing stats tx worker can
    // advance a long request without waiting for archive or its terminal.
    fixture
        .database
        .publish_pending_proxy_started_events()
        .await
        .unwrap();
    let started = fixture
        .database
        .request_events_after("operational-test", 0, None, 500)
        .await
        .unwrap();
    let started = started
        .iter()
        .find(|event| event.request_id == request_id)
        .expect("worker publishes the committed admission obligation");
    assert_eq!(started.event_kind, "started");
    assert!(started.status_code.is_none());
    assert!(started.usage.tokens.is_none());
    assert!(started.billing.cost.is_none());
    let identity = ArchiveSpoolIdentity {
        request_id,
        tenant_id: fixture.key.tenant_id,
        reservation_id: reservation.id,
    };
    fixture
        .database
        .publish_proxy_started_event(identity)
        .await
        .unwrap();
    let started_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM request_events WHERE request_id = $1 AND event_kind = 'started'",
    )
    .bind(request_id.to_string())
    .fetch_one(&fixture.database.pool)
    .await
    .unwrap();
    assert_eq!(
        started_count, 1,
        "compatibility retries cannot duplicate admission"
    );

    let mut terminal = fixture.operational(200);
    terminal.error_code = None;
    terminal.terminal_cause = None;
    let receipt = Uuid::now_v7();
    fixture.record(receipt, &terminal).await.unwrap();
    fixture.record(receipt, &terminal).await.unwrap();
    let before = fixture
        .database
        .request_events_after("operational-test", 0, None, 500)
        .await
        .unwrap();
    let finished = before
        .iter()
        .filter(|event| {
            event.request_id == fixture.claim.request_id && event.event_kind == "finished"
        })
        .collect::<Vec<_>>();
    assert_eq!(finished.len(), 1, "one execution receipt has one event");
    assert_eq!(finished[0].status_code, Some(200));
    assert!(finished[0].usage.tokens.is_none());
    assert!(finished[0].billing.cost.is_none());
    let finished_cursor = (finished[0].event_at, finished[0].event_id);
    let json = serde_json::to_value(finished[0]).unwrap();
    assert_eq!(json["operational_terminal"]["financial_state"], "pending");
    fixture.assert_unsettled().await;
    // The semantic projector uses the same public event kind while finance is
    // still unknown. It must not suppress the later financial publication.
    let mut transaction = fixture.database.begin_write_transaction().await.unwrap();
    crate::db::requests::conversations::emit_conversation_projected_event_in_transaction(
        &mut transaction,
        fixture.claim.request_id,
        fixture.key.tenant_id,
        fixture.key.key_id,
        true,
        (false, false),
        None,
    )
    .await
    .unwrap();
    transaction.commit().await.unwrap();
    let semantic = fixture
        .database
        .request_events_after(
            "operational-test",
            finished_cursor.0,
            Some(finished_cursor.1),
            500,
        )
        .await
        .unwrap();
    let semantic = semantic
        .iter()
        .find(|event| {
            event.request_id == fixture.claim.request_id && event.event_kind == "projected"
        })
        .unwrap();
    assert!(semantic.billing.cost.is_none());
    let semantic_cursor = (semantic.event_at, semantic.event_id);

    fixture.finish(receipt).await.unwrap();
    let owner = Uuid::now_v7();
    assert_eq!(
        fixture
            .database
            .claim_terminal_stats_write_tasks(owner, 10)
            .await
            .unwrap(),
        vec![fixture.claim.request_id]
    );
    assert!(
        fixture
            .database
            .write_claimed_terminal_stats_task(owner, fixture.claim.request_id)
            .await
            .unwrap()
    );
    assert!(
        !fixture
            .database
            .write_claimed_terminal_stats_task(owner, fixture.claim.request_id)
            .await
            .unwrap()
    );
    let after = fixture
        .database
        .request_events_after(
            "operational-test",
            semantic_cursor.0,
            Some(semantic_cursor.1),
            500,
        )
        .await
        .unwrap();
    let projected = after
        .iter()
        .filter(|event| {
            event.request_id == fixture.claim.request_id && event.event_kind == "projected"
        })
        .collect::<Vec<_>>();
    assert_eq!(
        projected.len(),
        1,
        "financial acknowledgement advances the stream exactly once"
    );
    let json = serde_json::to_value(projected[0]).unwrap();
    assert_eq!(json["operational_terminal"]["financial_state"], "applied");
    assert_eq!(json["input_tokens"], 5);
    assert_eq!(json["output_tokens"], 7);
    let rest = fixture
        .database
        .list_requests(fixture.key.key_id, 10)
        .await
        .unwrap();
    let rest = rest
        .iter()
        .find(|row| row.request_id == fixture.claim.request_id)
        .unwrap();
    let rest = serde_json::to_value(rest).unwrap();
    for field in [
        "status_code",
        "operational_terminal",
        "input_tokens",
        "output_tokens",
        "cost",
    ] {
        assert_eq!(
            json[field], rest[field],
            "settled stream and snapshot {field}"
        );
    }
    let ledger: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM ledger_entries WHERE source = $1")
        .bind(fixture.reservation.id.to_string())
        .fetch_one(&fixture.database.pool)
        .await
        .unwrap();
    assert_eq!(ledger, 1);
    drop(archive_gate);
    fixture.close().await;
}

#[tokio::test]
async fn sqlite_pending_started_rolls_back_and_precedes_fast_terminal() {
    pending_fast_terminal_contract(Fixture::sqlite().await).await;
}

#[tokio::test]
async fn postgres_pending_started_rolls_back_and_precedes_fast_terminal() {
    if let Some(fixture) = Fixture::postgres().await {
        pending_fast_terminal_contract(fixture).await;
    }
}

async fn pending_fast_terminal_contract(fixture: Fixture) {
    let id = fixture.claim.request_id.to_string();
    // Recreate the committed deferred-admission state on the fixture's owned
    // request, retaining its real reservation and operational fencing identity.
    let mut tx = fixture.database.begin_write_transaction().await.unwrap();
    sqlx::query("DELETE FROM request_events WHERE request_id = $1")
        .bind(&id)
        .execute(&mut *tx)
        .await
        .unwrap();
    rearm_started(&fixture, &mut tx).await;
    tx.commit().await.unwrap();
    let audit_sqlite = matches!(fixture.database.backend, DatabaseBackend::Sqlite);
    if audit_sqlite {
        sqlx::raw_sql("CREATE TABLE started_pending_mutations (request_id TEXT NOT NULL); CREATE TRIGGER audit_started_pending_mutation AFTER UPDATE OF started_event_pending ON request_records BEGIN INSERT INTO started_pending_mutations VALUES (NEW.id); END")
            .execute(&fixture.database.pool)
            .await
            .unwrap();
    }
    let mut interrupted = fixture.database.begin_write_transaction().await.unwrap();
    crate::db::requests::lifecycle::publish_pending_started_in_transaction(&mut interrupted, &id)
        .await
        .unwrap();
    if audit_sqlite {
        let mutations: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM started_pending_mutations WHERE request_id = $1",
        )
        .bind(&id)
        .fetch_one(&mut *interrupted)
        .await
        .unwrap();
        assert_eq!(
            mutations, 1,
            "SQLite preparation clears pending in one mutation"
        );
    }
    interrupted.rollback().await.unwrap();
    if audit_sqlite {
        let mutations: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM started_pending_mutations WHERE request_id = $1",
        )
        .bind(&id)
        .fetch_one(&fixture.database.pool)
        .await
        .unwrap();
        assert_eq!(
            mutations, 0,
            "rollback discards the SQLite pending mutation"
        );
    }
    let pending = pending_started(&fixture, &id, &fixture.reservation.id.to_string()).await;
    assert_eq!(
        pending, 1,
        "uncommitted publication retains its recovery obligation"
    );
    let receipt = Uuid::now_v7();
    let terminal = fixture.operational(200);
    fixture.record(receipt, &terminal).await.unwrap();
    fixture.record(receipt, &terminal).await.unwrap();
    fixture
        .database
        .publish_pending_proxy_started_events()
        .await
        .unwrap();
    let rows = sqlx::query(
        "SELECT event_kind FROM request_events WHERE request_id = $1 ORDER BY event_at, event_id",
    )
    .bind(&id)
    .fetch_all(&fixture.database.pool)
    .await
    .unwrap();
    let kinds: Vec<String> = rows
        .iter()
        .map(|row| row.try_get("event_kind").unwrap())
        .collect();
    assert_eq!(kinds, ["started", "finished"]);
    if audit_sqlite {
        let mutations: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM started_pending_mutations WHERE request_id = $1",
        )
        .bind(&id)
        .fetch_one(&fixture.database.pool)
        .await
        .unwrap();
        assert_eq!(
            mutations, 1,
            "SQLite commit and replay retain only one pending mutation"
        );
    }
    fixture.assert_unsettled().await;
    fixture.close().await;
}

#[tokio::test]
async fn postgres_started_preparation_wait_never_holds_global_cursor() {
    let Some(fixture) = Fixture::postgres().await else {
        return;
    };
    let mut tx = fixture.database.begin_write_transaction().await.unwrap();
    rearm_started(&fixture, &mut tx).await;
    tx.commit().await.unwrap();
    let mut history_gate = fixture.database.begin_write_transaction().await.unwrap();
    sqlx::query("SELECT mode FROM request_history_state WHERE id = 1 FOR UPDATE")
        .execute(&mut *history_gate)
        .await
        .unwrap();
    let worker_db = fixture.database.clone();
    let worker =
        tokio::spawn(async move { worker_db.publish_pending_proxy_started_events().await });
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            let waiting: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock' AND query LIKE 'SELECT mode FROM request_history_state%FOR SHARE%')")
                .fetch_one(&fixture.database.pool).await.unwrap();
            if waiting { break; }
            tokio::task::yield_now().await;
        }
    }).await.expect("worker reaches real history preparation lock");
    let mut unrelated = fixture.database.begin_write_transaction().await.unwrap();
    assert!(
        crate::db::requests::lifecycle::try_request_event_cursor(&mut unrelated)
            .await
            .unwrap(),
        "a history-blocked preparer cannot own the global cursor"
    );
    unrelated.rollback().await.unwrap();
    history_gate.rollback().await.unwrap();
    worker.await.unwrap().unwrap();
    fixture.close().await;
}

#[tokio::test]
async fn sqlite_deferred_operational_terminal_orders_lifecycle_events() {
    deferred_operational_terminal_contract(Fixture::sqlite().await).await;
}

#[tokio::test]
async fn postgres_deferred_operational_terminal_commits_while_cursor_is_locked() {
    if let Some(fixture) = Fixture::postgres().await {
        deferred_operational_terminal_contract(fixture).await;
    }
}

#[tokio::test]
async fn ready_consumer_accepts_old_synchronous_operational_producer() {
    let mut fixture = Fixture::sqlite().await;
    fixture.database.deferred_operational_events_test = (true, false);
    let db = &fixture.database;
    let id = fixture.claim.request_id.to_string();
    fixture
        .record(Uuid::now_v7(), &fixture.operational(499))
        .await
        .unwrap();
    let (pending, finished): (Option<i64>, i64) = sqlx::query_as(
        "SELECT o.finished_event_pending,
                (SELECT COUNT(*) FROM request_events WHERE request_id=o.request_id AND event_kind='finished')
         FROM proxy_operational_terminals o WHERE o.request_id=$1",
    )
    .bind(&id)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!((pending, finished), (None, 1));
    db.publish_pending_proxy_started_events().await.unwrap();
    let event_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM request_events WHERE request_id=$1 AND event_kind='finished'",
    )
    .bind(&id)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(event_count, 1);
    fixture.close().await;
}

async fn deferred_operational_terminal_contract(mut fixture: Fixture) {
    use futures_util::FutureExt;

    fixture.database.deferred_operational_events_test = (true, true);
    let db = &fixture.database;
    let id = fixture.claim.request_id;
    let mut gate = if matches!(db.backend, DatabaseBackend::PostgreSql) {
        // Hold the stats tx's empty-obligation check open on a separate
        // connection. A late foreground owner must still write this same row.
        let mut stats_tx = db.begin_write_transaction().await.unwrap();
        assert!(
            crate::db::requests::terminal_stats_write::terminal_events_are_delivered_in_transaction(
                &mut stats_tx, &id.to_string(), false,
            ).await.unwrap()
        );
        let mut foreground = db.begin_write_transaction().await.unwrap();
        let row =
            sqlx::query("SELECT id FROM request_records WHERE id=$1 FOR NO KEY UPDATE NOWAIT")
                .bind(id.to_string())
                .fetch_one(&mut *foreground)
                .await
                .unwrap();
        assert_eq!(row.try_get::<String, _>("id").unwrap(), id.to_string());
        let updated = sqlx::query("UPDATE request_records SET duration_ms=duration_ms WHERE id=$1")
            .bind(id.to_string())
            .execute(&mut *foreground)
            .await
            .unwrap();
        assert_eq!(updated.rows_affected(), 1);
        foreground.commit().await.unwrap();
        stats_tx.rollback().await.unwrap();
        let mut tx = db.begin_write_transaction().await.unwrap();
        sqlx::query("SELECT pg_advisory_xact_lock($1,$2)")
            .bind(0x4d54_4345_i32)
            .bind(1_i32)
            .execute(&mut *tx)
            .await
            .unwrap();
        Some(tx)
    } else {
        None
    };
    let receipt = Uuid::now_v7();
    let terminal = fixture.operational(499);
    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        fixture.record(receipt, &terminal),
    )
    .await
    .expect("execution receipt commits with the global observation cursor held")
    .unwrap();
    fixture.record(receipt, &terminal).await.unwrap();
    fixture.assert_unsettled().await;

    let pending: i64 = sqlx::query_scalar(
        "SELECT finished_event_pending FROM proxy_operational_terminals WHERE request_id=$1",
    )
    .bind(id.to_string())
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(pending, 1);
    assert!(matches!(
        db.history_refresh().await,
        Err(crate::request_history::HistoryError::Changed)
    ));

    // Recording execution alone leaves accounting pending. Declare the
    // real unknown outcome to create the financial stats tx obligation.
    db.mark_pending_proxy_settlement_unknown(&fixture.claim)
        .await
        .unwrap();
    if let Some(tx) = gate.take() {
        let blocked = db.terminal_ordered_ready().notified();
        db.publish_pending_proxy_started_events().await.unwrap();
        assert!(blocked.now_or_never().is_none());
        let pending: i64 = sqlx::query_scalar(
            "SELECT finished_event_pending FROM proxy_operational_terminals WHERE request_id=$1",
        )
        .bind(id.to_string())
        .fetch_one(&db.pool)
        .await
        .unwrap();
        assert_eq!(pending, 1);
        tx.rollback().await.unwrap();
    }

    // Model a preexisting lease and verify the projector fences it again
    // inside the write transaction, independently of the claim filter.
    let owner = Uuid::now_v7();
    let leased = sqlx::query("UPDATE terminal_projection_outbox SET lease_owner=$1,lease_expires_at=$2 WHERE request_id=$3")
        .bind(owner.to_string()).bind(unix_millis()+60_000).bind(id.to_string())
        .execute(&db.pool).await.unwrap();
    assert_eq!(leased.rows_affected(), 1);
    assert!(
        !db.write_claimed_terminal_stats_task(owner, id)
            .await
            .unwrap()
    );
    assert!(
        db.claim_terminal_stats_write_tasks(owner, 32)
            .await
            .unwrap()
            .is_empty()
    );

    let ready = db.terminal_ordered_ready().notified();
    db.publish_pending_proxy_started_events().await.unwrap();
    assert_eq!(
        ready.now_or_never().is_some(),
        matches!(db.backend, DatabaseBackend::PostgreSql)
    );
    fixture.record(receipt, &terminal).await.unwrap();
    let replay = db.terminal_ordered_ready().notified();
    db.publish_pending_proxy_started_events().await.unwrap();
    assert!(replay.now_or_never().is_none());
    assert_eq!(
        db.claim_terminal_stats_write_tasks(owner, 32)
            .await
            .unwrap(),
        vec![id]
    );
    assert!(
        db.write_claimed_terminal_stats_task(owner, id)
            .await
            .unwrap()
    );
    let events: Vec<String> = sqlx::query_scalar(
        "SELECT event_kind FROM request_events WHERE request_id=$1 ORDER BY event_at,event_id",
    )
    .bind(id.to_string())
    .fetch_all(&db.pool)
    .await
    .unwrap();
    assert_eq!(events, ["started", "finished", "projected"]);
    let receipt_state: (i64, Option<String>, i64) = sqlx::query_as(
        "SELECT finished_event_pending,finished_event_envelope_json,
                (SELECT COUNT(*) FROM ledger_entries WHERE source=o.reservation_id)
         FROM proxy_operational_terminals o WHERE request_id=$1",
    )
    .bind(id.to_string())
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(receipt_state, (0, None, 0));
    fixture.close().await;
}
