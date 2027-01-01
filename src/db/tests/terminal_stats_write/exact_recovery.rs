use super::*;
use crate::db::{TerminalRecoveryIdentity, test_support::PostgresTestDatabase};

mod cursor_busy;
mod finished;
mod native_points;
mod reviewed_body;

async fn deferred_success(db: &Database) -> (AuthenticatedKey, UsageReservation, Uuid) {
    let (key, reservation, request_id) = admitted(db, true).await;
    finish_deferred(db, &key, &reservation, request_id).await;
    (key, reservation, request_id)
}

async fn finish_deferred(
    db: &Database,
    key: &AuthenticatedKey,
    reservation: &UsageReservation,
    request_id: Uuid,
) {
    let owner = ProxyRequestOwner {
        request_id,
        tenant_id: key.tenant_id,
        key_id: key.key_id,
        reservation_id: reservation.id,
        token: Uuid::now_v7(),
    };
    assert!(db.acquire_proxy_request_owner(&owner).await.unwrap());
    let claim = db
        .claim_pending_proxy_settlement(&owner, 10, 10, None)
        .await
        .unwrap();
    let receipt = Uuid::now_v7();
    let input = finish(key, reservation, request_id);
    db.record_pending_proxy_operational_terminal(
        &claim,
        receipt,
        &PendingProxyOperationalTerminal {
            status_code: 200,
            error_code: None,
            terminal_cause: None,
            stage: Some("response_delivery".into()),
            completed_at: unix_millis(),
            duration_ms: input.duration_ms,
            first_output_ms: input.first_output_ms,
            generation_duration_ms: input.generation_duration_ms,
            response_object: input.response_object.into(),
        },
        ProxyRequestUpstreamAttribution::KeepSelected,
    )
    .await
    .unwrap();
    db.finish_pending_proxy_settlement(
        &claim,
        receipt,
        PendingProxySettlementEvidence::ProviderReported,
        input,
        ProxyRequestUpstreamAttribution::KeepSelected,
    )
    .await
    .unwrap();
}

async fn assert_allocation_once(db: &Database, key: &AuthenticatedKey, now: i64) {
    db.refresh_allocation_usage(key.tenant_id, key.account_id, now)
        .await
        .unwrap();
    let (_, usage) = db
        .allocation_revision_and_usage(key.tenant_id, &[String::new()], now)
        .await
        .unwrap();
    assert_eq!(usage.iter().map(|row| row.requests).sum::<u64>(), 1);
}

fn generic_plan_url(isolated: &PostgresTestDatabase) -> url::Url {
    let mut url = url::Url::parse(isolated.url()).unwrap();
    url.query_pairs_mut()
        .append_pair("options", "-c plan_cache_mode=force_generic_plan");
    url
}

#[tokio::test]
async fn postgres_event_delivery_rolls_back_on_missing_ack_and_retries_once() {
    let Ok(url) = std::env::var("MTC_TEST_POSTGRES_URL") else {
        assert!(std::env::var_os("CI").is_none(), "PostgreSQL required");
        return;
    };
    let isolated = PostgresTestDatabase::create(&url).await;
    let db = Database::connect_with_max(generic_plan_url(&isolated).as_str(), 4)
        .await
        .unwrap();
    db.migrate().await.unwrap();
    let db = db
        .with_terminal_stats_write_enabled(true)
        .with_deferred_request_events(crate::config::DeferredRequestEvents::Terminal)
        .unwrap();
    let (_, _, id) = deferred_success(&db).await;
    let state = async || {
        sqlx::query_as::<_, (i64, Option<String>, i64, i64)>(
            "SELECT finished_event_pending, finished_event_envelope_json,
                    (SELECT COUNT(*) FROM request_events WHERE request_id=$1),
                    (SELECT COUNT(*) FROM request_event_locators WHERE request_id=$1)
             FROM proxy_operational_terminals WHERE request_id=$1",
        )
        .bind(id.to_string())
        .fetch_one(&db.pool)
        .await
        .unwrap()
    };
    let before = state().await;
    assert_eq!(before.0, 1);
    assert!(before.1.is_some());
    // A busy live request forces both the SKIP LOCKED probe and the
    // existence recheck. Neither may wait for DDL on an unrelated day.
    sqlx::query(
        "CREATE TABLE event_old_day PARTITION OF request_records FOR VALUES FROM (86400000) TO (172800000)",
    )
    .execute(&db.pool)
    .await
    .unwrap();
    let mut busy = db.pool.begin().await.unwrap();
    sqlx::query("SELECT id FROM request_records WHERE id=$1 FOR UPDATE")
        .bind(id.to_string())
        .fetch_one(&mut *busy)
        .await
        .unwrap();
    sqlx::query("LOCK TABLE event_old_day IN ACCESS EXCLUSIVE MODE")
        .execute(&mut *busy)
        .await
        .unwrap();
    tokio::time::timeout(
        Duration::from_secs(2),
        db.publish_pending_request_events(false),
    )
    .await
    .expect("event owner probes must prune unrelated request days")
    .unwrap();
    assert_eq!(state().await, before);
    busy.rollback().await.unwrap();
    let mut owner = db.pool.begin().await.unwrap();
    sqlx::query(
        "SELECT request_id FROM proxy_operational_terminals WHERE request_id=$1 FOR UPDATE",
    )
    .bind(id.to_string())
    .fetch_one(&mut *owner)
    .await
    .unwrap();
    tokio::time::timeout(
        Duration::from_secs(2),
        db.publish_pending_request_events(false),
    )
    .await
    .expect("delivery must skip the locked terminal")
    .unwrap();
    assert_eq!(state().await, before);
    owner.rollback().await.unwrap();
    sqlx::raw_sql(
        "CREATE FUNCTION skip_terminal_ack() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN RETURN NULL; END; $$;
         CREATE TRIGGER skip_terminal_ack BEFORE UPDATE OF finished_event_pending
         ON proxy_operational_terminals FOR EACH ROW EXECUTE FUNCTION skip_terminal_ack();",
    )
    .execute(&db.pool)
    .await
    .unwrap();
    assert!(matches!(
        db.publish_pending_request_events(false).await,
        Err(AppError::Storage {
            code: "history_operational_event_ack_conflict",
            ..
        })
    ));
    assert_eq!(state().await, before);
    sqlx::query("DROP TRIGGER skip_terminal_ack ON proxy_operational_terminals")
        .execute(&db.pool)
        .await
        .unwrap();
    db.publish_pending_request_events(false).await.unwrap();
    let after = state().await;
    assert_eq!(after, (0, None, before.2 + 1, before.3 + 1));
    // A later settled envelope, if present, owns its own publication.
    db.publish_pending_request_events(false).await.unwrap();
    let drained = state().await;
    db.publish_pending_request_events(false).await.unwrap();
    assert_eq!(state().await, drained);
    db.pool.close().await;
    isolated.cleanup().await;
}

#[tokio::test]
async fn postgres_event_delivery_shares_live_slots_and_keeps_fifo() {
    let Ok(url) = std::env::var("MTC_TEST_POSTGRES_URL") else {
        assert!(std::env::var_os("CI").is_none(), "PostgreSQL required");
        return;
    };
    let isolated = PostgresTestDatabase::create(&url).await;
    let db = Database::connect_with_max(isolated.url(), 4).await.unwrap();
    db.migrate().await.unwrap();
    let db = db
        .with_terminal_stats_write_enabled(true)
        .with_deferred_request_events(crate::config::DeferredRequestEvents::TerminalAndArchive)
        .unwrap();
    async fn starts(db: &Database) {
        for _ in 0..33 {
            admit_request(db, true, None, "gap://terminal-stats_write/request", true).await;
        }
    }
    starts(&db).await;
    finished::live_archive_predecessor(&db).await;

    // Neither a FIFO-only scan nor a single global newest page can
    // reach the two different terminal sources between these cohorts.
    starts(&db).await;
    let (_, _, operational) = deferred_success(&db).await;
    let sync = db.clone().with_terminal_stats_write_enabled(false);
    let (key, reservation, settled) = admitted(&sync, false).await;
    sync.finish_proxy_request(finish(&key, &reservation, settled))
        .await
        .unwrap();
    starts(&db).await;

    async fn pending_starts(db: &Database) -> Vec<String> {
        sqlx::query_scalar(
            "SELECT request_id FROM request_started_event_duties ORDER BY created_at,request_id",
        )
        .fetch_all(&db.pool)
        .await
        .unwrap()
    }
    let before = pending_starts(&db).await;
    assert_eq!(before.len(), 66);
    let pending_terminals = async || {
        sqlx::query_as::<_, (i64, i64)>(
            "SELECT
                (SELECT COUNT(*) FROM proxy_operational_terminals WHERE request_id=$1 AND finished_event_pending=1),
                (SELECT COUNT(*) FROM request_record_locators WHERE id=$2 AND finished_event_envelope_json IS NOT NULL)",
        )
        .bind(operational.to_string())
        .bind(settled.to_string())
        .fetch_one(&db.pool)
        .await
        .unwrap()
    };
    assert_eq!(pending_terminals().await, (1, 1));
    db.publish_pending_proxy_started_events().await.unwrap();
    assert_eq!(pending_terminals().await, (0, 0));
    // 32 oldest starts + 30 newest starts + two terminal identities.
    assert_eq!(pending_starts(&db).await, before[32..36]);
    // The bounded forward page must pick the displaced middle. A short page
    // resets the sweep so new inserts cannot keep the oldest duties waiting.
    {
        let sweep = db.terminal_fifo_turn.events.lock().unwrap();
        let (after, end) = sweep.range.as_ref().unwrap();
        assert_eq!(after.1, before[31]);
        assert_eq!(end.1, before[65]);
    }
    let envelope: String = sqlx::query_scalar(
        "SELECT event_envelope_json FROM request_started_event_duties WHERE request_id=$1",
    )
    .bind(&before[32])
    .fetch_one(&db.pool)
    .await
    .unwrap();
    let replace = async |value: &str| {
        sqlx::query(
            "UPDATE request_started_event_duties SET event_envelope_json=$2 WHERE request_id=$1",
        )
        .bind(&before[32])
        .bind(value)
        .execute(&db.pool)
        .await
        .unwrap();
    };
    replace("invalid").await;
    assert!(matches!(
        db.publish_pending_proxy_started_events().await,
        Err(AppError::Storage {
            code: "started_duty_envelope",
            ..
        })
    ));
    assert_eq!(pending_starts(&db).await, before[32..33]);
    assert!(db.terminal_fifo_turn.events.lock().unwrap().range.is_none());
    replace(&envelope).await;
    db.publish_pending_proxy_started_events().await.unwrap();
    assert!(pending_starts(&db).await.is_empty());
    let finished: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM request_events WHERE request_id=$1 AND event_kind='finished'",
    )
    .bind(settled.to_string())
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(finished, 1);
    db.pool.close().await;
    isolated.cleanup().await;
}

#[tokio::test]
async fn postgres_worker_commits_new_and_old_facts_while_events_are_blocked() {
    let Ok(url) = std::env::var("MTC_TEST_POSTGRES_URL") else {
        assert!(std::env::var_os("CI").is_none(), "PostgreSQL required");
        return;
    };
    let isolated = PostgresTestDatabase::create(&url).await;
    let db = Database::connect_with_max(isolated.url(), 4).await.unwrap();
    db.migrate().await.unwrap();
    let db = db
        .with_auxiliary_pool_max_connections(4)
        .with_terminal_stats_write_enabled(true)
        .with_deferred_request_events(crate::config::DeferredRequestEvents::TerminalAndArchive)
        .unwrap();
    assert!(db.terminal_fact_capacity(4) <= 2);
    let (_, oldest_reservation, oldest) = deferred_success(&db).await;
    let (_, _, middle) = deferred_success(&db).await;
    let (_, newest_reservation, newest) = deferred_success(&db).await;
    let now = unix_millis();
    for (id, time) in [
        (oldest, now - 3_600_000),
        (middle, now - 1000),
        (newest, now),
    ] {
        sqlx::query("UPDATE terminal_projection_outbox SET completed_at=$2 WHERE request_id=$1")
            .bind(id.to_string())
            .bind(time)
            .execute(&db.pool)
            .await
            .unwrap();
    }
    let mut cursor = db.pool.begin().await.unwrap();
    crate::db::requests::lock_request_event_cursor(&mut cursor)
        .await
        .unwrap();
    assert!(db.terminal_fact_capacity(4) <= 1);
    assert!(
        db.claim_terminal_stats_batch(Uuid::now_v7(), 4)
            .await
            .unwrap()
            .is_empty()
    );
    for id in [newest, oldest] {
        let owner = Uuid::now_v7();
        let claims = db.claim_terminal_batch(owner, 1, true).await.unwrap();
        assert_eq!(claims.len(), 1);
        assert_eq!(claims[0].request_id, id);
        let write = db.write_claimed_terminal_stats_with_timings(owner, claims[0]);
        assert!(
            tokio::time::timeout(Duration::from_secs(10), write)
                .await
                .expect("statistics cannot wait for the event cursor")
                .0
                .unwrap()
        );
        assert!(
            !db.write_claimed_terminal_stats_with_timings(owner, claims[0])
                .await
                .0
                .unwrap()
        );
        assert!(projected_event_ids(&db, id).await.is_empty());
        let receipt: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM terminal_projection_outbox t
             JOIN request_stats_facts f ON f.request_id=t.request_id
             JOIN usage_analysis_daily a ON a.key_id=t.key_id AND a.requests=1 AND a.cost_micros=f.cost_micros
             WHERE t.request_id=$1 AND t.statistics_outcome='applied'
               AND t.account_projected_at IS NOT NULL AND t.projected_at IS NULL")
            .bind(id.to_string()).fetch_one(&db.pool).await.unwrap();
        assert_eq!(receipt, 1);
    }
    let remaining = db
        .claim_terminal_batch(Uuid::now_v7(), 4, true)
        .await
        .unwrap();
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].request_id, middle);
    assert!(
        db.claim_terminal_stats_batch(Uuid::now_v7(), 4)
            .await
            .unwrap()
            .is_empty()
    );
    cursor.rollback().await.unwrap();
    // A settled envelope can follow the operational one on a later pass.
    db.publish_pending_proxy_started_events().await.unwrap();
    db.publish_pending_proxy_started_events().await.unwrap();
    // The first ordered turn is live even though both facts are already
    // applied. The next single-slot turn still serves the FIFO backlog.
    for (id, reservation) in [(newest, newest_reservation), (oldest, oldest_reservation)] {
        let owner = Uuid::now_v7();
        assert_eq!(
            db.claim_terminal_stats_write_tasks(owner, 1).await.unwrap(),
            [id]
        );
        assert!(
            db.write_claimed_terminal_stats_task(owner, id)
                .await
                .unwrap()
        );
        assert_counts(&db, id, reservation.id, 1).await;
    }
    db.pool.close().await;
    isolated.cleanup().await;
}

async fn exact_contract(db: &Database) {
    let (key, reservation, id) = admitted(db, true).await;
    db.finish_proxy_request_deferred(finish(&key, &reservation, id))
        .await
        .unwrap();
    sqlx::query("INSERT INTO proxy_operational_terminals (request_id,request_created_at,tenant_id,key_id,account_id,reservation_id,owner_token,fence,contract_digest,receipt_id,operational_digest,status_code,error_code,completed_at,duration_ms,response_object,recorded_at) SELECT request_id,created_at,tenant_id,key_id,account_id,reservation_id,'fixture-owner','fixture-fence','fixture-contract','fixture-receipt','fixture-operational',status_code,error_code,completed_at,duration_ms,response_object,completed_at FROM terminal_projection_outbox WHERE request_id=$1")
        .bind(id.to_string()).execute(&db.pool).await.unwrap();
    let created_at: i64 =
        sqlx::query_scalar("SELECT created_at FROM terminal_projection_outbox WHERE request_id=$1")
            .bind(id.to_string())
            .fetch_one(&db.pool)
            .await
            .unwrap();
    let identity = TerminalRecoveryIdentity {
        request_id: id,
        tenant_id: key.tenant_id,
        key_id: key.key_id,
        account_id: key.account_id,
        reservation_id: reservation.id,
        created_at,
    };
    let before = db
        .recover_one_terminal_stats_write(identity, false)
        .await
        .unwrap();
    assert_eq!(before.state, "eligible");
    assert!(!before.applied);
    assert!(!before.fact_exists);
    if matches!(db.backend, DatabaseBackend::PostgreSql) {
        let role = format!("terminal_inspect_{}", Uuid::now_v7().simple());
        for statement in [
            format!("CREATE ROLE {role} NOLOGIN"),
            format!("GRANT USAGE ON SCHEMA public TO {role}"),
            format!("GRANT SELECT ON ALL TABLES IN SCHEMA public TO {role}"),
        ] {
            sqlx::query(sqlx::AssertSqlSafe(statement))
                .execute(&db.pool)
                .await
                .unwrap();
        }
        let selected_role = role.clone();
        let pool = sqlx::any::AnyPoolOptions::new()
            .max_connections(1)
            .after_connect(move |connection, _| {
                let statement = format!("SET ROLE {selected_role}");
                Box::pin(async move {
                    sqlx::query(sqlx::AssertSqlSafe(statement))
                        .execute(connection)
                        .await?;
                    Ok(())
                })
            })
            .connect_with((*db.pool.connect_options()).clone())
            .await
            .unwrap();
        let mut readonly = db.clone();
        readonly.pool = pool.into();
        assert_eq!(
            readonly
                .recover_one_terminal_stats_write(identity, false)
                .await
                .unwrap()
                .state,
            "eligible"
        );
        assert!(
            readonly
                .recover_one_terminal_stats_write(identity, true)
                .await
                .is_err()
        );
        readonly.pool.close().await;
        let attempts: i64 = sqlx::query_scalar(
            "SELECT attempts FROM terminal_projection_outbox WHERE request_id=$1",
        )
        .bind(id.to_string())
        .fetch_one(&db.pool)
        .await
        .unwrap();
        assert_eq!(attempts, 0);
        sqlx::query(sqlx::AssertSqlSafe(format!("DROP OWNED BY {role}")))
            .execute(&db.pool)
            .await
            .unwrap();
        sqlx::query(sqlx::AssertSqlSafe(format!("DROP ROLE {role}")))
            .execute(&db.pool)
            .await
            .unwrap();
    }

    for wrong in [
        TerminalRecoveryIdentity {
            tenant_id: Uuid::now_v7(),
            ..identity
        },
        TerminalRecoveryIdentity {
            created_at: created_at + 1,
            ..identity
        },
        TerminalRecoveryIdentity {
            account_id: Uuid::now_v7(),
            ..identity
        },
    ] {
        assert!(
            db.recover_one_terminal_stats_write(wrong, true)
                .await
                .is_err()
        );
    }
    let historical = db
        .clone()
        .with_terminal_stats_write_enabled(true)
        .with_deferred_request_events(crate::config::DeferredRequestEvents::Terminal)
        .unwrap();
    let (neighbor_key, neighbor_reservation, neighbor) = deferred_success(&historical).await;
    let busy_owner = Uuid::now_v7().to_string();
    sqlx::query("UPDATE terminal_projection_outbox SET lease_owner=$2,lease_expires_at=$3 WHERE request_id=$1").bind(id.to_string()).bind(&busy_owner).bind(unix_millis()+60_000).execute(&db.pool).await.unwrap();
    assert_eq!(
        db.recover_one_terminal_stats_write(identity, true)
            .await
            .unwrap()
            .state,
        "busy"
    );
    let retained: String = sqlx::query_scalar(
        "SELECT lease_owner FROM terminal_projection_outbox WHERE request_id=$1",
    )
    .bind(id.to_string())
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(retained, busy_owner);
    sqlx::query("UPDATE terminal_projection_outbox SET lease_expires_at=0 WHERE request_id=$1")
        .bind(id.to_string())
        .execute(&db.pool)
        .await
        .unwrap();
    let ledger_before:i64=sqlx::query_scalar("SELECT CAST(SUM(amount_micros) AS BIGINT) FROM ledger_entries WHERE account_id=$1 AND key_id=$2 AND source=$3 AND kind='usage'").bind(key.account_id.to_string()).bind(key.key_id.to_string()).bind(reservation.id.to_string()).fetch_one(&db.pool).await.unwrap();
    if matches!(db.backend, DatabaseBackend::PostgreSql) {
        let mut blocker = db.begin_write_transaction().await.unwrap();
        sqlx::query(
            "SELECT request_id FROM terminal_projection_outbox WHERE request_id=$1 FOR UPDATE",
        )
        .bind(id.to_string())
        .fetch_one(&mut *blocker)
        .await
        .unwrap();
        let skipped = tokio::time::timeout(
            Duration::from_secs(3),
            db.recover_one_terminal_stats_write(identity, true),
        )
        .await
        .expect("exact claim must skip locked row")
        .unwrap();
        assert_eq!(skipped.state, "not_claimed");
        assert!(!skipped.applied);
        blocker.rollback().await.unwrap();
    }
    let recovery = db.recover_one_terminal_stats_write(identity, true);
    let first = if matches!(db.backend, DatabaseBackend::PostgreSql) {
        // A sequence survives rollback. Keep the real cursor until two
        // different statistics attempts reached the acknowledgement.
        sqlx::raw_sql(
            "CREATE SEQUENCE terminal_ack_attempts;
             CREATE FUNCTION count_terminal_ack() RETURNS trigger LANGUAGE plpgsql AS $$
             BEGIN PERFORM nextval('terminal_ack_attempts'); RETURN NEW; END $$;
             CREATE TRIGGER terminal_ack AFTER UPDATE OF projected_at ON terminal_projection_outbox
             FOR EACH ROW WHEN (OLD.projected_at IS NULL AND NEW.projected_at IS NOT NULL)
             EXECUTE FUNCTION count_terminal_ack()",
        )
        .execute(&db.pool)
        .await
        .unwrap();
        let mut gate = db.pool.begin().await.unwrap();
        crate::db::requests::lock_request_event_cursor(&mut gate)
            .await
            .unwrap();
        let release = async {
            loop {
                let attempts: i64 =
                    sqlx::query_scalar("SELECT last_value FROM terminal_ack_attempts")
                        .fetch_one(&mut *gate)
                        .await
                        .unwrap();
                if attempts >= 2 {
                    break;
                }
                tokio::time::sleep(crate::worker::WRITE_INTERVAL).await;
            }
            let pending = db.inspect_terminal_recovery(identity).await.unwrap();
            assert_eq!(pending.state, "busy");
            assert!(pending.account_acknowledged);
            assert!(!pending.statistics_acknowledged && !pending.fact_exists);
            gate.rollback().await.unwrap();
        };
        tokio::time::timeout(Duration::from_secs(30), async {
            tokio::join!(recovery, release).0
        })
        .await
        .expect("cursor retries must not wait with the outbox or statistics locked")
    } else {
        recovery.await
    }
    .unwrap();
    assert!(first.applied);
    assert!(!first.replay_applied);
    assert_eq!(first.state, "already_done");
    assert!(first.fact_exists && first.account_acknowledged && first.statistics_acknowledged);
    let totals_before: i64 =
        sqlx::query_scalar("SELECT requests FROM request_daily_aggregates WHERE key_id=$1")
            .bind(key.key_id.to_string())
            .fetch_one(&db.pool)
            .await
            .unwrap();
    let account_total: i64 = sqlx::query_scalar(
        "SELECT settled_lifetime_micros FROM account_usage_state WHERE account_id=$1",
    )
    .bind(key.account_id.to_string())
    .fetch_one(&db.pool)
    .await
    .unwrap();
    let second = db
        .recover_one_terminal_stats_write(identity, true)
        .await
        .unwrap();
    let receipts: (i64, i64) = sqlx::query_as(
        "SELECT attempts, (SELECT COUNT(*) FROM request_events WHERE request_id=$1 AND event_kind='projected')
         FROM terminal_projection_outbox WHERE request_id=$1",
    )
    .bind(id.to_string())
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(receipts, (1, 1), "one claim and one financial event");
    assert_eq!(account_total, 10, "account usage is applied exactly once");
    assert!(!second.applied && !second.replay_applied);
    assert_eq!(second.state, "already_done");
    let replay_total: i64 = sqlx::query_scalar(
        "SELECT settled_lifetime_micros FROM account_usage_state WHERE account_id=$1",
    )
    .bind(key.account_id.to_string())
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(account_total, replay_total);
    let reservation_state =
        sqlx::query("SELECT status,actual_micros FROM usage_reservations WHERE id=$1")
            .bind(reservation.id.to_string())
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(reservation_state.get::<String, _>("status"), "settled");
    assert_eq!(reservation_state.get::<i64, _>("actual_micros"), 10);
    let row=sqlx::query("SELECT (SELECT COUNT(*) FROM ledger_entries WHERE account_id=$1 AND key_id=$2 AND source=$3 AND kind='usage') AS ledger_count,(SELECT CAST(SUM(amount_micros) AS BIGINT) FROM ledger_entries WHERE account_id=$1 AND key_id=$2 AND source=$3 AND kind='usage') AS ledger_amount,(SELECT COUNT(*) FROM request_stats_facts WHERE request_id=$4) AS facts,(SELECT attempts FROM terminal_projection_outbox WHERE request_id=$5) AS neighbor_attempts,(SELECT requests FROM request_daily_aggregates WHERE key_id=$2) AS requests")
        .bind(key.account_id.to_string()).bind(key.key_id.to_string()).bind(reservation.id.to_string()).bind(id.to_string()).bind(neighbor.to_string()).fetch_one(&db.pool).await.unwrap();
    assert_eq!(row.get::<i64, _>("ledger_count"), 1);
    assert_eq!(row.get::<i64, _>("ledger_amount"), ledger_before);
    assert_eq!(row.get::<i64, _>("facts"), 1);
    assert_eq!(row.get::<i64, _>("neighbor_attempts"), 0);
    assert_eq!(row.get::<i64, _>("requests"), totals_before);

    let db = &historical;
    let pending: i64 = sqlx::query_scalar(
        "SELECT finished_event_pending FROM proxy_operational_terminals WHERE request_id=$1",
    )
    .bind(neighbor.to_string())
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(pending, 1);
    let mut batch = TerminalRecoveryBatch {
        from_created_at: created_at - 1,
        to_created_at: unix_millis() + 1,
        after: None,
        limit: 1,
        events_only: false,
        apply: false,
    };
    let leaves = if matches!(db.backend, DatabaseBackend::PostgreSql) {
        sqlx::raw_sql("CREATE TABLE request_records_old_a PARTITION OF request_records FOR VALUES FROM (86400000) TO (172800000);
                       CREATE TABLE request_records_old_b PARTITION OF request_records FOR VALUES FROM (172800000) TO (259200000);")
            .execute(&db.pool).await.unwrap();
        native_points::assert_same_day_reads(db, &key, &neighbor_key).await;
        let mut blocker = db.pool.begin().await.unwrap();
        sqlx::query(
            "LOCK TABLE request_records_old_a,request_records_old_b IN ACCESS EXCLUSIVE MODE",
        )
        .execute(&mut *blocker)
        .await
        .unwrap();
        Some(blocker)
    } else {
        None
    };
    let preview = tokio::time::timeout(
        Duration::from_secs(5),
        db.recover_terminal_stats_batch(batch),
    )
    .await
    .expect("page and exact inspection must prune unrelated leaves at plan time")
    .unwrap();
    if let Some(leaves) = leaves {
        leaves.rollback().await.unwrap();
    }
    assert_eq!((preview.eligible, preview.applied), (1, 0));
    let (time, cursor) = preview.next.unwrap();
    assert_eq!(cursor, neighbor);
    assert_eq!(
        db.recover_terminal_stats_batch(TerminalRecoveryBatch {
            to_created_at: time,
            ..batch
        })
        .await
        .unwrap()
        .examined,
        0
    );
    assert_eq!(
        db.recover_terminal_stats_batch(TerminalRecoveryBatch {
            after: preview.next,
            ..batch
        })
        .await
        .unwrap()
        .examined,
        0
    );
    let attempts: i64 =
        sqlx::query_scalar("SELECT attempts FROM terminal_projection_outbox WHERE request_id=$1")
            .bind(neighbor.to_string())
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(attempts, 0);
    sqlx::query("INSERT INTO group_allocation_reservations(tenant_id,request_id,account_id,session_key,generation,created_at) SELECT tenant_id,request_id,upstream_account_id,'',1,created_at FROM terminal_projection_outbox WHERE request_id=$1")
        .bind(neighbor.to_string()).execute(&db.pool).await.unwrap();

    let gate = if matches!(db.backend, DatabaseBackend::PostgreSql) {
        let mut gate = db.pool.begin().await.unwrap();
        crate::db::requests::lock_request_event_cursor(&mut gate)
            .await
            .unwrap();
        Some(gate)
    } else {
        None
    };
    batch.apply = true;
    let saved = tokio::time::timeout(
        Duration::from_secs(5),
        db.recover_terminal_stats_batch(batch),
    )
    .await
    .expect("historical stats must not wait for the event cursor")
    .unwrap();
    assert_eq!((saved.applied, saved.events_pending), (1, 1));
    assert_eq!(
        db.recover_terminal_stats_batch(batch)
            .await
            .unwrap()
            .examined,
        0
    );
    assert!(projected_event_ids(db, neighbor).await.is_empty());
    let identity = TerminalRecoveryIdentity {
        request_id: neighbor,
        tenant_id: neighbor_key.tenant_id,
        key_id: neighbor_key.key_id,
        account_id: neighbor_key.account_id,
        reservation_id: neighbor_reservation.id,
        created_at: time,
    };
    let receipt = db.inspect_terminal_recovery(identity).await.unwrap();
    assert_eq!(receipt.state, "event_pending");
    assert!(receipt.account_acknowledged && receipt.statistics_acknowledged && receipt.fact_exists);
    batch.events_only = true;
    // Only PostgreSQL has a held event cursor here. On SQLite an applying
    // events-only pass would now drain finished and project immediately.
    let busy = db
        .recover_terminal_stats_batch(TerminalRecoveryBatch {
            apply: gate.is_some(),
            ..batch
        })
        .await
        .unwrap();
    assert_eq!((busy.applied, busy.events_pending), (0, 1));
    assert!(
        db.claim_terminal_stats_write_tasks(Uuid::now_v7(), 1)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(projected_event_ids(db, neighbor).await.is_empty());
    if let Some(gate) = gate {
        gate.rollback().await.unwrap();
    }
    db.publish_pending_proxy_started_events().await.unwrap();
    assert_counts_for_event(db, neighbor, neighbor_reservation.id, 1, "finished").await;
    assert_allocation_once(db, &neighbor_key, time).await;
    let coverage: Option<i64> = sqlx::query_scalar(
        "SELECT cache_known_input_tokens FROM request_stats_facts WHERE request_id=$1",
    )
    .bind(neighbor.to_string())
    .fetch_one(&db.pool)
    .await
    .unwrap();
    sqlx::query("UPDATE request_stats_facts SET cache_known_input_tokens=COALESCE(cache_known_input_tokens,0)+1 WHERE request_id=$1")
        .bind(neighbor.to_string()).execute(&db.pool).await.unwrap();
    let rejected = db.recover_terminal_stats_batch(batch).await.unwrap();
    assert_eq!((rejected.applied, rejected.conflicts), (0, 1));
    let owner = Uuid::now_v7();
    if matches!(db.backend, DatabaseBackend::PostgreSql) {
        assert_eq!(
            db.claim_terminal_stats_write_tasks(owner, 1).await.unwrap(),
            vec![neighbor]
        );
        assert!(matches!(
            db.write_claimed_terminal_stats_task(owner, neighbor).await,
            Err(AppError::Conflict(_))
        ));
    }
    assert!(projected_event_ids(db, neighbor).await.is_empty());
    sqlx::query("UPDATE request_stats_facts SET cache_known_input_tokens=$1 WHERE request_id=$2")
        .bind(coverage)
        .bind(neighbor.to_string())
        .execute(&db.pool)
        .await
        .unwrap();
    if matches!(db.backend, DatabaseBackend::PostgreSql) {
        // A stream of queued foreground writers used to starve every
        // publication-only retry. Observe a real waiting worker, then prove
        // neither the outbox nor the fact is held for the duration of its wait.
        let mut gate = db.pool.begin().await.unwrap();
        crate::db::requests::lock_request_event_cursor(&mut gate)
            .await
            .unwrap();
        let release = async {
            loop {
                let queued: bool = sqlx::query_scalar(
                    "SELECT EXISTS (
                       SELECT 1 FROM pg_locks held JOIN pg_locks waiting
                         USING (locktype,database,classid,objid,objsubid)
                       WHERE held.pid=pg_backend_pid() AND held.locktype='advisory'
                         AND held.granted AND NOT waiting.granted)",
                )
                .fetch_one(&mut *gate)
                .await
                .unwrap();
                if queued {
                    break;
                }
                tokio::task::yield_now().await;
            }
            sqlx::query(
                "SELECT t.request_id FROM terminal_projection_outbox t
                 JOIN request_stats_facts f ON f.request_id=t.request_id
                 WHERE t.request_id=$1 AND t.projected_at IS NULL
                   AND t.statistics_outcome='applied' FOR UPDATE OF t,f NOWAIT",
            )
            .bind(neighbor.to_string())
            .fetch_one(&mut *gate)
            .await
            .unwrap();
            gate.rollback().await.unwrap();
        };
        let published = tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(
                db.write_claimed_terminal_stats_task(owner, neighbor),
                release
            )
            .0
        })
        .await
        .expect("worker must queue for its turn without business locks")
        .unwrap();
        assert!(published);
    } else {
        assert_eq!(
            db.recover_terminal_stats_batch(batch)
                .await
                .unwrap()
                .applied,
            1
        );
    }
    assert_eq!(
        db.recover_terminal_stats_batch(batch)
            .await
            .unwrap()
            .examined,
        0
    );
    assert_counts(db, neighbor, neighbor_reservation.id, 1).await;
    assert_allocation_once(db, &neighbor_key, time + 5001).await;
    let totals: (i64, i64, i64) = sqlx::query_as(
        "SELECT (SELECT settled_lifetime_micros FROM account_usage_state WHERE account_id=$1),
                (SELECT requests FROM usage_analysis_hourly WHERE key_id=$2 AND source_kind='request'),
                (SELECT requests FROM usage_analysis_daily WHERE key_id=$2 AND source_kind='request')"
    ).bind(neighbor_key.account_id.to_string()).bind(neighbor_key.key_id.to_string())
        .fetch_one(&db.pool).await.unwrap();
    assert_eq!(totals, (10, 1, 1));
}

async fn mixed_recovery_window(db: &Database) {
    let historical = db
        .clone()
        .with_terminal_stats_write_enabled(true)
        .with_deferred_request_events(crate::config::DeferredRequestEvents::Terminal)
        .unwrap();
    let db = &historical;
    let start = unix_millis();
    let first = deferred_success(db).await;
    let (_, _, missing) = deferred_success(db).await;
    let (_, _, busy) = deferred_success(db).await;
    let last = deferred_success(db).await;
    sqlx::query("DELETE FROM proxy_operational_terminals WHERE request_id=$1")
        .bind(missing.to_string())
        .execute(&db.pool)
        .await
        .unwrap();
    let owner = Uuid::now_v7().to_string();
    sqlx::query("UPDATE terminal_projection_outbox SET lease_owner=$2,lease_expires_at=$3 WHERE request_id=$1")
        .bind(busy.to_string()).bind(&owner).bind(unix_millis()+60_000).execute(&db.pool).await.unwrap();
    let mut batch = TerminalRecoveryBatch {
        from_created_at: start,
        to_created_at: unix_millis() + 1,
        after: None,
        limit: 16,
        events_only: false,
        apply: false,
    };
    let preview = db.recover_terminal_stats_batch(batch).await.unwrap();
    assert_eq!(
        (
            preview.examined,
            preview.eligible,
            preview.conflicts,
            preview.applied
        ),
        (4, 2, 1, 0)
    );
    assert_eq!(preview.next.unwrap().1, last.2);
    batch.apply = true;
    let saved = db.recover_terminal_stats_batch(batch).await.unwrap();
    assert_eq!(
        (
            saved.examined,
            saved.eligible,
            saved.conflicts,
            saved.applied,
            saved.events_pending
        ),
        (4, 2, 1, 2, 2)
    );
    assert_eq!(saved.next, preview.next);
    let replay = db.recover_terminal_stats_batch(batch).await.unwrap();
    assert_eq!(
        (replay.examined, replay.conflicts, replay.applied),
        (2, 1, 0)
    );
    let pending: (i64, String) = sqlx::query_as(
        "SELECT (SELECT CAST(SUM(attempts) AS BIGINT) FROM terminal_projection_outbox WHERE request_id IN ($1,$2)),lease_owner FROM terminal_projection_outbox WHERE request_id=$2"
    ).bind(missing.to_string()).bind(busy.to_string()).fetch_one(&db.pool).await.unwrap();
    assert_eq!(pending, (0, owner));
    for (key, reservation, request_id) in [first, last] {
        let counts: (i64,i64,i64,i64) = sqlx::query_as(
            "SELECT (SELECT settled_lifetime_micros FROM account_usage_state WHERE account_id=$1),
                    (SELECT COUNT(*) FROM ledger_entries WHERE account_id=$1 AND source=$2 AND kind='usage'),
                    (SELECT COUNT(*) FROM request_stats_facts WHERE request_id=$3),
                    (SELECT requests FROM request_daily_aggregates WHERE key_id=$4)"
        ).bind(key.account_id.to_string()).bind(reservation.id.to_string()).bind(request_id.to_string()).bind(key.key_id.to_string()).fetch_one(&db.pool).await.unwrap();
        assert_eq!(counts, (10, 1, 1, 1));
    }
}

#[tokio::test]
async fn sqlite_exact_terminal_recovery_preserves_identity_lease_and_once() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::connect(&format!(
        "sqlite://{}?mode=rwc",
        dir.path().join("exact.db").display()
    ))
    .await
    .unwrap();
    db.migrate().await.unwrap();
    exact_contract(&db).await;
    mixed_recovery_window(&db).await;
}
#[tokio::test]
async fn postgres_exact_terminal_recovery_preserves_identity_lease_and_once() {
    let Ok(url) = std::env::var("MTC_TEST_POSTGRES_URL") else {
        assert!(std::env::var_os("CI").is_none(), "PostgreSQL required");
        return;
    };
    let isolated = PostgresTestDatabase::create(&url).await;
    let db = Database::connect(generic_plan_url(&isolated).as_str())
        .await
        .unwrap();
    db.migrate().await.unwrap();
    // Test databases default both capabilities to false. Use the verified
    // drain gate while keeping the producer synchronous, as in recover-one.
    let db = db
        .with_deferred_request_events(crate::config::DeferredRequestEvents::Off)
        .unwrap();
    assert!(db.can_drain_deferred_terminal_events());
    assert!(!db.should_defer_terminal_events());
    exact_contract(&db).await;
    db.history_bootstrap_capture().await.unwrap();
    db.history_activate_capture().await.unwrap();
    let db = db
        .with_terminal_stats_write_enabled(true)
        .with_deferred_request_events(crate::config::DeferredRequestEvents::Terminal)
        .unwrap();
    let (key, _, request_id) = deferred_success(&db).await;
    let created_at: i64 =
        sqlx::query_scalar("SELECT created_at FROM terminal_projection_outbox WHERE request_id=$1")
            .bind(request_id.to_string())
            .fetch_one(&db.pool)
            .await
            .unwrap();
    // Inspect the real backend at the end of native capture. The fact may be
    // locked, but no other request should be queued behind our rollup writes.
    sqlx::raw_sql(
        "CREATE FUNCTION check_native_capture_locks() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN
           IF EXISTS (SELECT 1 FROM pg_locks WHERE pid=pg_backend_pid()
                      AND mode='RowExclusiveLock' AND granted
                      AND relation IN ('usage_daily_aggregates'::regclass,
                                       'request_daily_aggregates'::regclass,
                                       'session_usage_totals'::regclass)) THEN
             RAISE EXCEPTION 'rollups locked during native capture';
           END IF;
           RETURN NEW;
         END $$;
         CREATE TRIGGER check_native_capture_locks BEFORE INSERT ON request_history_immutable_outbox
         FOR EACH ROW WHEN (NEW.source='native') EXECUTE FUNCTION check_native_capture_locks()",
    )
    .execute(&db.pool)
    .await
    .unwrap();
    let mut gate = db.pool.begin().await.unwrap();
    sqlx::query("LOCK TABLE session_archive_unlinked_requests IN ACCESS EXCLUSIVE MODE")
        .execute(&mut *gate)
        .await
        .unwrap();
    // Isolate the point read: source journal triggers still intentionally
    // inspect all namespaces for collisions during writes.
    let mut reader = db.pool.begin().await.unwrap();
    let identity = crate::request_history::HistoryIdentity {
        source: "native".into(),
        request_id,
        tenant_id: key.tenant_id,
        key_id: key.key_id,
        created_at,
    };
    let view = tokio::time::timeout(
        Duration::from_secs(5),
        Database::history_original_view_in_transaction(&mut reader, &identity),
    )
    .await
    .expect("native point read must not wait for unrelated archive tables")
    .unwrap();
    assert!(view.is_some());
    reader.rollback().await.unwrap();
    gate.rollback().await.unwrap();
    let saved = db
        .recover_terminal_stats_batch(TerminalRecoveryBatch {
            from_created_at: created_at,
            to_created_at: created_at + 1,
            after: None,
            limit: 1,
            events_only: false,
            apply: true,
        })
        .await
        .unwrap();
    assert_eq!(saved.applied, 1);
    let frozen: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM request_history_immutable_outbox o
         JOIN request_history_export x ON x.revision=o.revision AND x.source=o.source AND x.request_id=o.request_id
         WHERE o.source='native' AND o.request_id=$1",
    )
    .bind(request_id.to_string())
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(frozen, 1);
    // The same capture trigger must also see an unlocked rollup path for
    // synchronous prepaid settlement, including the finished event draft.
    let sync = db
        .clone()
        .with_terminal_stats_write_enabled(false)
        .with_deferred_request_events(crate::config::DeferredRequestEvents::Off)
        .unwrap();
    let (key, reservation, id) = admitted(&sync, false).await;
    sync.finish_proxy_request(finish(&key, &reservation, id))
        .await
        .unwrap();
    let settled: (i64, i64, i64, i64) = sqlx::query_as(
        "SELECT (SELECT requests FROM usage_daily_aggregates WHERE key_id=$1),
                (SELECT requests FROM request_daily_aggregates WHERE key_id=$1),
                (SELECT COUNT(*) FROM request_events WHERE request_id=$2 AND event_kind='finished'),
                (SELECT COUNT(*) FROM request_history_immutable_outbox o
                 JOIN request_history_export x ON x.revision=o.revision AND x.source=o.source AND x.request_id=o.request_id
                 WHERE o.source='native' AND o.request_id=$2)",
    )
    .bind(key.key_id.to_string())
    .bind(id.to_string())
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(settled, (1, 1, 1, 1));
    // The mixed fixture deliberately leaves unfinished obligations. Only
    // introduce them after capture activation has verified a drained queue.
    mixed_recovery_window(&db).await;
    db.pool.close().await;
    isolated.cleanup().await;
}
