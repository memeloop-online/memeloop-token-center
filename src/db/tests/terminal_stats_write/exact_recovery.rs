use super::*;
use crate::db::{TerminalRecoveryIdentity, test_support::PostgresTestDatabase};

async fn record_terminal_source(db: &Database, id: Uuid) {
    sqlx::query("INSERT INTO proxy_operational_terminals (request_id,request_created_at,tenant_id,key_id,account_id,reservation_id,owner_token,fence,contract_digest,receipt_id,operational_digest,status_code,error_code,completed_at,duration_ms,response_object,recorded_at) SELECT request_id,created_at,tenant_id,key_id,account_id,reservation_id,'fixture-owner','fixture-fence','fixture-contract','fixture-receipt','fixture-operational',status_code,error_code,completed_at,duration_ms,response_object,completed_at FROM terminal_projection_outbox WHERE request_id=$1")
        .bind(id.to_string()).execute(&db.pool).await.unwrap();
}

async fn exact_contract(db: &Database) {
    let (key, reservation, id) = admitted(db, true).await;
    db.finish_proxy_request_deferred(finish(&key, &reservation, id))
        .await
        .unwrap();
    record_terminal_source(db, id).await;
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
    let (neighbor_key, neighbor_reservation, neighbor) = admitted(db, true).await;
    db.finish_proxy_request_deferred(finish(&neighbor_key, &neighbor_reservation, neighbor))
        .await
        .unwrap();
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

    // The untouched neighbor is the history page. Missing operational evidence
    // must not be treated as authorization to apply its account receipt.
    let mut batch = TerminalRecoveryBatch {
        from_created_at: 0,
        to_created_at: unix_millis() + 1,
        after: None,
        limit: 1,
        events_only: false,
        apply: true,
    };
    let missing = db.recover_terminal_stats_batch(batch).await.unwrap();
    assert_eq!(
        (missing.examined, missing.conflicts, missing.applied),
        (1, 1, 0)
    );
    record_terminal_source(db, neighbor).await;
    batch.apply = false;
    let preview = db.recover_terminal_stats_batch(batch).await.unwrap();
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
    if let Some(gate) = gate {
        let busy = db.recover_terminal_stats_batch(batch).await.unwrap();
        assert_eq!((busy.applied, busy.events_pending), (0, 1));
        gate.rollback().await.unwrap();
        let owner = Uuid::now_v7();
        assert_eq!(
            db.claim_terminal_stats_write_tasks(owner, 1).await.unwrap(),
            vec![neighbor]
        );
        assert!(
            db.write_claimed_terminal_stats_task(owner, neighbor)
                .await
                .unwrap()
        );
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
    let totals: (i64, i64, i64) = sqlx::query_as(
        "SELECT (SELECT settled_lifetime_micros FROM account_usage_state WHERE account_id=$1),
                (SELECT requests FROM usage_analysis_hourly WHERE key_id=$2 AND source_kind='request'),
                (SELECT requests FROM usage_analysis_daily WHERE key_id=$2 AND source_kind='request')"
    ).bind(neighbor_key.account_id.to_string()).bind(neighbor_key.key_id.to_string())
        .fetch_one(&db.pool).await.unwrap();
    assert_eq!(totals, (10, 1, 1));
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
}
#[tokio::test]
async fn postgres_exact_terminal_recovery_preserves_identity_lease_and_once() {
    let Ok(url) = std::env::var("MTC_TEST_POSTGRES_URL") else {
        assert!(std::env::var_os("CI").is_none(), "PostgreSQL required");
        return;
    };
    let isolated = PostgresTestDatabase::create(&url).await;
    let db = Database::connect(isolated.url()).await.unwrap();
    db.migrate().await.unwrap();
    // Test databases default both capabilities to false. Use the verified
    // drain gate while keeping the producer synchronous, as in recover-one.
    let db = db
        .with_deferred_request_events(crate::config::DeferredRequestEvents::Off)
        .unwrap();
    assert!(db.can_drain_deferred_terminal_events());
    assert!(!db.should_defer_terminal_events());
    exact_contract(&db).await;
    db.pool.close().await;
    isolated.cleanup().await;
}
