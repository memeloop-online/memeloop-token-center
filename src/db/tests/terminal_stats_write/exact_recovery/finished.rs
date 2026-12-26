use super::*;

async fn pending(db: &Database, id: Uuid) -> (i64, i64) {
    sqlx::query_as(
        "SELECT o.finished_event_pending,t.attempts FROM proxy_operational_terminals o
         JOIN terminal_projection_outbox t ON t.request_id=o.request_id WHERE o.request_id=$1",
    )
    .bind(id.to_string())
    .fetch_one(&db.pool)
    .await
    .unwrap()
}

async fn exact_finished(db: Database) {
    db.migrate().await.unwrap();
    let db = db
        .with_terminal_stats_write_enabled(true)
        .with_deferred_request_events(crate::config::DeferredRequestEvents::Terminal)
        .unwrap();
    let (_, _, neighbor) = deferred_success(&db).await;
    for historical in [false, true] {
        let (key, reservation, id) = deferred_success(&db).await;
        let at: i64 = sqlx::query_scalar(
            "SELECT created_at FROM terminal_projection_outbox WHERE request_id=$1",
        )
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
            created_at: at,
        };
        if historical {
            let batch = TerminalRecoveryBatch {
                from_created_at: at,
                to_created_at: at + 1,
                after: None,
                limit: 1,
                events_only: false,
                apply: true,
            };
            assert_eq!(
                db.recover_terminal_stats_batch(batch)
                    .await
                    .unwrap()
                    .applied,
                1
            );
        }
        let observed = db
            .recover_one_terminal_stats_write(identity, false)
            .await
            .unwrap();
        assert_eq!(
            observed.state,
            if historical {
                "event_pending"
            } else {
                "eligible"
            }
        );
        assert!(!observed.applied);
        assert!(
            db.recover_one_terminal_stats_write(
                TerminalRecoveryIdentity {
                    reservation_id: Uuid::now_v7(),
                    ..identity
                },
                true
            )
            .await
            .is_err()
        );
        let untouched = (1, i64::from(historical));
        assert_eq!(pending(&db, id).await, untouched);
        if matches!(db.backend, DatabaseBackend::PostgreSql) {
            for lock in [
                Some(
                    "SELECT request_id FROM terminal_projection_outbox WHERE request_id=$1 FOR UPDATE",
                ),
                Some(
                    "SELECT request_id FROM proxy_operational_terminals WHERE request_id=$1 FOR UPDATE",
                ),
                None,
            ] {
                let mut gate = db.pool.begin().await.unwrap();
                if let Some(statement) = lock {
                    sqlx::query(statement)
                        .bind(id.to_string())
                        .fetch_one(&mut *gate)
                        .await
                        .unwrap();
                } else {
                    crate::db::requests::lock_request_event_cursor(&mut gate)
                        .await
                        .unwrap();
                }
                let skipped = tokio::time::timeout(
                    Duration::from_secs(3),
                    db.recover_one_terminal_stats_write(identity, true),
                )
                .await
                .expect("exact publication must skip contention")
                .unwrap();
                assert!(!skipped.applied);
                gate.rollback().await.unwrap();
                assert_eq!(pending(&db, id).await, untouched);
            }
        }
        let applied = db
            .recover_one_terminal_stats_write(identity, true)
            .await
            .unwrap();
        assert!(applied.applied && !applied.replay_applied);
        assert_eq!(applied.state, "already_done");
        let replay = db
            .recover_one_terminal_stats_write(identity, true)
            .await
            .unwrap();
        assert!(!replay.applied);
        assert_eq!(pending(&db, id).await, (0, untouched.1 + 1));
        assert_eq!(pending(&db, neighbor).await, (1, 0));
        let events: Vec<String> = sqlx::query_scalar(
            "SELECT event_kind FROM request_events WHERE request_id=$1
             AND event_kind IN ('started','finished','projected') ORDER BY event_at,event_id",
        )
        .bind(id.to_string())
        .fetch_all(&db.pool)
        .await
        .unwrap();
        assert_eq!(events, ["started", "finished", "projected"]);
        assert_counts_for_event(&db, id, reservation.id, 1, "finished").await;
        let totals: (i64, i64) = sqlx::query_as(
            "SELECT (SELECT requests FROM request_daily_aggregates WHERE key_id=$1),
                    (SELECT settled_lifetime_micros FROM account_usage_state WHERE account_id=$2)",
        )
        .bind(key.key_id.to_string())
        .bind(key.account_id.to_string())
        .fetch_one(&db.pool)
        .await
        .unwrap();
        assert_eq!(totals, (1, 10));
    }
    db.close().await;
}

#[tokio::test]
async fn sqlite_exact_finished_recovery() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!(
        "sqlite://{}?mode=rwc",
        dir.path().join("exact-finished.db").display()
    );
    exact_finished(Database::connect(&url).await.unwrap()).await;
}

#[tokio::test]
#[ignore = "dedicated PostgreSQL workflow"]
async fn postgres_exact_finished_recovery() {
    let url = std::env::var("MTC_TEST_POSTGRES_URL").unwrap();
    let isolated = PostgresTestDatabase::create(&url).await;
    exact_finished(Database::connect(isolated.url()).await.unwrap()).await;
    isolated.cleanup().await;
}
