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

async fn archive_tail(db: &Database, id: Uuid) -> Option<String> {
    sqlx::query_scalar(
        "SELECT archive_event_envelope_json FROM request_record_locators WHERE id=$1",
    )
    .bind(id.to_string())
    .fetch_one(&db.pool)
    .await
    .unwrap()
}

async fn enqueue_archive_tail(db: &Database, key: &AuthenticatedKey, id: Uuid) {
    enqueue_archive(db, key, id, true).await;
}

async fn enqueue_archive(db: &Database, key: &AuthenticatedKey, id: Uuid, with_gap: bool) {
    use crate::db::history_immutable_outbox::{ArchiveEventTransition, EventDraft};
    use crate::response_archive_spool::BufferedArchivePurpose;
    let mut tx = db.begin_write_transaction().await.unwrap();
    if matches!(db.backend, DatabaseBackend::PostgreSql) {
        sqlx::query("SELECT id FROM request_records WHERE id=$1 FOR UPDATE")
            .bind(id.to_string())
            .fetch_one(&mut *tx)
            .await
            .unwrap();
    }
    let events: &[_] = if with_gap {
        &[
            ("archive_gap", "capturing", ArchiveEventTransition::Gap),
            ("archive_bound", "gap", ArchiveEventTransition::Bound),
        ]
    } else {
        &[("archive_bound", "absent", ArchiveEventTransition::Bound)]
    };
    for &(kind, previous, transition) in events {
        let prepared = EventDraft {
            event_id: Uuid::nil().to_string(),
            tenant_id: key.tenant_id.to_string(),
            key_id: key.key_id.to_string(),
            request_id: id.to_string(),
            event_at: unix_millis(),
            event_kind: kind.into(),
            protocol: "openai".into(),
            model: "archive-event-fixture".into(),
            status_code: None,
            duration_ms: None,
            input_tokens: 0,
            output_tokens: 0,
            cost_micros: 0,
            error_code: None,
        }
        .prepare(&mut tx)
        .await
        .unwrap();
        db.publish_or_defer_archive_event_in_transaction(
            &mut tx,
            BufferedArchivePurpose::Request,
            previous,
            transition,
            Some(prepared),
            unix_millis(),
        )
        .await
        .unwrap();
    }
    tx.commit().await.unwrap();
}

// Older starts fill FIFO. Both live scans select this same identity, which
// may be displaced by new arrivals before the next scan.
pub(super) async fn live_archive_predecessor(db: &Database) {
    let (key, reservation, id) = admitted(db, true).await;
    enqueue_archive(db, &key, id, false).await;
    finish_deferred(db, &key, &reservation, id).await;
    let writer = Uuid::now_v7();
    let claims = db.claim_terminal_batch(writer, 1, true).await.unwrap();
    assert_eq!(claims.len(), 1);
    assert_eq!(claims[0].request_id, id);
    assert!(
        db.write_claimed_terminal_stats_with_timings(writer, claims[0])
            .await
            .0
            .unwrap()
    );
    assert_financial_counts(db, id, reservation.id, 1).await;
    assert_eq!(pending(db, id).await, (1, 1));
    assert!(archive_tail(db, id).await.is_some());
    db.publish_pending_proxy_started_events().await.unwrap();
    assert!(archive_tail(db, id).await.is_none());
    assert_eq!(pending(db, id).await, (0, 1));
    db.publish_pending_proxy_started_events().await.unwrap();
    let order: Vec<String> = sqlx::query_scalar(
        "SELECT event_kind FROM request_events WHERE request_id=$1 ORDER BY event_at,event_id",
    )
    .bind(id.to_string())
    .fetch_all(&db.pool)
    .await
    .unwrap();
    assert_eq!(order, ["started", "archive_bound", "finished"]);
    assert_counts_for_event(db, id, reservation.id, 1, "finished").await;
}

async fn exact_finished(db: Database) {
    db.migrate().await.unwrap();
    let db = db
        .with_terminal_stats_write_enabled(true)
        .with_deferred_request_events(crate::config::DeferredRequestEvents::TerminalAndArchive)
        .unwrap();
    for historical in [true, false] {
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
        enqueue_archive_tail(&db, &key, id).await;
        if historical {
            // Simulate interruption after the normal publisher committed
            // finished. The next exact call must discover only the archive tail.
            db.publish_pending_proxy_started_events().await.unwrap();
            assert_eq!(pending(&db, id).await, (0, 1));
        }
        let tail = archive_tail(&db, id).await;
        assert!(tail.is_some());
        let (other_key, _, neighbor) = deferred_success(&db).await;
        enqueue_archive_tail(&db, &other_key, neighbor).await;
        let other_tail = archive_tail(&db, neighbor).await;
        assert!(other_tail.is_some());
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
        let untouched = (i64::from(!historical), i64::from(historical));
        assert_eq!(pending(&db, id).await, untouched);
        assert_eq!(archive_tail(&db, id).await, tail);
        if matches!(db.backend, DatabaseBackend::PostgreSql) {
            let mut locks = vec![
                Some(
                    "SELECT request_id FROM terminal_projection_outbox WHERE request_id=$1 FOR UPDATE",
                ),
                Some("SELECT id FROM request_record_locators WHERE id=$1 FOR UPDATE"),
                None,
            ];
            if !historical {
                locks.push(Some("SELECT request_id FROM proxy_operational_terminals WHERE request_id=$1 FOR UPDATE"));
            }
            for lock in locks {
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
                assert_eq!(archive_tail(&db, id).await, tail);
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
        assert!(archive_tail(&db, id).await.is_none());
        assert_eq!(pending(&db, neighbor).await, (1, 0));
        assert_eq!(archive_tail(&db, neighbor).await, other_tail);
        let events: Vec<String> = sqlx::query_scalar(
            "SELECT event_kind FROM request_events WHERE request_id=$1
             AND event_kind IN ('started','finished','archive_gap','archive_bound','projected') ORDER BY event_at,event_id",
        )
        .bind(id.to_string())
        .fetch_all(&db.pool)
        .await
        .unwrap();
        assert_eq!(
            events,
            [
                "started",
                "finished",
                "archive_gap",
                "archive_bound",
                "projected"
            ]
        );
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
    batch_finished(&db).await;
    reviewed_events(&db).await;
    exact_stats_only(&db).await;
    db.close().await;
}

async fn reviewed_events(db: &Database) {
    let mut ids = Vec::new();
    for _ in 0..3 {
        let (key, reservation, request_id) = deferred_success(db).await;
        let created_at = sqlx::query_scalar(
            "SELECT created_at FROM terminal_projection_outbox WHERE request_id=$1",
        )
        .bind(request_id.to_string())
        .fetch_one(&db.pool)
        .await
        .unwrap();
        ids.push(TerminalRecoveryIdentity {
            request_id,
            tenant_id: key.tenant_id,
            key_id: key.key_id,
            account_id: key.account_id,
            reservation_id: reservation.id,
            created_at,
        });
    }
    ids.sort_by_key(|id| (id.created_at, id.request_id));
    let (first, neighbor, last) = (ids[0], ids[1], ids[2]);
    let reviewed = [first, last];
    let batch = TerminalRecoveryBatch {
        from_created_at: first.created_at,
        to_created_at: last.created_at + 1,
        after: None,
        limit: 2,
        events_only: true,
        apply: true,
    };
    db.recover_one_terminal_stats_only(first, true)
        .await
        .unwrap();
    // A valid first row cannot be published before the entire set passes.
    assert!(
        db.recover_reviewed_terminal_events(batch, &reviewed)
            .await
            .is_err()
    );
    assert_eq!(pending(db, last.request_id).await, (1, 0));
    db.recover_one_terminal_stats_only(last, true)
        .await
        .unwrap();
    assert!(
        db.recover_reviewed_terminal_events(batch, &reviewed[..1])
            .await
            .is_err()
    );
    for bad in [
        [first, first],
        [last, first],
        [
            first,
            TerminalRecoveryIdentity {
                key_id: first.key_id,
                ..last
            },
        ],
        [
            first,
            TerminalRecoveryIdentity {
                reservation_id: first.reservation_id,
                ..last
            },
        ],
    ] {
        assert!(
            db.recover_reviewed_terminal_events(batch, &bad)
                .await
                .is_err()
        );
    }
    let preview = db
        .recover_reviewed_terminal_events(
            TerminalRecoveryBatch {
                apply: false,
                ..batch
            },
            &reviewed,
        )
        .await
        .unwrap();
    assert_eq!(
        (preview.examined, preview.events_pending, preview.applied),
        (2, 2, 0)
    );
    assert_eq!(pending(db, first.request_id).await, (1, 1));
    assert_eq!(pending(db, last.request_id).await, (1, 1));

    // A new eligible neighbor would displace the last row on a window rescan.
    db.recover_one_terminal_stats_only(neighbor, true)
        .await
        .unwrap();
    if matches!(db.backend, DatabaseBackend::PostgreSql) {
        // A held event cursor must exhaust the bounded manifest budget
        // without claiming a terminal or publishing any part of this page.
        let mut cursor = db.pool.begin().await.unwrap();
        crate::db::requests::lock_request_event_cursor(&mut cursor)
            .await
            .unwrap();
        let blocked = tokio::time::timeout(
            Duration::from_secs(8),
            db.recover_reviewed_terminal_events(batch, &reviewed),
        )
        .await
        .expect("a pinned repair must not wait indefinitely for the event cursor");
        assert!(matches!(blocked, Err(AppError::Conflict(_))));
        cursor.rollback().await.unwrap();
        for id in [first, neighbor, last] {
            assert_eq!(pending(db, id.request_id).await, (1, 1));
            assert_financial_counts(db, id.request_id, id.reservation_id, 1).await;
        }
        let mut gate = db.pool.begin().await.unwrap();
        sqlx::query(
            "SELECT request_id FROM terminal_projection_outbox WHERE request_id=$1 FOR UPDATE",
        )
        .bind(last.request_id.to_string())
        .fetch_one(&mut *gate)
        .await
        .unwrap();
        // Release the history mode lock while the first identity is retried. The
        // second identity stays locked and must still fail independently.
        let mut mode = db.pool.begin().await.unwrap();
        sqlx::query("SELECT id FROM request_history_state WHERE id=1 FOR UPDATE")
            .fetch_one(&mut *mode)
            .await
            .unwrap();
        let (result, ()) = tokio::join!(
            db.recover_reviewed_terminal_events(batch, &reviewed),
            async {
                tokio::time::sleep(Duration::from_millis(200)).await;
                mode.rollback().await.unwrap();
            },
        );
        assert!(matches!(result, Err(AppError::Conflict(_))));
        gate.rollback().await.unwrap();
    } else {
        db.recover_one_terminal_stats_write(first, true)
            .await
            .unwrap();
    }
    assert_eq!(pending(db, first.request_id).await, (0, 2));
    assert_eq!(pending(db, last.request_id).await, (1, 1));
    for expected in [1, 0] {
        let report = db
            .recover_reviewed_terminal_events(batch, &reviewed)
            .await
            .unwrap();
        assert_eq!(
            (report.examined, report.applied, report.events_pending),
            (2, expected, 0)
        );
        assert_eq!(report.next, Some((last.created_at, last.request_id)));
    }
    for id in reviewed {
        assert_eq!(pending(db, id.request_id).await, (0, 2));
        assert_counts_for_event(db, id.request_id, id.reservation_id, 1, "finished").await;
        assert_counts(db, id.request_id, id.reservation_id, 1).await;
    }
    assert_eq!(pending(db, neighbor.request_id).await, (1, 1));
    assert_financial_counts(db, neighbor.request_id, neighbor.reservation_id, 1).await;
    changed_after_claim(db, neighbor, TerminalRecoveryBatch { limit: 1, ..batch }).await;
}

async fn changed_after_claim(
    db: &Database,
    id: TerminalRecoveryIdentity,
    batch: TerminalRecoveryBatch,
) {
    // The finished predecessor commits while valid. Invalidate success at
    // the exact lease transition, before the independent projected writer.
    let (inject, remove) = match db.backend {
        DatabaseBackend::Sqlite => (
            "CREATE TRIGGER lose_success AFTER UPDATE OF lease_owner ON terminal_projection_outbox
             WHEN NEW.lease_owner IS NOT NULL BEGIN
                UPDATE request_records SET error_code='lost_success' WHERE id=NEW.request_id;
             END;",
            "DROP TRIGGER lose_success",
        ),
        DatabaseBackend::PostgreSql => (
            "CREATE FUNCTION lose_success() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
               UPDATE request_records SET error_code='lost_success' WHERE id=NEW.request_id AND created_at=NEW.created_at;
               RETURN NEW; END $$;
             CREATE TRIGGER lose_success AFTER UPDATE OF lease_owner ON terminal_projection_outbox
             FOR EACH ROW WHEN (NEW.lease_owner IS NOT NULL) EXECUTE FUNCTION lose_success()",
            "DROP TRIGGER lose_success ON terminal_projection_outbox; DROP FUNCTION lose_success()",
        ),
    };
    sqlx::raw_sql(inject).execute(&db.pool).await.unwrap();
    assert!(matches!(
        db.recover_reviewed_terminal_events(batch, &[id]).await,
        Err(AppError::Conflict(_))
    ));
    sqlx::raw_sql(remove).execute(&db.pool).await.unwrap();
    let request = id.request_id.to_string();
    let owner: String = sqlx::query_scalar(
        "SELECT t.lease_owner FROM terminal_projection_outbox t JOIN request_records r
         ON r.id=t.request_id AND r.created_at=t.created_at
         WHERE t.request_id=$1 AND r.error_code='lost_success' AND t.projected_at IS NULL",
    )
    .bind(&request)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    let owner = Uuid::parse_str(&owner).unwrap();
    assert_eq!(pending(db, id.request_id).await, (0, 2));
    let reject = async || {
        assert!(matches!(
            db.write_claimed_events_for_test(owner, id).await,
            Err(AppError::Conflict(_))
        ));
        assert!(projected_event_ids(db, id.request_id).await.is_empty());
        assert_financial_counts(db, id.request_id, id.reservation_id, 1).await;
    };
    reject().await;
    sqlx::query("UPDATE request_records SET error_code=NULL WHERE id=$1 AND created_at=$2")
        .bind(&request)
        .bind(id.created_at)
        .execute(&db.pool)
        .await
        .unwrap();

    // A matching request UUID and lease alone cannot authorize publication.
    for account in [Uuid::now_v7(), id.account_id] {
        sqlx::query("UPDATE terminal_projection_outbox SET account_id=$1 WHERE request_id=$2")
            .bind(account.to_string())
            .bind(&request)
            .execute(&db.pool)
            .await
            .unwrap();
        if account != id.account_id {
            reject().await;
        }
    }
    sqlx::query("INSERT INTO observability_prune_boundaries(scope,before_day,recorded_at) VALUES ('global',$1,$2)")
        .bind(id.created_at / 86_400_000 + 1).bind(unix_millis()).execute(&db.pool).await.unwrap();
    reject().await;
    sqlx::query("DELETE FROM observability_prune_boundaries WHERE scope='global'")
        .execute(&db.pool)
        .await
        .unwrap();
    // The same unconsumed lease succeeds only after the source is restored.
    assert!(db.write_claimed_events_for_test(owner, id).await.unwrap());
    assert_counts(db, id.request_id, id.reservation_id, 1).await;
}

async fn exact_stats_only(db: &Database) {
    let (key, reservation, id) = deferred_success(db).await;
    let (neighbor_key, neighbor_reservation, neighbor) = deferred_success(db).await;
    enqueue_archive_tail(db, &key, id).await;
    let tail = archive_tail(db, id).await;
    assert!(tail.is_some());
    let identity = TerminalRecoveryIdentity {
        request_id: id,
        tenant_id: key.tenant_id,
        key_id: key.key_id,
        account_id: key.account_id,
        reservation_id: reservation.id,
        created_at: sqlx::query_scalar(
            "SELECT created_at FROM terminal_projection_outbox WHERE request_id=$1",
        )
        .bind(id.to_string())
        .fetch_one(&db.pool)
        .await
        .unwrap(),
    };
    let events = async |id: Uuid| {
        sqlx::query_scalar::<_, String>(
            "SELECT event_id FROM request_events WHERE request_id=$1 ORDER BY event_id",
        )
        .bind(id.to_string())
        .fetch_all(&db.pool)
        .await
        .unwrap()
    };
    let original = events(id).await;
    let preview = db
        .recover_one_terminal_stats_only(identity, false)
        .await
        .unwrap();
    assert_eq!(preview.state, "eligible");
    assert!(!preview.applied && !preview.account_acknowledged && !preview.fact_exists);
    for wrong in [
        TerminalRecoveryIdentity {
            request_id: neighbor,
            ..identity
        },
        TerminalRecoveryIdentity {
            tenant_id: Uuid::now_v7(),
            ..identity
        },
        TerminalRecoveryIdentity {
            key_id: Uuid::now_v7(),
            ..identity
        },
        TerminalRecoveryIdentity {
            account_id: Uuid::now_v7(),
            ..identity
        },
        TerminalRecoveryIdentity {
            reservation_id: neighbor_reservation.id,
            ..identity
        },
        TerminalRecoveryIdentity {
            created_at: identity.created_at + 1,
            ..identity
        },
    ] {
        assert!(matches!(
            db.recover_one_terminal_stats_only(wrong, true).await,
            Err(AppError::Conflict(_))
        ));
    }
    assert_eq!(pending(db, id).await, (1, 0));
    if matches!(db.backend, DatabaseBackend::PostgreSql) {
        let mut gate = db.pool.begin().await.unwrap();
        sqlx::query(
            "SELECT request_id FROM terminal_projection_outbox WHERE request_id=$1 FOR UPDATE",
        )
        .bind(id.to_string())
        .fetch_one(&mut *gate)
        .await
        .unwrap();
        let skipped = tokio::time::timeout(
            Duration::from_secs(3),
            db.recover_one_terminal_stats_only(identity, true),
        )
        .await
        .expect("stats-only must skip a locked task")
        .unwrap();
        assert_eq!(skipped.state, "not_claimed");
        gate.rollback().await.unwrap();
    }
    for applied in [true, false] {
        let report = db
            .recover_one_terminal_stats_only(identity, true)
            .await
            .unwrap();
        assert_eq!(report.state, "event_pending");
        assert_eq!(report.applied, applied);
        assert!(
            !report.replay_applied
                && report.account_acknowledged
                && report.statistics_acknowledged
                && report.fact_exists
        );
        assert_eq!(pending(db, id).await, (1, 1));
        assert_eq!(events(id).await, original);
        assert_eq!(archive_tail(db, id).await, tail);
        assert_financial_counts(db, id, reservation.id, 1).await;
        assert_eq!(pending(db, neighbor).await, (1, 0));
        assert_financial_counts(db, neighbor, neighbor_reservation.id, 0).await;
    }
    let totals: (i64, i64, i64) = sqlx::query_as(
        "SELECT (SELECT settled_lifetime_micros FROM account_usage_state WHERE account_id=$1),
                (SELECT amount_micros FROM ledger_entries WHERE source=$2 AND kind='usage'),
                (SELECT requests FROM request_daily_aggregates WHERE key_id=$3)",
    )
    .bind(key.account_id.to_string())
    .bind(reservation.id.to_string())
    .bind(key.key_id.to_string())
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(totals, (10, -10, 1));

    if matches!(db.backend, DatabaseBackend::Sqlite) {
        // Advance retention at the independent account ACK, after the claim.
        // This must never fall through to publishing a pruned notification.
        let original = events(neighbor).await;
        let identity = TerminalRecoveryIdentity {
            request_id: neighbor,
            tenant_id: neighbor_key.tenant_id,
            key_id: neighbor_key.key_id,
            account_id: neighbor_key.account_id,
            reservation_id: neighbor_reservation.id,
            created_at: sqlx::query_scalar(
                "SELECT created_at FROM terminal_projection_outbox WHERE request_id=$1",
            )
            .bind(neighbor.to_string())
            .fetch_one(&db.pool)
            .await
            .unwrap(),
        };
        sqlx::raw_sql(
            "CREATE TRIGGER advance_retention AFTER UPDATE OF account_projected_at ON terminal_projection_outbox
             BEGIN INSERT OR REPLACE INTO observability_prune_boundaries(scope,before_day,recorded_at)
             VALUES ('global',NEW.created_at/86400000+1,NEW.completed_at); END;"
        ).execute(&db.pool).await.unwrap();
        let report = db
            .recover_one_terminal_stats_only(identity, true)
            .await
            .unwrap();
        assert_eq!(report.state, "pruned");
        assert!(report.account_acknowledged && !report.applied && !report.statistics_acknowledged);
        assert_financial_counts(db, neighbor, neighbor_reservation.id, 0).await;
        assert_eq!(events(neighbor).await, original);
        assert_eq!(pending(db, neighbor).await, (1, 1));
    }
}

async fn batch_finished(db: &Database) {
    let (key, reservation, id) = deferred_success(db).await;
    let at: i64 =
        sqlx::query_scalar("SELECT created_at FROM terminal_projection_outbox WHERE request_id=$1")
            .bind(id.to_string())
            .fetch_one(&db.pool)
            .await
            .unwrap();
    let batch = TerminalRecoveryBatch {
        from_created_at: at,
        to_created_at: at + 1,
        after: None,
        limit: 1,
        events_only: true,
        apply: true,
    };
    // Without a statistics receipt this mode cannot even claim the row.
    assert_eq!(
        db.recover_terminal_stats_batch(batch)
            .await
            .unwrap()
            .examined,
        0
    );
    assert_eq!(pending(db, id).await, (1, 0));
    let saved = db
        .recover_terminal_stats_batch(TerminalRecoveryBatch {
            events_only: false,
            ..batch
        })
        .await
        .unwrap();
    assert_eq!(saved.next, Some((at, id)));
    assert_eq!((saved.applied, saved.events_pending), (1, 1));
    enqueue_archive_tail(db, &key, id).await;
    let (_, neighbor_reservation, neighbor) = deferred_success(db).await;
    let preview = db
        .recover_terminal_stats_batch(TerminalRecoveryBatch {
            apply: false,
            ..batch
        })
        .await
        .unwrap();
    assert_eq!((preview.applied, preview.events_pending), (0, 1));
    assert_eq!(pending(db, id).await, (1, 1));
    let result = db.recover_terminal_stats_batch(batch).await.unwrap();
    assert_eq!(result.next, Some((at, id)));
    assert_eq!(
        (
            result.examined,
            result.applied,
            result.events_pending,
            result.conflicts
        ),
        (1, 1, 0, 0)
    );
    assert_eq!(
        db.recover_terminal_stats_batch(batch)
            .await
            .unwrap()
            .examined,
        0
    );
    assert_eq!(pending(db, id).await, (0, 2));
    assert_eq!(pending(db, neighbor).await, (1, 0));
    assert!(archive_tail(db, id).await.is_none());
    assert_counts_for_event(db, id, reservation.id, 1, "finished").await;
    assert_counts(db, id, reservation.id, 1).await;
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
    rescan_busy_events(db, neighbor, neighbor_reservation.id).await;
}

async fn rescan_busy_events(db: &Database, neighbor: Uuid, reservation: Uuid) {
    let (_, other_reservation, other) = deferred_success(db).await;
    let rows: Vec<(i64, String)> = sqlx::query_as(
        "SELECT created_at,request_id FROM terminal_projection_outbox
         WHERE request_id IN ($1,$2) ORDER BY created_at,request_id",
    )
    .bind(neighbor.to_string())
    .bind(other.to_string())
    .fetch_all(&db.pool)
    .await
    .unwrap();
    let first = Uuid::parse_str(&rows[0].1).unwrap();
    let last = Uuid::parse_str(&rows[1].1).unwrap();
    let batch = TerminalRecoveryBatch {
        from_created_at: rows[0].0,
        to_created_at: rows[1].0 + 1,
        after: None,
        limit: 2,
        events_only: true,
        apply: true,
    };
    let saved = db
        .recover_terminal_stats_batch(TerminalRecoveryBatch {
            events_only: false,
            ..batch
        })
        .await
        .unwrap();
    assert_eq!((saved.applied, saved.events_pending), (2, 2));
    let owner = Uuid::now_v7().to_string();
    sqlx::query("UPDATE terminal_projection_outbox SET lease_owner=$2, lease_expires_at=$3 WHERE request_id=$1")
        .bind(first.to_string()).bind(&owner).bind(unix_millis()+60_000)
        .execute(&db.pool).await.unwrap();
    let preview = db
        .recover_terminal_stats_batch(TerminalRecoveryBatch {
            apply: false,
            ..batch
        })
        .await
        .unwrap();
    assert_eq!(
        (
            preview.examined,
            preview.busy,
            preview.events_pending,
            preview.applied
        ),
        (2, 1, 1, 0)
    );
    assert_eq!(pending(db, last).await, (1, 1));
    let page = db.recover_terminal_stats_batch(batch).await.unwrap();
    assert_eq!((page.examined, page.busy, page.conflicts), (2, 1, 0));
    assert_eq!((page.applied, page.events_pending), (1, 0));
    assert_eq!(page.next, Some((rows[1].0, last)));
    assert_eq!(page.next, preview.next);
    assert_eq!(pending(db, first).await, (1, 1));
    assert_eq!(pending(db, last).await, (0, 2));
    let released = sqlx::query("UPDATE terminal_projection_outbox SET lease_owner=NULL, lease_expires_at=NULL WHERE request_id=$1 AND lease_owner=$2")
        .bind(first.to_string()).bind(&owner).execute(&db.pool).await.unwrap();
    assert_eq!(released.rows_affected(), 1);
    let tail = db
        .recover_terminal_stats_batch(TerminalRecoveryBatch {
            after: page.next,
            ..batch
        })
        .await
        .unwrap();
    assert_eq!((tail.examined, tail.next), (0, None));
    let retry = db.recover_terminal_stats_batch(batch).await.unwrap();
    assert_eq!(
        (retry.examined, retry.applied, retry.busy, retry.conflicts),
        (1, 1, 0, 0)
    );
    assert_eq!(retry.next, Some((rows[0].0, first)));
    for (id, reservation_id) in [(neighbor, reservation), (other, other_reservation.id)] {
        assert_eq!(pending(db, id).await, (0, 2));
        assert_counts_for_event(db, id, reservation_id, 1, "finished").await;
        assert_counts(db, id, reservation_id, 1).await;
    }
    assert_eq!(
        db.recover_terminal_stats_batch(batch)
            .await
            .unwrap()
            .examined,
        0
    );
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
async fn postgres_exact_finished_recovery() {
    let Ok(url) = std::env::var("MTC_TEST_POSTGRES_URL") else {
        assert!(std::env::var_os("CI").is_none(), "PostgreSQL required");
        return;
    };
    let isolated = PostgresTestDatabase::create(&url).await;
    exact_finished(Database::connect(isolated.url()).await.unwrap()).await;
    isolated.cleanup().await;
}
