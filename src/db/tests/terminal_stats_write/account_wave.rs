use super::*;

#[tokio::test]
async fn postgres_ordered_account_wave_is_disjoint_atomic_and_replay_safe() {
    let Ok(url) = std::env::var("MTC_TEST_POSTGRES_URL") else {
        assert!(std::env::var_os("CI").is_none(), "PostgreSQL required");
        return;
    };
    let isolated = crate::db::test_support::PostgresTestDatabase::create(&url).await;
    let db = Database::connect_with_max(isolated.url(), 4).await.unwrap();
    db.migrate().await.unwrap();
    let mut requests = Vec::new();
    for _ in 0..7 {
        let (key, reservation, id) = admitted(&db, true).await;
        db.finish_proxy_request_deferred(finish(&key, &reservation, id))
            .await
            .unwrap();
        requests.push((key, reservation, id));
    }
    let owner = Uuid::now_v7();
    let mut claims = db.claim_terminal_stats_batch(owner, 32).await.unwrap();
    assert_eq!(claims.len(), requests.len());
    let stale = claims.clone();
    let mut timings = TerminalStatsWriteBatchTimings::default();
    let receipts = async || {
        sqlx::query_as::<_, (i64, i64, i64)>(
            "SELECT (SELECT count(*) FROM terminal_projection_outbox WHERE account_projected_at IS NOT NULL),
                    (SELECT count(*) FROM metered_usage_projection_outbox WHERE projected_at IS NOT NULL),
                    (SELECT sum(settled_lifetime_micros)::bigint FROM account_usage_state)",
        ).fetch_one(&db.pool).await.unwrap()
    };
    assert_eq!(receipts().await, (0, 0, 0));
    // A single inaccessible lease could hide a conflicting key or account.
    let mut held = db.begin_write_transaction().await.unwrap();
    sqlx::query("SELECT request_id FROM terminal_projection_outbox WHERE request_id=$1 FOR UPDATE")
        .bind(requests[0].2.to_string())
        .fetch_one(&mut *held)
        .await
        .unwrap();
    assert_eq!(
        db.prepare_ordered_account_wave(owner, &mut claims, &mut timings)
            .await,
        0
    );
    held.rollback().await.unwrap();
    assert_eq!(receipts().await, (0, 0, 0));
    // Simulate just one missing final ACK after every rollup and metered
    // receipt was written. Even the other six updates must roll back.
    sqlx::query("CREATE FUNCTION skip_receipt() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NULL; END $$")
        .execute(&db.pool).await.unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "CREATE TRIGGER drop_one BEFORE UPDATE OF account_projected_at ON terminal_projection_outbox
         FOR EACH ROW WHEN (OLD.request_id='{}') EXECUTE FUNCTION skip_receipt()", requests[0].2
    )))
    .execute(&db.pool)
    .await
    .unwrap();
    assert_eq!(
        db.prepare_ordered_account_wave(owner, &mut claims, &mut timings)
            .await,
        0
    );
    assert_eq!(receipts().await, (0, 0, 0));
    sqlx::query("DROP TRIGGER drop_one ON terminal_projection_outbox")
        .execute(&db.pool)
        .await
        .unwrap();

    // A malformed sibling overlaps one good account and a different good
    // key. Neither may be bypassed just because the sibling itself is invalid.
    let overlap = async |account: Uuid, key: Uuid| {
        sqlx::query(
            "UPDATE terminal_projection_outbox SET account_id=$1,key_id=$2 WHERE request_id=$3",
        )
        .bind(account.to_string())
        .bind(key.to_string())
        .bind(requests[5].2.to_string())
        .execute(&db.pool)
        .await
        .unwrap();
    };
    overlap(requests[3].0.account_id, requests[4].0.key_id).await;
    let cost = async |amount: i64| {
        sqlx::query(
            "UPDATE metered_usage_projection_outbox SET actual_micros=$1 WHERE reservation_id=$2",
        )
        .bind(amount)
        .bind(requests[6].1.id.to_string())
        .execute(&db.pool)
        .await
        .unwrap();
    };
    cost(11).await;
    let mut busy = db.begin_write_transaction().await.unwrap();
    sqlx::query("SELECT id FROM credit_accounts WHERE id=$1 FOR UPDATE")
        .bind(requests[2].0.account_id.to_string())
        .fetch_one(&mut *busy)
        .await
        .unwrap();
    assert_eq!(
        db.prepare_ordered_account_wave(owner, &mut claims, &mut timings)
            .await,
        2
    );
    assert_eq!(receipts().await, (2, 2, 20));
    busy.rollback().await.unwrap();
    overlap(requests[5].0.account_id, requests[5].0.key_id).await;
    cost(10).await;
    for (i, (_, reservation, id)) in requests.iter().enumerate() {
        let receipt: Option<i64> = sqlx::query_scalar(
            "SELECT account_projected_at FROM terminal_projection_outbox
             WHERE request_id=$1 AND lease_owner=$2 AND projected_at IS NULL AND statistics_outcome IS NULL",
        ).bind(id.to_string()).bind(owner.to_string()).fetch_one(&db.pool).await.unwrap();
        assert_eq!(receipt.is_some(), i < 2);
        assert_financial_counts(&db, *id, reservation.id, 0).await;
    }

    // Replay one original claim as if a commit response had been lost.
    // Confirmed and skipped claims otherwise use the normal ordered loop.
    for (mut claim, original) in claims.into_iter().zip(stale) {
        if claim.request_id == requests[0].2 {
            claim = original;
        }
        assert!(
            db.write_claimed_terminal_stats_with_timings(owner, claim)
                .await
                .0
                .unwrap()
        );
    }
    assert_eq!(receipts().await, (7, 7, 70));
    for (key, reservation, id) in requests {
        assert_counts(&db, id, reservation.id, 1).await;
        let total: i64 = sqlx::query_scalar(
            "SELECT settled_lifetime_micros FROM account_usage_state WHERE account_id=$1",
        )
        .bind(key.account_id.to_string())
        .fetch_one(&db.pool)
        .await
        .unwrap();
        assert_eq!(total, 10);
    }
    db.close().await;
    isolated.cleanup().await;
}
