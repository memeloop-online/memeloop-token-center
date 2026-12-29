use super::*;

async fn assert_deferred(db: &Database, owner: Uuid, id: Uuid) {
    let (result, timing) = tokio::time::timeout(
        Duration::from_secs(10),
        db.write_claimed_terminal_stats_with_timings(owner, id.into()),
    )
    .await
    .expect("the ordered worker must not wait for the cursor or settlement");
    assert!(!result.unwrap());
    assert!(timing.cursor_busy);
    assert!(projected_event_ids(db, id).await.is_empty());
}

async fn assert_rolled_back(db: &Database, id: Uuid, reservation: Uuid) {
    assert_financial_counts(db, id, reservation, 0).await;
    let pending: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM terminal_projection_outbox t WHERE t.request_id=$1
         AND t.account_projected_at IS NOT NULL AND t.statistics_outcome IS NULL
         AND t.projected_at IS NULL AND t.lease_owner IS NULL AND t.lease_expires_at IS NULL
         AND NOT EXISTS (SELECT 1 FROM request_daily_aggregates WHERE key_id=t.key_id)",
    )
    .bind(id.to_string())
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(pending, 1);
}

#[tokio::test]
async fn postgres_ordered_cursor_busy_keeps_only_replayable_facts() {
    let Ok(url) = std::env::var("MTC_TEST_POSTGRES_URL") else {
        assert!(std::env::var_os("CI").is_none(), "PostgreSQL required");
        return;
    };
    let isolated = PostgresTestDatabase::create(&url).await;
    let db = Database::connect_with_max(isolated.url(), 4).await.unwrap();
    db.migrate().await.unwrap();
    db.history_bootstrap_capture().await.unwrap();
    db.history_activate_capture().await.unwrap();
    let db = db
        .with_terminal_stats_write_enabled(true)
        .with_deferred_request_events(crate::config::DeferredRequestEvents::TerminalAndArchive)
        .unwrap();
    let (_, reservation, id) = deferred_success(&db).await;

    // Model a predecessor becoming visible after the ordered claim.
    let owner = Uuid::now_v7();
    let leased = sqlx::query(
        "UPDATE terminal_projection_outbox SET lease_owner=$2, lease_expires_at=$3
         WHERE request_id=$1 AND EXISTS (SELECT 1 FROM proxy_operational_terminals
         WHERE request_id=$1 AND finished_event_pending=1)",
    )
    .bind(id.to_string())
    .bind(owner.to_string())
    .bind(unix_millis() + 60_000)
    .execute(&db.pool)
    .await
    .unwrap();
    assert_eq!(leased.rows_affected(), 1);
    let mut cursor = db.pool.begin().await.unwrap();
    crate::db::requests::lock_request_event_cursor(&mut cursor)
        .await
        .unwrap();
    assert_deferred(&db, owner, id).await;
    assert_rolled_back(&db, id, reservation.id).await;
    cursor.rollback().await.unwrap();
    db.publish_pending_proxy_started_events().await.unwrap();
    db.publish_pending_proxy_started_events().await.unwrap();

    let claim = async || {
        let owner = Uuid::now_v7();
        assert_eq!(
            db.claim_terminal_stats_write_tasks(owner, 1).await.unwrap(),
            [id]
        );
        owner
    };
    let mut cursor = db.pool.begin().await.unwrap();
    crate::db::requests::lock_request_event_cursor(&mut cursor)
        .await
        .unwrap();
    let mut settlement = db.pool.begin().await.unwrap();
    sqlx::query("SELECT id FROM usage_reservations WHERE id=$1 FOR UPDATE")
        .bind(reservation.id.to_string())
        .fetch_one(&mut *settlement)
        .await
        .unwrap();
    assert_deferred(&db, claim().await, id).await;
    assert_rolled_back(&db, id, reservation.id).await;
    settlement.rollback().await.unwrap();

    let owner = claim().await;
    // The savepoint must not make the fact durable if the facts-first ACK fails.
    sqlx::raw_sql(
        "CREATE FUNCTION skip_fact_ack() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN RETURN NULL; END; $$;
         CREATE TRIGGER skip_fact_ack BEFORE UPDATE ON terminal_projection_outbox
         FOR EACH ROW WHEN (NEW.statistics_outcome='applied' AND NEW.projected_at IS NULL)
         EXECUTE FUNCTION skip_fact_ack();",
    )
    .execute(&db.pool)
    .await
    .unwrap();
    assert!(matches!(
        db.write_claimed_terminal_stats_task(owner, id).await,
        Err(AppError::Conflict(_))
    ));
    assert_financial_counts(&db, id, reservation.id, 0).await;
    sqlx::query("DROP TRIGGER skip_fact_ack ON terminal_projection_outbox")
        .execute(&db.pool)
        .await
        .unwrap();
    assert_deferred(&db, owner, id).await;
    assert_financial_counts(&db, id, reservation.id, 1).await;
    let frozen: (i64, i64) = sqlx::query_as(
        "SELECT COUNT(*), COUNT(x.revision)
         FROM request_history_immutable_outbox o LEFT JOIN request_history_export x
           ON x.source=o.source AND x.request_id=o.request_id AND x.revision=o.revision
         WHERE o.source='native' AND o.request_id=$1
           AND jsonb_array_length(o.snapshot::jsonb->'originals'->'statistics')=1",
    )
    .bind(id.to_string())
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(frozen, (1, 1), "no provisional projected revision");
    let fact = async |published: bool| {
        sqlx::query_scalar::<_, String>(
            "SELECT f.xmin::text FROM terminal_projection_outbox t
             JOIN request_stats_facts f ON f.request_id=t.request_id
             JOIN account_usage_state a ON a.account_id=t.account_id AND a.settled_lifetime_micros=t.cost_micros
             JOIN request_daily_aggregates d ON d.key_id=t.key_id AND d.requests=1
             JOIN usage_analysis_daily u ON u.key_id=t.key_id AND u.requests=1 AND u.cost_micros=f.cost_micros
             WHERE t.request_id=$1 AND t.account_projected_at IS NOT NULL AND t.statistics_outcome='applied'
               AND (t.projected_at IS NOT NULL)=$2 AND t.lease_owner IS NULL AND t.lease_expires_at IS NULL",
        )
        .bind(id.to_string())
        .bind(published)
        .fetch_one(&db.pool)
        .await
        .unwrap()
    };
    let version = fact(false).await;
    assert!(
        !db.write_claimed_terminal_stats_task(owner, id)
            .await
            .unwrap()
    );
    assert!(
        db.claim_terminal_batch(Uuid::now_v7(), 1, true)
            .await
            .unwrap()
            .is_empty()
    );
    cursor.rollback().await.unwrap();
    let next = claim().await;
    assert!(
        db.write_claimed_terminal_stats_task(next, id)
            .await
            .unwrap()
    );
    assert!(
        !db.write_claimed_terminal_stats_task(next, id)
            .await
            .unwrap()
    );
    assert_eq!(fact(true).await, version);
    assert_counts(&db, id, reservation.id, 1).await;
    db.pool.close().await;
    isolated.cleanup().await;
}
