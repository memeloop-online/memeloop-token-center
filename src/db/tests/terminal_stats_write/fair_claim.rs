use super::*;

async fn enqueue(db: &Database, completed: i64, attempts: i64, outcome: Option<&str>) -> Uuid {
    let id = Uuid::now_v7();
    sqlx::query(
        "INSERT INTO terminal_projection_outbox
         (request_id,reservation_id,tenant_id,key_id,account_id,created_at,completed_at,
          model,protocol,status_code,error_code,upstream_account_id,model_route_id,
          duration_ms,input_tokens,output_tokens,cached_input_tokens,cache_write_tokens,
          generation_units,billing_unit,service_tier,currency,cost_micros,usage_basis,
          session_id,response_object,attempts,statistics_outcome)
         VALUES ($1,$2,'tenant','key','account',1,$3,'model','openai',200,'','','',
                 1,1,1,0,0,0,'','default','USD',1,'provider_reported','session',
                 'gap://fixture/response',$4,$5)",
    )
    .bind(id.to_string())
    .bind(Uuid::now_v7().to_string())
    .bind(completed)
    .bind(attempts)
    .bind(outcome)
    .execute(&db.pool)
    .await
    .unwrap();
    id
}

async fn exercise(db: &Database) {
    let now = unix_millis();
    let oldest = enqueue(db, 1, 1, Some("applied")).await;
    let second = enqueue(db, 2, 0, None).await;
    let third = enqueue(db, 3, 0, None).await;
    let last = enqueue(db, 4, 0, None).await;
    let waiting = enqueue(db, now - 100, 0, None).await;
    let mut fresh = Vec::new();
    for offset in 1..=3 {
        fresh.push(enqueue(db, now - offset, 0, None).await);
    }
    let retry = enqueue(db, now, 3, None).await;
    let event = enqueue(db, now, 0, Some("applied")).await;
    let failure = enqueue(db, now, 0, None).await;
    sqlx::query("UPDATE terminal_projection_outbox SET error_code='failed' WHERE request_id=$1")
        .bind(failure.to_string())
        .execute(&db.pool)
        .await
        .unwrap();
    let owner = Uuid::now_v7();
    let tasks = db.claim_terminal_stats_write_tasks(owner, 4).await.unwrap();
    assert_eq!(tasks.len(), 4);
    assert!(fresh.iter().all(|id| tasks[..3].contains(id)));
    assert_eq!(tasks[3], oldest);
    assert_eq!(
        db.claim_terminal_stats_write_tasks(owner, 1).await.unwrap(),
        [waiting]
    );
    assert_eq!(
        db.clone()
            .claim_terminal_stats_write_tasks(owner, 1)
            .await
            .unwrap(),
        [second]
    );
    let next = db
        .claim_terminal_stats_write_tasks(Uuid::now_v7(), 3)
        .await
        .unwrap();
    assert_eq!(next[0], retry);
    assert!(next.contains(&third) && next.contains(&last));
    let rest = db.claim_terminal_stats_write_tasks(owner, 4).await.unwrap();
    assert_eq!(rest.len(), 2);
    assert!(rest.contains(&event) && rest.contains(&failure));
    assert!(
        db.claim_terminal_stats_write_tasks(Uuid::now_v7(), 4)
            .await
            .unwrap()
            .is_empty()
    );
    let attempts: i64 =
        sqlx::query_scalar("SELECT CAST(SUM(attempts) AS BIGINT) FROM terminal_projection_outbox")
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(attempts, 15);

    let malformed = enqueue(db, 1, 0, None).await;
    sqlx::query(
        "UPDATE terminal_projection_outbox SET request_id='invalid-id' WHERE request_id=$1",
    )
    .bind(malformed.to_string())
    .execute(&db.pool)
    .await
    .unwrap();
    let live = enqueue(db, unix_millis(), 0, None).await;
    let sibling = enqueue(db, 2, 0, None).await;
    let mixed = db.claim_terminal_stats_write_tasks(owner, 3).await.unwrap();
    assert_eq!(mixed, [live, sibling]);
    let held: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM terminal_projection_outbox WHERE request_id='invalid-id'
         AND lease_owner=$1 AND lease_expires_at > $2 AND projected_at IS NULL AND attempts=1",
    )
    .bind(owner.to_string())
    .bind(now)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(held, 1);
}

#[tokio::test]
async fn sqlite_fair_terminal_claims() {
    let directory = tempfile::tempdir().unwrap();
    let db = Database::connect(&format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("fair.db").display()
    ))
    .await
    .unwrap();
    db.migrate().await.unwrap();
    exercise(&db).await;
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn postgres_fair_terminal_claims() {
    let url = std::env::var("MTC_TEST_POSTGRES_URL").unwrap();
    let fixture = crate::db::test_support::PostgresTestDatabase::create(&url).await;
    let mut db = Database::connect_with_max(fixture.url(), 4).await.unwrap();
    db.migrate().await.unwrap();
    db.deferred_operational_events_test = (true, false);
    exercise(&db).await;
    for n in 0..8 {
        enqueue(&db, unix_millis() - n, 0, None).await;
    }
    let (left, right) = tokio::join!(
        db.claim_terminal_stats_write_tasks(Uuid::now_v7(), 4),
        db.claim_terminal_stats_write_tasks(Uuid::now_v7(), 4)
    );
    let left = left.unwrap();
    let right = right.unwrap();
    assert_eq!((left.len(), right.len()), (4, 4));
    assert!(left.iter().all(|id| !right.contains(id)));
    db.pool.close().await;
    fixture.cleanup().await;
}
