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

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn postgres_fair_terminal_claims_full_first_pass_shares_head_with_first_notice() {
    let url = std::env::var("MTC_TEST_POSTGRES_URL").unwrap();
    let fixture = crate::db::test_support::PostgresTestDatabase::create(&url).await;
    let mut db = Database::connect_with_max(fixture.url(), 4).await.unwrap();
    db.migrate().await.unwrap();
    db.deferred_operational_events_test = (true, false);

    let oldest = enqueue(&db, 1, 0, None).await;
    let second = enqueue(&db, 2, 0, None).await;
    let now = unix_millis();
    let mut fresh = Vec::new();
    for offset in 2..=7 {
        fresh.push(enqueue(&db, now - offset, 0, None).await);
    }
    let newest = enqueue(&db, now, 1, Some("applied")).await;
    let sibling = enqueue(&db, now - 1, 1, Some("applied")).await;
    let leased = enqueue(&db, now + 1, 1, Some("applied")).await;
    let acknowledged = sqlx::query(
        "UPDATE terminal_projection_outbox SET account_projected_at=completed_at,
             lease_owner=CASE WHEN request_id=$3 THEN $4 ELSE NULL END,
             lease_expires_at=CASE WHEN request_id=$3 THEN $5::bigint ELSE NULL END
         WHERE request_id IN ($1,$2,$3) AND attempts=1 AND statistics_outcome='applied'",
    )
    .bind(newest.to_string())
    .bind(sibling.to_string())
    .bind(leased.to_string())
    .bind(Uuid::now_v7().to_string())
    .bind(now + 300_000)
    .execute(&db.pool)
    .await
    .unwrap();
    assert_eq!(acknowledged.rows_affected(), 3);

    // Six older first attempts can fill two live passes without ever opening
    // Forward. Only one of three live slots may go to a notice on this page.
    let owner = Uuid::now_v7();
    let claimed = db.claim_terminal_stats_write_tasks(owner, 4).await.unwrap();
    assert_eq!(claimed, [newest, fresh[0], fresh[1], oldest]);
    assert!(
        db.terminal_fifo_turn
            .ordered
            .pages
            .lock()
            .unwrap()
            .live_before
            .is_none()
    );
    let released = sqlx::query(
        "UPDATE terminal_projection_outbox SET lease_owner=NULL,lease_expires_at=NULL
         WHERE request_id=$1 AND lease_owner=$2 AND attempts=2 AND projected_at IS NULL",
    )
    .bind(newest.to_string())
    .bind(owner.to_string())
    .execute(&db.pool)
    .await
    .unwrap();
    assert_eq!(released.rows_affected(), 1);
    let next = db
        .claim_terminal_stats_write_tasks(Uuid::now_v7(), 4)
        .await
        .unwrap();
    assert_eq!(next, [sibling, fresh[2], fresh[3], second]);
    db.pool.close().await;
    fixture.cleanup().await;
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn postgres_fair_terminal_claims_first_publication_revisits_gated_facts_once() {
    let url = std::env::var("MTC_TEST_POSTGRES_URL").unwrap();
    let fixture = crate::db::test_support::PostgresTestDatabase::create(&url).await;
    let mut db = Database::connect_with_max(fixture.url(), 4).await.unwrap();
    db.migrate().await.unwrap();
    db.deferred_operational_events_test = (true, false);

    let oldest = enqueue(&db, 1, 0, None).await;
    let second = enqueue(&db, 2, 0, None).await;
    let third = enqueue(&db, 3, 0, None).await;
    let now = unix_millis();
    // A retry below the pick keeps the live page open even with fewer than 32 rows.
    let tail = enqueue(&db, now - 3, 2, None).await;
    let pick = enqueue(&db, now - 2, 2, None).await;
    let sibling = enqueue(&db, now - 1, 1, None).await;
    let newest = enqueue(&db, now, 1, Some("applied")).await;
    // Both have an account ACK on attempt one, but only newest has a fact.
    // The same deferred finished gate must block both ordered claims.
    let gated = sqlx::query(
        "WITH acknowledged AS (
             UPDATE terminal_projection_outbox SET account_projected_at=completed_at
             WHERE attempts=1 AND ((request_id=$1 AND statistics_outcome='applied')
                                OR (request_id=$2 AND statistics_outcome IS NULL))
             RETURNING request_id,created_at,tenant_id,key_id
         )
         INSERT INTO request_record_locators (id,created_at,tenant_id,key_id,finished_event_envelope_json)
         SELECT request_id,created_at,tenant_id,key_id,'{}' FROM acknowledged",
    )
    .bind(newest.to_string())
    .bind(sibling.to_string())
    .execute(&db.pool)
    .await
    .unwrap();
    assert_eq!(gated.rows_affected(), 2);
    let claim = async |owner| {
        db.clone()
            .claim_terminal_stats_write_tasks(owner, 2)
            .await
            .unwrap()
    };
    assert_eq!(claim(Uuid::now_v7()).await, [pick, oldest]);
    assert_eq!(
        db.terminal_fifo_turn
            .ordered
            .pages
            .lock()
            .unwrap()
            .live_before,
        Some((now - 2, pick.to_string()))
    );

    let cleared = sqlx::query(
        "UPDATE request_record_locators SET finished_event_envelope_json=NULL
         WHERE id IN ($1,$2) AND finished_event_envelope_json IS NOT NULL",
    )
    .bind(newest.to_string())
    .bind(sibling.to_string())
    .execute(&db.pool)
    .await
    .unwrap();
    assert_eq!(cleared.rows_affected(), 2);
    let owner = Uuid::now_v7();
    let ready = claim(owner).await;
    assert_eq!(ready, [newest, second], "must not resume at retry {tail}");

    // Model a failed ordered publication: release only this owner's lease,
    // retaining the account ACK and both attempts. The sibling now goes first.
    let released = sqlx::query(
        "UPDATE terminal_projection_outbox SET lease_owner=NULL,lease_expires_at=NULL
         WHERE request_id=$1 AND lease_owner=$2 AND projected_at IS NULL
           AND attempts=2 AND statistics_outcome='applied' AND account_projected_at IS NOT NULL",
    )
    .bind(newest.to_string())
    .bind(owner.to_string())
    .execute(&db.pool)
    .await
    .unwrap();
    assert_eq!(released.rows_affected(), 1);
    assert_eq!(claim(Uuid::now_v7()).await, [sibling, third]);
    db.pool.close().await;
    fixture.cleanup().await;
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn postgres_fair_terminal_claims_rotate_released_account_retries_past_a_locked_head() {
    let url = std::env::var("MTC_TEST_POSTGRES_URL").unwrap();
    let fixture = crate::db::test_support::PostgresTestDatabase::create(&url).await;
    let mut db = Database::connect_with_max(fixture.url(), 4).await.unwrap();
    db.migrate().await.unwrap();
    db.deferred_operational_events_test = (true, false);
    let now = unix_millis();
    let mut fifo = Vec::new();
    for completed in 1..=8 {
        fifo.push(enqueue(&db, completed, 0, None).await);
    }
    let tail = enqueue(&db, now - 6, 2, None).await;
    let forward = enqueue(&db, now - 5, 2, None).await;
    let middle = enqueue(&db, now - 4, 2, None).await;
    let pick = enqueue(&db, now - 3, 2, None).await;
    // Same account, tied completion keys. Only the ordered event predecessor
    // distinguishes the gated row from the two released account-only retries.
    enqueue(&db, now, 2, None).await;
    enqueue(&db, now, 4, None).await;
    let gated = enqueue(&db, now + 1, 2, None).await;
    sqlx::query(
        "WITH ack AS (
             UPDATE terminal_projection_outbox SET account_projected_at=completed_at
             WHERE completed_at >= $1 RETURNING request_id,created_at,tenant_id,key_id
         )
         INSERT INTO request_record_locators (id,created_at,tenant_id,key_id,finished_event_envelope_json)
         SELECT request_id,created_at,tenant_id,key_id,CASE WHEN request_id=$2 THEN '{}' END FROM ack",
    )
    .bind(now - 3)
    .bind(gated.to_string())
    .execute(&db.pool)
    .await
    .unwrap();
    let claim = async |owner, limit| {
        tokio::time::timeout(
            std::time::Duration::from_secs(3),
            db.clone().claim_terminal_stats_write_tasks(owner, limit),
        )
        .await
        .expect("skip locked siblings")
        .unwrap()
    };
    let release = async |id: Uuid, owner: Uuid| {
        let released = sqlx::query(
            "UPDATE terminal_projection_outbox SET lease_owner=NULL,lease_expires_at=NULL
             WHERE request_id=$1 AND lease_owner=$2 AND account_projected_at IS NOT NULL
               AND statistics_outcome IS NULL AND projected_at IS NULL",
        )
        .bind(id.to_string())
        .bind(owner.to_string())
        .execute(&db.pool)
        .await
        .unwrap();
        assert_eq!(released.rows_affected(), 1);
    };
    let mut lock = db.pool.begin().await.unwrap();
    let keys: Vec<String> = sqlx::query_scalar(
        "SELECT request_id FROM terminal_projection_outbox WHERE completed_at=$1
         ORDER BY request_id DESC FOR UPDATE",
    )
    .bind(now)
    .fetch_all(&mut *lock)
    .await
    .unwrap();
    assert_eq!(keys.len(), 2);
    let a = Uuid::parse_str(&keys[0]).unwrap();
    let b = Uuid::parse_str(&keys[1]).unwrap();
    let owner = Uuid::now_v7();
    assert_eq!(claim(owner, 2).await, [pick, fifo[0]]);
    release(pick, owner).await;
    // The just-released cursor edge must not preempt the next forward pick.
    assert_eq!(claim(Uuid::now_v7(), 2).await, [middle, fifo[1]]);
    lock.rollback().await.unwrap();

    // First attempts still win, even when older than the unlocked head.
    let fresh = enqueue(&db, now - 1, 0, None).await;
    assert_eq!(claim(Uuid::now_v7(), 2).await, [fresh, fifo[2]]);
    // Make the newest row an account-only retry just AFTER First has
    // observed the page. A second TOP query would take it instead of A.
    let late = enqueue(&db, now + 2, 2, None).await;
    sqlx::raw_sql(
        "CREATE FUNCTION acknowledge_newest() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN
           UPDATE terminal_projection_outbox SET account_projected_at=completed_at
           WHERE completed_at=(SELECT MAX(completed_at) FROM terminal_projection_outbox)
             AND account_projected_at IS NULL;
           RETURN NULL;
         END $$;
         CREATE TRIGGER late_ack AFTER UPDATE OF attempts ON terminal_projection_outbox
         FOR EACH STATEMENT EXECUTE FUNCTION acknowledge_newest();",
    )
    .execute(&db.pool)
    .await
    .unwrap();
    let owner = Uuid::now_v7();
    assert_eq!(claim(owner, 2).await, [a, fifo[3]]);
    let late_ack: i64 = sqlx::query_scalar(
        "SELECT account_projected_at FROM terminal_projection_outbox WHERE request_id=$1 AND attempts=2",
    )
    .bind(late.to_string())
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(late_ack, now + 2);
    release(a, owner).await;
    // One live slot yields to the forward sweep. With three slots, a new
    // first attempt, the tied sibling and the forward tail all progress.
    assert_eq!(claim(Uuid::now_v7(), 2).await, [forward, fifo[4]]);
    let fresh = enqueue(&db, now - 2, 0, None).await;
    assert_eq!(claim(Uuid::now_v7(), 4).await, [fresh, b, tail, fifo[5]]);
    assert_eq!(claim(Uuid::now_v7(), 2).await, [late, fifo[6]]);
    assert_eq!(claim(Uuid::now_v7(), 2).await, [a, fifo[7]]);
    let untouched: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM terminal_projection_outbox WHERE request_id=$1 AND attempts=2
         AND lease_owner IS NULL AND account_projected_at IS NOT NULL AND statistics_outcome IS NULL",
    )
    .bind(gated.to_string())
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(untouched, 1);
    db.pool.close().await;
    fixture.cleanup().await;
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn postgres_fair_terminal_claims_short_page_revisits_released_head() {
    let url = std::env::var("MTC_TEST_POSTGRES_URL").unwrap();
    let fixture = crate::db::test_support::PostgresTestDatabase::create(&url).await;
    let mut db = Database::connect_with_max(fixture.url(), 4).await.unwrap();
    db.migrate().await.unwrap();
    db.deferred_operational_events_test = (true, false);
    let a = enqueue(&db, 1, 0, None).await;
    let b = enqueue(&db, 2, 0, None).await;
    let claim = async |owner| {
        db.clone()
            .claim_terminal_stats_write_tasks(owner, 1)
            .await
            .unwrap()
    };
    // Model the owner's release after a busy event cursor, retaining attempts.
    let release = async |id: Uuid, owner: Uuid| {
        let result = sqlx::query(
            "UPDATE terminal_projection_outbox SET lease_owner=NULL,lease_expires_at=NULL
             WHERE request_id=$1 AND lease_owner=$2 AND projected_at IS NULL",
        )
        .bind(id.to_string())
        .bind(owner.to_string())
        .execute(&db.pool)
        .await
        .unwrap();
        assert_eq!(result.rows_affected(), 1);
    };
    let first = Uuid::now_v7();
    let second = Uuid::now_v7();
    assert_eq!(claim(first).await, [a]);
    release(a, first).await;
    assert_eq!(claim(second).await, [b]);
    assert_eq!(claim(Uuid::now_v7()).await, [a]);

    // The fourth single-slot turn is still FIFO, then the fifth is live.
    release(b, second).await;
    let fresh = enqueue(&db, unix_millis(), 0, None).await;
    assert_eq!(claim(Uuid::now_v7()).await, [b]);
    assert_eq!(claim(Uuid::now_v7()).await, [fresh]);
    db.pool.close().await;
    fixture.cleanup().await;
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn postgres_fair_terminal_claims_page_blocked_prefixes_and_wrap() {
    let url = std::env::var("MTC_TEST_POSTGRES_URL").unwrap();
    let fixture = crate::db::test_support::PostgresTestDatabase::create(&url).await;
    let mut db = Database::connect_with_max(fixture.url(), 4).await.unwrap();
    db.migrate().await.unwrap();
    db.deferred_operational_events_test = (true, false);
    let now = unix_millis();
    // Two full pages in each direction, including ties across page boundaries.
    // The oldest facts only lack notification; the newest await operational finish.
    sqlx::query(
        "INSERT INTO terminal_projection_outbox
         (request_id,reservation_id,tenant_id,key_id,account_id,created_at,completed_at,
          model,protocol,status_code,error_code,upstream_account_id,model_route_id,
          duration_ms,input_tokens,output_tokens,cached_input_tokens,cache_write_tokens,
          generation_units,billing_unit,service_tier,currency,cost_micros,usage_basis,
          session_id,response_object,attempts,statistics_outcome,account_projected_at)
         SELECT gen_random_uuid()::text,gen_random_uuid()::text,'tenant','key','account',1,
                CASE WHEN n<=64 THEN 1 ELSE $1::bigint END,'model','openai',200,'','','',
                1,1,1,0,0,0,'','default','USD',1,'provider_reported','session',
                'gap://fixture/response',0,CASE WHEN n<=64 THEN 'applied' END,1
         FROM generate_series(1,128) n",
    )
    .bind(now)
    .execute(&db.pool)
    .await
    .unwrap();
    sqlx::raw_sql(
        "INSERT INTO request_record_locators (id,created_at,tenant_id,key_id,finished_event_envelope_json)
         SELECT request_id,created_at,tenant_id,key_id,'{}' FROM terminal_projection_outbox
         WHERE statistics_outcome='applied';
         INSERT INTO proxy_operational_terminals
         (request_id,request_created_at,tenant_id,key_id,account_id,reservation_id,owner_token,
          fence,contract_digest,receipt_id,operational_digest,status_code,completed_at,duration_ms,
          response_object,recorded_at,finished_event_pending,finished_event_envelope_json)
         SELECT request_id,created_at,tenant_id,key_id,account_id,reservation_id,'owner','fence',
                'contract',request_id,'digest',status_code,completed_at,duration_ms,response_object,
                completed_at,1,'{}' FROM terminal_projection_outbox WHERE statistics_outcome IS NULL;",
    )
    .execute(&db.pool)
    .await
    .unwrap();
    let locked = enqueue(&db, 2, 0, None).await;
    let oldest = enqueue(&db, 3, 0, None).await;
    let sibling = enqueue(&db, 4, 0, None).await;
    let live = enqueue(&db, now - 1, 0, None).await;
    let claim = async || {
        db.clone()
            .claim_terminal_stats_write_tasks(Uuid::now_v7(), 2)
            .await
            .unwrap()
    };
    // Use PostgreSQL's own text ordering to check both exact page edges.
    // LIMIT after the anti-joins would claim both tails on the first poll.
    let keys: Vec<(i64, String)> = sqlx::query_as(
        "SELECT completed_at,request_id FROM terminal_projection_outbox ORDER BY completed_at,request_id",
    )
    .fetch_all(&db.pool)
    .await
    .unwrap();
    // Count even UPDATEs that pick zero rows. The second poll has a live
    // cursor but no account-only retry: First, Forward and FIFO only.
    sqlx::raw_sql(
        "CREATE TABLE claim_statements (n integer);
         CREATE FUNCTION record_claim() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN INSERT INTO claim_statements VALUES (1); RETURN NULL; END $$;
         CREATE TRIGGER count_claim AFTER UPDATE OF attempts ON terminal_projection_outbox
         FOR EACH STATEMENT EXECUTE FUNCTION record_claim();",
    )
    .execute(&db.pool)
    .await
    .unwrap();
    for (end, expected_statements) in [(32, 3_i64), (64, 6)] {
        assert!(claim().await.is_empty());
        let statements: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM claim_statements")
            .fetch_one(&db.pool)
            .await
            .unwrap();
        assert_eq!(statements, expected_statements);
        let pages = db.terminal_fifo_turn.ordered.pages.lock().unwrap();
        assert_eq!(pages.live_before.as_ref(), keys.get(keys.len() - end));
        assert!(pages.retry_head_before.is_none());
        assert!(!pages.yield_retry_head);
        assert_eq!(
            pages.fifo,
            Some((keys[end - 1].clone(), keys.last().unwrap().clone()))
        );
    }
    let mut gate = db.pool.begin().await.unwrap();
    sqlx::query("SELECT request_id FROM terminal_projection_outbox WHERE request_id=$1 FOR UPDATE")
        .bind(locked.to_string())
        .fetch_one(&mut *gate)
        .await
        .unwrap();
    // Force the FIFO update to fail after the live pick. Neither its sibling
    // lease nor the continuation past the live page may survive the rollback.
    let attempts = "UPDATE terminal_projection_outbox SET attempts=$2 WHERE request_id=$1";
    sqlx::query(attempts)
        .bind(oldest.to_string())
        .bind(i64::MAX)
        .execute(&db.pool)
        .await
        .unwrap();
    assert!(
        tokio::time::timeout(
            std::time::Duration::from_secs(3),
            db.claim_terminal_stats_write_tasks(Uuid::now_v7(), 2),
        )
        .await
        .expect("skip the locked predecessor")
        .is_err()
    );
    sqlx::query(attempts)
        .bind(oldest.to_string())
        .bind(0_i64)
        .execute(&db.pool)
        .await
        .unwrap();
    assert_eq!(
        tokio::time::timeout(std::time::Duration::from_secs(3), claim())
            .await
            .expect("skip locked without locking the whole page"),
        [live, oldest]
    );
    gate.rollback().await.unwrap();
    assert_eq!(claim().await, [sibling]);
    let touched: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM terminal_projection_outbox WHERE account_projected_at IS NOT NULL
         AND (attempts<>0 OR lease_owner IS NOT NULL OR lease_expires_at IS NOT NULL)",
    )
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(touched, 0);

    // Clear the exact last key of the original FIFO page behind the cursor.
    let cleared: String = sqlx::query_scalar(
        "UPDATE request_record_locators SET finished_event_envelope_json=NULL
         WHERE id=$1 RETURNING id",
    )
    .bind(&keys[31].1)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    // The 33rd newest fact is just outside the live page and not in the
    // first FIFO fact page. Applied receipts must not consume that page.
    let fact: String = sqlx::query_scalar(
        "INSERT INTO usage_reservations
         (id,account_id,key_id,price_id,reserved_micros,reserved_tokens,rate_window_start,
          actual_micros,status,created_at,settled_at)
         SELECT reservation_id,account_id,key_id,'price',1,1,1,cost_micros,'settled',1,completed_at
         FROM terminal_projection_outbox WHERE request_id=$1
         RETURNING id",
    )
    .bind(&keys[keys.len() - 33].1)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert!(
        db.claim_terminal_batch(Uuid::now_v7(), 2, true)
            .await
            .unwrap()
            .is_empty()
    );
    let fact_pages = db.terminal_fifo_turn.facts.pages.lock().unwrap().clone();
    assert_eq!(fact_pages.live_before.as_ref(), keys.get(keys.len() - 32));
    assert_eq!(fact_pages.fifo.unwrap().0, keys[64 + 31]);
    let facts = db
        .claim_terminal_batch(Uuid::now_v7(), 2, true)
        .await
        .unwrap();
    assert_eq!(facts.len(), 1);
    let reservation: String = sqlx::query_scalar(
        "SELECT reservation_id FROM terminal_projection_outbox WHERE request_id=$1",
    )
    .bind(facts[0].request_id.to_string())
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(reservation, fact);
    // A FIFO-only append is beyond this sweep's high watermark. Wrap and
    // serve the released predecessors before including it in the next sweep.
    let arrival = enqueue(&db, now + 1, 0, None).await;
    sqlx::query("UPDATE terminal_projection_outbox SET status_code=500 WHERE request_id=$1")
        .bind(arrival.to_string())
        .execute(&db.pool)
        .await
        .unwrap();
    assert!(claim().await.is_empty());
    assert!(claim().await.is_empty());
    assert_eq!(claim().await, [Uuid::parse_str(&cleared).unwrap()]);
    assert!(claim().await.is_empty());
    assert_eq!(claim().await, [locked]);
    assert!(claim().await.is_empty());
    assert_eq!(claim().await, [arrival]);
    db.pool.close().await;
    fixture.cleanup().await;
}
