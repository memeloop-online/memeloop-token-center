use super::*;

const BACKLOG: i64 = 100_000;

// Use the migrated fixture's real constraints and partial indexes. The first
// half is ordinary and the second half carries the permanent terminal owner.
// Within each half timestamps tie, so a continuation needs the request ID.
async fn seed_backlog(fixture: &Fixture) {
    let pool = &fixture.state.db.pool;
    let seed = fixture.request_id.to_string();
    sqlx::query("UPDATE conversation_projection_outbox SET projected_at=1 WHERE request_id=$1")
        .bind(&seed)
        .execute(pool)
        .await
        .unwrap();
    let bodies = sqlx::query(
        "INSERT INTO conversation_projection_outbox
            (request_id,tenant_id,key_id,principal_id,request_json,hints_json,observed_at,
             lease_owner,lease_expires_at,semantic_snapshot_json)
         SELECT lpad(to_hex(i),32,'0')::uuid::text,tenant_id,key_id,principal_id,'{}','{}',
                observed_at - CASE WHEN i<=$1/2 THEN 1 ELSE 0 END,
                CASE WHEN i>$1/2 THEN 'terminal-v118' END,
                CASE WHEN i>$1/2 THEN 9223372036854775807 END,
                CASE WHEN i>$1/2 THEN '{}' END
         FROM conversation_projection_outbox CROSS JOIN generate_series(1::bigint,$1::bigint) i
         WHERE request_id=$2",
    )
    .bind(BACKLOG)
    .bind(&seed)
    .execute(pool)
    .await
    .unwrap();
    assert_eq!(bodies.rows_affected(), BACKLOG as u64);
    let terminals = sqlx::query(
        "INSERT INTO terminal_projection_outbox
            (request_id,reservation_id,tenant_id,key_id,account_id,created_at,completed_at,model,
             protocol,status_code,error_code,upstream_account_id,model_route_id,duration_ms,
             input_tokens,output_tokens,cached_input_tokens,cache_write_tokens,generation_units,
             billing_unit,service_tier,currency,cost_micros,usage_basis,session_id,response_object)
         SELECT c.request_id,gen_random_uuid()::text,t.tenant_id,t.key_id,t.account_id,
                t.created_at,t.completed_at,t.model,t.protocol,t.status_code,t.error_code,
                t.upstream_account_id,t.model_route_id,t.duration_ms,t.input_tokens,t.output_tokens,
                t.cached_input_tokens,t.cache_write_tokens,t.generation_units,t.billing_unit,
                t.service_tier,t.currency,t.cost_micros,t.usage_basis,t.session_id,t.response_object
         FROM conversation_projection_outbox c CROSS JOIN terminal_projection_outbox t
         WHERE c.projected_at IS NULL AND t.request_id=$1",
    )
    .bind(&seed)
    .execute(pool)
    .await
    .unwrap();
    assert_eq!(terminals.rows_affected(), BACKLOG as u64);
    sqlx::raw_sql("ANALYZE conversation_projection_outbox; ANALYZE terminal_projection_outbox")
        .execute(pool)
        .await
        .unwrap();
}

fn id(n: i64) -> Uuid {
    Uuid::from_u128(n as u128)
}

async fn poll(db: &Database, turn: usize, slots: i64, expected: Option<i64>) {
    let owner = Uuid::now_v7();
    let start = std::time::Instant::now();
    let tasks = db
        .claim_conversation_archive_tasks_from_turn(owner, slots, turn)
        .await
        .unwrap();
    println!(
        "body_claim turn={turn} slots={slots} claimed={} elapsed_us={}",
        tasks.len(),
        start.elapsed().as_micros()
    );
    assert_eq!(
        tasks.iter().map(|task| task.request_id).collect::<Vec<_>>(),
        expected.map(id).into_iter().collect::<Vec<_>>(),
        "turn {turn}"
    );
    if let Some(n) = expected {
        let owned: bool = sqlx::query_scalar(
            "SELECT attempts=1 AND CASE WHEN request_id=$3 THEN
                lease_owner='terminal-v118' AND lease_expires_at=9223372036854775807
                AND terminal_lease_owner=$2 AND terminal_lease_expires_at IS NOT NULL
             ELSE lease_owner=$2 AND lease_expires_at IS NOT NULL AND terminal_lease_owner IS NULL END
             FROM conversation_projection_outbox WHERE request_id=$1",
        )
        .bind(id(n).to_string())
        .bind(owner.to_string())
        .bind(id(BACKLOG).to_string())
        .fetch_one(&db.pool)
        .await
        .unwrap();
        assert!(owned);
    }
}

#[tokio::test]
#[ignore = "manual PostgreSQL 16 body-claim plan contract"]
async fn postgres_body_claim_backlog() {
    run_postgres(Some("dedicated PostgreSQL required"), |url| async move {
        let mut config = Config::for_test(url.clone());
        config.projection_batch_limit = std::num::NonZeroU32::new(4);
        config.conversation_projection_concurrency = std::num::NonZeroU32::new(2);
        let fixture = Fixture::new_with_config(
            config,
            true,
            None,
            None,
            ArchiveBeforeTerminal::Pending,
            true,
        )
        .await;
        seed_backlog(&fixture).await;
        let pool = &fixture.state.db.pool;
        let first = CLAIM_PAGE_MIN + 1;
        let released = sqlx::query(
            "UPDATE terminal_projection_outbox SET projected_at=1
             WHERE request_id IN ($1,$2,$3,$4) AND projected_at IS NULL",
        )
        .bind(id(first).to_string())
        .bind(id(first + 1).to_string())
        .bind(id(first + 2).to_string())
        .bind(id(BACKLOG).to_string())
        .execute(pool)
        .await
        .unwrap();
        assert_eq!(released.rows_affected(), 4);

        // One claim session, so auto_explain observes the actual prepared
        // statements, including continuations, with the planner defaults.
        let db = Database::connect_for_conversation_projector(&url, 1, 2)
            .await
            .unwrap();
        sqlx::raw_sql(
            "LOAD 'auto_explain';
             SET statement_timeout='5s'; SET lock_timeout='1s';
             SET auto_explain.log_format='json'; SET auto_explain.log_analyze=on;
             SET auto_explain.log_buffers=on; SET auto_explain.log_timing=off;
             SET auto_explain.log_parameter_max_length=0; SET auto_explain.log_min_duration=0",
        )
        .execute(&db.pool)
        .await
        .unwrap();
        // Batch limit applies to projections. Body claims use free slots,
        // and a single successful completion earns just one refill.
        let slots = i64::from(
            fixture
                .state
                .config
                .conversation_projection_concurrency
                .unwrap()
                .get(),
        );
        println!("body_claim backlog={BACKLOG} batch=4 concurrency={slots}");
        poll(&db, 0, slots, Some(BACKLOG)).await;

        // The due and overflow cursors now point past the gated first page.
        // Keep the oldest ready row locked until the next row is committed.
        let mut held = pool.begin().await.unwrap();
        sqlx::query("SELECT request_id FROM conversation_projection_outbox WHERE request_id=$1 FOR UPDATE")
            .bind(id(first).to_string())
            .fetch_one(&mut *held)
            .await
            .unwrap();
        let locks: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM pg_locks WHERE pid=pg_backend_pid()
             AND relation='conversation_projection_outbox'::regclass
             AND mode='RowShareLock' AND granted",
        )
        .fetch_one(&mut *held)
        .await
        .unwrap();
        assert_eq!(locks, 1);
        poll(&db, 2, 1, Some(first + 1)).await;
        held.rollback().await.unwrap();
        poll(&db, 3, 1, Some(first)).await;
        println!("body_claim blocker_row_share={locks} skipped=true reclaimed_after_unlock=true");
        poll(&db, 4, slots, Some(first + 2)).await;
        // Exercise repeated empty pages, including revisits and prepared
        // statement reuse. No row behind a pending terminal may be touched.
        for turn in (6..30).step_by(2) {
            poll(&db, turn, slots, None).await;
        }
        let changed: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM conversation_projection_outbox c
             JOIN terminal_projection_outbox t USING(request_id)
             WHERE t.projected_at IS NULL AND (c.attempts<>0 OR c.terminal_lease_owner IS NOT NULL
               OR c.lease_owner IS NOT NULL AND c.lease_owner<>'terminal-v118')",
        )
        .fetch_one(pool)
        .await
        .unwrap();
        assert_eq!(changed, 0);
        db.close().await;
    })
    .await;
}
