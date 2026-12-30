use super::*;
use std::time::Instant;

// The due index includes the other three indexes. Three ordinary, bound
// requests are real fixture traffic; only the permanently gated bulk is SQL.
const RECENT: i64 = 930_000;
const RETRY: i64 = 48_000;
const REBUILD: i64 = 24_000;
const DUE: i64 = RECENT + RETRY + REBUILD;
const OLD_PREFIX: i64 = 100_000;
const NEW_PREFIX: i64 = 128;

async fn sample(url: &str, ready: bool) -> Fixture {
    let mut config = Config::for_test(url.to_owned());
    config.projection_batch_limit = std::num::NonZeroU32::new(4);
    config.conversation_projection_concurrency = std::num::NonZeroU32::new(2);
    Box::pin(Fixture::new_with_config(
        config,
        false,
        None,
        None,
        ArchiveBeforeTerminal::Bound,
        ready,
    ))
    .await
}

async fn observed(f: &Fixture) -> i64 {
    sqlx::query_scalar(
        "SELECT observed_at FROM conversation_projection_outbox WHERE request_id=$1
         AND projected_at IS NULL AND attempts=0 AND lease_owner='terminal-v118'
         AND lease_expires_at=9223372036854775807 AND terminal_lease_expires_at IS NULL",
    )
    .bind(f.request_id.to_string())
    .fetch_one(&f.state.db.pool)
    .await
    .unwrap()
}

async fn seed(old: &Fixture, new: &Fixture, late: &Fixture) {
    let pool = &old.state.db.pool;
    let first = observed(old).await;
    let second = observed(new).await;
    assert!(first + 1 < second && second + 1 < observed(late).await);
    // Keep ties to exercise the UUID edge of every continuation. Do not
    // assign synthetic timestamps, outcomes or lease owners to the probes.
    let recent_end = RECENT - 3;
    for from in (1..=DUE - 3).step_by(25_000) {
        let to = (from + 24_999).min(DUE - 3);
        let result = sqlx::query(
            "WITH bodies AS (
               INSERT INTO conversation_projection_outbox
                 (request_id,tenant_id,key_id,principal_id,request_json,hints_json,observed_at,
                  attempts,statistics_outcome,lease_owner,lease_expires_at,semantic_snapshot_json)
               SELECT lpad(to_hex(i),32,'0')::uuid::text,tenant_id,key_id,principal_id,'{}','{}',
                      CASE WHEN i <= $4 THEN $5::bigint - 1
                           WHEN i > $6 AND i <= $7 THEN $8::bigint + 1
                           ELSE $5::bigint + 1 END,
                      CASE WHEN i > $7 AND i <= $9 THEN 1 ELSE 0 END,
                      CASE WHEN i > $9 THEN 'session_body' END,
                      CASE WHEN i > $9 THEN 'session-body-rebuild' ELSE 'terminal-v118' END,
                      9223372036854775807, CASE WHEN i <= $9 THEN semantic_snapshot_json END
               FROM conversation_projection_outbox CROSS JOIN generate_series($1::bigint,$2::bigint) i
               WHERE request_id=$3 RETURNING request_id
             )
             INSERT INTO terminal_projection_outbox
               (request_id,reservation_id,tenant_id,key_id,account_id,created_at,completed_at,model,
                protocol,status_code,error_code,upstream_account_id,model_route_id,duration_ms,
                input_tokens,output_tokens,cached_input_tokens,cache_write_tokens,generation_units,
                billing_unit,service_tier,currency,cost_micros,usage_basis,session_id,response_object)
             SELECT b.request_id,gen_random_uuid()::text,t.tenant_id,t.key_id,t.account_id,
                    t.created_at,t.completed_at,t.model,t.protocol,t.status_code,t.error_code,
                    t.upstream_account_id,t.model_route_id,t.duration_ms,t.input_tokens,t.output_tokens,
                    t.cached_input_tokens,t.cache_write_tokens,t.generation_units,t.billing_unit,
                    t.service_tier,t.currency,t.cost_micros,t.usage_basis,t.session_id,t.response_object
             FROM bodies b CROSS JOIN terminal_projection_outbox t WHERE t.request_id=$3",
        )
        .bind(from).bind(to).bind(old.request_id.to_string())
        .bind(OLD_PREFIX).bind(first).bind(recent_end - NEW_PREFIX)
        .bind(recent_end).bind(second).bind(recent_end + RETRY)
        .execute(pool).await.unwrap();
        assert_eq!(result.rows_affected(), (to - from + 1) as u64);
    }
    sqlx::raw_sql("ANALYZE conversation_projection_outbox; ANALYZE terminal_projection_outbox")
        .execute(pool)
        .await
        .unwrap();
}

// Two audits only, on a different connection from the measured statements.
async fn audit(f: &Fixture, completed: i64) {
    let row = sqlx::query(
        "SELECT count(*) AS total,
            count(*) FILTER (WHERE c.projected_at IS NULL) AS due,
            count(*) FILTER (WHERE c.projected_at IS NULL AND c.lease_owner='terminal-v118'
                AND c.lease_expires_at=9223372036854775807 AND c.attempts=0) AS recent,
            count(*) FILTER (WHERE c.projected_at IS NULL AND c.lease_owner='terminal-v118'
                AND c.attempts=1) AS retries,
            count(*) FILTER (WHERE c.projected_at IS NULL AND c.lease_owner='session-body-rebuild'
                AND c.statistics_outcome='session_body' AND c.attempts=0) AS rebuilds,
            count(*) FILTER (WHERE t.projected_at IS NULL) AS gated,
            count(*) FILTER (WHERE c.terminal_lease_owner IS NOT NULL) AS active,
            count(*) FILTER (WHERE c.projected_at IS NOT NULL AND c.attempts=1
                AND c.statistics_outcome='session_body' AND t.statistics_outcome='applied'
                AND t.projected_at IS NOT NULL) AS completed
         FROM conversation_projection_outbox c JOIN terminal_projection_outbox t USING(request_id)",
    )
    .fetch_one(&f.state.db.pool)
    .await
    .unwrap();
    for (name, expected) in [
        ("total", DUE),
        ("due", DUE - completed),
        ("recent", RECENT - completed),
        ("retries", RETRY),
        ("rebuilds", REBUILD),
        ("active", 0),
        ("gated", DUE - if completed == 0 { 2 } else { 3 }),
        ("completed", completed),
    ] {
        assert_eq!(row.get::<i64, _>(name), expected, "{name}");
    }
    println!(
        "body_claim audit completed={completed} due={} recent={} retry={RETRY} rebuild={REBUILD} gated={}",
        DUE - completed,
        RECENT - completed,
        row.get::<i64, _>("gated")
    );
}

async fn release_terminal(late: &Fixture) {
    let db = &late.state.db;
    let owner = Uuid::now_v7();
    db.publish_pending_proxy_started_events().await.unwrap();
    // The only real pending receipt is also the newest. Never substitute a
    // synthetic one or set projected_at to make the lease visible.
    assert_eq!(
        db.claim_terminal_stats_write_tasks(owner, 1).await.unwrap(),
        vec![late.request_id]
    );
    assert!(
        db.write_claimed_terminal_stats_task(owner, late.request_id)
            .await
            .unwrap()
    );
}

fn edges(db: &Database, probes: &[&Fixture; 3]) -> [u128; 5] {
    let scans = db.archive_writers.scans.lock().unwrap();
    std::array::from_fn(|i| {
        let Some(key) = &scans[i].forward else {
            return 0;
        };
        let id = Uuid::parse_str(&key.request_id).unwrap();
        // The numeric ID of a generated row is its synthetic ordinal. Do
        // not export UUIDs, even for the three local, generated requests.
        match probes.iter().position(|f| f.request_id == id) {
            Some(index) => DUE as u128 + 1 + index as u128,
            None => id.as_u128(),
        }
    })
}

#[tokio::test]
#[ignore = "manual hosted PostgreSQL 16 million-row claim experiment"]
async fn postgres_body_claim_backlog() {
    assert_eq!(
        std::env::var("RUNNER_ENVIRONMENT").unwrap(),
        "github-hosted"
    );
    assert_eq!(
        std::env::var("GITHUB_EVENT_NAME").unwrap(),
        "workflow_dispatch"
    );
    assert_eq!(
        std::env::var("GITHUB_REF").unwrap(),
        "refs/heads/experiment/body-claim-advance-r2-1230"
    );
    assert!(std::env::var("MTC_TEST_POSTGRES_URL").is_ok_and(|url| url
        == "postgres://token_center:token_center@127.0.0.1:5432/memeloop_token_center_test"));
    run_postgres(Some("isolated PostgreSQL required"), |url| async move {
        let old = Box::pin(sample(&url, true)).await;
        let new = Box::pin(sample(&url, true)).await;
        let late = Box::pin(sample(&url, false)).await;
        let start = Instant::now();
        seed(&old, &new, &late).await;
        println!(
            "body_claim seed ms={} old_prefix={OLD_PREFIX} new_prefix={NEW_PREFIX}",
            start.elapsed().as_millis()
        );
        audit(&old, 0).await;

        // Only the real prepared statements on this single claim connection
        // are instrumented. Keep the default planner and product timeout.
        let db = Database::connect_for_conversation_projector(&url, 1, 2)
            .await
            .unwrap();
        sqlx::raw_sql(
            "LOAD 'auto_explain'; SET track_io_timing=on;
             SET auto_explain.log_format='json'; SET auto_explain.log_analyze=on;
             SET auto_explain.log_buffers=on; SET auto_explain.log_wal=on;
             SET auto_explain.log_timing=off; SET auto_explain.log_parameter_max_length=0;
             SET auto_explain.log_min_duration=0",
        )
        .execute(&db.pool)
        .await
        .unwrap();
        Box::pin(measure(&db, [&old, &new, &late])).await;
        db.close().await;
        audit(&old, 3).await;
    })
    .await;
}

async fn measure(db: &Database, probes: [&Fixture; 3]) {
    let config = &probes[0].state.config;
    let capacity = i64::from(config.conversation_projection_concurrency.unwrap().get());
    assert_eq!(config.projection_batch_limit.unwrap().get(), 4);
    assert_eq!(capacity, 2);
    let mut slots = capacity;
    let mut schedule = crate::worker::ArchiveClaimSchedule::default();
    let (_stop, shutdown) = tokio::sync::watch::channel(false);
    let mut idle_tick = true;
    let mut poll = 0usize;
    let mut done = [false; 3];
    let mut claim_us = 0;
    let mut empty_polls = 0;
    let start = Instant::now();
    println!(
        "body_claim accelerated tick_ms={} batch=4 capacity={capacity}",
        crate::worker::WRITE_INTERVAL.as_millis()
    );
    // Accelerated worker ticks, not a production throughput estimate. Leave
    // enough polls for even FIFO alone to cross the full gated prefix.
    let cap = 2 * OLD_PREFIX.div_euclid(CLAIM_PAGE_MIN) + 64;
    for segment in 1..=cap {
        let owner = Uuid::now_v7();
        let turn = schedule.turn;
        let begin = Instant::now();
        let tasks = schedule
            .claim(db, owner, slots, idle_tick.then_some(&shutdown))
            .await
            .inspect_err(|error| {
                let kind = match error {
                    AppError::Internal { facts, .. } => facts.kind.unwrap_or("internal"),
                    _ => error.diagnostic_category(),
                };
                println!(
                    "body_claim interrupted poll={poll} turn={turn} slots={slots} us={} kind={kind}",
                    begin.elapsed().as_micros()
                );
            })
            .unwrap();
        let us = begin.elapsed().as_micros();
        let turns = (schedule.turn - turn) / slots as usize;
        assert_eq!(turn + turns * slots as usize, schedule.turn);
        assert!(turns == 1 || (turns == 2 && idle_tick && segment > 1));
        poll += turns;
        claim_us += us;
        let [fifo, retry, rebuild, recent, overflow] = edges(db, &probes);
        let claimed = tasks.len() as i64;
        println!(
            "body_claim poll={poll} segment={segment} turns={turns} turn={turn} slots={slots} claimed={claimed} us={us} fifo={fifo} retry={retry} rebuild={rebuild} recent={recent} overflow={overflow}"
        );
        assert!(claimed <= slots);
        if claimed == 0 {
            empty_polls += 1;
        }
        if poll == 1 {
            assert!(tasks.is_empty());
            assert_eq!(recent, DUE as u128 + 3, "late receipt was not passed");
            assert_eq!(fifo, CLAIM_PAGE_MIN as u128);
            assert_eq!(overflow, fifo);
            let release = Instant::now();
            Box::pin(release_terminal(probes[2])).await;
            println!(
                "body_claim released poll={poll} terminal_us={}",
                release.elapsed().as_micros()
            );
        }
        for task in tasks {
            let index = probes
                .iter()
                .position(|f| f.request_id == task.request_id)
                .expect("gated synthetic terminal claimed");
            assert!(!done[index], "duplicate claim");
            let label = ["old", "new", "late"][index];
            let body = Instant::now();
            // Includes original content readback, replay of the stale lease,
            // exactly one body event and preservation of the finance event.
            Box::pin(probes[index].assert_completed_by(owner, true)).await;
            done[index] = true;
            println!(
                "body_claim completed={label} poll={poll} segment={segment} empty={empty_polls} cumulative_claim_us={claim_us} verify_us={} elapsed_us={}",
                body.elapsed().as_micros(),
                start.elapsed().as_micros()
            );
        }
        if done == [true; 3] {
            return;
        }
        idle_tick = claimed == 0;
        slots = if claimed == 0 { capacity } else { claimed };
    }
    panic!("not all probes returned within {cap} polls: {done:?}");
}
