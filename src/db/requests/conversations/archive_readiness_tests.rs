use super::*;
use crate::{
    AppState,
    config::Config,
    db::object_bodies::RawBinding,
    db::test_support::{PostgresTestDatabase, sqlite_database},
    response_archive_spool::{self, BufferedArchive, BufferedArchivePurpose},
};
use bytes::Bytes;
use std::future::Future;

async fn run_sqlite<F: Future<Output = ()>>(contract: impl FnOnce(String) -> F) {
    let (_directory, url) = sqlite_database().await;
    contract(url).await;
}

async fn postgres_database(required: Option<&str>) -> Option<PostgresTestDatabase> {
    let url = match (std::env::var("MTC_TEST_POSTGRES_URL"), required) {
        (Ok(url), _) => url,
        (Err(error), Some(message)) => panic!("{message}: {error}"),
        (Err(_), None) => return None,
    };
    // Statistics advisory locks are database scoped. A private schema
    // still shares contention with other PostgreSQL tests.
    Some(PostgresTestDatabase::create(&url).await)
}

async fn run_postgres<F: Future<Output = ()>>(
    required: Option<&str>,
    contract: impl FnOnce(String) -> F,
) {
    let Some(database) = postgres_database(required).await else {
        return;
    };
    contract(database.url().to_owned()).await;
    database.cleanup().await;
}

#[path = "retention_tests.rs"]
mod retention_tests;

#[path = "qualified_source_tests.rs"]
mod qualified_source_tests;

async fn postgres_recent_claim_passes_a_gated_head(fixture: &Fixture) {
    let db = &fixture.state.db;
    // Same observation time throughout: only the request ID can break ties.
    let id = |n: u128| Uuid::from_u128(0x1000 + n);
    for n in 0..=10 {
        seed_identity_page_task(fixture, id(n), None, n != 10).await;
    }
    let claim = async |turn| {
        let batch = db
            .claim_conversation_archive_tasks_from_turn(Uuid::now_v7(), 1, turn)
            .await
            .unwrap();
        assert_eq!(batch.len(), 1);
        batch[0].request_id
    };
    // One slot reaches the ready neighbour without leasing a second row.
    assert_eq!(claim(1).await, id(9));
    assert_eq!(claim(0).await, id(0));
    let top = 9 + RECENT_PAGE_MIN as u128;
    for n in 11..=top {
        seed_identity_page_task(fixture, id(n), None, false).await;
    }
    // Even though 8 is ready, a full page of gated rows must lend to FIFO.
    assert_eq!(claim(1).await, id(1));
    sqlx::query("UPDATE terminal_projection_outbox SET projected_at=1 WHERE request_id=$1")
        .bind(id(10).to_string())
        .execute(&db.pool)
        .await
        .unwrap();
    // New arrivals push 10 past the first revisit. The next revisit must
    // resume below its frozen page boundary while the forward sweep runs.
    for (offset, expected) in [8, 7, 6, 2, 5, 4, 3, 10].into_iter().enumerate() {
        seed_identity_page_task(fixture, id(top + offset as u128 + 1), None, false).await;
        assert_eq!(claim(1).await, id(expected));
    }
    sqlx::query("DELETE FROM conversation_projection_outbox WHERE request_id BETWEEN $1 AND $2")
        .bind(id(0).to_string())
        .bind(id(top + 8).to_string())
        .execute(&db.pool)
        .await
        .unwrap();
    sqlx::query("DELETE FROM terminal_projection_outbox WHERE request_id BETWEEN $1 AND $2")
        .bind(id(0).to_string())
        .bind(id(top + 8).to_string())
        .execute(&db.pool)
        .await
        .unwrap();
}

async fn postgres_claim_revisits_under_continuous_arrivals(fixture: &Fixture) {
    let db = &fixture.state.db;
    let prefix = 2 * CLAIM_PAGE_MIN;
    let released = CLAIM_PAGE_MIN + 1;
    // The second warm-up poll already counts as the first continuation.
    let probe_turn = 2 * i64::from(CLAIM_REVISIT_INTERVAL) - 1;
    // Single-slot FIFO, retry, rebuild, and recent-without-snapshots (overflow).
    for turn in [0, 2, 3, 1] {
        let poll = || db.claim_conversation_archive_tasks_from_turn(Uuid::now_v7(), 1, turn);
        let enqueue = |first: i64, last: i64| async move {
            sqlx::query(
                "INSERT INTO conversation_projection_outbox
                    (request_id, tenant_id, key_id, principal_id, request_json, hints_json,
                     observed_at, attempts, statistics_outcome, lease_owner, lease_expires_at)
                 SELECT lpad(to_hex(i), 32, '0')::uuid::text, tenant_id, key_id, principal_id,
                        request_json, hints_json, 43, $3, $4,
                        CASE WHEN i <= $5 THEN 'held' END,
                        CASE WHEN i <= $5 THEN 9223372036854775807 END
                 FROM conversation_projection_outbox CROSS JOIN generate_series($1::bigint, $2::bigint) i
                 WHERE request_id = $6",
            )
            .bind(first)
            .bind(last)
            .bind(i64::from(turn == 2))
            .bind((turn == 3).then_some("session_body"))
            .bind(prefix)
            .bind(fixture.request_id.to_string())
            .execute(&db.pool)
            .await
            .unwrap();
        };
        enqueue(1, prefix).await;
        if turn == 0 {
            postgres_empty_claim_checkout(fixture).await;
        }
        assert!(poll().await.unwrap().is_empty());
        assert!(poll().await.unwrap().is_empty());
        for visit in 1..=probe_turn + 1 {
            let id = prefix + visit;
            enqueue(id, id).await;
            if visit == 2 {
                sqlx::query("UPDATE conversation_projection_outbox SET lease_owner=NULL, lease_expires_at=NULL WHERE request_id=$1")
                    .bind(Uuid::from_u128(released as u128).to_string())
                    .execute(&db.pool).await.unwrap();
            }
            let batch = poll().await.unwrap();
            assert_eq!(batch.len(), 1, "turn {turn}, visit {visit}");
            // The first probe misses and must still fill from the tail. The
            // second finds the released row; the next visit resumes the tail.
            let expected = if visit == probe_turn {
                released
            } else if visit > probe_turn {
                id - 1
            } else {
                id
            };
            assert_eq!(
                batch[0].request_id,
                Uuid::from_u128(expected as u128),
                "turn {turn}, visit {visit}"
            );
        }
        sqlx::query(
            "DELETE FROM conversation_projection_outbox WHERE observed_at=43 AND request_id<>$1",
        )
        .bind(fixture.request_id.to_string())
        .execute(&db.pool)
        .await
        .unwrap();
        assert!(poll().await.unwrap().is_empty());
    }
}

async fn postgres_empty_claim_checkout(fixture: &Fixture) {
    use futures_util::FutureExt;

    // A statement trigger observes empty UPDATEs too. Prewarm two sockets so
    // coincidental reuse by a one-connection pool cannot satisfy the check.
    let setup = &fixture.state.db.pool;
    let url = &fixture.state.config.database_url;
    sqlx::raw_sql(
        "CREATE TABLE claim_turns(pid integer, xid bigint);
         CREATE FUNCTION observe_claim_turn() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN INSERT INTO claim_turns VALUES (pg_backend_pid(), txid_current()); RETURN NULL; END $$;
         CREATE TRIGGER observe_claim_turn AFTER UPDATE OF attempts ON conversation_projection_outbox
         FOR EACH STATEMENT EXECUTE FUNCTION observe_claim_turn()",
    )
    .execute(setup)
    .await
    .unwrap();
    let db = Database::connect_for_conversation_projector(url, 2, 1)
        .await
        .unwrap();
    let mut first = db.pool.acquire().await.unwrap();
    let mut spare = db.pool.acquire().await.unwrap();
    first.return_to_pool().await;
    spare.return_to_pool().await;
    assert_eq!(db.pool.num_idle(), 2);
    let mut turn = 0;
    let empty = db
        .claim_conversation_archive_segment(Uuid::now_v7(), 1, &mut turn, Some(|| true))
        .await
        .unwrap();
    assert!(empty.is_empty());
    assert_eq!(turn, 2);
    let observed: (i64, i64) =
        sqlx::query_as("SELECT COUNT(DISTINCT pid), COUNT(DISTINCT xid) FROM claim_turns")
            .fetch_one(setup)
            .await
            .unwrap();
    assert_eq!(observed, (1, 2), "one checkout, two committed transactions");
    sqlx::raw_sql(
        "DROP TRIGGER observe_claim_turn ON conversation_projection_outbox;
         DROP FUNCTION observe_claim_turn(); DROP TABLE claim_turns",
    )
    .execute(setup)
    .await
    .unwrap();
    db.close().await;

    // Queue a real waiter after the first COMMIT but before the decision.
    // It must receive the sole slot without a second claim or checkout.
    let db = Database::connect_for_conversation_projector(url, 1, 1)
        .await
        .unwrap();
    let mut waiter = Box::pin(db.pool.acquire());
    let mut turn = 0;
    tokio::time::timeout(std::time::Duration::from_secs(3), async {
        let empty = db
            .claim_conversation_archive_segment(
                Uuid::now_v7(),
                1,
                &mut turn,
                Some(|| {
                    assert_eq!(db.pool.active_transactions(), 0);
                    assert!(waiter.as_mut().now_or_never().is_none());
                    assert_eq!(db.pool.diagnostics().snapshot().0, 1);
                    true
                }),
            )
            .await
            .unwrap();
        assert!(empty.is_empty());
        assert_eq!(turn, 1);
        waiter.await.unwrap().return_to_pool().await;
    })
    .await
    .expect("archive continuation blocked an older waiter");
    db.close().await;
}

async fn postgres_claim_pages(fixture: &Fixture) {
    let db = &fixture.state.db;
    // Equal due and observation times force the request_id tie-breaker.
    // FIFO must bound the shared index before excluding a retry prefix.
    // Turn 1 has no recent snapshots, so only overflow can make progress.
    for turn in [0, 2, 3, 1] {
        sqlx::query(
            "INSERT INTO conversation_projection_outbox
                (request_id, tenant_id, key_id, principal_id, request_json, hints_json,
                 observed_at, attempts, statistics_outcome, lease_owner, lease_expires_at)
             SELECT lpad(to_hex(i), 32, '0')::uuid::text, tenant_id, key_id, principal_id,
                    request_json, hints_json, 42,
                    CASE WHEN $2 = 2 OR ($2 = 0 AND i <= $1) THEN 1 ELSE 0 END, $3,
                    CASE WHEN i <= $1 THEN 'held' END,
                    CASE WHEN i <= $1 THEN 9223372036854775807 END
             FROM conversation_projection_outbox CROSS JOIN generate_series(1::bigint, $1 + 2) i
             WHERE request_id = $4",
        )
        .bind(CLAIM_PAGE_MIN)
        .bind(turn as i64)
        .bind((turn == 3).then_some("session_body"))
        .bind(fixture.request_id.to_string())
        .execute(&db.pool)
        .await
        .unwrap();
        let poll = || db.claim_conversation_archive_page(Uuid::now_v7(), 1, turn);
        let (empty, advanced) = poll().await.unwrap();
        assert!(empty.is_empty(), "unbounded turn {turn}");
        assert!(advanced, "full gated page on turn {turn}");
        for offset in [1, 2] {
            let (batch, advanced) = poll().await.unwrap();
            assert!(!advanced, "a hit must be delivered immediately");
            assert_eq!(batch.len(), 1);
            assert_eq!(
                batch[0].request_id,
                Uuid::from_u128((CLAIM_PAGE_MIN + offset) as u128)
            );
        }
        let (empty, advanced) = poll().await.unwrap();
        assert!(empty.is_empty() && !advanced, "wrap must yield to the tick");
        sqlx::query("UPDATE conversation_projection_outbox SET lease_owner=NULL, lease_expires_at=NULL WHERE request_id=$1")
            .bind(Uuid::from_u128(1).to_string()).execute(&db.pool).await.unwrap();
        let (wrapped, _) = poll().await.unwrap();
        assert_eq!(wrapped.len(), 1);
        assert_eq!(wrapped[0].request_id, Uuid::from_u128(1));
        if turn == 1 {
            // The shared due index can still return a full page of future
            // leases. Moving across it is not a reason to read faster.
            sqlx::query("UPDATE conversation_projection_outbox SET lease_expires_at=$1 WHERE observed_at=42 AND lease_owner='held'")
                .bind(unix_millis() + CONVERSATION_ARCHIVE_LEASE_MILLIS)
                .execute(&db.pool).await.unwrap();
            let (empty, advanced) = poll().await.unwrap();
            assert!(empty.is_empty() && !advanced);
            assert!(
                db.archive_writers.scans.lock().unwrap()[4]
                    .forward
                    .is_some()
            );
        }
        sqlx::query(
            "DELETE FROM conversation_projection_outbox WHERE observed_at=42 AND request_id<>$1",
        )
        .bind(fixture.request_id.to_string())
        .execute(&db.pool)
        .await
        .unwrap();
        if turn == 1 {
            assert_eq!(poll().await.unwrap(), (Vec::new(), false));
        }
    }
}

async fn postgres_claim_timeout_recovery(fixture: &Fixture) {
    let mut url = url::Url::parse(&fixture.state.config.database_url).unwrap();
    url.query_pairs_mut()
        .append_pair("options", "-c statement_timeout=500");
    let db = Database::connect_for_conversation_projector(url.as_str(), 1, 1)
        .await
        .unwrap();
    let mut tx = db.begin_write_transaction().await.unwrap();
    for prior in ["0", "42s"] {
        sqlx::query("SELECT set_config('statement_timeout',$1,true)")
            .bind(prior)
            .execute(&mut *tx)
            .await
            .unwrap();
        bound_archive_claim_pages(&mut tx).await.unwrap();
        let cap: String = sqlx::query_scalar("SHOW statement_timeout")
            .fetch_one(&mut *tx)
            .await
            .unwrap();
        assert_eq!(cap, "3s");
    }
    tx.commit().await.unwrap();

    let setup = &fixture.state.db.pool;
    let [fresh, next_fresh, borrowed, retry, gated, rebuild] =
        [1, 2, 3, 4, 5, 6].map(|n| Uuid::from_u128((CLAIM_PAGE_MIN + n) as u128));
    for id in [fresh, retry, gated, rebuild] {
        seed_identity_page_task(fixture, id, None, id != gated).await;
    }
    sqlx::query("UPDATE conversation_projection_outbox SET attempts=1 WHERE request_id=$1")
        .bind(retry.to_string())
        .execute(setup)
        .await
        .unwrap();
    sqlx::query("UPDATE conversation_projection_outbox SET statistics_outcome='session_body', lease_owner='session-body-rebuild' WHERE request_id=$1")
        .bind(rebuild.to_string()).execute(setup).await.unwrap();
    // The driver's shorter timeout must cancel a real running statement,
    // not just a lock wait. A 3s override would let the update complete.
    sqlx::raw_sql(
        "CREATE FUNCTION slow_retry_claim() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN PERFORM pg_sleep(2); RETURN NEW; END $$;
         CREATE TRIGGER slow_retry BEFORE UPDATE OF attempts ON conversation_projection_outbox
         FOR EACH ROW WHEN (OLD.attempts=1) EXECUTE FUNCTION slow_retry_claim()",
    )
    .execute(setup)
    .await
    .unwrap();
    let poll = || db.claim_conversation_archive_tasks_from_turn(Uuid::now_v7(), 4, 0);
    let cancelled = async || {
        let Err(AppError::Internal { facts, .. }) = poll().await else {
            panic!("the retry lane must hit the server statement timeout");
        };
        assert_eq!(facts.kind, Some("query_cancelled"));
    };
    // FIFO leased fresh and recent passed gated before retry aborted the batch.
    cancelled().await;
    assert!(db.archive_writers.scans.lock().unwrap()[3] == ClaimScan::default());
    let unchanged: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM conversation_projection_outbox WHERE request_id=$1
         AND attempts=0 AND terminal_lease_owner IS NULL AND terminal_lease_expires_at IS NULL",
    )
    .bind(fresh.to_string())
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(unchanged, 1);
    let claimed = async || {
        let batch = poll().await.unwrap();
        assert_eq!(batch.len(), 1);
        batch[0].request_id
    };
    // One full page of held rows precedes both FIFO and overflow. The
    // isolated polls must each persist the full page edge, not just one ID.
    sqlx::query(
        "INSERT INTO conversation_projection_outbox
            (request_id, tenant_id, key_id, principal_id, request_json, hints_json,
             observed_at, attempts, lease_owner, lease_expires_at)
         SELECT lpad(to_hex(i), 32, '0')::uuid::text, tenant_id, key_id, principal_id,
                request_json, hints_json, observed_at, 0, 'held', 9223372036854775807
         FROM conversation_projection_outbox CROSS JOIN generate_series(1::bigint, $1) i
         WHERE request_id=$2",
    )
    .bind(CLAIM_PAGE_MIN)
    .bind(fresh.to_string())
    .execute(setup)
    .await
    .unwrap();
    let (empty, advanced) = db
        .claim_conversation_archive_page(Uuid::now_v7(), 4, 0)
        .await
        .unwrap();
    assert!(empty.is_empty() && !advanced, "isolated FIFO gets one turn");
    cancelled().await;
    assert_eq!(claimed().await, rebuild);
    // Even in isolation, the recent lane must skip gated and claim fresh.
    assert_eq!(claimed().await, fresh);
    assert!(
        db.archive_writers.scans.lock().unwrap()[3]
            .forward
            .is_none(),
        "a partial recent page wraps rather than skipping new arrivals"
    );
    assert!(poll().await.unwrap().is_empty()); // overflow
    // Keep the FIFO rollback check independent of the committed recent lease.
    seed_identity_page_task(fixture, next_fresh, None, true).await;
    cancelled().await;
    assert_eq!(claimed().await, next_fresh);
    cancelled().await;
    assert!(poll().await.unwrap().is_empty()); // rebuild already leased
    assert!(poll().await.unwrap().is_empty()); // recent
    seed_identity_page_task(fixture, borrowed, None, true).await;
    assert_eq!(claimed().await, borrowed); // overflow, retry fault still active
    sqlx::query("DROP TRIGGER slow_retry ON conversation_projection_outbox")
        .execute(setup)
        .await
        .unwrap();
    // The isolation sweep ends: resume the normal multi-lane budget.
    sqlx::query("UPDATE terminal_projection_outbox SET projected_at=1 WHERE request_id=$1")
        .bind(gated.to_string())
        .execute(setup)
        .await
        .unwrap();
    let batch = poll().await.unwrap();
    assert_eq!(batch.len(), 2);
    assert_eq!(batch[0].request_id, gated);
    assert_eq!(batch[1].request_id, retry);
    let restored: String = sqlx::query_scalar("SHOW statement_timeout")
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!(restored, "500ms");
    db.close().await;
    for table in [
        "conversation_projection_outbox",
        "terminal_projection_outbox",
    ] {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "DELETE FROM {table} WHERE request_id BETWEEN $1 AND $2"
        )))
        .bind(Uuid::from_u128(1).to_string())
        .bind(rebuild.to_string())
        .execute(setup)
        .await
        .unwrap();
    }
}

async fn fair_archive_queue_contract(database_url: String) {
    let fixture = Fixture::new(database_url, true).await;
    let db = &fixture.state.db;
    sqlx::query("UPDATE conversation_projection_outbox SET projected_at = 1, statistics_outcome = NULL WHERE request_id = $1")
        .bind(fixture.request_id.to_string()).execute(&db.pool).await.unwrap();
    if matches!(db.backend, DatabaseBackend::PostgreSql) {
        postgres_recent_claim_passes_a_gated_head(&fixture).await;
        postgres_claim_revisits_under_continuous_arrivals(&fixture).await;
        postgres_claim_pages(&fixture).await;
        postgres_claim_timeout_recovery(&fixture).await;
    }
    let mut fresh = Vec::new();
    let mut retries = Vec::new();
    let mut rebuilds = Vec::new();
    for lane in 0..3 {
        for index in 0..32 {
            let id = Uuid::now_v7();
            let terminal = lane != 2 && index % 2 == 0;
            sqlx::query(
                "INSERT INTO conversation_projection_outbox
                 (request_id, tenant_id, key_id, principal_id, request_json, hints_json,
                  observed_at, attempts, lease_owner, lease_expires_at,
                  semantic_snapshot_json, statistics_outcome)
                 SELECT $1, tenant_id, key_id, principal_id, request_json, hints_json,
                    $2, $3, $4, $5, $6, $7
                 FROM conversation_projection_outbox WHERE request_id = $8",
            )
            .bind(id.to_string())
            // Historical work predates all new requests.
            .bind(if lane == 0 { 1000_i64 + index } else { index })
            .bind(if lane == 1 { 106950_i64 } else { 0 })
            .bind(if lane == 2 {
                Some(SESSION_BODY_REBUILD_LEASE_OWNER)
            } else if terminal {
                Some("terminal-v118")
            } else {
                None
            })
            .bind(if lane == 2 || terminal {
                Some(i64::MAX)
            } else {
                None
            })
            .bind(if terminal { Some("{}") } else { None })
            .bind(if lane == 2 {
                Some(SESSION_BODY_REBUILD_OUTCOME)
            } else {
                None
            })
            .bind(fixture.request_id.to_string())
            .execute(&db.pool)
            .await
            .unwrap();
            match lane {
                0 => fresh.push(id),
                1 => retries.push(id),
                _ => rebuilds.push(id),
            }
        }
    }
    assert_eq!(db.reopen_session_body_rebuilds(8).await.unwrap(), 0);
    // A continuously refilled single slot must retain the same weighted lanes.
    for (turn, expected) in [&fresh, &fresh, &retries, &rebuilds]
        .into_iter()
        .enumerate()
    {
        let claimed = db
            .claim_conversation_archive_tasks_from_turn(Uuid::now_v7(), 1, turn)
            .await
            .unwrap();
        assert_eq!(claimed.len(), 1);
        assert!(expected.contains(&claimed[0].request_id));
        match turn {
            0 => assert_eq!(claimed[0].request_id, fresh[0]),
            1 => assert_eq!(claimed[0].request_id, fresh[30]),
            _ => {}
        }
        sqlx::query("UPDATE conversation_projection_outbox SET attempts=attempts-1, lease_owner=CASE WHEN statistics_outcome='session_body' THEN 'session-body-rebuild' WHEN terminal_lease_owner IS NULL THEN NULL ELSE lease_owner END, lease_expires_at=CASE WHEN statistics_outcome='session_body' THEN 9223372036854775807 WHEN terminal_lease_owner IS NULL THEN NULL ELSE lease_expires_at END, terminal_lease_owner=NULL, terminal_lease_expires_at=NULL WHERE request_id=$1")
            .bind(claimed[0].request_id.to_string()).execute(&db.pool).await.unwrap();
    }
    // PostgreSQL checks adjacent candidates without stealing a held lease.
    let blocker = Uuid::now_v7();
    sqlx::query("UPDATE conversation_projection_outbox SET terminal_lease_owner=$1, terminal_lease_expires_at=$2 WHERE request_id=$3")
        .bind(blocker.to_string()).bind(i64::MAX).bind(fresh[30].to_string())
        .execute(&db.pool).await.unwrap();
    let borrowed = db
        .claim_conversation_archive_tasks_from_turn(Uuid::now_v7(), 1, 1)
        .await
        .unwrap();
    assert_eq!(borrowed.len(), 1);
    if matches!(db.backend, DatabaseBackend::PostgreSql) {
        assert_eq!(borrowed[0].request_id, fresh[28]);
    } else {
        assert!([retries[0], rebuilds[0]].contains(&borrowed[0].request_id));
    }
    sqlx::query("UPDATE conversation_projection_outbox SET terminal_lease_owner=NULL, terminal_lease_expires_at=NULL WHERE terminal_lease_owner=$1")
        .bind(blocker.to_string()).execute(&db.pool).await.unwrap();
    sqlx::query("UPDATE conversation_projection_outbox SET attempts=attempts-1, lease_owner=CASE WHEN statistics_outcome='session_body' THEN 'session-body-rebuild' ELSE lease_owner END, lease_expires_at=9223372036854775807, terminal_lease_owner=NULL, terminal_lease_expires_at=NULL WHERE request_id=$1")
        .bind(borrowed[0].request_id.to_string()).execute(&db.pool).await.unwrap();
    let owner = Uuid::now_v7();
    let first = db
        .claim_conversation_archive_tasks(owner, 32)
        .await
        .unwrap();
    assert_eq!(first.len(), 32);
    for (ids, expected) in [(&fresh, 16), (&retries, 8), (&rebuilds, 8)] {
        assert_eq!(
            first
                .iter()
                .filter(|task| ids.contains(&task.request_id))
                .count(),
            expected
        );
    }
    let terminal_claims: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM conversation_projection_outbox WHERE terminal_lease_owner = $1",
    )
    .bind(owner.to_string())
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(
        terminal_claims, 12,
        "terminal sentinels must sort by their terminal deadline, not their permanent primary lease"
    );
    let second = db
        .claim_conversation_archive_tasks(Uuid::now_v7(), 32)
        .await
        .unwrap();
    assert_eq!(second.len(), 32);
    assert!(second.iter().all(|task| {
        first
            .iter()
            .all(|prior| prior.request_id != task.request_id)
    }));
    for (ids, expected) in [(&fresh, 16), (&retries, 8), (&rebuilds, 8)] {
        assert_eq!(
            second
                .iter()
                .filter(|task| ids.contains(&task.request_id))
                .count(),
            expected
        );
    }
    // With the first-attempt lane drained, its slots are borrowed.
    let third = db
        .claim_conversation_archive_tasks(Uuid::now_v7(), 32)
        .await
        .unwrap();
    assert_eq!(third.len(), 32);
    assert!(third.iter().all(|task| {
        first
            .iter()
            .chain(&second)
            .all(|prior| prior.request_id != task.request_id)
    }));
    assert!(
        third
            .iter()
            .filter(|task| retries.contains(&task.request_id))
            .count()
            >= 8
    );
    assert!(
        third
            .iter()
            .filter(|task| rebuilds.contains(&task.request_id))
            .count()
            >= 8
    );

    let retry = first
        .iter()
        .find(|task| retries.contains(&task.request_id))
        .unwrap()
        .request_id;
    let before = unix_millis();
    db.defer_session_body_archive(owner, retry).await.unwrap();
    let deadline: i64 = sqlx::query_scalar("SELECT terminal_lease_expires_at FROM conversation_projection_outbox WHERE request_id = $1")
        .bind(retry.to_string()).fetch_one(&db.pool).await.unwrap();
    assert!(deadline >= before + 300000 && deadline <= unix_millis() + 300000);
    // A stale worker cannot shorten the retry deadline or change its owner.
    db.defer_session_body_archive(Uuid::now_v7(), retry)
        .await
        .unwrap();
    assert_eq!(deadline, sqlx::query_scalar::<_, i64>("SELECT terminal_lease_expires_at FROM conversation_projection_outbox WHERE request_id = $1")
        .bind(retry.to_string()).fetch_one(&db.pool).await.unwrap());
    assert!(
        db.claim_conversation_archive_tasks(Uuid::now_v7(), 32)
            .await
            .unwrap()
            .is_empty()
    );
    let mut transaction = db.begin_write_transaction().await.unwrap();
    wake_session_body_archive_in_transaction(&mut transaction, retry)
        .await
        .unwrap();
    transaction.commit().await.unwrap();
    let woken = db
        .claim_conversation_archive_tasks(Uuid::now_v7(), 32)
        .await
        .unwrap();
    assert_eq!(woken.len(), 1);
    assert_eq!(woken[0].request_id, retry);

    // One retry slot exposes deadline, observation time and request ID ties.
    let ordered_tasks = [
        (7_u128, 1_i64, i64::MAX, Some(200_i64)),
        (1, 20, 100, None),
        (4, 150, i64::MAX, None),
        (2, 40, i64::MAX, Some(100)),
        (6, 1, 200, None),
        (3, 200, 50, None),
    ];
    for (request_id, observed_at, expiry, retry_at) in ordered_tasks {
        sqlx::query(
            "INSERT INTO conversation_projection_outbox
             (request_id, tenant_id, key_id, principal_id, request_json, hints_json,
              observed_at, attempts, lease_owner, lease_expires_at,
              terminal_lease_expires_at, semantic_snapshot_json)
             SELECT $1, tenant_id, key_id, principal_id, request_json, hints_json,
                    $2, 1, $3, $4, $5, '{}'
             FROM conversation_projection_outbox WHERE request_id = $6",
        )
        .bind(Uuid::from_u128(request_id).to_string())
        .bind(observed_at)
        .bind((expiry == i64::MAX).then_some("terminal-v118"))
        .bind(expiry)
        .bind(retry_at)
        .bind(fixture.request_id.to_string())
        .execute(&db.pool)
        .await
        .unwrap();
    }

    let mut claim_order = Vec::new();
    for _ in 0..ordered_tasks.len() {
        let claimed = db
            .claim_conversation_archive_tasks_from_turn(Uuid::now_v7(), 1, 2)
            .await
            .unwrap();
        assert_eq!(claimed.len(), 1);
        claim_order.push(claimed[0].request_id);
    }
    assert_eq!(
        claim_order,
        [3_u128, 1, 2, 4, 6, 7].map(Uuid::from_u128),
        "claims must order by terminal deadline, then terminal-v118 observed_at or ordinary lease deadline, with observed_at/request_id ties"
    );

    // Repeated reopen scans do not accumulate unclaimed historical tasks.
    sqlx::query(
        "UPDATE conversation_projection_outbox SET projected_at = 1 WHERE request_id <> $1",
    )
    .bind(fixture.request_id.to_string())
    .execute(&db.pool)
    .await
    .unwrap();
    assert_eq!(db.reopen_session_body_rebuilds(8).await.unwrap(), 1);
    assert_eq!(db.reopen_session_body_rebuilds(8).await.unwrap(), 0);
}

#[tokio::test]
async fn sqlite_archive_queue_fairness_and_source_retry_wake() {
    run_sqlite(fair_archive_queue_contract).await;
}

#[tokio::test]
async fn postgres_archive_queue_fairness_and_source_retry_wake() {
    run_postgres(
        Some("archive fairness PostgreSQL regression must not silently skip"),
        fair_archive_queue_contract,
    )
    .await;
}

#[tokio::test]
async fn postgres_rebuild_replenishment_does_not_wait_for_another_worker() {
    let isolated = postgres_database(Some("rebuild serialization regression requires PostgreSQL"))
        .await
        .unwrap();
    let fixture = Fixture::new(isolated.url().to_owned(), true).await;
    let mut owner = fixture.state.db.pool.begin().await.unwrap();
    sqlx::query("SELECT pg_advisory_xact_lock(82420261105)")
        .execute(&mut *owner)
        .await
        .unwrap();
    let replenished = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        fixture.state.db.reopen_session_body_rebuilds(8),
    )
    .await
    .expect("another replenisher must not block the worker")
    .unwrap();
    assert_eq!(replenished, 0);
    owner.rollback().await.unwrap();
    // The transaction-scoped lock is released and normal replenishment resumes.
    fixture
        .state
        .db
        .reopen_session_body_rebuilds(8)
        .await
        .unwrap();
    drop(fixture);
    isolated.cleanup().await;
}

struct Fixture {
    state: AppState,
    key: AuthenticatedKey,
    request_id: Uuid,
    identity: ArchiveSpoolIdentity,
    source: Option<std::sync::Arc<crate::gateway_body::request_spool::RequestSpool>>,
}

async fn body_enrichment_preserves_relations(fixture: &Fixture) {
    let short = serde_json::json!({"messages":[{"role":"user","content":"question"}]});
    let long = serde_json::json!({"messages":[
        {"role":"user","content":"question"},
        {"role":"assistant","content":"answer"},
        {"role":"user","content":"followup"}
    ]});
    for (name, first, second, reverse, compaction, expected) in [
        ("prefix", &short, &long, false, false, "continues"),
        ("reverse-prefix", &long, &short, true, false, "continues"),
        ("compaction", &long, &short, false, true, "compacts"),
    ] {
        let mut results = Vec::new();
        for pending in [false, true] {
            let session = format!("{name}-{pending}");
            let first_id = Uuid::now_v7();
            let second_id = Uuid::now_v7();
            let now = unix_millis();
            let mut transaction = fixture.state.db.pool.begin().await.unwrap();
            for (request_id, body, observed_at, compact) in [
                (first_id, first, now + i64::from(reverse), false),
                (second_id, second, now + i64::from(!reverse), compaction),
            ] {
                let hints = ConversationHints {
                    session_id: Some(session.clone()),
                    compaction: compact,
                    ..Default::default()
                };
                let empty = serde_json::json!({});
                let bodies = if pending && request_id == second_id {
                    vec![&empty, body]
                } else {
                    vec![body]
                };
                for body in bodies {
                    fixture
                        .state
                        .db
                        .record_conversation_observation_with_snapshot_in_transaction(
                            &mut transaction,
                            ConversationObservationInput {
                                key: &fixture.key,
                                request_id,
                                request_json: body,
                                hints: &hints,
                                client_name: Some("codex"),
                                upstream_response_id: None,
                                observed_at,
                                attach_request_record: false,
                                content_stored: false,
                            },
                            None,
                        )
                        .await
                        .unwrap();
                }
            }
            transaction.commit().await.unwrap();
            let edges = sqlx::query(
                "SELECT e.relation_kind, a.request_id AS source_request FROM conversation_edges e JOIN conversation_observations a ON a.id = e.from_observation_id JOIN conversation_observations b ON b.id = e.to_observation_id WHERE a.explicit_session_id = $1 AND b.explicit_session_id = $1",
            )
            .bind(&session).fetch_all(&fixture.state.db.pool).await.unwrap();
            assert_eq!(edges.len(), 1, "{name} pending={pending}");
            results.push((
                edges[0].get::<String, _>("relation_kind"),
                edges[0].get::<String, _>("source_request") == first_id.to_string(),
            ));
            let count: i64 = sqlx::query_scalar(
                "SELECT request_count FROM conversation_key_clusters WHERE key_id = $1 AND explicit_session_id = $2",
            )
            .bind(fixture.key.key_id.to_string()).bind(&session)
            .fetch_one(&fixture.state.db.pool).await.unwrap();
            assert_eq!(count, 2, "{name} pending={pending}");
        }
        assert_eq!(results[0], results[1], "{name} must survive early identity");
        assert_eq!(results[1].0, expected);
        assert_eq!(results[1].1, !reverse);
    }
}

async fn declared_identity_before_body_contract(database_url: String) {
    use axum::{body::Body, http::Request};
    use tower::ServiceExt;

    let malformed = Fixture::new(database_url.clone(), false).await;
    sqlx::query("UPDATE conversation_projection_outbox SET hints_json = $1 WHERE request_id = $2")
        .bind("{invalid hints")
        .bind(malformed.request_id.to_string())
        .execute(&malformed.state.db.pool)
        .await
        .unwrap();
    let unclaimed = Fixture::new(database_url.clone(), false).await;
    sqlx::query("UPDATE conversation_projection_outbox SET hints_json = $1 WHERE request_id = $2")
        .bind(
            serde_json::to_string(&ConversationHints {
                session_id: Some("unclaimed-declared-thread".into()),
                ..Default::default()
            })
            .unwrap(),
        )
        .bind(unclaimed.request_id.to_string())
        .execute(&unclaimed.state.db.pool)
        .await
        .unwrap();
    let unclaimed_before: (Option<String>, Option<i64>, i64, Option<String>, Option<i64>) =
        sqlx::query_as("SELECT lease_owner, lease_expires_at, attempts, terminal_lease_owner, terminal_lease_expires_at FROM conversation_projection_outbox WHERE request_id = $1")
            .bind(unclaimed.request_id.to_string()).fetch_one(&unclaimed.state.db.pool).await.unwrap();
    assert_eq!(unclaimed_before.2, 0);
    let fixture = Fixture::new(database_url, false).await;
    body_enrichment_preserves_relations(&fixture).await;
    let mut hints = ConversationHints {
        session_id: Some("declared-client-thread".into()),
        ..Default::default()
    };
    hints.labels.insert(
        "mtc_session_identity_source".into(),
        "header:thread-id".into(),
    );
    sqlx::query("UPDATE conversation_projection_outbox SET hints_json = $1 WHERE request_id = $2")
        .bind(serde_json::to_string(&hints).unwrap())
        .bind(fixture.request_id.to_string())
        .execute(&fixture.state.db.pool)
        .await
        .unwrap();
    let terminal_projected: i64 = sqlx::query_scalar(
        "SELECT projected_at FROM terminal_projection_outbox WHERE request_id = $1",
    )
    .bind(fixture.request_id.to_string())
    .fetch_one(&fixture.state.db.pool)
    .await
    .unwrap();
    sqlx::query("UPDATE terminal_projection_outbox SET projected_at = NULL WHERE request_id = $1")
        .bind(fixture.request_id.to_string())
        .execute(&fixture.state.db.pool)
        .await
        .unwrap();
    fixture
        .state
        .db
        .update_declared_conversation_identity_pages(None, None, 32)
        .await
        .unwrap();
    let absent: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM conversation_observations WHERE request_id = $1")
            .bind(fixture.request_id.to_string())
            .fetch_one(&fixture.state.db.pool)
            .await
            .unwrap();
    assert_eq!(absent, 0, "unprojected terminal cannot publish identity");
    let unclaimed_after: (Option<String>, Option<i64>, i64, Option<String>, Option<i64>) =
        sqlx::query_as("SELECT lease_owner, lease_expires_at, attempts, terminal_lease_owner, terminal_lease_expires_at FROM conversation_projection_outbox WHERE request_id = $1")
            .bind(unclaimed.request_id.to_string()).fetch_one(&unclaimed.state.db.pool).await.unwrap();
    assert_eq!(unclaimed_before, unclaimed_after);
    let unclaimed_visible: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM conversation_observations WHERE request_id = $1 AND explicit_session_id = $2")
        .bind(unclaimed.request_id.to_string()).bind("unclaimed-declared-thread").fetch_one(&unclaimed.state.db.pool).await.unwrap();
    assert_eq!(
        unclaimed_visible, 1,
        "metadata progresses before any body claim"
    );

    sqlx::query("UPDATE terminal_projection_outbox SET projected_at = $1 WHERE request_id = $2")
        .bind(terminal_projected)
        .bind(fixture.request_id.to_string())
        .execute(&fixture.state.db.pool)
        .await
        .unwrap();
    let malformed_pending: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM conversation_projection_outbox WHERE request_id = $1 AND projected_at IS NULL AND attempts = 0")
        .bind(malformed.request_id.to_string()).fetch_one(&fixture.state.db.pool).await.unwrap();
    assert_eq!(
        malformed_pending, 1,
        "bad metadata remains retryable without blocking the next identity"
    );

    let owner = fixture.claim().await;
    fixture
        .state
        .db
        .update_claimed_conversation_identity(Uuid::now_v7(), fixture.request_id)
        .await
        .unwrap();
    let before: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM conversation_observations WHERE request_id = $1")
            .bind(fixture.request_id.to_string())
            .fetch_one(&fixture.state.db.pool)
            .await
            .unwrap();
    assert_eq!(before, 0, "stale worker cannot publish identity");
    let lease_before: (Option<String>, Option<i64>, i64, Option<String>, Option<i64>) =
        sqlx::query_as("SELECT lease_owner, lease_expires_at, attempts, terminal_lease_owner, terminal_lease_expires_at FROM conversation_projection_outbox WHERE request_id = $1")
            .bind(fixture.request_id.to_string()).fetch_one(&fixture.state.db.pool).await.unwrap();
    // Metadata publication does not call body/archive IO or claim its lease.
    let cursor = fixture
        .state
        .db
        .update_declared_conversation_identity_pages(None, None, 32)
        .await
        .unwrap();
    assert_eq!(
        cursor.0.as_deref(),
        Some(fixture.request_id.to_string().as_str())
    );
    fixture
        .state
        .db
        .update_declared_conversation_identity_pages(None, None, 32)
        .await
        .unwrap();
    let lease_after: (Option<String>, Option<i64>, i64, Option<String>, Option<i64>) =
        sqlx::query_as("SELECT lease_owner, lease_expires_at, attempts, terminal_lease_owner, terminal_lease_expires_at FROM conversation_projection_outbox WHERE request_id = $1")
            .bind(fixture.request_id.to_string()).fetch_one(&fixture.state.db.pool).await.unwrap();
    assert_eq!(
        lease_before, lease_after,
        "identity cannot take or release the body lease"
    );
    let pending: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM conversation_projection_outbox WHERE request_id = $1 AND projected_at IS NULL AND statistics_outcome IS NULL")
        .bind(fixture.request_id.to_string()).fetch_one(&fixture.state.db.pool).await.unwrap();
    assert_eq!(pending, 1, "identity does not acknowledge body completion");
    assert!(
        !crate::worker::archive_session_body(&fixture.state, owner, fixture.request_id)
            .await
            .unwrap()
    );
    let row = sqlx::query("SELECT o.id, o.cluster_id, o.explicit_session_id, o.leaf_node_hash, r.conversation_cluster_id FROM conversation_observations o JOIN request_records r ON r.id = o.request_id WHERE o.request_id = $1")
        .bind(fixture.request_id.to_string()).fetch_one(&fixture.state.db.pool).await.unwrap();
    assert_eq!(
        row.get::<String, _>("explicit_session_id"),
        "declared-client-thread"
    );
    assert_eq!(
        row.get::<String, _>("cluster_id"),
        row.get::<String, _>("conversation_cluster_id")
    );
    assert!(
        row.get::<Option<String>, _>("leaf_node_hash").is_none(),
        "identity publication must not invent body content"
    );
    let scope = fixture
        .state
        .db
        .session_context_scope(
            None,
            Some(fixture.key.tenant_id),
            fixture.key.key_id,
            Uuid::parse_str(&row.get::<String, _>("cluster_id")).unwrap(),
            fixture.request_id,
        )
        .await
        .unwrap();
    assert!(matches!(
        fixture.state.db.session_dialogue_leaf(&scope).await,
        Err(AppError::SessionDialoguePending)
    ));
    // This fixture gives the key alias and tenant external ID the same UUID.
    let dialogue = || {
        let uri = format!(
            "/internal/v1/sessions/{}/requests/{}/dialogue?tenant_external_id={}&key_id={}",
            scope.session_id, scope.request_id, fixture.key.alias, fixture.key.key_id
        );
        crate::api::router_for_role(fixture.state.clone(), crate::config::RuntimeRole::All).oneshot(
            Request::get(uri)
                .header(
                    "authorization",
                    format!("Bearer {}", fixture.state.config.service_token),
                )
                .body(Body::empty())
                .unwrap(),
        )
    };
    let pending = dialogue().await.unwrap();
    assert_eq!(pending.status(), 409);
    assert_eq!(pending.headers()["retry-after"], "1");
    assert_eq!(pending.headers()["cache-control"], "private, no-store");
    let body = axum::body::to_bytes(pending.into_body(), 4096)
        .await
        .unwrap();
    let pending: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(pending["error"]["code"], "conflict");
    assert_eq!(pending["error"]["reason"], "session_dialogue_pending");
    assert_eq!(pending["error"]["retryable"], true);
    let filtered = fixture
        .state
        .db
        .source_history_list(&RequestListFilter {
            limit: 10,
            typed_ast: Some(crate::filter_ast::TypedFilterAst {
                conditions: vec![crate::filter_ast::TypedFilterCondition {
                    field: crate::filter_ast::TypedFilterField::ClientSessionId,
                    operator: crate::filter_ast::TypedFilterOperator::Equals,
                    value: crate::filter_ast::TypedFilterValue::Text(
                        "declared-client-thread".into(),
                    ),
                    upper: None,
                }],
                ..Default::default()
            }),
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(
        filtered
            .iter()
            .any(|request| request.request_id == fixture.request_id)
    );
    let observation = row.get::<String, _>("id");
    fixture.capture().await;
    assert!(response_archive_spool::process_one_for_test(&fixture.state).await);
    assert!(response_archive_spool::process_one_for_test(&fixture.state).await);
    fixture.assert_completed(true).await;
    let rows = sqlx::query(
        "SELECT id, leaf_node_hash FROM conversation_observations WHERE request_id = $1",
    )
    .bind(fixture.request_id.to_string())
    .fetch_all(&fixture.state.db.pool)
    .await
    .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].get::<String, _>("id"), observation);
    assert!(rows[0].get::<Option<String>, _>("leaf_node_hash").is_some());
    assert_eq!(
        fixture
            .state
            .db
            .session_dialogue_leaf(&scope)
            .await
            .unwrap(),
        rows[0].get::<Option<String>, _>("leaf_node_hash")
    );
    let ready = dialogue().await.unwrap();
    assert_eq!(ready.status(), 200);
    let body = axum::body::to_bytes(ready.into_body(), 65536)
        .await
        .unwrap();
    let ready: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(ready["request_id"], scope.request_id.to_string());
    assert_eq!(ready["session_id"], scope.session_id.to_string());
    assert_eq!(ready["turns"][0]["parts"][0]["text"], "archive question");
    let count: i64 = sqlx::query_scalar(
        "SELECT request_count FROM conversation_key_clusters WHERE cluster_id = $1",
    )
    .bind(row.get::<String, _>("cluster_id"))
    .fetch_one(&fixture.state.db.pool)
    .await
    .unwrap();
    assert_eq!(count, 1, "body completion must not count identity twice");
}

#[tokio::test]
async fn sqlite_declared_identity_is_readable_while_body_is_pending() {
    run_sqlite(declared_identity_before_body_contract).await;
}

#[tokio::test]
async fn postgres_declared_identity_is_readable_while_body_is_pending() {
    run_postgres(
        Some("identity regression requires CI PostgreSQL"),
        declared_identity_before_body_contract,
    )
    .await;
}

async fn seed_identity_page_task(fixture: &Fixture, id: Uuid, session: Option<&str>, ready: bool) {
    let hints = serde_json::to_string(&ConversationHints {
        session_id: session.map(str::to_owned),
        ..Default::default()
    })
    .unwrap();
    sqlx::query("INSERT INTO conversation_projection_outbox (request_id, tenant_id, key_id, principal_id, request_json, hints_json, observed_at, key_snapshot_json, semantic_snapshot_json, lease_owner, lease_expires_at) SELECT $1, tenant_id, key_id, principal_id, '{}', $2, observed_at, key_snapshot_json, semantic_snapshot_json, 'terminal-v118', 9223372036854775807 FROM conversation_projection_outbox WHERE request_id = $3")
        .bind(id.to_string()).bind(hints).bind(fixture.request_id.to_string()).execute(&fixture.state.db.pool).await.unwrap();
    sqlx::query("INSERT INTO terminal_projection_outbox (request_id, reservation_id, tenant_id, key_id, account_id, created_at, completed_at, model, protocol, status_code, error_code, upstream_account_id, model_route_id, duration_ms, input_tokens, output_tokens, cached_input_tokens, cache_write_tokens, generation_units, billing_unit, service_tier, currency, cost_micros, usage_basis, session_id, response_object, projected_at) SELECT $1, $2, tenant_id, key_id, account_id, created_at, completed_at, model, protocol, status_code, error_code, upstream_account_id, model_route_id, duration_ms, input_tokens, output_tokens, cached_input_tokens, cache_write_tokens, generation_units, billing_unit, service_tier, currency, cost_micros, usage_basis, session_id, response_object, $3 FROM terminal_projection_outbox WHERE request_id = $4")
        .bind(id.to_string()).bind(Uuid::now_v7().to_string()).bind(ready.then_some(1_i64)).bind(fixture.request_id.to_string()).execute(&fixture.state.db.pool).await.unwrap();
}

async fn identity_page_scheduler_contract(database_url: String) {
    let fixture = Fixture::new(database_url, false).await;
    let db = &fixture.state.db;
    let base = 0x00000000000070008000000000000000_u128;
    let id = |offset: u128| Uuid::from_u128(base + offset);
    for index in 0..64_u128 {
        seed_identity_page_task(&fixture, id(index * 2), None, true).await;
    }
    let ready_later = id(64);
    sqlx::query("UPDATE conversation_projection_outbox SET hints_json = $1 WHERE request_id = $2")
        .bind(
            serde_json::to_string(&ConversationHints {
                session_id: Some("later-ready".into()),
                ..Default::default()
            })
            .unwrap(),
        )
        .bind(ready_later.to_string())
        .execute(&db.pool)
        .await
        .unwrap();
    sqlx::query("UPDATE terminal_projection_outbox SET projected_at = NULL WHERE request_id = $1")
        .bind(ready_later.to_string())
        .execute(&db.pool)
        .await
        .unwrap();
    sqlx::query(
        "UPDATE conversation_projection_outbox SET hints_json = '{invalid' WHERE request_id = $1",
    )
    .bind(id(100).to_string())
    .execute(&db.pool)
    .await
    .unwrap();
    sqlx::query("UPDATE conversation_projection_outbox SET hints_json = $1 WHERE request_id = $2")
        .bind(
            serde_json::to_string(&ConversationHints {
                session_id: Some("latest-ready".into()),
                ..Default::default()
            })
            .unwrap(),
        )
        .bind(fixture.request_id.to_string())
        .execute(&db.pool)
        .await
        .unwrap();
    let mut cursor = db
        .update_declared_conversation_identity_pages(None, None, 8)
        .await
        .unwrap();
    let count = |request: Uuid| async move {
        sqlx::query_scalar::<_, i64>(
            "SELECT COUNT(*) FROM conversation_observations WHERE request_id = $1",
        )
        .bind(request.to_string())
        .fetch_one(&db.pool)
        .await
        .unwrap()
    };
    assert_eq!(
        count(fixture.request_id).await,
        1,
        "cold startup must publish the latest identity ahead of old ineligible pages"
    );
    let live = id(u128::MAX - base - 1);
    seed_identity_page_task(&fixture, live, Some("new-live"), true).await;
    let previous_history = cursor.1.clone();
    cursor = db
        .update_declared_conversation_identity_pages(cursor.0.as_deref(), cursor.1.as_deref(), 8)
        .await
        .unwrap();
    assert_eq!(
        count(live).await,
        1,
        "live lane must advance while history remains"
    );
    assert!(
        cursor.1 < previous_history,
        "an ineligible history page must advance"
    );
    // Arrives behind the history cursor: only a later wrap can discover it.
    let late = id(125);
    seed_identity_page_task(&fixture, late, Some("late-insert"), true).await;
    for _ in 0..10 {
        cursor = db
            .update_declared_conversation_identity_pages(
                cursor.0.as_deref(),
                cursor.1.as_deref(),
                8,
            )
            .await
            .unwrap();
    }
    assert_eq!(count(ready_later).await, 0);
    sqlx::query("UPDATE terminal_projection_outbox SET projected_at = 1 WHERE request_id = $1")
        .bind(ready_later.to_string())
        .execute(&db.pool)
        .await
        .unwrap();
    for _ in 0..80 {
        cursor = db
            .update_declared_conversation_identity_pages(
                cursor.0.as_deref(),
                cursor.1.as_deref(),
                8,
            )
            .await
            .unwrap();
    }
    assert_eq!(count(late).await, 1, "history wrap must revisit late IDs");
    assert_eq!(
        count(ready_later).await,
        1,
        "later readiness must be retried without changing its body lease"
    );
    assert_eq!(count(id(100)).await, 0, "bad metadata remains isolated");
    // No subsequent live insert moves the watermark past this receipt.
    let last = Uuid::from_u128(u128::MAX);
    seed_identity_page_task(&fixture, last, Some("last-ready"), false).await;
    cursor = db
        .update_declared_conversation_identity_pages(cursor.0.as_deref(), cursor.1.as_deref(), 1)
        .await
        .unwrap();
    assert_eq!(count(last).await, 0);
    sqlx::query("UPDATE terminal_projection_outbox SET projected_at = 1 WHERE request_id = $1")
        .bind(last.to_string())
        .execute(&db.pool)
        .await
        .unwrap();
    for _ in 0..80 {
        cursor = db
            .update_declared_conversation_identity_pages(
                cursor.0.as_deref(),
                cursor.1.as_deref(),
                1,
            )
            .await
            .unwrap();
    }
    assert_eq!(count(last).await, 1, "wrap must include the live watermark");
    let unchanged: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM conversation_projection_outbox WHERE attempts <> 0 OR lease_owner <> 'terminal-v118' OR lease_expires_at <> 9223372036854775807 OR projected_at IS NOT NULL OR terminal_lease_owner IS NOT NULL OR terminal_lease_expires_at IS NOT NULL")
        .fetch_one(&db.pool).await.unwrap();
    assert_eq!(
        unchanged, 0,
        "metadata scheduling cannot consume body ownership"
    );
    assert_eq!(count(fixture.request_id).await, 1);
    assert_eq!(count(live).await, 1);
    sqlx::query("UPDATE conversation_projection_outbox SET projected_at = observed_at WHERE request_id = $1")
        .bind(last.to_string()).execute(&db.pool).await.unwrap();
    let newest = db
        .update_declared_conversation_identity_pages(None, None, 1)
        .await
        .unwrap();
    assert_eq!(
        newest.0,
        Some(live.to_string()),
        "completed requests must not consume the live page"
    );
}

#[tokio::test]
async fn sqlite_identity_scheduler_bounds_pages_and_revisits_delayed_evidence() {
    run_sqlite(identity_page_scheduler_contract).await;
}

#[tokio::test]
async fn postgres_identity_scheduler_bounds_pages_and_revisits_delayed_evidence() {
    run_postgres(
        Some("identity scheduler regression requires CI PostgreSQL"),
        identity_page_scheduler_contract,
    )
    .await;
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ArchiveBeforeTerminal {
    Pending,
    SourcePutOnly,
    SourceRegistered,
    LostSourceWithJournal,
    Bound,
    UnownedResponse,
}

impl Fixture {
    async fn block_source_write(
        &self,
        state: &'static str,
    ) -> Option<crate::db::request_connection::RequestConnection> {
        let db = &self.state.db;
        if matches!(db.backend, DatabaseBackend::Sqlite) {
            return Some(db.hold_gateway_archive_connection_for_test().await);
        }
        // PostgreSQL queues pool waiters without failing the transaction. In
        // this isolated database, reject only this request's next spool write.
        // NOT VALID leaves the committed capturing row intact. PostgreSQL
        // checks the proposed INSERT before ON CONFLICT, including heartbeats.
        assert!(matches!(state, "bound" | "capturing"));
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "ALTER TABLE request_archive_spools ADD CONSTRAINT source_write_outage
             CHECK (request_id <> '{}' OR state <> '{state}') NOT VALID",
            self.request_id
        )))
        .execute(&db.pool)
        .await
        .unwrap();
        None
    }

    async fn resume_source_writes(
        &self,
        held: Option<crate::db::request_connection::RequestConnection>,
    ) {
        if matches!(self.state.db.backend, DatabaseBackend::PostgreSql) {
            sqlx::query("ALTER TABLE request_archive_spools DROP CONSTRAINT source_write_outage")
                .execute(&self.state.db.pool)
                .await
                .unwrap();
        }
        drop(held);
    }

    async fn wait_for_source_write_failure(
        &self,
        baseline: u64,
    ) -> Result<(), tokio::time::error::Elapsed> {
        use std::time::Duration;
        tokio::time::timeout(Duration::from_secs(5), async {
            while self.state.db.request_source_write_failures_for_test() <= baseline {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
    }

    async fn source_capturing(db: &Database, request_id: Uuid) -> bool {
        let capturing: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM request_archive_spools WHERE request_id = $1 AND state = 'capturing'",
        )
        .bind(request_id.to_string())
        .fetch_one(&db.pool)
        .await
        .unwrap();
        capturing == 1
    }

    async fn with_paused_source(
        database_url: String,
        admission: crate::gateway_body::request_spool::RequestSpoolAdmission,
    ) -> Self {
        Self::new_with_source_order(
            database_url,
            true,
            Some("openai"),
            Some(admission),
            ArchiveBeforeTerminal::SourceRegistered,
            true,
        )
        .await
    }

    async fn new(database_url: String, inline_request: bool) -> Self {
        Self::new_with_protocol(database_url, inline_request, None).await
    }

    async fn new_with_protocol(
        database_url: String,
        inline_request: bool,
        protocol: Option<&str>,
    ) -> Self {
        Self::new_with_source(database_url, inline_request, protocol, None).await
    }

    async fn new_with_source(
        database_url: String,
        inline_request: bool,
        protocol: Option<&str>,
        admission: Option<crate::gateway_body::request_spool::RequestSpoolAdmission>,
    ) -> Self {
        Self::new_with_source_order(
            database_url,
            inline_request,
            protocol,
            admission,
            ArchiveBeforeTerminal::Pending,
            true,
        )
        .await
    }

    async fn new_with_source_order(
        database_url: String,
        inline_request: bool,
        protocol: Option<&str>,
        admission: Option<crate::gateway_body::request_spool::RequestSpoolAdmission>,
        archive_before_terminal: ArchiveBeforeTerminal,
        project_terminal: bool,
    ) -> Self {
        Self::new_with_config(
            Config::for_test(database_url),
            inline_request,
            protocol,
            admission,
            archive_before_terminal,
            project_terminal,
        )
        .await
    }

    async fn new_with_config(
        mut config: Config,
        inline_request: bool,
        protocol: Option<&str>,
        admission: Option<crate::gateway_body::request_spool::RequestSpoolAdmission>,
        archive_before_terminal: ArchiveBeforeTerminal,
        project_terminal: bool,
    ) -> Self {
        let journal = archive_before_terminal == ArchiveBeforeTerminal::LostSourceWithJournal;
        if journal {
            config.terminal_stats_write_enabled = true;
        }
        let mut state = AppState::initialize(config).await.unwrap();
        if let Some(admission) = admission {
            state.responses_request_spool = admission;
        }
        let unique = Uuid::now_v7().to_string();
        let pepper = state.config.key_pepper.as_bytes();
        let issued = state
            .db
            .create_key(
                CreateKeyInput {
                    tenant_external_id: unique.clone(),
                    principal_external_id: "member".into(),
                    alias: unique.clone(),
                    currency: "USD".into(),
                    policy: KeyPolicy::default(),
                    initial_balance: Decimal::TEN,
                    idempotency_key: None,
                },
                pepper,
            )
            .await
            .unwrap();
        let key = state
            .db
            .authenticate_key(&issued.key, pepper)
            .await
            .unwrap();
        let price = state
            .db
            .upsert_model_price(&unique, "USD", Decimal::ONE, Decimal::ONE)
            .await
            .unwrap();
        let request_id = Uuid::now_v7();
        let memory = state.proxy_memory_budget.reservation();
        let source = if protocol.is_some() {
            let body = match protocol {
                Some("openai-responses") => Bytes::from_static(br#"{"input":[{"role":"user","content":[{"type":"input_text","text":"archive question"}]}],"provider_secret_field":"kept only in original object"}"#),
                _ => Bytes::from_static(br#"{"messages":[{"role":"user","content":"archive question"}],"provider_secret_field":"kept only in original object"}"#),
            };
            Some(std::sync::Arc::new(
                state
                    .responses_request_spool
                    .capture_with_memory(
                        axum::body::Body::from(body.clone()),
                        body.len(),
                        Some(body.len()),
                        Some(&memory),
                        0,
                        Some(&request_id.to_string()),
                    )
                    .await
                    .unwrap(),
            ))
        } else {
            None
        };
        let request_locator = source
            .as_ref()
            .and_then(|source| source.object_locator())
            .map(str::to_owned)
            .unwrap_or_else(|| format!("gap://{request_id}/request"));
        let put_only = archive_before_terminal == ArchiveBeforeTerminal::SourcePutOnly;
        let response_locator = if source.is_some() && !put_only {
            let object = state.archive.put_tenant_content(
                key.tenant_id,
                Bytes::from_static(br#"{"choices":[{"message":{"role":"assistant","content":"archive assistant answer"},"finish_reason":"stop"}]}"#),
            ).await.unwrap();
            state
                .archive
                .publish_raw_capture(key.tenant_id, request_id, "response", &object)
                .await
                .unwrap();
            object.object_locator
        } else {
            format!("gap://{request_id}/response")
        };
        let input = StartProxyRequest {
            request_id,
            key: &key,
            price: &price,
            input_token_ceiling: 10,
            output_token_ceiling: 10,
            protocol: protocol.unwrap_or("openai"),
            model: &unique,
            request_object: &request_locator,
            upstream_account_id: None,
            model_route_id: None,
        };
        let mut initial_owner = None;
        let register_source =
            journal || archive_before_terminal == ArchiveBeforeTerminal::SourceRegistered;
        let reservation = if put_only {
            // Real gateway admission owns the locator, but no SQL completion
            // task is attached to the independently uploaded source.
            state
                .db
                .start_proxy_forwarding_admission(
                    input,
                    None,
                    Some(10),
                    crate::db::AdmissionOwner::Initialize(None),
                )
                .await
                .unwrap()
                .reservation
        } else if let Some(source) = source.as_ref() {
            if register_source {
                // Open the lazy archive connection before the writer's first attempt.
                drop(state.db.hold_gateway_archive_connection_for_test().await);
            }
            let admitted = state
                .db
                .start_proxy_request_with_source(
                    input,
                    source,
                    None,
                    Some(10),
                    crate::db::AdmissionOwner::Initialize(None),
                )
                .await
                .unwrap();
            initial_owner = admitted.initial_owner;
            admitted.reservation
        } else {
            state.db.start_proxy_request(input).await.unwrap()
        };
        let identity = ArchiveSpoolIdentity {
            request_id,
            tenant_id: key.tenant_id,
            reservation_id: reservation.id,
        };
        if register_source {
            // The first SQLite BEGIN must not race the fixture's terminal writes:
            // one busy retry already backs off for at least the entire assertion window.
            use std::time::Duration;
            tokio::time::timeout(Duration::from_secs(5), async {
                while !Self::source_capturing(&state.db, request_id).await {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("the admitted source must register before its metadata outage");
        } else if archive_before_terminal == ArchiveBeforeTerminal::Bound {
            for (purpose, body) in archive_bodies() {
                assert!(
                    response_archive_spool::capture_buffered(&state, identity, purpose, body).await
                );
            }
            assert!(response_archive_spool::process_one_for_test(&state).await);
            assert!(response_archive_spool::process_one_for_test(&state).await);
        } else if archive_before_terminal == ArchiveBeforeTerminal::UnownedResponse {
            sqlx::query(
                "UPDATE request_records SET response_object = 'inline-json:{}' WHERE id = $1",
            )
            .bind(request_id.to_string())
            .execute(&state.db.pool)
            .await
            .unwrap();
        }
        let request = if inline_request {
            serde_json::json!({"messages": [{"role": "user", "content": "archive question"}]})
        } else {
            serde_json::json!({})
        };
        let hints = ConversationHints::default();
        let mut finish = FinishProxyRequest {
            terminal_cause: None,
            usage_basis: None,
            first_output_ms: None,
            generation_duration_ms: None,
            request_id,
            tenant_id: key.tenant_id,
            reservation: &reservation,
            input_token_ceiling: 10,
            output_token_ceiling: 10,
            requested_service_tier: None,
            status_code: 200,
            duration_ms: 10,
            usage: TokenUsage {
                input_tokens: 1,
                output_tokens: 1,
                ..TokenUsage::default()
            },
            error_code: None,
            response_object: &response_locator,
            routing_session_id: None,
            routing_terminal_observed_at: None,
            conversation: Some(ProxyConversationInput {
                key: &key,
                request_json: &request,
                hints: &hints,
                client_name: None,
                upstream_response_id: None,
            }),
        };
        if journal {
            use crate::proxy_lifecycle::pending_terminal::{OwnedConversation, Snapshot};
            let owner = initial_owner.unwrap().0;
            let claim = Box::pin(
                state
                    .db
                    .claim_pending_proxy_settlement(&owner, 10, 10, None),
            )
            .await
            .unwrap();
            finish.usage_basis = Some(crate::model::RequestUsageBasis::ProviderReported);
            let seed = OwnedConversation::capture(finish.conversation.take().unwrap());
            let snapshot = Snapshot::capture(
                finish,
                ProxyRequestUpstreamAttribution::KeepSelected,
                None,
                false,
                "buffered_response_ready",
            );
            state.pending_terminals.register_claim(claim, true);
            let id =
                state
                    .pending_terminals
                    .submit_with_preparation(snapshot, (), Some(seed), async { None });
            tokio::time::timeout(std::time::Duration::from_secs(5), async {
                loop {
                    // The first durable receipt may predate the financial ACK.
                    // Let its replacement finish before simulating source loss:
                    // retirement must not race the publisher's local cache write.
                    if state.pending_terminals.settled_awaiting_source_for_test(id)
                        && sqlx::query(
                            "SELECT 1 FROM pending_proxy_settlements p
                            JOIN conversation_projection_outbox o ON o.request_id=p.request_id
                            WHERE p.request_id=$1 AND p.receipt_id=$2 AND p.state='applied'",
                        )
                        .bind(request_id.to_string())
                        .bind(id.to_string())
                        .fetch_optional(&state.db.pool)
                        .await
                        .unwrap()
                        .is_some()
                    {
                        break;
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("live journal owns the missing original after settlement");
        } else {
            state
                .db
                .finish_proxy_request_deferred(finish)
                .await
                .unwrap();
        }
        if project_terminal {
            // Request-source metadata is published independently and can enqueue
            // archive events after finish returns. Drive the same ordered event
            // publisher and fresh lease acquisition as the worker; a legitimate
            // archive deferral is not a completed archive.
            tokio::time::timeout(std::time::Duration::from_secs(5), async {
                loop {
                    state.db.publish_pending_proxy_started_events().await.unwrap();
                    let terminal_owner = Uuid::now_v7();
                    assert!(
                        state
                            .db
                            .claim_terminal_stats_write_tasks(terminal_owner, 32)
                            .await
                            .unwrap()
                            .contains(&request_id)
                    );
                    if state
                        .db
                        .write_claimed_terminal_stats_task(terminal_owner, request_id)
                        .await
                        .unwrap()
                    {
                        break;
                    }
                    let released: i64 = sqlx::query_scalar(
                        "SELECT COUNT(*) FROM terminal_projection_outbox WHERE request_id=$1 AND projected_at IS NULL AND lease_owner IS NULL AND lease_expires_at IS NULL",
                    )
                    .bind(request_id.to_string())
                    .fetch_one(&state.db.pool)
                    .await
                    .unwrap();
                    assert_eq!(released, 1, "deferred archive must release its lease");
                    // Give the source writer a turn before another publish/claim cycle.
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("the real ordered publisher must complete terminal statistics write");
        }
        Self {
            state,
            key,
            request_id,
            identity,
            source,
        }
    }

    async fn claim(&self) -> Uuid {
        sqlx::query("UPDATE conversation_projection_outbox SET terminal_lease_expires_at = 0 WHERE request_id = $1")
            .bind(self.request_id.to_string()).execute(&self.state.db.pool).await.unwrap();
        self.claim_ready().await
    }

    async fn claim_ready(&self) -> Uuid {
        let owner = Uuid::now_v7();
        assert!(
            self.state
                .db
                .claim_conversation_archive_tasks(owner, 32)
                .await
                .unwrap()
                .iter()
                .any(|task| task.request_id == self.request_id)
        );
        owner
    }

    async fn assert_deferred(&self) -> Uuid {
        let owner = self.claim().await;
        let started_at = unix_millis();
        assert!(
            !crate::worker::archive_session_body(&self.state, owner, self.request_id)
                .await
                .unwrap()
        );
        let row = sqlx::query("SELECT lease_owner, lease_expires_at, terminal_lease_owner, terminal_lease_expires_at, projected_at, statistics_outcome, attempts FROM conversation_projection_outbox WHERE request_id = $1")
            .bind(self.request_id.to_string()).fetch_one(&self.state.db.pool).await.unwrap();
        assert_eq!(row.get::<String, _>("lease_owner"), "terminal-v118");
        assert_eq!(row.get::<i64, _>("lease_expires_at"), i64::MAX);
        assert!(
            row.get::<Option<String>, _>("terminal_lease_owner")
                .is_none()
        );
        // Repeated readiness deferrals follow the bounded retry contract from
        // PR824; they do not reset every retry to the first-attempt delay.
        let retry_delay = match row.get::<i64, _>("attempts") {
            0 | 1 => 5_000,
            2 => 10_000,
            3 => 20_000,
            4 => 40_000,
            5 => 80_000,
            6 => 160_000,
            _ => 300_000,
        };
        let deadline = row.get::<i64, _>("terminal_lease_expires_at");
        assert!(deadline >= started_at + retry_delay);
        assert!(deadline <= unix_millis() + retry_delay);
        assert!(row.get::<Option<i64>, _>("projected_at").is_none());
        assert_ne!(
            row.get::<Option<String>, _>("statistics_outcome")
                .as_deref(),
            Some("session_body")
        );
        let observations: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM conversation_observations WHERE request_id = $1",
        )
        .bind(self.request_id.to_string())
        .fetch_one(&self.state.db.pool)
        .await
        .unwrap();
        assert_eq!(observations, 0);
        assert!(
            self.state
                .db
                .claim_conversation_archive_tasks(Uuid::now_v7(), 32)
                .await
                .unwrap()
                .is_empty()
        );
        owner
    }

    async fn reconnect_worker(&mut self, database_url: &str) {
        let db = Database::connect_with_max(database_url, 4)
            .await
            .unwrap()
            .with_archive(self.state.archive.clone());
        db.verify_startup_capabilities(crate::db::capability::CapabilityRole::Worker)
            .await
            .unwrap();
        self.state.db = db;
    }

    async fn capture(&self) {
        self.capture_bodies(archive_bodies()).await;
    }

    async fn capture_bodies(
        &self,
        bodies: impl IntoIterator<Item = (BufferedArchivePurpose, Bytes)>,
    ) {
        for (purpose, body) in bodies {
            let archive = BufferedArchive::new(
                self.identity,
                purpose,
                &body,
                self.state.config.key_pepper.as_bytes(),
                self.state.config.archive_spool_compression_enabled,
            )
            .unwrap();
            let mut transaction = self.state.db.begin_write_transaction().await.unwrap();
            assert!(
                self.state
                    .db
                    .capture_buffered_archive_body_in_transaction(
                        &mut transaction,
                        unix_millis(),
                        &archive,
                        None,
                    )
                    .await
                    .unwrap()
            );
            transaction.commit().await.unwrap();
        }
    }

    async fn assert_completed(&self, assistant: bool) {
        let owner = self.claim().await;
        self.assert_completed_by(owner, assistant).await;
    }

    async fn projected_event_ids(&self) -> Vec<String> {
        sqlx::query_scalar("SELECT event_id FROM request_events WHERE request_id = $1 AND event_kind = 'projected' ORDER BY event_id")
            .bind(self.request_id.to_string())
            .fetch_all(&self.state.db.pool)
            .await
            .unwrap()
    }

    async fn assert_completed_by(&self, owner: Uuid, assistant: bool) {
        // Fixture setup has applied finance. It uses the same event kind as
        // semantic archive, so distinguish the two at their commit boundary.
        let financial_outcome: String = sqlx::query_scalar(
            "SELECT statistics_outcome FROM terminal_projection_outbox WHERE request_id = $1 AND projected_at IS NOT NULL",
        )
        .bind(self.request_id.to_string())
        .fetch_one(&self.state.db.pool)
        .await
        .unwrap();
        assert_eq!(financial_outcome, "applied");
        let financial_events = self.projected_event_ids().await;
        assert_eq!(financial_events.len(), 1, "finance must publish once");
        assert!(
            crate::worker::archive_session_body(&self.state, owner, self.request_id)
                .await
                .unwrap()
        );
        let completed_events = self.projected_event_ids().await;
        assert_eq!(
            completed_events.len(),
            financial_events.len() + 1,
            "semantic archive must publish one new event"
        );
        assert!(completed_events.contains(&financial_events[0]));
        assert!(
            !crate::worker::archive_session_body(&self.state, owner, self.request_id)
                .await
                .unwrap()
        );
        let leaf: String = sqlx::query_scalar(
            "SELECT leaf_node_hash FROM conversation_observations WHERE request_id = $1",
        )
        .bind(self.request_id.to_string())
        .fetch_one(&self.state.db.pool)
        .await
        .unwrap();
        let turns = self
            .state
            .db
            .export_training_dialogue(self.identity.tenant_id, &leaf)
            .await
            .unwrap();
        let encoded = turns
            .iter()
            .flat_map(|turn| &turn.parts)
            .map(serde_json::Value::to_string)
            .collect::<Vec<_>>()
            .join("\n");
        assert!(encoded.contains("archive question"), "{encoded}");
        assert_eq!(
            encoded.contains("archive assistant answer"),
            assistant,
            "{encoded}"
        );
        assert_eq!(
            self.projected_event_ids().await,
            completed_events,
            "replaying semantic archive must preserve the event identities"
        );
    }
}

async fn pending_archive_wake_contract(database_url: String) {
    for bind_before_defer in [true, false] {
        let fixture = Fixture::new(database_url.clone(), false).await;
        let owner = fixture.claim_ready().await;
        let pending = fixture
            .state
            .db
            .session_body_locators(fixture.request_id)
            .await
            .unwrap();
        assert!(pending.pending);
        fixture.capture().await;
        if bind_before_defer {
            // The worker already read pending; both bind wakes now encounter
            // its active claim and must leave that claim intact.
            assert!(response_archive_spool::process_one_for_test(&fixture.state).await);
            assert!(response_archive_spool::process_one_for_test(&fixture.state).await);
            let stored_owner: String = sqlx::query_scalar(
                "SELECT terminal_lease_owner FROM conversation_projection_outbox WHERE request_id = $1",
            )
            .bind(fixture.request_id.to_string())
            .fetch_one(&fixture.state.db.pool)
            .await
            .unwrap();
            assert_eq!(stored_owner, owner.to_string());
            fixture
                .state
                .db
                .defer_pending_session_body_archive(owner, fixture.request_id)
                .await
                .unwrap();
        } else {
            let before = unix_millis();
            assert!(
                !crate::worker::archive_session_body(&fixture.state, owner, fixture.request_id)
                    .await
                    .unwrap()
            );
            let row = sqlx::query("SELECT lease_owner, lease_expires_at, terminal_lease_owner, terminal_lease_expires_at FROM conversation_projection_outbox WHERE request_id = $1")
                .bind(fixture.request_id.to_string()).fetch_one(&fixture.state.db.pool).await.unwrap();
            assert_eq!(row.get::<String, _>("lease_owner"), "terminal-v118");
            assert_eq!(row.get::<i64, _>("lease_expires_at"), i64::MAX);
            assert!(
                row.get::<Option<String>, _>("terminal_lease_owner")
                    .is_none()
            );
            let expires_at = row.get::<i64, _>("terminal_lease_expires_at");
            assert!(expires_at >= before + 5000);
            assert!(expires_at <= unix_millis() + 5000);
            assert!(
                fixture
                    .state
                    .db
                    .claim_conversation_archive_tasks(Uuid::now_v7(), 32)
                    .await
                    .unwrap()
                    .is_empty(),
                "still-pending archives must retain their retry backoff"
            );
            assert!(response_archive_spool::process_one_for_test(&fixture.state).await);
            assert!(response_archive_spool::process_one_for_test(&fixture.state).await);
        }
        assert!(
            !fixture
                .state
                .db
                .session_body_locators(fixture.request_id)
                .await
                .unwrap()
                .pending
        );
        let row = sqlx::query("SELECT lease_owner, lease_expires_at, terminal_lease_owner, terminal_lease_expires_at FROM conversation_projection_outbox WHERE request_id = $1")
            .bind(fixture.request_id.to_string()).fetch_one(&fixture.state.db.pool).await.unwrap();
        assert_eq!(row.get::<String, _>("lease_owner"), "terminal-v118");
        assert_eq!(row.get::<i64, _>("lease_expires_at"), i64::MAX);
        assert!(
            row.get::<Option<String>, _>("terminal_lease_owner")
                .is_none()
        );
        assert!(
            row.get::<Option<i64>, _>("terminal_lease_expires_at")
                .is_none()
        );
        // Neither claim_ready nor assert_completed_by changes lease deadlines:
        // reclaim must succeed immediately after the real archive binds.
        let replacement = fixture.claim_ready().await;
        let expires_at: i64 = sqlx::query_scalar(
            "SELECT terminal_lease_expires_at FROM conversation_projection_outbox WHERE request_id = $1",
        )
        .bind(fixture.request_id.to_string())
        .fetch_one(&fixture.state.db.pool)
        .await
        .unwrap();
        fixture
            .state
            .db
            .defer_pending_session_body_archive(owner, fixture.request_id)
            .await
            .unwrap();
        let row = sqlx::query("SELECT terminal_lease_owner, terminal_lease_expires_at FROM conversation_projection_outbox WHERE request_id = $1")
            .bind(fixture.request_id.to_string()).fetch_one(&fixture.state.db.pool).await.unwrap();
        assert_eq!(
            row.get::<String, _>("terminal_lease_owner"),
            replacement.to_string()
        );
        assert_eq!(row.get::<i64, _>("terminal_lease_expires_at"), expires_at);
        fixture.assert_completed_by(replacement, true).await;
        let receipts: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM conversation_projection_outbox WHERE request_id = $1 AND projected_at IS NOT NULL AND statistics_outcome = 'session_body' AND COALESCE(semantic_payload_snapshot_json, semantic_snapshot_json) IS NOT NULL")
            .bind(fixture.request_id.to_string()).fetch_one(&fixture.state.db.pool).await.unwrap();
        assert_eq!(receipts, 1);
        let observations: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM conversation_observations WHERE request_id = $1",
        )
        .bind(fixture.request_id.to_string())
        .fetch_one(&fixture.state.db.pool)
        .await
        .unwrap();
        assert_eq!(observations, 1);
    }
}

#[tokio::test]
async fn sqlite_pending_archive_defer_preserves_bind_wakes_and_claim_ownership() {
    run_sqlite(pending_archive_wake_contract).await;
}

#[tokio::test]
async fn postgres_pending_archive_defer_preserves_bind_wakes_and_claim_ownership() {
    run_postgres(
        Some("pending archive wake PostgreSQL regression must not silently skip"),
        pending_archive_wake_contract,
    )
    .await;
}

async fn readiness_contract(database_url: String) {
    let fixture = Fixture::new(database_url, false).await;
    let stale_owner = fixture.assert_deferred().await;
    let replacement = fixture.claim().await;
    fixture
        .state
        .db
        .defer_session_body_archive(stale_owner, fixture.request_id)
        .await
        .unwrap();
    let stored_owner: String = sqlx::query_scalar(
        "SELECT terminal_lease_owner FROM conversation_projection_outbox WHERE request_id = $1",
    )
    .bind(fixture.request_id.to_string())
    .fetch_one(&fixture.state.db.pool)
    .await
    .unwrap();
    assert_eq!(stored_owner, replacement.to_string());
    assert!(
        !crate::worker::archive_session_body(&fixture.state, replacement, fixture.request_id)
            .await
            .unwrap()
    );
    fixture.capture().await;
    fixture.assert_deferred().await;
    for state in ["capturing", "uploading"] {
        sqlx::query("UPDATE response_archive_spools SET state = $1, attempts = 10, lease_expires_at = $2 WHERE request_id = $3")
            .bind(state).bind(unix_millis() + 60_000).bind(fixture.request_id.to_string())
            .execute(&fixture.state.db.pool).await.unwrap();
        fixture.assert_deferred().await;
    }
    sqlx::query("UPDATE response_archive_spools SET state = 'pending', attempts = 0, lease_expires_at = NULL WHERE request_id = $1")
        .bind(fixture.request_id.to_string()).execute(&fixture.state.db.pool).await.unwrap();
    assert!(response_archive_spool::process_one_for_test(&fixture.state).await);
    fixture.assert_deferred().await;
    assert!(response_archive_spool::process_one_for_test(&fixture.state).await);
    fixture.assert_completed(true).await;
}

#[tokio::test]
async fn sqlite_busy_archive_yields_only_its_own_unfinished_claim() {
    let (_directory, url) = sqlite_database().await;
    let fixture = Fixture::new_with_source_order(
        url.clone(),
        false,
        None,
        None,
        ArchiveBeforeTerminal::Bound,
        true,
    )
    .await;
    let db = &fixture.state.db;
    let id = fixture.request_id;
    let owner = fixture.claim_ready().await;
    let contender = Database::connect_with_max(&url, 1).await.unwrap();
    sqlx::query("PRAGMA busy_timeout = 0")
        .execute(&contender.pool)
        .await
        .unwrap();
    let writer = db.begin_write_transaction().await.unwrap();
    assert!(
        contender
            .ensure_session_body_claim(owner, id)
            .await
            .unwrap()
    );
    let error = contender
        .heartbeat_session_body_archive(owner, id, Database::ARCHIVE_HEARTBEAT_INTERVAL)
        .await
        .unwrap_err();
    writer.rollback().await.unwrap();

    let start = unix_millis();
    fixture
        .state
        .persistence_db
        .defer_transient_archive_failure(db, owner, id, &error)
        .await
        .unwrap();
    assert_short_archive_retry(&fixture, owner, &error, start).await;
}

async fn assert_short_archive_retry(fixture: &Fixture, owner: Uuid, error: &AppError, start: i64) {
    let db = &fixture.state.db;
    let id = fixture.request_id;
    let until: i64 = sqlx::query_scalar(
        "SELECT terminal_lease_expires_at FROM conversation_projection_outbox
         WHERE request_id=$1 AND projected_at IS NULL AND attempts=1
           AND lease_owner='terminal-v118' AND terminal_lease_owner IS NULL",
    )
    .bind(id.to_string())
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert!((start + 1000..=unix_millis() + 2000).contains(&until));
    let replacement = fixture.claim().await;
    fixture
        .state
        .persistence_db
        .defer_transient_archive_failure(db, owner, id, error)
        .await
        .unwrap();
    fixture.assert_completed_by(replacement, true).await;
    fixture
        .state
        .persistence_db
        .defer_transient_archive_failure(db, replacement, id, error)
        .await
        .unwrap();
    let completed: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM conversation_projection_outbox WHERE request_id=$1
         AND projected_at IS NOT NULL AND statistics_outcome='session_body'
         AND terminal_lease_owner IS NULL AND terminal_lease_expires_at IS NULL",
    )
    .bind(id.to_string())
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(completed, 1);
}

async fn transient_archive_read_contract(url: String) {
    let fixture =
        Fixture::new_with_source_order(url, false, None, None, ArchiveBeforeTerminal::Bound, true)
            .await;
    let db = &fixture.state.db;
    let id = fixture.request_id;
    let owner = fixture.claim_ready().await;
    let denied = AppError::from(object_store::Error::PermissionDenied {
        path: "test".into(),
        source: Box::new(std::io::Error::other("denied")),
    });
    fixture
        .state
        .persistence_db
        .defer_transient_archive_failure(db, owner, id, &denied)
        .await
        .unwrap();
    let start = unix_millis();
    let error = Database::with_semantic_coverage_fault(
        "raw_response_reference",
        crate::worker::archive_session_body(&fixture.state, owner, id),
    )
    .await
    .unwrap_err();
    assert!(
        matches!(&error, AppError::Storage { code: "object_storage_failed", facts }
        if facts.kind == Some("transport_or_service"))
    );
    assert_short_archive_retry(&fixture, owner, &error, start).await;
}

#[tokio::test]
async fn late_preparation_transport_failure_does_not_inherit_five_minute_backoff() {
    run_sqlite(|url| async move {
        let fixture = Fixture::new_with_source_order(
            url,
            false,
            None,
            None,
            ArchiveBeforeTerminal::Bound,
            true,
        )
        .await;
        let owner = fixture.claim_ready().await;
        let id = fixture.request_id;
        let db = &fixture.state.db;
        sqlx::query("UPDATE conversation_projection_outbox SET attempts=7 WHERE request_id=$1")
            .bind(id.to_string())
            .execute(&db.pool)
            .await
            .unwrap();
        let start = unix_millis();
        let error = Database::with_semantic_coverage_fault(
            "source_prepare_transport",
            crate::worker::archive_session_body(&fixture.state, owner, id),
        )
        .await
        .unwrap_err();
        assert!(db.is_transient_archive_failure(&error));
        let until: i64 = sqlx::query_scalar(
            "SELECT terminal_lease_expires_at FROM conversation_projection_outbox
             WHERE request_id=$1 AND projected_at IS NULL AND attempts=7
               AND lease_owner='terminal-v118' AND terminal_lease_owner IS NULL",
        )
        .bind(id.to_string())
        .fetch_one(&db.pool)
        .await
        .unwrap();
        assert!((start + 1000..=unix_millis() + 2000).contains(&until));
        let replacement = fixture.claim().await;
        fixture.assert_completed_by(replacement, true).await;
    })
    .await;
}

#[tokio::test]
async fn sqlite_transient_object_read_yields_unfinished_archive() {
    run_sqlite(transient_archive_read_contract).await;
}

#[tokio::test]
async fn postgres_transient_object_read_yields_unfinished_archive() {
    run_postgres(None, transient_archive_read_contract).await;
}

async fn archive_pool_exhaustion_contract(url: String) {
    use futures_util::FutureExt;
    use std::time::Duration;

    let fixture =
        Fixture::new_with_source_order(url, false, None, None, ArchiveBeforeTerminal::Bound, true)
            .await;
    let id = fixture.request_id;
    let owner = fixture.claim_ready().await;
    // Only constrain this worker. Keep the real auxiliary persistence pool
    // and an independent observer for the durable handoff.
    let mut worker = fixture.state.clone();
    worker.db.pool = worker
        .db
        .pool
        .options()
        .clone()
        .max_connections(1)
        .connect_lazy_with(worker.db.pool.connect_options().as_ref().clone())
        .into();
    let gate = std::sync::Arc::new(tokio::sync::Barrier::new(2));
    let mut attempt = Box::pin(BEFORE_LOCATOR_CHECKOUT.scope(
        gate.clone(),
        crate::worker::archive_session_body(&worker, owner, id),
    ));
    tokio::select! {
        result = &mut attempt => panic!("worker exited before locator checkout: {result:?}"),
        _ = gate.wait() => {}
    }
    let held = worker.db.pool.acquire().await.unwrap();
    let auxiliary = &worker.persistence_db;
    let mut held_aux = Vec::new();
    for _ in 0..auxiliary.pool.options().get_max_connections() {
        held_aux.push(auxiliary.pool.acquire().await.unwrap());
    }
    let exhausted = AppError::from(sqlx::Error::PoolTimedOut);
    // A shared pool must be refused even when it has available slots.
    for (pool, foreground) in [
        (auxiliary, &worker.db),
        (&fixture.state.db, &fixture.state.db),
    ] {
        let failure = pool
            .defer_transient_archive_failure(foreground, owner, id, &exhausted)
            .now_or_never()
            .expect("a saturated or shared pool must not queue a handoff");
        assert!(failure.is_err());
    }
    let retained: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM conversation_projection_outbox WHERE request_id=$1
         AND projected_at IS NULL AND terminal_lease_owner=$2 AND terminal_lease_expires_at>$3",
    )
    .bind(id.to_string())
    .bind(owner.to_string())
    .bind(unix_millis())
    .fetch_one(&fixture.state.db.pool)
    .await
    .unwrap();
    assert_eq!(retained, 1);
    // The handoff uses try_acquire. Dropping a checkout only schedules its
    // return; the worker timeout is not a barrier for those return tasks.
    for mut connection in held_aux {
        connection.return_to_pool().await;
    }
    assert!(
        auxiliary.pool.num_idle() > 0,
        "handoff needs an idle auxiliary slot"
    );
    let start = unix_millis();
    let mut handoff = std::pin::pin!(async {
        let (_, result) = tokio::join!(biased; gate.wait(), attempt);
        result.unwrap_err()
    });
    // The worker's acquire timeout also budgets the auxiliary write. Advance
    // only the blocked locator checkout, then run the handoff in real time.
    assert!(futures_util::poll!(&mut handoff).is_pending());
    assert_eq!(worker.db.pool.diagnostics().snapshot().0, 1);
    tokio::time::pause();
    tokio::time::advance(worker.db.pool.options().get_acquire_timeout()).await;
    tokio::time::resume();
    let error = tokio::time::timeout(Duration::from_secs(5), handoff)
        .await
        .expect("claim handoff must not queue on the exhausted worker pool");
    assert!(
        matches!(&error, AppError::Capacity { code: "database_pool_exhausted", facts }
        if facts.kind == Some("pool_timeout"))
    );
    assert_short_archive_retry(&fixture, owner, &error, start).await;
    drop(held);
}

#[tokio::test]
async fn sqlite_archive_pool_timeout_hands_back_claim_outside_worker_pool() {
    run_sqlite(archive_pool_exhaustion_contract).await;
}

#[tokio::test]
async fn postgres_archive_pool_timeout_hands_back_claim_outside_worker_pool() {
    run_postgres(
        Some("archive pool handoff regression requires CI PostgreSQL"),
        archive_pool_exhaustion_contract,
    )
    .await;
}

#[tokio::test]
async fn cold_archive_handoff_can_connect_past_one_worker_tick() {
    run_sqlite(|url| async move {
        let fixture = Fixture::new_with_source_order(
            url,
            false,
            None,
            None,
            ArchiveBeforeTerminal::Bound,
            true,
        )
        .await;
        let owner = fixture.claim_ready().await;
        let db = &fixture.state.db;
        let mut auxiliary = fixture.state.persistence_db.clone();
        auxiliary.pool = db
            .pool
            .options()
            .clone()
            .min_connections(0)
            .after_connect(|_, _| {
                Box::pin(async {
                    tokio::time::sleep(
                        crate::worker::WRITE_INTERVAL + std::time::Duration::from_millis(100),
                    )
                    .await;
                    Ok(())
                })
            })
            .connect_lazy_with(db.pool.connect_options().as_ref().clone())
            .into();
        let error = AppError::from(sqlx::Error::PoolTimedOut);
        let start = unix_millis();
        auxiliary
            .defer_transient_archive_failure(db, owner, fixture.request_id, &error)
            .await
            .unwrap();
        assert_short_archive_retry(&fixture, owner, &error, start).await;
    })
    .await;
}

#[tokio::test]
async fn postgres_retry_handoff_survives_one_slow_write_tick() {
    run_postgres(None, |url| async move {
        let fixture = Fixture::new_with_source_order(
            url, false, None, None, ArchiveBeforeTerminal::Bound, true,
        ).await;
        let owner = fixture.claim_ready().await;
        let db = &fixture.state.db;
        let id = fixture.request_id;
        let mut blocker = db.begin_write_transaction().await.unwrap();
        sqlx::query("SELECT request_id FROM conversation_projection_outbox WHERE request_id=$1 FOR UPDATE")
            .bind(id.to_string()).fetch_one(&mut *blocker).await.unwrap();
        let error = AppError::from(sqlx::Error::PoolTimedOut);
        let start = unix_millis();
        let handoff = fixture.state.persistence_db.defer_transient_archive_failure(db, owner, id, &error);
        tokio::pin!(handoff);
        tokio::select! {
            result = &mut handoff => panic!("handoff ended while locked: {result:?}"),
            _ = tokio::time::sleep(crate::worker::WRITE_INTERVAL + std::time::Duration::from_millis(100)) => {}
        }
        blocker.rollback().await.unwrap();
        handoff.await.unwrap();
        assert_short_archive_retry(&fixture, owner, &error, start).await;
    }).await;
}

#[tokio::test]
async fn sqlite_session_body_waits_for_capture_and_both_uploads() {
    run_sqlite(readiness_contract).await;
}

#[tokio::test]
async fn sqlite_final_archive_gap_keeps_request_turn() {
    let (_directory, url) = sqlite_database().await;
    let fixture = Fixture::new(url, true).await;
    fixture.capture().await;
    // This fixture knows the original request. Persist those exact bytes;
    // the empty SQL outbox cannot stand in for a missing original.
    let object = fixture
        .state
        .archive
        .put_tenant_content(
            fixture.identity.tenant_id,
            Bytes::from_static(br#"{"messages":[{"role":"user","content":"archive question"}]}"#),
        )
        .await
        .unwrap();
    fixture
        .state
        .archive
        .publish_raw_capture(
            fixture.identity.tenant_id,
            fixture.request_id,
            "request",
            &object,
        )
        .await
        .unwrap();
    sqlx::query("UPDATE request_archive_spools SET state = 'gap' WHERE request_id = $1")
        .bind(fixture.request_id.to_string())
        .execute(&fixture.state.db.pool)
        .await
        .unwrap();
    sqlx::query("UPDATE response_archive_spools SET state = 'gap' WHERE request_id = $1")
        .bind(fixture.request_id.to_string())
        .execute(&fixture.state.db.pool)
        .await
        .unwrap();
    fixture.assert_completed(false).await;
}

#[tokio::test]
async fn sqlite_missing_capture_never_becomes_final_from_elapsed_time() {
    let (_directory, url) = sqlite_database().await;
    let fixture = Fixture::new(url, true).await;
    fixture.assert_deferred().await;
    sqlx::query("UPDATE request_records SET completed_at = $1 WHERE id = $2")
        .bind(unix_millis() - super::super::super::archive_spool::CAPTURE_TTL - 1)
        .bind(fixture.request_id.to_string())
        .execute(&fixture.state.db.pool)
        .await
        .unwrap();
    fixture.assert_deferred().await;
}

#[tokio::test]
async fn postgres_original_response_waits_outside_sql_without_a_conversation_retry() {
    use std::sync::atomic::Ordering::Relaxed;

    run_postgres(None, |url| async move {
        let mut fixture = Fixture::new(url, false).await;
        // Give only this publisher one slot so the terminal can win the
        // turn while an actual checkout is pending.
        let auxiliary = &mut fixture.state.persistence_db;
        auxiliary.pool = auxiliary
            .pool
            .options()
            .clone()
            .max_connections(1)
            .connect_lazy_with(auxiliary.pool.connect_options().as_ref().clone())
            .into();
        let state = &fixture.state;
        let id = fixture.identity;
        let journal = &state.pending_terminals;
        let pool = &state.db.pool;
        let removed = sqlx::query("DELETE FROM conversation_projection_outbox WHERE request_id=$1")
            .bind(id.request_id.to_string())
            .execute(pool)
            .await
            .unwrap();
        assert_eq!(removed.rows_affected(), 1);
        let turn = journal.register_response_turn_for_test(id, fixture.key.key_id, fixture.key.account_id);
        let admission = response_archive_spool::ResponseArchiveProducer::admit_original(state, id);
        // Submission removes the claim before even the first admission poll.
        journal.take_claim(id.request_id).unwrap();
        assert!(journal.response_write_turn(id).is_none());
        let mut producer = admission.await.unwrap();
        let operational = turn.lock().await;
        let mut writer = pool.begin().await.unwrap();
        sqlx::query("SELECT id FROM request_records WHERE id=$1 FOR UPDATE")
            .bind(id.request_id.to_string())
            .fetch_one(&mut *writer)
            .await
            .unwrap();
        let active = state.persistence_db.pool.active_transactions();
        let gate = Database::gate_coverage_read_for_test(id.request_id);
        let [_, (_, answer)] = archive_bodies();
        assert!(producer.append_with_backpressure(answer).await);
        let sealed = producer.seal().unwrap();
        let budget = std::time::Duration::from_secs(5);
        tokio::time::timeout(budget, gate.0.notified())
            .await
            .expect("publisher must reach the occupied terminal turn before opening a transaction");
        assert_eq!(state.persistence_db.pool.active_transactions(), active);
        let root = state
            .archive
            .raw_capture_reference(id.tenant_id, id.request_id, "response")
            .await
            .unwrap()
            .unwrap();
        let publisher = &state.persistence_db.pool;
        let diagnostics = publisher.diagnostics();
        assert_eq!(diagnostics.direct_owned.load(Relaxed), 0);
        let detached = diagnostics.cancel_detached.load(Relaxed);
        let slot = tokio::time::timeout(budget, publisher.acquire()).await.unwrap().unwrap();
        let returned = diagnostics.return_requested.load(Relaxed);
        let retry = Database::gate_coverage_read_for_test(id.request_id);
        writer.commit().await.unwrap();
        drop(operational);
        gate.1.notify_one();
        tokio::time::timeout(budget, async {
            while diagnostics.snapshot().0 == 0 {
                tokio::time::sleep(std::time::Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("publisher must queue without holding the terminal turn");
        let finance = turn.try_lock().expect("checkout must not block settlement");
        slot.finish();
        tokio::time::timeout(budget, retry.0.notified())
            .await
            .expect("publisher must return the unused checkout before waiting again");
        assert_eq!(publisher.active_transactions(), 0);
        assert_eq!(diagnostics.direct_owned.load(Relaxed), 0);
        assert_eq!(diagnostics.cancel_detached.load(Relaxed), detached);
        assert_eq!(diagnostics.return_requested.load(Relaxed), returned + 2);
        drop(finance);
        retry.1.notify_one();
        tokio::time::timeout(budget, sealed.wait()).await.unwrap();
        assert_eq!(diagnostics.direct_owned.load(Relaxed), 0);
        assert_eq!(diagnostics.cancel_detached.load(Relaxed), detached);
        let version = || {
            sqlx::query_scalar::<_, String>(
                "SELECT xmin::text FROM request_records WHERE id=$1 AND response_object=$2
                   AND NOT EXISTS (SELECT 1 FROM conversation_projection_outbox WHERE request_id=$1)",
            )
            .bind(id.request_id.to_string())
            .bind(&root.object_locator)
            .fetch_one(pool)
        };
        let before = version().await.unwrap();
        // Reverse the order: keep the publisher's matching-pointer SELECT
        // waiting on an independent row lock. A later local terminal must
        // wait for the publisher, not join the PG row queue.
        let mut blocker = pool.begin().await.unwrap();
        sqlx::query("SELECT id FROM request_records WHERE id=$1 FOR UPDATE")
            .bind(id.request_id.to_string())
            .fetch_one(&mut *blocker)
            .await
            .unwrap();
        let (replayed, ()) = tokio::time::timeout(budget, async {
            tokio::join!(
                state.persistence_db.bind_published_response(id, &root, Some(&turn)),
                async {
                    while publisher.active_transactions() == 0 {
                        tokio::time::sleep(std::time::Duration::from_millis(1)).await;
                    }
                    assert!(turn.try_lock().is_err());
                    blocker.commit().await.unwrap();
                }
            )
        })
        .await
        .expect("publisher must release its turn after the row lock clears");
        assert!(replayed.unwrap());
        assert!(turn.try_lock().is_ok());
        assert_eq!(version().await.unwrap(), before);
    })
    .await;
}

#[tokio::test]
async fn postgres_response_binding_yields_to_settlement_and_rechecks_without_rewriting() {
    run_postgres(None, |url| async move {
        let fixture = Fixture::new(url, true).await;
        let owner = fixture.claim().await;
        let db = &fixture.state.db;
        let request = fixture.request_id;
        let tenant = fixture.key.tenant_id;
        let [(_, question), (_, answer)] = archive_bodies();
        let archive = &fixture.state.archive;
        let input = archive.put_tenant_content(tenant, question).await.unwrap();
        archive
            .publish_raw_capture(tenant, request, "request", &input)
            .await
            .unwrap();
        let object = archive.put_tenant_content(tenant, answer).await.unwrap();
        archive
            .publish_raw_capture(tenant, request, "response", &object)
            .await
            .unwrap();
        let bind =
            |lease| db.bind_raw_capture_for_archive(tenant, request, "response", &object, lease);
        let mut writer = db.pool.begin().await.unwrap();
        sqlx::query("SELECT id FROM request_records WHERE id=$1 FOR UPDATE")
            .bind(request.to_string())
            .fetch_one(&mut *writer)
            .await
            .unwrap();
        let busy = tokio::time::timeout(std::time::Duration::from_secs(5), bind(owner))
            .await
            .expect("binding must yield before the settlement transaction ends")
            .unwrap();
        assert_eq!(
            busy,
            RawBinding::Busy {
                already_bound: false
            }
        );
        writer.rollback().await.unwrap();
        assert_eq!(bind(owner).await.unwrap(), RawBinding::Bound);
        let versions = || {
            sqlx::query_as::<_, (String, String)>(
                "SELECT r.xmin::text, o.xmin::text FROM request_records r
                 JOIN conversation_projection_outbox o ON o.request_id=r.id
                 WHERE r.id=$1 AND r.response_object=$2",
            )
            .bind(request.to_string())
            .bind(&object.object_locator)
            .fetch_one(&db.pool)
        };
        let before = versions().await.unwrap();
        assert_eq!(bind(Uuid::now_v7()).await.unwrap(), RawBinding::Rejected);
        assert_eq!(bind(owner).await.unwrap(), RawBinding::Bound);
        assert_eq!(versions().await.unwrap(), before);

        // Hold the opposite side's bind through the worker's release. The
        // response already matches, but its request row is locked and the
        // gateway wake sees an active owner. Neither transaction may wait
        // for the other to commit before the worker yields.
        let mut writer = db.pool.begin().await.unwrap();
        let changed = sqlx::query(
            "UPDATE request_records SET request_object=$1 WHERE id=$2 AND tenant_id=$3
             AND request_object='gap://' || id || '/request'",
        )
        .bind(&input.object_locator)
        .bind(request.to_string())
        .bind(tenant.to_string())
        .execute(&mut *writer)
        .await
        .unwrap();
        assert_eq!(changed.rows_affected(), 1);
        wake_session_body_archive_in_transaction(&mut writer, request)
            .await
            .unwrap();
        let started = unix_millis();
        assert!(
            !tokio::time::timeout(
                std::time::Duration::from_secs(5),
                crate::worker::archive_session_body(&fixture.state, owner, request),
            )
            .await
            .expect("busy response must yield before the request bind commits")
            .unwrap()
        );
        let deadline: i64 = sqlx::query_scalar(
            "SELECT terminal_lease_expires_at FROM conversation_projection_outbox
             WHERE request_id=$1 AND terminal_lease_owner IS NULL AND projected_at IS NULL
               AND lease_owner='terminal-v118' AND lease_expires_at=9223372036854775807",
        )
        .bind(request.to_string())
        .fetch_one(&db.pool)
        .await
        .unwrap();
        let delay = Database::busy_retry_ms(request);
        assert!((1000..=2000).contains(&delay));
        assert!((started + delay..=unix_millis() + delay).contains(&deadline));
        writer.commit().await.unwrap();

        // A later settlement lock leaves both pointers unchanged. Exercise
        // the request-side decision without another response-side attempt.
        let replacement = fixture.claim().await;
        let mut writer = db.pool.begin().await.unwrap();
        sqlx::query("SELECT id FROM request_records WHERE id=$1 FOR UPDATE")
            .bind(request.to_string())
            .fetch_one(&mut *writer)
            .await
            .unwrap();
        let busy = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            db.bind_raw_capture_for_archive(tenant, request, "request", &input, replacement),
        )
        .await
        .expect("busy request must yield before settlement ends")
        .unwrap();
        assert_eq!(
            busy,
            RawBinding::Busy {
                already_bound: true
            }
        );
        assert_eq!(bind(owner).await.unwrap(), RawBinding::Rejected);
        writer.rollback().await.unwrap();
        fixture.assert_completed_by(replacement, true).await;
    })
    .await;
}

#[tokio::test]
async fn postgres_session_body_waits_for_capture_and_both_uploads() {
    run_postgres(None, readiness_contract).await;
}

impl Fixture {
    async fn publish_unregistered_source(&self) {
        let source = self.source.as_ref().unwrap();
        assert!(source.upload_outcome().await);
        let (_, settlement) = self
            .state
            .db
            .publish_request_source(
                self.identity,
                source.object_locator().unwrap(),
                source.len(),
                source.digest(),
            )
            .await;
        assert!(matches!(
            settlement,
            Some(crate::archive::RawPublicationSettlement::Published)
        ));
    }

    async fn bound_ids(&self) -> Vec<String> {
        let db = &self.state.db;
        db.publish_pending_proxy_started_events().await.unwrap();
        sqlx::query_scalar(
            "SELECT event_id FROM request_events WHERE request_id=$1 AND event_kind='archive_bound' ORDER BY event_id",
        )
        .bind(self.request_id.to_string())
        .fetch_all(&db.pool)
        .await
        .unwrap()
    }

    async fn source_receipt(&self) -> Option<String> {
        sqlx::query_scalar("SELECT request_bound_receipt FROM request_record_locators WHERE id=$1")
            .bind(self.request_id.to_string())
            .fetch_one(&self.state.db.pool)
            .await
            .unwrap()
    }
}

#[tokio::test]
async fn sqlite_worker_never_infers_pending_from_missing_legacy_metadata() {
    let (_directory, url) = sqlite_database().await;
    let db = Database::connect(&url).await.unwrap();
    db.migrate().await.unwrap();
    // Imported rows lack a receipt. Do not run the gateway on an old schema.
    let legacy_source = async || {
        let mut config = Config::for_test(url.clone());
        config.run_migrations_on_start = false;
        let fixture = Fixture::new_with_config(
            config,
            true,
            Some("openai"),
            None,
            ArchiveBeforeTerminal::SourcePutOnly,
            true,
        )
        .await;
        sqlx::query("UPDATE request_record_locators SET request_bound_receipt=NULL WHERE id=$1")
            .bind(fixture.request_id.to_string())
            .execute(&db.pool)
            .await
            .unwrap();
        fixture.publish_unregistered_source().await;
        assert!(fixture.bound_ids().await.is_empty());
        fixture
    };
    let mut gateway = legacy_source().await;
    {
        let mut fixture = legacy_source().await;
        fixture.reconnect_worker(&url).await;
        assert_eq!(fixture.source_receipt().await, None);
        let tenant = fixture.identity.tenant_id;
        let id = fixture.request_id;
        let root = fixture
            .state
            .archive
            .raw_capture_reference(tenant, id, "request")
            .await
            .unwrap()
            .unwrap();
        let owner = fixture.claim().await;
        for _ in 0..2 {
            assert_eq!(
                fixture
                    .state
                    .db
                    .bind_raw_capture_for_archive(tenant, id, "request", &root, owner)
                    .await
                    .unwrap(),
                RawBinding::Bound
            );
            assert!(fixture.bound_ids().await.is_empty());
        }
        assert_eq!(fixture.source_receipt().await, None);
    }

    // Unlike a worker guessing from missing metadata, the actual gateway
    // transition still publishes once for an admission that predates v179.
    gateway.reconnect_worker(&url).await;
    assert_eq!(gateway.source_receipt().await, None);
    let source = gateway.source.as_ref().unwrap();
    for _ in 0..2 {
        gateway
            .state
            .db
            .record_request_source(
                gateway.identity,
                source.object_locator().unwrap(),
                source.len(),
                source.digest(),
                true,
            )
            .await
            .unwrap();
        assert_eq!(gateway.bound_ids().await.len(), 1);
        assert_eq!(gateway.source_receipt().await, None);
    }
}

async fn source_contract(database_url: String) {
    use ArchiveBeforeTerminal::{Pending, SourcePutOnly};
    for (protocol, order) in [
        ("openai", SourcePutOnly),
        ("openai", Pending),
        ("anthropic", Pending),
        ("openai-responses", Pending),
    ] {
        let mut fixture = Fixture::new_with_source_order(
            database_url.clone(),
            true,
            Some(protocol),
            None,
            order,
            true,
        )
        .await;
        let source = fixture.source.take().unwrap();
        assert!(source.upload_outcome().await);
        let locator = source.object_locator().unwrap().to_owned();
        let original = fixture.state.archive.get(&locator).await.unwrap();
        assert!(String::from_utf8_lossy(&original).contains("provider_secret_field"));
        if order == SourcePutOnly {
            fixture.source = Some(source);
            fixture.publish_unregistered_source().await;
        } else {
            source.release_retained();
            drop(source);
            fixture.state.responses_request_spool.drain_uploads().await;
            fixture.state.db.drain_gateway_persistence_for_test().await;
            let removed = sqlx::query(
                "DELETE FROM request_archive_spools WHERE request_id=$1 AND state='bound' AND bound_locator=$2",
            )
            .bind(fixture.request_id.to_string())
            .bind(&locator)
            .execute(&fixture.state.db.pool)
            .await
            .unwrap();
            assert_eq!(
                removed.rows_affected(),
                1,
                "gateway registered the original"
            );
            sqlx::query("DELETE FROM archive_staging_attempts WHERE attempt_id = $1")
                .bind(fixture.request_id.to_string())
                .execute(&fixture.state.db.pool)
                .await
                .unwrap();
        }
        let remaining: i64 = sqlx::query_scalar(
            "SELECT (SELECT COUNT(*) FROM request_archive_spools WHERE request_id = $1)
                  + (SELECT COUNT(*) FROM archive_staging_attempts WHERE attempt_id = $1)",
        )
        .bind(fixture.request_id.to_string())
        .fetch_one(&fixture.state.db.pool)
        .await
        .unwrap();
        assert_eq!(remaining, 0, "recovery must start without either binding");
        sqlx::query("UPDATE request_records SET completed_at = $1 WHERE id = $2")
            .bind(unix_millis() - 24 * 60 * 60 * 1000)
            .bind(fixture.request_id.to_string())
            .execute(&fixture.state.db.pool)
            .await
            .unwrap();
        fixture.reconnect_worker(&database_url).await;
        let owner = fixture.claim().await;
        if protocol == "openai" {
            let qualified = format!(
                "{}{}/{}",
                crate::archive_staging::LEGACY_STAGING_PREFIX,
                "a".repeat(64),
                locator
            );
            assert_eq!(
                crate::gateway_body::request_spool::source_request_id(&qualified),
                Some(fixture.request_id),
                "the qualified key must be valid and match the same request",
            );
            let object = fixture
                .state
                .archive
                .raw_capture_reference(fixture.identity.tenant_id, fixture.request_id, "request")
                .await
                .unwrap()
                .expect("gateway published the request original");
            let set_pointer = |locator: String| {
                sqlx::query("UPDATE request_records SET request_object=$2 WHERE id=$1")
                    .bind(fixture.request_id.to_string())
                    .bind(locator)
                    .execute(&fixture.state.db.pool)
            };
            let bind = || {
                fixture.state.db.bind_raw_capture_for_archive(
                    fixture.identity.tenant_id,
                    fixture.request_id,
                    "request",
                    &object,
                    owner,
                )
            };
            let before = fixture.bound_ids().await;
            assert_eq!(before.len(), usize::from(order == Pending));
            let receipt = fixture.source_receipt().await;
            let expected = if order == SourcePutOnly {
                "pending"
            } else {
                "accepted"
            };
            assert_eq!(receipt.as_deref(), Some(expected));
            set_pointer(qualified.clone()).await.unwrap();
            assert_eq!(
                bind().await.unwrap(),
                RawBinding::Rejected,
                "a qualified source without an attempt is rejected before resolving its backend",
            );
            let retained: String =
                sqlx::query_scalar("SELECT request_object FROM request_records WHERE id=$1")
                    .bind(fixture.request_id.to_string())
                    .fetch_one(&fixture.state.db.pool)
                    .await
                    .unwrap();
            assert_eq!(retained, qualified);
            set_pointer(locator.clone()).await.unwrap();
            if matches!(fixture.state.db.backend, DatabaseBackend::PostgreSql) {
                let mut writer = fixture.state.db.pool.begin().await.unwrap();
                sqlx::query("SELECT id FROM request_records WHERE id=$1 FOR UPDATE")
                    .bind(fixture.request_id.to_string())
                    .fetch_one(&mut *writer)
                    .await
                    .unwrap();
                let bound = tokio::time::timeout(std::time::Duration::from_secs(5), bind())
                    .await
                    .expect("archive worker must yield while gateway owns request")
                    .unwrap();
                assert_eq!(
                    bound,
                    RawBinding::Busy {
                        already_bound: false
                    }
                );
                let attempts: i64 = sqlx::query_scalar(
                    "SELECT COUNT(*) FROM archive_staging_attempts WHERE attempt_id=$1",
                )
                .bind(fixture.request_id.to_string())
                .fetch_one(&mut *writer)
                .await
                .unwrap();
                assert_eq!(attempts, 0);
                writer.rollback().await.unwrap();
            }
            sqlx::query("INSERT INTO request_archive_spools (request_id,tenant_id,reservation_id,state,next_attempt_at,created_at,updated_at,expires_at) VALUES ($1,$2,$3,'capturing',1,1,1,9223372036854775807)")
                .bind(fixture.request_id.to_string())
                .bind(fixture.identity.tenant_id.to_string())
                .bind(fixture.identity.reservation_id.to_string())
                .execute(&fixture.state.db.pool).await.unwrap();
            assert_eq!(
                bind().await.unwrap(),
                RawBinding::Rejected,
                "an active spool is not a missing registration"
            );
            sqlx::query("DELETE FROM request_archive_spools WHERE request_id=$1")
                .bind(fixture.request_id.to_string())
                .execute(&fixture.state.db.pool)
                .await
                .unwrap();
            assert_eq!(fixture.bound_ids().await, before, "rejected swaps");
            assert_eq!(fixture.source_receipt().await, receipt);
            assert_eq!(bind().await.unwrap(), RawBinding::Bound);
            assert_eq!(fixture.source_receipt().await.as_deref(), Some("accepted"));
            let taken = fixture.bound_ids().await;
            if order == SourcePutOnly {
                assert_eq!(taken.len(), 1, "worker must publish the first binding");
            } else {
                assert_eq!(taken, before, "metadata loss must not republish");
            }
            assert_eq!(
                bind().await.unwrap(),
                RawBinding::Bound,
                "same CAS remains bound"
            );
            assert_eq!(fixture.bound_ids().await, taken, "retry must not republish");
            if order == SourcePutOnly {
                // Finance has settled. Fill only the response gap through the
                // normal transactional capture, leaving the request CAS intact.
                let [_, response] = archive_bodies();
                fixture.capture_bodies([response]).await;
                assert!(response_archive_spool::process_one_for_test(&fixture.state).await);
                let both = fixture.bound_ids().await;
                assert_eq!(both.len(), 2, "response has its own bound event");
                assert!(both.contains(&taken[0]));
                assert_eq!(fixture.source_receipt().await.as_deref(), Some("accepted"));
            }
        }
        fixture.assert_completed_by(owner, true).await;
        let retained: String =
            sqlx::query_scalar("SELECT request_object FROM request_records WHERE id=$1")
                .bind(fixture.request_id.to_string())
                .fetch_one(&fixture.state.db.pool)
                .await
                .unwrap();
        let root = fixture
            .state
            .archive
            .raw_capture_reference(fixture.identity.tenant_id, fixture.request_id, "request")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(retained, root.object_locator);
        let marker: String = sqlx::query_scalar(
            "SELECT historical_retirement FROM archive_staging_attempts WHERE attempt_id=$1
             AND owner_kind='proxy_request' AND owner_id=$1 AND purpose='request'
             AND backend_identity IS NULL AND state='cleanup_pending' AND lease_owner IS NULL
             AND intent_digest=$2 AND writer_owner='projection-recovery'",
        )
        .bind(fixture.request_id.to_string())
        .bind(&root.blake3_digest)
        .fetch_one(&fixture.state.db.pool)
        .await
        .unwrap();
        let hold: serde_json::Value = serde_json::from_str(&marker).unwrap();
        assert_eq!(hold["old_locator"], locator);
        assert_eq!(hold["bare"], true);
        assert!(hold["session_v1"].is_null());
        fixture
            .state
            .db
            .recover_semantic_raw_retirement()
            .await
            .unwrap();
        assert_eq!(
            fixture.state.archive.get(&locator).await.unwrap(),
            original,
            "restoring the hold cannot stand in for history readback"
        );
        assert_eq!(
            fixture
                .state
                .archive
                .raw_capture_reference(fixture.identity.tenant_id, fixture.request_id, "request")
                .await
                .unwrap()
                .as_ref(),
            Some(&root)
        );
        assert_eq!(root.size_bytes, original.len() as u64);
        assert_eq!(
            root.blake3_digest,
            blake3::hash(&original).to_hex().to_string()
        );
        assert_eq!(
            fixture
                .state
                .archive
                .get_tenant_content(fixture.identity.tenant_id, &root, original.len())
                .await
                .unwrap(),
            original
        );
        let recreated: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM request_archive_spools WHERE request_id = $1")
                .bind(fixture.request_id.to_string())
                .fetch_one(&fixture.state.db.pool)
                .await
                .unwrap();
        assert_eq!(
            recreated, 0,
            "immutable roots restore content without recreating retired spools"
        );
        let chunks: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM request_archive_spool_chunks WHERE request_id = $1",
        )
        .bind(fixture.request_id.to_string())
        .fetch_one(&fixture.state.db.pool)
        .await
        .unwrap();
        assert_eq!(chunks, 0);
        let leaf: String = sqlx::query_scalar(
            "SELECT leaf_node_hash FROM conversation_observations WHERE request_id = $1",
        )
        .bind(fixture.request_id.to_string())
        .fetch_one(&fixture.state.db.pool)
        .await
        .unwrap();
        let turns = fixture
            .state
            .db
            .export_training_dialogue(fixture.identity.tenant_id, &leaf)
            .await
            .unwrap();
        assert!(
            turns
                .iter()
                .flat_map(|turn| &turn.parts)
                .all(|part| !part.to_string().contains("provider_secret_field"))
        );
    }
}

async fn failed_source_metadata_contract(database_url: String) {
    use crate::gateway_body::request_spool::{MemoryObjectStore, RequestSpoolAdmission};
    use std::time::Duration;

    let store = MemoryObjectStore::new();
    store.fail_writes_for_test();
    let release = store.pause_next_write();
    let admission =
        RequestSpoolAdmission::new(std::path::PathBuf::new()).with_memory_store(store.clone());
    let mut fixture = Fixture::with_paused_source(database_url, admission).await;
    let source = fixture.source.take().unwrap();
    let locator = source.object_locator().unwrap().to_owned();
    assert!(
        Fixture::source_capturing(&fixture.state.db, fixture.request_id).await,
        "the real admitted request must have a live source writer"
    );
    fixture.assert_deferred().await;
    let held = fixture.block_source_write("bound").await;
    release.send(()).unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(300), source.upload_outcome())
            .await
            .is_err()
    );
    assert!(fixture.state.proxy_memory_budget.snapshot().0 > 0);
    let failures = fixture.state.db.request_source_write_failures_for_test();
    store.resume_writes_for_test(fixture.state.archive.clone());
    assert!(source.upload_outcome().await);
    source.release_retained();
    drop(source);
    tokio::time::timeout(Duration::from_secs(5), async {
        while fixture.state.proxy_memory_budget.snapshot().0 != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("completed Put releases raw bytes while its metadata retries");
    fixture
        .wait_for_source_write_failure(failures)
        .await
        .expect("metadata persistence must fail after a successful Put");
    let pending: String =
        sqlx::query_scalar("SELECT state FROM request_archive_spools WHERE request_id = $1")
            .bind(fixture.request_id.to_string())
            .fetch_one(&fixture.state.db.pool)
            .await
            .unwrap();
    assert_eq!(pending, "capturing");
    fixture.resume_source_writes(held).await;
    // Allow this request's actual first backoff (including jitter), then
    // keep the original five-second budget for the successful write.
    let first_retry =
        crate::gateway_body::request_spool::source_retry_delay(fixture.request_id, &mut 0);
    tokio::time::timeout(first_retry + Duration::from_secs(5), async {
        loop {
            let state: String = sqlx::query_scalar(
                "SELECT state FROM request_archive_spools WHERE request_id = $1",
            )
            .bind(fixture.request_id.to_string())
            .fetch_one(&fixture.state.db.pool)
            .await
            .unwrap();
            if state == "bound" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the retained outcome must retry without a replacement object");
    let original = fixture.state.archive.get(&locator).await.unwrap();
    assert!(
        std::str::from_utf8(&original)
            .unwrap()
            .contains("provider_secret_field")
    );
    fixture.assert_completed(true).await;
}

async fn expired_live_source_writer_contract(database_url: String) {
    use crate::gateway_body::request_spool::{MemoryObjectStore, RequestSpoolAdmission};
    use std::time::Duration;

    let store = MemoryObjectStore::new();
    let release = store.pause_next_write();
    let admission =
        RequestSpoolAdmission::new(std::path::PathBuf::new()).with_memory_store(store.clone());
    let mut fixture = Fixture::with_paused_source(database_url, admission).await;
    let source = fixture.source.take().unwrap();
    let locator = source.object_locator().unwrap().to_owned();
    let length = source.len();
    let digest = source.digest();
    assert!(
        Fixture::source_capturing(&fixture.state.db, fixture.request_id).await,
        "the admitted source must register before its metadata outage"
    );
    let held = fixture.block_source_write("capturing").await;
    drop(source);
    let charged = fixture.state.proxy_memory_budget.snapshot().0;
    assert!(
        charged > 0,
        "the pending Put still owns the raw bytes after request drop"
    );
    {
        // Explicitly poll this writer's real heartbeat during the outage.
        // The background writer may be between its normal 20-second ticks;
        // a five-second assertion must not depend on that timer firing.
        let (_outcome, receiver) = tokio::sync::watch::channel(None);
        let failures = fixture.state.db.request_source_write_failures_for_test();
        let heartbeat = fixture.state.db.wait_request_source_upload(
            fixture.identity,
            &locator,
            length,
            digest,
            receiver,
        );
        tokio::pin!(heartbeat);
        tokio::select! {
            result = &mut heartbeat => panic!("pending source heartbeat unexpectedly ended: {result:?}"),
            result = fixture.wait_for_source_write_failure(failures) => {
                result.expect("the metadata outage must actually fail a heartbeat");
            }
        }
        assert!(
            !release.is_closed(),
            "metadata failure must retain the paused Put"
        );
        assert_eq!(fixture.state.proxy_memory_budget.snapshot().0, charged);
        fixture.resume_source_writes(held).await;
    }
    sqlx::query("UPDATE archive_staging_attempts SET lease_expires_at = 0 WHERE attempt_id = $1 AND state = 'writing'")
        .bind(fixture.request_id.to_string()).execute(&fixture.state.db.pool).await.unwrap();
    {
        let (_outcome, receiver) = tokio::sync::watch::channel(None);
        assert_eq!(
            tokio::time::timeout(
                Duration::from_secs(5),
                fixture.state.db.wait_request_source_upload(
                    fixture.identity,
                    &locator,
                    length,
                    digest,
                    receiver,
                ),
            )
            .await
            .expect("the expired writer must observe its lost lease"),
            None,
            "pool recovery must not renew an expired writer"
        );
    }
    assert!(
        !release.is_closed(),
        "fencing does not discard the pending original"
    );
    assert_eq!(fixture.state.proxy_memory_budget.snapshot().0, charged);
    assert!(
        fixture
            .state
            .db
            .recover_request_source(fixture.identity, &locator)
            .await
            .unwrap(),
        "the recovery owner must fence the expired source"
    );
    assert!(
        !fixture
            .state
            .db
            .record_request_source_state(
                fixture.identity,
                &locator,
                length,
                digest,
                Some(true),
                false,
            )
            .await
            .unwrap(),
        "the old writer cannot acknowledge success after recovery takes ownership"
    );
    store.resume_writes_for_test(fixture.state.archive.clone());
    release.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let state: String = sqlx::query_scalar(
                "SELECT state FROM request_archive_spools WHERE request_id = $1",
            )
            .bind(fixture.request_id.to_string())
            .fetch_one(&fixture.state.db.pool)
            .await
            .unwrap();
            if state == "bound" && fixture.state.proxy_memory_budget.snapshot().0 == 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the durable completion must repair the fenced source and release its raw budget");
    let original = fixture.state.archive.get(&locator).await.unwrap();
    assert_eq!(original.len(), length);
    assert_eq!(*blake3::hash(&original).as_bytes(), digest);
    assert!(
        std::str::from_utf8(&original)
            .unwrap()
            .contains("provider_secret_field")
    );
    fixture.assert_completed(true).await;
}

async fn fenced_source_upload_contract(database_url: String) {
    use crate::gateway_body::request_spool::{MemoryObjectStore, RequestSpoolAdmission};
    use std::time::Duration;

    let store = MemoryObjectStore::new();
    let release = store.pause_next_write();
    let admission =
        RequestSpoolAdmission::new(std::path::PathBuf::new()).with_memory_store(store.clone());
    let mut fixture =
        Fixture::new_with_source(database_url, true, Some("openai"), Some(admission)).await;
    let source = fixture.source.take().unwrap();
    let locator = source.object_locator().unwrap().to_owned();
    let length = source.len();
    let digest = source.digest();
    let (outcome, receiver) = tokio::sync::watch::channel(None);
    // Register the actual owner while the only object-store Put is paused.
    assert!(
        tokio::time::timeout(
            Duration::from_millis(500),
            fixture.state.db.wait_request_source_upload(
                fixture.identity,
                &locator,
                length,
                digest,
                receiver.clone(),
            ),
        )
        .await
        .is_err()
    );
    // Fencing schedules cleanup before a cleaner claims its own lease.
    sqlx::query("UPDATE archive_staging_attempts SET state = 'cleanup_pending', lease_owner = NULL, lease_token = NULL, lease_expires_at = NULL, next_cleanup_at = updated_at WHERE attempt_id = $1")
        .bind(fixture.request_id.to_string()).execute(&fixture.state.db.pool).await.unwrap();
    assert_eq!(
        tokio::time::timeout(
            Duration::from_millis(500),
            fixture.state.db.wait_request_source_upload(
                fixture.identity,
                &locator,
                length,
                digest,
                receiver.clone(),
            ),
        )
        .await
        .unwrap(),
        None,
        "a staging fence must stop the old writer without renewing its lease"
    );
    let stage: String =
        sqlx::query_scalar("SELECT state FROM archive_staging_attempts WHERE attempt_id = $1")
            .bind(fixture.request_id.to_string())
            .fetch_one(&fixture.state.db.pool)
            .await
            .unwrap();
    assert_eq!(
        stage, "cleanup_pending",
        "heartbeat cannot reclaim the fence"
    );
    let wrong_owner = ArchiveSpoolIdentity {
        reservation_id: Uuid::now_v7(),
        ..fixture.identity
    };
    assert_eq!(
        fixture
            .state
            .db
            .wait_request_source_upload(wrong_owner, &locator, length, digest, receiver)
            .await,
        None,
        "a different request reservation must still cancel its upload"
    );
    drop(outcome);
    assert!(!release.is_closed());
    assert!(fixture.state.proxy_memory_budget.snapshot().0 > 0);
    store.resume_writes_for_test(fixture.state.archive.clone());
    release.send(()).unwrap();
    assert!(source.upload_outcome().await);
    drop(source);
    let original = fixture.state.archive.get(&locator).await.unwrap();
    assert_eq!(original.len(), length);
    assert_eq!(*blake3::hash(&original).as_bytes(), digest);
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let state: String = sqlx::query_scalar(
                "SELECT state FROM request_archive_spools WHERE request_id = $1",
            )
            .bind(fixture.request_id.to_string())
            .fetch_one(&fixture.state.db.pool)
            .await
            .unwrap();
            if state == "bound" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("durable completion repairs the fenced metadata");
    fixture.assert_completed(true).await;
}

async fn lost_source_writer_contract(database_url: String) {
    use crate::gateway_body::request_spool::{MemoryObjectStore, RequestSpoolAdmission};

    let store = MemoryObjectStore::new();
    let release = store.pause_next_write();
    let admission = RequestSpoolAdmission::new(std::path::PathBuf::new()).with_memory_store(store);
    let mut fixture = Fixture::new_with_source_order(
        database_url.clone(),
        true,
        Some("openai"),
        Some(admission),
        ArchiveBeforeTerminal::LostSourceWithJournal,
        true,
    )
    .await;
    let source = fixture.source.take().unwrap();
    let locator = source.object_locator().unwrap().to_owned();
    let live: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM archive_staging_attempts WHERE attempt_id = $1 AND state = 'writing'",
    )
    .bind(fixture.request_id.to_string())
    .fetch_one(&fixture.state.db.pool)
    .await
    .unwrap();
    assert_eq!(
        live,
        1,
        "source writer did not register: {}",
        fixture.state.db.gateway_persistence_metrics()
    );
    sqlx::query("UPDATE request_records SET completed_at = $1 WHERE id = $2")
        .bind(unix_millis() - 24 * 60 * 60 * 1000)
        .bind(fixture.request_id.to_string())
        .execute(&fixture.state.db.pool)
        .await
        .unwrap();
    fixture.assert_deferred().await;
    assert!(
        !fixture
            .state
            .db
            .recover_request_source(fixture.identity, &locator)
            .await
            .unwrap()
    );
    let original = source.read_all().await.unwrap();
    source.abort_writer_for_test().await;
    drop(source);
    assert!(release.send(()).is_err());
    sqlx::query("DELETE FROM request_archive_spools WHERE request_id = $1")
        .bind(fixture.request_id.to_string())
        .execute(&fixture.state.db.pool)
        .await
        .unwrap();
    sqlx::query("DELETE FROM archive_staging_attempts WHERE attempt_id = $1")
        .bind(fixture.request_id.to_string())
        .execute(&fixture.state.db.pool)
        .await
        .unwrap();
    assert!(
        !fixture
            .state
            .db
            .recover_request_source(fixture.identity, &locator)
            .await
            .unwrap(),
        "missing registration must establish a fence, not declare an immediate gap"
    );
    sqlx::query("UPDATE archive_staging_attempts SET lease_expires_at = 0 WHERE attempt_id = $1 AND state = 'writing'")
        .bind(fixture.request_id.to_string()).execute(&fixture.state.db.pool).await.unwrap();
    fixture.reconnect_worker(&database_url).await;
    assert!(fixture.state.archive.get(&locator).await.is_err());
    let owner = fixture.claim().await;
    assert!(
        !crate::worker::archive_session_body(&fixture.state, owner, fixture.request_id)
            .await
            .unwrap()
    );
    let skipped: String = sqlx::query_scalar("SELECT semantic_snapshot_json FROM conversation_projection_outbox WHERE request_id = $1 AND projected_at IS NOT NULL")
        .bind(fixture.request_id.to_string()).fetch_one(&fixture.state.db.pool).await.unwrap();
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&skipped).unwrap()["session_body_skip"],
        "session_body_skipped_missing_source"
    );
    let observations: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM conversation_observations WHERE request_id = $1")
            .bind(fixture.request_id.to_string())
            .fetch_one(&fixture.state.db.pool)
            .await
            .unwrap();
    assert_eq!(
        observations, 0,
        "an aborted original cannot become a fabricated training turn"
    );
    assert!(
        fixture
            .state
            .archive
            .raw_capture_failed(fixture.identity.tenant_id, fixture.request_id, "request")
            .await
            .unwrap()
    );
    assert!(
        !fixture
            .state
            .db
            .record_request_source_state(
                fixture.identity,
                &locator,
                2,
                *blake3::hash(b"{}").as_bytes(),
                Some(true),
                false,
            )
            .await
            .unwrap()
    );
    let state: String =
        sqlx::query_scalar("SELECT state FROM request_archive_spools WHERE request_id = $1")
            .bind(fixture.request_id.to_string())
            .fetch_one(&fixture.state.db.pool)
            .await
            .unwrap();
    assert_eq!(state, "gap", "a fenced writer cannot resurrect the source");

    let db = &fixture.state.db;
    let financial = async || {
        sqlx::query_as::<_, (String, String, i64, i64)>(
            "SELECT receipt_id, receipt_digest, cost_micros,
               (SELECT count(*) FROM ledger_entries l WHERE l.source=p.reservation_id AND l.kind='usage')
             FROM pending_proxy_settlements p WHERE request_id=$1 AND reservation_id=$2 AND state='applied'",
        )
        .bind(fixture.request_id.to_string())
        .bind(fixture.identity.reservation_id.to_string())
        .fetch_one(&db.pool)
        .await
        .unwrap()
    };
    let before = financial().await;
    assert_eq!((before.2, before.3), (2, 1));
    let receipt = Uuid::parse_str(&before.0).unwrap();
    let mut drain = Box::pin(fixture.state.drain_proxy_tasks());
    assert!(futures_util::poll!(&mut drain).is_pending());
    assert!(
        fixture
            .state
            .pending_terminals
            .contains_receipt_for_test(receipt)
    );

    // The independent recovery writer has the original bytes. Exercise both
    // orders: a receipt after the skip, and a stale skip after the receipt.
    let archive = &fixture.state.archive;
    let object = archive
        .put_tenant_content(fixture.identity.tenant_id, original.clone())
        .await
        .unwrap();
    archive
        .settle_raw_capture(
            fixture.identity.tenant_id,
            fixture.request_id,
            "request",
            &object,
        )
        .await
        .unwrap();
    let digest = *blake3::hash(&original).as_bytes();
    db.record_request_source(fixture.identity, &locator, original.len(), digest, true)
        .await
        .unwrap();
    assert!(!archive.source_object_exists(&locator).await.unwrap());
    tokio::time::timeout(std::time::Duration::from_secs(5), drain)
        .await
        .unwrap_or_else(|_| {
            let journal = &fixture.state.pending_terminals;
            panic!(
                "the late bound CAS original must allow drain before another worker claim: resident={}, awaiting_source={}, retained={}",
                journal.resident_for_test(receipt),
                journal.settled_awaiting_source_for_test(receipt),
                journal.contains_receipt_for_test(receipt),
            )
        });
    assert!(
        !fixture
            .state
            .pending_terminals
            .contains_receipt_for_test(receipt)
    );
    assert_eq!(financial().await, before);
    let reopened: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM conversation_projection_outbox o
         JOIN request_records r ON r.id=o.request_id AND r.tenant_id=o.tenant_id AND r.key_id=o.key_id
         WHERE r.id=$1 AND r.request_object=$2 AND o.projected_at IS NULL
           AND o.semantic_snapshot_json IS NULL AND o.semantic_payload_snapshot_json IS NULL
           AND o.lease_owner='session-body-rebuild' AND o.terminal_lease_owner IS NULL",
    )
    .bind(fixture.request_id.to_string())
    .bind(&locator)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(reopened, 1, "drain cannot consume the reopened work");
    let owner = fixture.claim_ready().await;
    db.record_request_source(fixture.identity, &locator, original.len(), digest, true)
        .await
        .unwrap();
    assert!(
        db.skip_session_body_archive(owner, fixture.request_id, MISSING_SOURCE)
            .await
            .unwrap()
    );
    fixture
        .assert_completed_by(fixture.claim_ready().await, true)
        .await;
    let events = fixture.projected_event_ids().await;
    db.record_request_source(fixture.identity, &locator, original.len(), digest, true)
        .await
        .unwrap();
    assert_eq!(fixture.projected_event_ids().await, events);
    assert!(
        db.claim_conversation_archive_tasks(Uuid::now_v7(), 32)
            .await
            .unwrap()
            .iter()
            .all(|task| task.request_id != fixture.request_id)
    );
    assert_eq!(financial().await, before);
}

async fn source_failure_contract(database_url: String) {
    failed_source_metadata_contract(database_url.clone()).await;
    expired_live_source_writer_contract(database_url.clone()).await;
    fenced_source_upload_contract(database_url.clone()).await;
    lost_source_writer_contract(database_url).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sqlite_source_failed_state_write_retries_and_lost_writer_converges() {
    run_sqlite(source_failure_contract).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn postgres_source_failed_state_write_retries_and_lost_writer_converges() {
    run_postgres(
        Some("source R2 PostgreSQL regression must not silently skip"),
        source_failure_contract,
    )
    .await;
}

#[tokio::test]
async fn sqlite_source_identity_recovers_after_request_drop_and_missing_binding() {
    run_sqlite(source_contract).await;
}

#[tokio::test]
async fn postgres_source_identity_recovers_after_request_drop_and_missing_binding() {
    run_postgres(
        Some("missing source registration requires PostgreSQL"),
        source_contract,
    )
    .await;
}

fn archive_bodies() -> [(BufferedArchivePurpose, Bytes); 2] {
    [
        (BufferedArchivePurpose::Request, Bytes::from_static(br#"{"messages":[{"role":"user","content":"archive question"}]}"#)),
        (BufferedArchivePurpose::Response, Bytes::from_static(br#"{"choices":[{"message":{"role":"assistant","content":"archive assistant answer"},"finish_reason":"stop"}]}"#)),
    ]
}

#[tokio::test]
async fn rejected_raw_bind_yields_only_the_current_archive_claim() {
    run_sqlite(rejected_raw_bind_contract).await;
    run_postgres(None, rejected_raw_bind_contract).await;
}

async fn rejected_raw_bind_contract(url: String) {
    for rejected_side in ["request", "response"] {
        let fixture = Fixture::new(url.clone(), false).await;
        let db = &fixture.state.db;
        let archive = &fixture.state.archive;
        let id = fixture.request_id;
        let tenant = fixture.key.tenant_id;
        let mut expected = None;
        for (side, (_, bytes)) in ["request", "response"].into_iter().zip(archive_bodies()) {
            let object = archive.put_tenant_content(tenant, bytes).await.unwrap();
            archive
                .publish_raw_capture(tenant, id, side, &object)
                .await
                .unwrap();
            if side == rejected_side {
                expected = Some(object.object_locator);
            }
        }
        // A published capture cannot replace a different, unverified pointer.
        // This is a bind refusal with a live owner, not a lost claim.
        let changed = archive
            .put_tenant_content(tenant, Bytes::from_static(b"{}"))
            .await
            .unwrap();
        let update = if rejected_side == "request" {
            "UPDATE request_records SET request_object=$1 WHERE id=$2 AND request_object=$3"
        } else {
            "UPDATE request_records SET response_object=$1 WHERE id=$2 AND response_object=$3"
        };
        let replace = async |new: &str, old: &str| {
            let result = sqlx::query(sqlx::AssertSqlSafe(update))
                .bind(new)
                .bind(id.to_string())
                .bind(old)
                .execute(&db.pool)
                .await
                .unwrap();
            assert_eq!(result.rows_affected(), 1);
        };
        replace(
            &changed.object_locator,
            &format!("gap://{id}/{rejected_side}"),
        )
        .await;
        let stale = fixture.assert_deferred().await;
        replace(&expected.unwrap(), &changed.object_locator).await;
        let replacement = fixture.claim().await;
        db.defer_session_body_archive(stale, id).await.unwrap();
        fixture.assert_completed_by(replacement, true).await;
    }
}

async fn terminal_archive_order_contract(database_url: String) {
    for archive_before_terminal in [
        ArchiveBeforeTerminal::Bound,
        ArchiveBeforeTerminal::Pending,
        ArchiveBeforeTerminal::UnownedResponse,
    ] {
        let fixture = Fixture::new_with_source_order(
            database_url.clone(),
            false,
            None,
            None,
            archive_before_terminal,
            true,
        )
        .await;
        if archive_before_terminal != ArchiveBeforeTerminal::Bound {
            let locator: String =
                sqlx::query_scalar("SELECT response_object FROM request_records WHERE id = $1")
                    .bind(fixture.request_id.to_string())
                    .fetch_one(&fixture.state.db.pool)
                    .await
                    .unwrap();
            assert_eq!(locator, format!("gap://{}/response", fixture.request_id));
            fixture.capture().await;
            assert!(response_archive_spool::process_one_for_test(&fixture.state).await);
            assert!(response_archive_spool::process_one_for_test(&fixture.state).await);
        }
        let row = sqlx::query(
            "SELECT request_object, response_object FROM request_records WHERE id = $1",
        )
        .bind(fixture.request_id.to_string())
        .fetch_one(&fixture.state.db.pool)
        .await
        .unwrap();
        for ((purpose, expected), field) in archive_bodies()
            .into_iter()
            .zip(["request_object", "response_object"])
        {
            let locator = row.get::<String, _>(field);
            assert!(!locator.starts_with("gap://"), "{field}: {locator}");
            let actual = fixture.state.archive.get(&locator).await.unwrap();
            assert_eq!(actual.as_ref(), expected.as_ref(), "{purpose:?}");
            assert_eq!(blake3::hash(&actual), blake3::hash(&expected));
        }
        fixture.assert_completed(true).await;
        let effects = sqlx::query("SELECT (SELECT COUNT(*) FROM ledger_entries WHERE source = $1 AND kind = 'usage') AS settlements, (SELECT COUNT(*) FROM request_events WHERE request_id = $2 AND event_kind = 'finished') AS finishes")
            .bind(fixture.identity.reservation_id.to_string()).bind(fixture.request_id.to_string())
            .fetch_one(&fixture.state.db.pool).await.unwrap();
        assert_eq!(effects.get::<i64, _>("settlements"), 1);
        // This fixture invokes deferred financial completion directly, without
        // an operational receipt. Only that receipt publishes `finished`.
        let operational_receipts: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM proxy_operational_terminals WHERE request_id = $1",
        )
        .bind(fixture.request_id.to_string())
        .fetch_one(&fixture.state.db.pool)
        .await
        .unwrap();
        assert_eq!(operational_receipts, 0);
        assert_eq!(effects.get::<i64, _>("finishes"), 0);

        // A delayed source completion must not allocate an event cursor after
        // the financial terminal has closed its request owner.
        let cursors_before: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM request_event_locators WHERE request_id = $1")
                .bind(fixture.request_id.to_string())
                .fetch_one(&fixture.state.db.pool)
                .await
                .unwrap();
        fixture
            .state
            .db
            .publish_proxy_started_event(fixture.identity)
            .await
            .unwrap();
        let cursors_after: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM request_event_locators WHERE request_id = $1")
                .bind(fixture.request_id.to_string())
                .fetch_one(&fixture.state.db.pool)
                .await
                .unwrap();
        assert_eq!(cursors_after, cursors_before);
        let orphaned: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM request_event_locators locator LEFT JOIN request_events event ON event.event_id = locator.id AND event.event_at = locator.created_at WHERE locator.request_id = $1 AND event.event_id IS NULL")
            .bind(fixture.request_id.to_string()).fetch_one(&fixture.state.db.pool).await.unwrap();
        assert_eq!(orphaned, 0);
    }
}

#[tokio::test]
async fn sqlite_archive_binding_and_financial_terminal_preserve_bodies_in_both_orders() {
    run_sqlite(terminal_archive_order_contract).await;
}

#[tokio::test]
async fn postgres_archive_binding_and_financial_terminal_preserve_bodies_in_both_orders() {
    run_postgres(
        Some("archive terminal ordering PostgreSQL regression requires its CI database"),
        terminal_archive_order_contract,
    )
    .await;
}

async fn semantic_coverage_committed_recovery_contract(database_url: String) {
    for fault in ["archive_commit_ack", "coverage_put"] {
        let fixture = Fixture::new(database_url.clone(), true).await;
        fixture.capture().await;
        // Commit both original raw publications through their real owners
        // before exercising the separate semantic archive boundary.
        assert!(response_archive_spool::process_one_for_test(&fixture.state).await);
        assert!(response_archive_spool::process_one_for_test(&fixture.state).await);
        let locators = fixture
            .state
            .db
            .session_body_locators(fixture.request_id)
            .await
            .unwrap();
        assert!(
            !locators.pending,
            "the fault must exercise this request's completed raw publications"
        );
        assert!(!locators.request.starts_with("gap:"));
        assert!(
            locators
                .response
                .as_deref()
                .is_some_and(|locator| !locator.starts_with("gap:"))
        );

        let owner = fixture.claim().await;
        let result = Database::with_semantic_coverage_fault(
            fault,
            crate::worker::archive_session_body(&fixture.state, owner, fixture.request_id),
        )
        .await;
        assert!(
            result.is_err(),
            "fault must occur after the actual SQL commit: {fault}"
        );
        let db = &fixture.state.db;
        let before: (i64, String, String) = sqlx::query_as(
            "SELECT p.projected_at, p.lease_owner, o.leaf_node_hash FROM conversation_projection_outbox p JOIN conversation_observations o ON o.request_id=p.request_id WHERE p.request_id=$1"
        ).bind(fixture.request_id.to_string()).fetch_one(&db.pool).await.unwrap();
        assert_eq!(before.1, "semantic-coverage-v2");
        let mut transaction = db.pool.begin().await.unwrap();
        assert!(
            !crate::db::archive_staging::conversation_archive_committed(
                &mut transaction,
                &fixture.request_id.to_string()
            )
            .await
            .unwrap(),
            "pending coverage must protect staging"
        );
        sqlx::query(
            "UPDATE conversation_projection_outbox SET lease_owner=NULL WHERE request_id=$1",
        )
        .bind(fixture.request_id.to_string())
        .execute(&mut *transaction)
        .await
        .unwrap();
        assert!(
            !crate::db::archive_staging::conversation_archive_committed(
                &mut transaction,
                &fixture.request_id.to_string()
            )
            .await
            .unwrap(),
            "projected pending publication with NULL owner is not receipt acknowledgement"
        );
        transaction.rollback().await.unwrap();

        assert_eq!(
            db.delete_durably_retired_conversation_outbox(100, i64::MAX)
                .await
                .unwrap(),
            0,
            "expiry cannot discard an unconsumed coverage obligation"
        );
        let snapshot: String = sqlx::query_scalar(
            "SELECT semantic_snapshot_json FROM conversation_projection_outbox WHERE request_id=$1",
        )
        .bind(fixture.request_id.to_string())
        .fetch_one(&db.pool)
        .await
        .unwrap();
        let snapshot: serde_json::Value = serde_json::from_str(&snapshot).unwrap();
        let publication: crate::archive::SemanticPublication =
            serde_json::from_value(snapshot["semantic_coverage_pending"].clone()).unwrap();
        let receipt = format!(
            "tenants/{}/semantic/v2/requests/{}/{}-coverage.json",
            fixture.key.tenant_id, fixture.request_id, publication.revision
        );
        assert!(fixture.state.archive.get(&receipt).await.is_err());
        // Recovery itself can fail without losing the durable obligation.
        assert!(
            Database::with_semantic_coverage_fault("coverage_put", db.recover_semantic_coverage())
                .await
                .is_err()
        );
        let retained: String = sqlx::query_scalar(
            "SELECT lease_owner FROM conversation_projection_outbox WHERE request_id=$1",
        )
        .bind(fixture.request_id.to_string())
        .fetch_one(&db.pool)
        .await
        .unwrap();
        assert_eq!(retained, "semantic-coverage-v2");
        db.recover_semantic_coverage().await.unwrap();
        assert!(
            !fixture
                .state
                .archive
                .get(&receipt)
                .await
                .unwrap()
                .is_empty()
        );
        let after: (i64, Option<String>, String) = sqlx::query_as(
            "SELECT p.projected_at, p.lease_owner, o.leaf_node_hash FROM conversation_projection_outbox p JOIN conversation_observations o ON o.request_id=p.request_id WHERE p.request_id=$1"
        ).bind(fixture.request_id.to_string()).fetch_one(&db.pool).await.unwrap();
        assert_eq!(
            (after.0, &after.2),
            (before.0, &before.2),
            "recovery must not reproject the leaf or SQL acknowledgement"
        );
        assert_eq!(after.1.as_deref(), Some("semantic-raw-retire-v1"));
        assert!(
            db.conversation_source_archived(fixture.request_id)
                .await
                .unwrap(),
            "actual coverage receipt ACK permits staging cleanup"
        );

        // An unrelated global carrier receipt is deliberately unreadable as
        // ownership metadata. Logical retirement must not enumerate that
        // namespace, and must leave its bytes/cleanup responsibility untouched.
        let unrelated_owner = "carrier-owners/v1/unrelated-incomplete-owner.json";
        fixture
            .state
            .archive
            .put(
                unrelated_owner,
                Bytes::from_static(b"unrelated active owner"),
            )
            .await
            .unwrap();
        // The root replacement really commits, then its ACK is lost. The
        // original outbox remains a retryable owner of the exact retirement.
        assert!(
            Database::with_semantic_coverage_fault(
                "raw_retirement_marker_ack",
                db.recover_semantic_raw_retirement()
            )
            .await
            .is_err()
        );
        let retained: Option<String> = sqlx::query_scalar(
            "SELECT lease_owner FROM conversation_projection_outbox WHERE request_id=$1",
        )
        .bind(fixture.request_id.to_string())
        .fetch_one(&db.pool)
        .await
        .unwrap();
        assert_eq!(retained.as_deref(), Some("semantic-raw-retire-v1"));
        assert!(db.recover_semantic_raw_retirement().await.unwrap());
        assert!(
            !db.recover_semantic_raw_retirement().await.unwrap(),
            "an empty follow-up page must stop draining"
        );
        let retired: Option<String> = sqlx::query_scalar(
            "SELECT lease_owner FROM conversation_projection_outbox WHERE request_id=$1",
        )
        .bind(fixture.request_id.to_string())
        .fetch_one(&db.pool)
        .await
        .unwrap();
        assert!(retired.is_none());
        assert_eq!(
            fixture.state.archive.get(unrelated_owner).await.unwrap(),
            Bytes::from_static(b"unrelated active owner")
        );
        let manifest = fixture
            .state
            .archive
            .get_semantic_manifest_streamed(fixture.key.tenant_id, &publication.manifest)
            .await
            .unwrap();
        let sources = manifest.raw_sources.unwrap();
        // Frozen history keeps its exact bytes; its read interpretation uses
        // the same current canonical handoff as physical GC classification.
        let mut frozen = db
            .request_archive_refs(fixture.key.key_id, fixture.request_id)
            .await
            .unwrap();
        frozen.request_object = sources.request.object_locator.clone();
        frozen.response_object = Some(sources.response.as_ref().unwrap().object_locator.clone());
        frozen.request_archive_state = crate::model::RequestArchiveState::Bound;
        frozen.response_archive_state = crate::model::RequestArchiveState::Bound;
        frozen.request_archive_reason = None;
        frozen.response_archive_reason = None;
        frozen.semantic_archive = None;
        let immutable = serde_json::to_vec(&frozen).unwrap();
        let resolved = db
            .resolve_history_raw_archive_roots(
                fixture.key.tenant_id,
                fixture.key.key_id,
                frozen.clone(),
            )
            .await
            .unwrap();
        assert_eq!(
            resolved.request_archive_reason.as_deref(),
            Some("raw_retired_semantic_archive")
        );
        assert_eq!(
            resolved.response_archive_reason.as_deref(),
            Some("raw_retired_semantic_archive")
        );
        assert!(resolved.semantic_archive.is_some());
        assert_eq!(serde_json::to_vec(&frozen).unwrap(), immutable);
        let foreign = db
            .resolve_history_raw_archive_roots(
                fixture.key.tenant_id,
                Uuid::now_v7(),
                frozen.clone(),
            )
            .await
            .unwrap();
        assert_eq!(serde_json::to_vec(&foreign).unwrap(), immutable);
        let mut unconfigured_db = db.clone();
        unconfigured_db.archive = None;
        let unchanged = unconfigured_db
            .resolve_history_raw_archive_roots(
                fixture.key.tenant_id,
                fixture.key.key_id,
                frozen.clone(),
            )
            .await
            .unwrap();
        assert_eq!(serde_json::to_vec(&unchanged).unwrap(), immutable);
        let unavailable_archive = crate::archive::ArchiveStore::memory_for_test();
        unavailable_archive
            .restore_durable_root(
                &format!(
                    "tenants/{}/semantic/v2/requests/{}/1.json",
                    fixture.key.tenant_id, fixture.request_id
                ),
                Bytes::from_static(b"unreadable optional publication metadata"),
            )
            .await
            .unwrap();
        let unavailable_db = db.clone().with_archive(unavailable_archive);
        let unchanged = unavailable_db
            .resolve_history_raw_archive_roots(
                fixture.key.tenant_id,
                fixture.key.key_id,
                frozen.clone(),
            )
            .await
            .unwrap();
        assert_eq!(serde_json::to_vec(&unchanged).unwrap(), immutable);
        assert!(
            unavailable_db
                .resolve_raw_archive_roots(fixture.key.tenant_id, frozen.clone(),)
                .await
                .is_err()
        );
        let mut pending = frozen.clone();
        pending.request_archive_state = crate::model::RequestArchiveState::Pending;
        pending.response_archive_state = crate::model::RequestArchiveState::Bound;
        pending.request_archive_reason = Some("archive_pending".into());
        let pending_bytes = serde_json::to_vec(&pending).unwrap();
        let unresolved = db
            .resolve_history_raw_archive_roots(
                fixture.key.tenant_id,
                Uuid::now_v7(),
                pending.clone(),
            )
            .await
            .unwrap();
        assert_eq!(serde_json::to_vec(&unresolved).unwrap(), pending_bytes);
        pending.response_object = Some("legacy-uncovered-response".into());
        let mixed_bytes = serde_json::to_vec(&pending).unwrap();
        let mixed = db
            .resolve_history_raw_archive_roots(fixture.key.tenant_id, fixture.key.key_id, pending)
            .await
            .unwrap();
        assert_eq!(serde_json::to_vec(&mixed).unwrap(), mixed_bytes);
        let mut inline_response = frozen.clone();
        inline_response.response_object = None;
        inline_response.response_json = Some(serde_json::json!({"legacy": "inline"}));
        let inline_bytes = serde_json::to_vec(&inline_response).unwrap();
        let inline_resolved = db
            .resolve_history_raw_archive_roots(
                fixture.key.tenant_id,
                fixture.key.key_id,
                inline_response,
            )
            .await
            .unwrap();
        assert_eq!(serde_json::to_vec(&inline_resolved).unwrap(), inline_bytes);
        let mut other_locator = frozen.clone();
        other_locator.request_object =
            format!("{}/different-source", sources.request.object_locator);
        let unmatched_bytes = serde_json::to_vec(&other_locator).unwrap();
        let unmatched = db
            .resolve_history_raw_archive_roots(
                fixture.key.tenant_id,
                fixture.key.key_id,
                other_locator.clone(),
            )
            .await
            .unwrap();
        assert_eq!(serde_json::to_vec(&unmatched).unwrap(), unmatched_bytes);
        assert_eq!(serde_json::to_vec(&other_locator).unwrap(), unmatched_bytes);
        for (side, source) in [
            ("request", sources.request),
            ("response", sources.response.unwrap()),
        ] {
            assert!(
                fixture
                    .state
                    .archive
                    .raw_capture_reference(fixture.key.tenant_id, fixture.request_id, side)
                    .await
                    .unwrap()
                    .is_none()
            );
            assert!(matches!(
                fixture
                    .state
                    .archive
                    .settle_raw_capture(fixture.key.tenant_id, fixture.request_id, side, &source)
                    .await
                    .unwrap(),
                crate::archive::RawPublicationSettlement::Retired { .. }
            ));
            // This is reference retirement only. Shared physical CAS remains
            // protected until its independent history/read/publication GC proof.
            fixture
                .state
                .archive
                .verify_tenant_content(fixture.key.tenant_id, &source)
                .await
                .unwrap();
        }
        db.recover_semantic_coverage().await.unwrap();
        assert!(
            !crate::worker::archive_session_body(&fixture.state, owner, fixture.request_id)
                .await
                .unwrap()
        );
        retention_tests::expired_outbox_contract(
            &fixture,
            &before.2,
            &frozen,
            &resolved,
            &other_locator,
        )
        .await;
    }
    let skipped = Fixture::new(database_url.clone(), true).await;
    let owner = skipped.claim().await;
    assert!(
        skipped
            .state
            .db
            .skip_session_body_archive(owner, skipped.request_id, "missing_source")
            .await
            .unwrap()
    );
    let mut transaction = skipped.state.db.pool.begin().await.unwrap();
    assert!(
        !crate::db::archive_staging::conversation_archive_committed(
            &mut transaction,
            &skipped.request_id.to_string()
        )
        .await
        .unwrap(),
        "real skip records session_body but is not a coverage ACK"
    );
    transaction.rollback().await.unwrap();
}

#[tokio::test]
async fn sqlite_semantic_coverage_recovers_committed_archive_and_failed_put() {
    run_sqlite(semantic_coverage_committed_recovery_contract).await;
}

#[tokio::test]
async fn postgres_semantic_coverage_recovers_committed_archive_and_failed_put() {
    run_postgres(
        Some("semantic coverage recovery requires real PostgreSQL"),
        semantic_coverage_committed_recovery_contract,
    )
    .await;
}

struct CoverageWorkerGuard {
    request: Uuid,
    gate: std::sync::Arc<(tokio::sync::Notify, tokio::sync::Notify)>,
    worker: tokio::task::AbortHandle,
}
impl Drop for CoverageWorkerGuard {
    fn drop(&mut self) {
        Database::clear_coverage_read_gate_for_test(self.request);
        self.gate.1.notify_one();
        self.worker.abort();
    }
}

async fn coverage_read_does_not_block_body_worker_contract(database_url: String) {
    let historical = Fixture::new(database_url.clone(), true).await;
    historical.capture().await;
    assert!(response_archive_spool::process_one_for_test(&historical.state).await);
    assert!(response_archive_spool::process_one_for_test(&historical.state).await);
    let owner = historical.claim().await;
    let fault = Database::with_semantic_coverage_fault(
        "archive_commit_ack",
        crate::worker::archive_session_body(&historical.state, owner, historical.request_id),
    )
    .await
    .expect_err("the historical archive must lose its ACK after commit");
    assert_eq!(
        fault.diagnostic_category(),
        "injected_semantic_coverage_boundary"
    );
    let mut fresh = Fixture::new(database_url, true).await;
    // Both tasks use exactly the same backing objects.
    fresh.state.archive = historical.state.archive.clone();
    fresh.state.db = fresh
        .state
        .db
        .clone()
        .with_archive(fresh.state.archive.clone());
    fresh.capture().await;
    assert!(response_archive_spool::process_one_for_test(&fresh.state).await);
    assert!(response_archive_spool::process_one_for_test(&fresh.state).await);
    let financial_events = fresh.projected_event_ids().await;
    assert_eq!(financial_events.len(), 1);
    // The full worker starts all its periodic roles on the first tick. Finish
    // opening and returning its PostgreSQL connections before timing recovery.
    for mut connection in fresh.state.db.hold_group_snapshot_pool_for_tests().await {
        connection.return_to_pool().await;
    }
    // Hold only the fresh row, on the other pool. The real claim uses SKIP
    // LOCKED, so it cannot reach the raw read before the historical GET stalls.
    let mut admission = historical.state.db.pool.begin().await.unwrap();
    let held = sqlx::query(
        "UPDATE conversation_projection_outbox SET terminal_lease_expires_at=0
         WHERE request_id=$1 AND projected_at IS NULL AND attempts=0
           AND terminal_lease_owner IS NULL
           AND EXISTS (SELECT 1 FROM conversation_projection_outbox h
                       WHERE h.request_id=$2 AND h.projected_at IS NOT NULL
                         AND h.lease_owner='semantic-coverage-v2')",
    )
    .bind(fresh.request_id.to_string())
    .bind(historical.request_id.to_string())
    .execute(&mut *admission)
    .await
    .unwrap();
    assert_eq!(
        held.rows_affected(),
        1,
        "historical coverage must be pending and the fresh body unclaimed before worker startup"
    );
    let gate = Database::gate_coverage_read_for_test(historical.request_id);
    let fresh_gate = Database::gate_coverage_read_for_test(fresh.request_id);
    let (stop, shutdown) = tokio::sync::watch::channel(false);
    let worker = tokio::spawn(crate::worker::run_until_shutdown(
        fresh.state.clone(),
        shutdown,
    ));
    let _cleanup = CoverageWorkerGuard {
        request: historical.request_id,
        gate: gate.clone(),
        worker: worker.abort_handle(),
    };
    let _fresh_cleanup = CoverageWorkerGuard {
        request: fresh.request_id,
        gate: fresh_gate.clone(),
        worker: worker.abort_handle(),
    };
    tokio::time::timeout(std::time::Duration::from_secs(10), gate.0.notified())
        .await
        .expect("the real worker must enter historical manifest recovery");
    admission.commit().await.unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(10), fresh_gate.0.notified())
        .await
        .expect("a fresh archive must start during historical recovery");
    // Test exclusivity while the worker actually owns the raw read. A later
    // rolled-back stats/cursor conflict can release this lease and allow a retry.
    let live_claim = || async {
        sqlx::query_as::<_, (String, i64)>(
            "SELECT terminal_lease_owner, attempts FROM conversation_projection_outbox
             WHERE request_id=$1 AND projected_at IS NULL AND terminal_lease_expires_at>$2",
        )
        .bind(fresh.request_id.to_string())
        .bind(unix_millis())
        .fetch_one(&fresh.state.db.pool)
        .await
        .unwrap()
    };
    let first = live_claim().await;
    assert_eq!(first.1, 1, "one archive owner must claim the fresh body");
    let competitor = fresh
        .state
        .db
        .claim_conversation_archive_tasks(Uuid::now_v7(), 32)
        .await
        .unwrap();
    assert!(
        competitor
            .iter()
            .all(|task| task.request_id != fresh.request_id),
        "a competing worker must not claim a live raw read"
    );
    assert_eq!(live_claim().await, first, "the live owner must not change");

    // Ordinary writers can now overlap a new unnamed body. Hold a rebuild
    // to force a real conflict and observe the released lease before retry.
    let mut online = fresh.state.db.pool.begin().await.unwrap();
    crate::db::stats_lock::lock_request_stats_rebuild_in_transaction(&mut online)
        .await
        .unwrap();
    fresh_gate.1.notify_one();
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            let deferred: i64 = sqlx::query_scalar(
                "SELECT COUNT(*) FROM conversation_projection_outbox
                 WHERE request_id=$1 AND projected_at IS NULL AND terminal_lease_owner IS NULL
                   AND terminal_lease_expires_at>$2 AND lease_owner='terminal-v118'",
            )
            .bind(fresh.request_id.to_string())
            .bind(unix_millis())
            .fetch_one(&fresh.state.db.pool)
            .await
            .unwrap();
            if deferred == 1 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the busy stats gate must release ownership and schedule a retry");
    assert_eq!(fresh.projected_event_ids().await, financial_events);
    online.rollback().await.unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            let (projected, attempts): (Option<i64>, i64) = sqlx::query_as(
                "SELECT projected_at, attempts FROM conversation_projection_outbox WHERE request_id=$1",
            )
            .bind(fresh.request_id.to_string())
            .fetch_one(&fresh.state.db.pool)
            .await
            .unwrap();
            if projected.is_some() {
                assert!(attempts > first.1, "the released owner cannot commit");
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("eligible body must complete while historical GET is blocked");
    let completed_events = fresh.projected_event_ids().await;
    assert!(completed_events.contains(&financial_events[0]));
    assert_eq!(
        completed_events.len(),
        financial_events.len() + 1,
        "only one semantic archive write may commit, including after a retry"
    );
    gate.1.notify_one();
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            let owner: Option<String> = sqlx::query_scalar(
                "SELECT lease_owner FROM conversation_projection_outbox WHERE request_id=$1",
            )
            .bind(historical.request_id.to_string())
            .fetch_one(&fresh.state.db.pool)
            .await
            .unwrap();
            if owner.as_deref() != Some("semantic-coverage-v2") {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("historical recovery must resume after release");
    stop.send(true).unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(30), worker)
        .await
        .unwrap()
        .unwrap();
}

async fn raw_read_does_not_block_next_claim_contract(database_url: String) {
    let historical = Fixture::new(database_url.clone(), true).await;
    historical.capture().await;
    assert!(response_archive_spool::process_one_for_test(&historical.state).await);
    assert!(response_archive_spool::process_one_for_test(&historical.state).await);
    let gate = Database::gate_coverage_read_for_test(historical.request_id);
    let (stop, shutdown) = tokio::sync::watch::channel(false);
    let worker = tokio::spawn(crate::worker::run_until_shutdown(
        historical.state.clone(),
        shutdown,
    ));
    let _cleanup = CoverageWorkerGuard {
        request: historical.request_id,
        gate: gate.clone(),
        worker: worker.abort_handle(),
    };
    tokio::time::timeout(std::time::Duration::from_secs(10), gate.0.notified())
        .await
        .unwrap();
    let mut fresh = Fixture::new_with_source_order(
        database_url,
        true,
        None,
        None,
        ArchiveBeforeTerminal::Pending,
        false,
    )
    .await;
    fresh.state.archive = historical.state.archive.clone();
    fresh.state.db = fresh
        .state
        .db
        .clone()
        .with_archive(fresh.state.archive.clone());
    fresh.capture().await;
    let _ = response_archive_spool::process_one_for_test(&fresh.state).await;
    let _ = response_archive_spool::process_one_for_test(&fresh.state).await;
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            let done: Option<i64> = sqlx::query_scalar(
                "SELECT projected_at FROM conversation_projection_outbox WHERE request_id=$1",
            )
            .bind(fresh.request_id.to_string())
            .fetch_one(&fresh.state.db.pool)
            .await
            .unwrap();
            let terminal: Option<String> = sqlx::query_scalar(
                "SELECT statistics_outcome FROM terminal_projection_outbox WHERE request_id=$1 AND projected_at IS NOT NULL"
            ).bind(fresh.request_id.to_string()).fetch_optional(&fresh.state.db.pool).await.unwrap();
            let ledger: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM ledger_entries WHERE kind='usage' AND source=$1")
                .bind(fresh.identity.reservation_id.to_string()).fetch_one(&fresh.state.db.pool).await.unwrap();
            if done.is_some() && terminal.as_deref() == Some("applied") && ledger == 1 {
                let leaf: String = sqlx::query_scalar("SELECT leaf_node_hash FROM conversation_observations WHERE request_id=$1")
                    .bind(fresh.request_id.to_string()).fetch_one(&fresh.state.db.pool).await.unwrap();
                let turns = fresh.state.db.export_training_dialogue(fresh.identity.tenant_id, &leaf).await.unwrap();
                let encoded = turns.iter().flat_map(|turn| &turn.parts)
                    .map(serde_json::Value::to_string).collect::<Vec<_>>().join("\n");
                assert!(encoded.contains("archive question"));
                assert!(encoded.contains("archive assistant answer"));
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("blocked raw GET must not stop the next claim");
    let historical_projected: Option<i64> = sqlx::query_scalar(
        "SELECT projected_at FROM conversation_projection_outbox WHERE request_id=$1",
    )
    .bind(historical.request_id.to_string())
    .fetch_one(&fresh.state.db.pool)
    .await
    .unwrap();
    assert!(
        historical_projected.is_none(),
        "the fresh request must complete while historical raw GET remains gated"
    );

    sqlx::query("UPDATE conversation_projection_outbox SET lease_owner='replacement',terminal_lease_owner='replacement' WHERE request_id=$1").bind(historical.request_id.to_string()).execute(&fresh.state.db.pool).await.unwrap();
    gate.1.notify_one();
    stop.send(true).unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(10), worker)
        .await
        .unwrap()
        .unwrap();
    let ack: Option<i64> = sqlx::query_scalar(
        "SELECT projected_at FROM conversation_projection_outbox WHERE request_id=$1",
    )
    .bind(historical.request_id.to_string())
    .fetch_one(&fresh.state.db.pool)
    .await
    .unwrap();
    assert!(
        ack.is_none(),
        "lost owner must not acknowledge the blocked task"
    );
}

async fn raw_read_lost_owner_returns_without_shutdown(database_url: String) {
    let fixture = Fixture::new(database_url, true).await;
    fixture.capture().await;
    assert!(response_archive_spool::process_one_for_test(&fixture.state).await);
    assert!(response_archive_spool::process_one_for_test(&fixture.state).await);
    let owner = fixture.claim().await;
    let before: (Option<String>,Option<String>)=sqlx::query_as("SELECT semantic_snapshot_json,semantic_payload_snapshot_json FROM conversation_projection_outbox WHERE request_id=$1").bind(fixture.request_id.to_string()).fetch_one(&fixture.state.db.pool).await.unwrap();
    let gate = Database::gate_coverage_read_for_test(fixture.request_id);
    let state = fixture.state.clone();
    let request = fixture.request_id;
    let task =
        tokio::spawn(
            async move { crate::worker::archive_session_body(&state, owner, request).await },
        );
    let _cleanup = CoverageWorkerGuard {
        request,
        gate: gate.clone(),
        worker: task.abort_handle(),
    };
    tokio::time::timeout(std::time::Duration::from_secs(10), gate.0.notified())
        .await
        .unwrap();
    sqlx::query("UPDATE conversation_projection_outbox SET lease_owner='replacement',terminal_lease_owner='replacement' WHERE request_id=$1").bind(request.to_string()).execute(&fixture.state.db.pool).await.unwrap();
    gate.1.notify_one();
    assert!(
        !tokio::time::timeout(std::time::Duration::from_secs(10), task)
            .await
            .unwrap()
            .unwrap()
            .unwrap()
    );
    let unchanged: i64=sqlx::query_scalar("SELECT COUNT(*) FROM conversation_projection_outbox WHERE request_id=$1 AND projected_at IS NULL AND terminal_lease_owner='replacement'").bind(request.to_string()).fetch_one(&fixture.state.db.pool).await.unwrap();
    let after: (Option<String>,Option<String>)=sqlx::query_as("SELECT semantic_snapshot_json,semantic_payload_snapshot_json FROM conversation_projection_outbox WHERE request_id=$1").bind(request.to_string()).fetch_one(&fixture.state.db.pool).await.unwrap();
    assert_eq!(
        after, before,
        "lost owner must preserve the original terminal snapshots"
    );
    assert_eq!(
        unchanged, 1,
        "lost owner must return naturally without preparing or acknowledging"
    );
}

#[tokio::test]
async fn postgres_coverage_read_does_not_block_body_worker() {
    let isolated = postgres_database(Some("requires CI PostgreSQL"))
        .await
        .unwrap();
    fair_archive_queue_contract(isolated.url().to_owned()).await;
    coverage_read_does_not_block_body_worker_contract(isolated.url().to_owned()).await;
    raw_read_does_not_block_next_claim_contract(isolated.url().to_owned()).await;
    raw_read_lost_owner_returns_without_shutdown(isolated.url().to_owned()).await;
    isolated.cleanup().await;
}

#[tokio::test]
async fn sqlite_admission_event_precedes_queued_archive_and_preserves_raw_body() {
    run_sqlite(queued_archive_event_contract).await;
}

#[tokio::test]
async fn postgres_admission_event_precedes_queued_archive_and_preserves_raw_body() {
    run_postgres(
        Some("PostgreSQL archive event contract requires its service"),
        queued_archive_event_contract,
    )
    .await;
}

async fn queued_archive_event_contract(url: String) {
    let fixture = Fixture::new(url, true).await;
    let state = &fixture.state;
    let price = state
        .db
        .upsert_model_price("queued-event-model", "USD", Decimal::ONE, Decimal::ONE)
        .await
        .unwrap();
    let request_id = Uuid::now_v7();
    let raw = Bytes::from_static(br#"{ "model": "queued-event-model", "messages": [{"role":"user","content":"full raw body retained"}], "custom": {"preserve":true} }"#);
    let gate = state.db.saturate_gateway_persistence_for_test().await;
    let request_locator = format!("gap://{request_id}/request");
    let started = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        state.db.start_proxy_request_with_deferred_archive(
            StartProxyRequest {
                request_id,
                key: &fixture.key,
                price: &price,
                input_token_ceiling: 10,
                output_token_ceiling: 10,
                protocol: "openai",
                model: "queued-event-model",
                request_object: &request_locator,
                upstream_account_id: None,
                model_route_id: None,
            },
            &raw,
            state.config.key_pepper.as_bytes(),
            false,
            None,
            Some(10),
        ),
    )
    .await
    .expect("admission and durable started obligation are independent of queued archive permits")
    .unwrap();
    assert_eq!(started.archive_admission, RequestArchiveAdmission::Queued);
    let committed_sql = if matches!(state.db.backend, DatabaseBackend::PostgreSql) {
        "SELECT COUNT(*) FROM request_records r JOIN usage_reservations reservation ON reservation.id = r.reservation_id AND reservation.key_id = r.key_id WHERE r.id = $1 AND r.tenant_id = $2 AND r.key_id = $3 AND r.reservation_id = $4 AND reservation.account_id = $5 AND EXISTS(SELECT 1 FROM request_started_event_duties d WHERE d.request_id=r.id AND d.created_at=r.created_at AND d.tenant_id=r.tenant_id AND d.key_id=r.key_id) AND r.request_object = $6"
    } else {
        "SELECT COUNT(*) FROM request_records r JOIN usage_reservations reservation ON reservation.id = r.reservation_id AND reservation.key_id = r.key_id WHERE r.id = $1 AND r.tenant_id = $2 AND r.key_id = $3 AND r.reservation_id = $4 AND reservation.account_id = $5 AND r.started_event_pending = 1 AND r.request_object = $6"
    };
    let committed: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(committed_sql))
        .bind(request_id.to_string())
        .bind(fixture.key.tenant_id.to_string())
        .bind(fixture.key.key_id.to_string())
        .bind(started.reservation.id.to_string())
        .bind(started.reservation.account_id.to_string())
        .bind(&request_locator)
        .fetch_one(&state.db.pool)
        .await
        .unwrap();
    assert_eq!(
        committed, 1,
        "queued admission commits its exact reservation and durable started obligation"
    );
    let mut published_event_id = None;
    // Keep archive capacity occupied: the worker's existing event publisher
    // must drain the durable obligation independently, including retries.
    for _ in 0..2 {
        state
            .db
            .publish_pending_proxy_started_events()
            .await
            .unwrap();
        let events: Vec<(String, Option<i64>)> = sqlx::query_as(
            "SELECT event_id, status_code FROM request_events WHERE request_id = $1 AND tenant_id = $2 AND key_id = $3 AND event_kind = 'started'",
        )
        .bind(request_id.to_string())
        .bind(fixture.key.tenant_id.to_string())
        .bind(fixture.key.key_id.to_string())
        .fetch_all(&state.db.pool)
        .await
        .unwrap();
        assert_eq!(
            events.len(),
            1,
            "worker retries publish exactly one started event"
        );
        assert!(events[0].1.is_none());
        if let Some(expected) = &published_event_id {
            assert_eq!(
                &events[0].0, expected,
                "retry retains the same event identity"
            );
        } else {
            published_event_id = Some(events[0].0.clone());
        }
        let pending_sql = if matches!(state.db.backend, DatabaseBackend::PostgreSql) {
            "SELECT (SELECT COUNT(*) FROM request_started_event_duties d WHERE d.request_id=r.id AND d.created_at=r.created_at),request_object FROM request_records r WHERE id=$1 AND tenant_id=$2 AND key_id=$3 AND reservation_id=$4"
        } else {
            "SELECT started_event_pending, request_object FROM request_records WHERE id=$1 AND tenant_id=$2 AND key_id=$3 AND reservation_id=$4"
        };
        let pending_and_locator: (i64, String) = sqlx::query_as(sqlx::AssertSqlSafe(pending_sql))
            .bind(request_id.to_string())
            .bind(fixture.key.tenant_id.to_string())
            .bind(fixture.key.key_id.to_string())
            .bind(started.reservation.id.to_string())
            .fetch_one(&state.db.pool)
            .await
            .unwrap();
        assert_eq!(
            pending_and_locator,
            (0, request_locator.clone()),
            "event publication clears only the obligation while archive capture remains queued"
        );
    }
    let tenant_external_id: String =
        sqlx::query_scalar("SELECT external_id FROM tenants WHERE id = $1")
            .bind(fixture.key.tenant_id.to_string())
            .fetch_one(&state.db.pool)
            .await
            .unwrap();
    let events = state
        .db
        .request_events_after(&tenant_external_id, 0, None, 500)
        .await
        .unwrap();
    let event = events
        .iter()
        .find(|event| event.request_id == request_id)
        .expect("the existing worker publishes queued admission before archive capture runs");
    assert_eq!(event.event_kind, "started");
    assert!(event.status_code.is_none());
    let locator: String =
        sqlx::query_scalar("SELECT request_object FROM request_records WHERE id = $1")
            .bind(request_id.to_string())
            .fetch_one(&state.db.pool)
            .await
            .unwrap();
    assert_eq!(locator, request_locator);
    drop(gate);
    state.db.drain_gateway_persistence_for_test().await;
    let locator = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            let locator: String =
                sqlx::query_scalar("SELECT request_object FROM request_records WHERE id = $1")
                    .bind(request_id.to_string())
                    .fetch_one(&state.db.pool)
                    .await
                    .unwrap();
            if !locator.starts_with("gap://") {
                break locator;
            }
            response_archive_spool::process_one_for_test(state).await;
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("releasing archive capacity preserves the complete queued request");
    assert_eq!(
        state.archive.get(&locator).await.unwrap().as_ref(),
        raw.as_ref()
    );
}

#[tokio::test]
async fn postgres_exact_legacy_body_rebuild_preserves_incomplete_and_financial_receipt() {
    let isolated = postgres_database(Some("exact recovery requires PostgreSQL"))
        .await
        .unwrap();
    let fixture = Fixture::new(isolated.url().to_owned(), false).await;
    let db = &fixture.state.db;
    let request =
        Bytes::from_static(br#"{"model":"fixture","input":"original question","stream":false}"#);
    let response = Bytes::from_static(br#"{"object":"response","status":"incomplete","incomplete_details":{"reason":"max_output_tokens"},"output":[{"type":"reasoning","summary":[{"type":"summary_text","text":"reason"}]},{"type":"message","role":"assistant","content":[{"type":"output_text","text":"partial answer"}]}]}"#);
    let mut originals = Vec::new();
    for (purpose, bytes) in [
        (
            crate::archive_staging::ArchiveStagingPurpose::Request,
            request.clone(),
        ),
        (
            crate::archive_staging::ArchiveStagingPurpose::Response,
            response.clone(),
        ),
    ] {
        let attempt =
            crate::proxy_lifecycle::begin_proxy_archive_attempt(db, fixture.request_id, purpose)
                .await
                .unwrap();
        let mut writer = fixture
            .state
            .archive
            .start_writer(&attempt.object_locator)
            .await
            .unwrap();
        writer.write(bytes).await.unwrap();
        let original = writer.finish_staged().await.unwrap();
        assert!(
            db.bind_archive_staging_attempt(&attempt.lease, &original.object_locator)
                .await
                .unwrap()
        );
        originals.push(original.object_locator);
    }
    let request_locator = originals.remove(0);
    let response_locator = originals.remove(0);
    sqlx::query(
        "UPDATE request_records SET request_object = $1, response_object = $2 WHERE id = $3",
    )
    .bind(&request_locator)
    .bind(&response_locator)
    .bind(fixture.request_id.to_string())
    .execute(&db.pool)
    .await
    .unwrap();
    sqlx::query("UPDATE conversation_projection_outbox SET projected_at = 42, lease_owner = NULL, lease_expires_at = NULL, terminal_lease_owner = NULL, terminal_lease_expires_at = NULL, semantic_snapshot_json = NULL, semantic_payload_snapshot_json = NULL WHERE request_id = $1")
        .bind(fixture.request_id.to_string()).execute(&db.pool).await.unwrap();
    let financial_before: String = sqlx::query_scalar(
        "SELECT (to_jsonb(t) - 'session_id')::TEXT FROM terminal_projection_outbox t WHERE request_id = $1",
    )
    .bind(fixture.request_id.to_string())
    .fetch_one(&db.pool)
    .await
    .unwrap();
    let ledger_before: (i64, i64) = sqlx::query_as("SELECT COUNT(*), COALESCE(SUM(amount_micros),0)::BIGINT FROM ledger_entries WHERE kind = 'usage' AND source = $1")
        .bind(fixture.identity.reservation_id.to_string()).fetch_one(&db.pool).await.unwrap();
    assert_eq!(ledger_before.0, 1);
    let balance_before: (i64, i64) = sqlx::query_as(
        "SELECT available_micros, reserved_micros FROM credit_accounts WHERE id = $1",
    )
    .bind(fixture.key.account_id.to_string())
    .fetch_one(&db.pool)
    .await
    .unwrap();
    // A missing exact locator must never fall back to scanning partitions.
    let created_at: i64 = sqlx::query_scalar(
        "DELETE FROM request_record_locators WHERE id = $1 RETURNING created_at",
    )
    .bind(fixture.request_id.to_string())
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert!(matches!(
        db.session_body_locators(fixture.request_id).await,
        Err(AppError::NotFound)
    ));
    assert!(
        !db.claim_exact_session_body_rebuild(
            fixture.key.tenant_id,
            fixture.key.key_id,
            fixture.request_id,
            Some(42),
            &request_locator,
            &response_locator,
            Uuid::now_v7(),
            None,
            None
        )
        .await
        .unwrap()
    );
    sqlx::query("INSERT INTO request_record_locators (id, created_at, tenant_id, key_id) VALUES ($1,$2,$3,$4)")
        .bind(fixture.request_id.to_string()).bind(created_at).bind(fixture.key.tenant_id.to_string())
        .bind(fixture.key.key_id.to_string()).execute(&db.pool).await.unwrap();
    let mut tx = db.pool.begin().await.unwrap();
    sqlx::query("UPDATE request_record_locators SET key_id=$1 WHERE id=$2")
        .bind(Uuid::now_v7().to_string())
        .bind(fixture.request_id.to_string())
        .execute(&mut *tx)
        .await
        .unwrap();
    assert!(matches!(
        Database::session_body_locators_on(&mut tx, fixture.request_id).await,
        Err(AppError::NotFound)
    ));
    tx.rollback().await.unwrap();
    let source = db.session_body_locators(fixture.request_id).await.unwrap();
    assert_eq!(source.tenant_id, fixture.key.tenant_id);
    assert_eq!(source.request, request_locator);
    assert!(source.response_complete);
    let maintenance =
        AppState::initialize_for_maintenance(Config::for_test(isolated.url().to_owned()))
            .await
            .unwrap();
    assert!(!maintenance.pending_terminals.background_started_for_test());
    let owner = Uuid::now_v7();
    assert!(
        !db.claim_exact_session_body_rebuild(
            fixture.key.tenant_id,
            fixture.key.key_id,
            fixture.request_id,
            Some(41),
            &request_locator,
            &response_locator,
            owner,
            None,
            None
        )
        .await
        .unwrap()
    );
    assert!(
        db.claim_exact_session_body_rebuild(
            fixture.key.tenant_id,
            fixture.key.key_id,
            fixture.request_id,
            Some(42),
            &request_locator,
            &response_locator,
            owner,
            None,
            None
        )
        .await
        .unwrap()
    );
    assert!(
        !db.claim_exact_session_body_rebuild(
            fixture.key.tenant_id,
            fixture.key.key_id,
            fixture.request_id,
            Some(42),
            &request_locator,
            &response_locator,
            Uuid::now_v7(),
            None,
            None
        )
        .await
        .unwrap()
    );
    // Interrupt the real writer after durable prepare but before archive ACK.
    let prepared = fixture
        .state
        .archive
        .prepare_session_body_streamed(
            fixture.key.tenant_id,
            fixture.request_id,
            ConversationHints::default(),
            request_locator.clone(),
            Some(response_locator.clone()),
            true,
        )
        .await
        .unwrap()
        .unwrap();
    assert!(
        db.prepare_archived_session_body_archive(
            owner,
            fixture.request_id,
            prepared.atoms,
            &prepared.nodes,
            &prepared.media
        )
        .await
        .unwrap()
    );
    let prepared_snapshot: String = sqlx::query_scalar(
        "SELECT semantic_snapshot_json FROM conversation_projection_outbox WHERE request_id = $1",
    )
    .bind(fixture.request_id.to_string())
    .fetch_one(&db.pool)
    .await
    .unwrap();
    sqlx::query("UPDATE conversation_projection_outbox SET lease_expires_at = 0 WHERE request_id = $1 AND lease_owner = $2")
        .bind(fixture.request_id.to_string()).bind(owner.to_string()).execute(&db.pool).await.unwrap();
    // Prepared inspection is a strict CAS: none of these post-inspection
    // changes may fall through the initial (NULL snapshot) claim branch.
    for mutation in [
        "UPDATE conversation_projection_outbox SET semantic_snapshot_json=NULL WHERE request_id=$1",
        "UPDATE conversation_projection_outbox SET semantic_snapshot_json='{}' WHERE request_id=$1",
        "UPDATE conversation_projection_outbox SET lease_owner='00000000-0000-0000-0000-000000000001' WHERE request_id=$1",
        "UPDATE conversation_projection_outbox SET lease_expires_at=9223372036854775807 WHERE request_id=$1",
        "UPDATE conversation_projection_outbox SET lease_expires_at=-1 WHERE request_id=$1",
        "UPDATE conversation_projection_outbox SET terminal_lease_owner='00000000-0000-0000-0000-000000000001', terminal_lease_expires_at=9223372036854775807 WHERE request_id=$1",
        "UPDATE conversation_projection_outbox SET semantic_payload_snapshot_json='{}' WHERE request_id=$1",
        "UPDATE request_records SET response_object='gap://' || id || '/response' WHERE id=$1",
        "UPDATE request_records SET response_object=NULL WHERE id=$1",
    ] {
        sqlx::query("UPDATE conversation_projection_outbox SET semantic_snapshot_json=$2, semantic_payload_snapshot_json=NULL, lease_owner=$3, lease_expires_at=0, terminal_lease_owner=NULL, terminal_lease_expires_at=NULL WHERE request_id=$1")
            .bind(fixture.request_id.to_string()).bind(&prepared_snapshot).bind(owner.to_string())
            .execute(&db.pool).await.unwrap();
        sqlx::query("UPDATE request_records SET response_object=$2 WHERE id=$1")
            .bind(fixture.request_id.to_string())
            .bind(&response_locator)
            .execute(&db.pool)
            .await
            .unwrap();
        sqlx::query(mutation)
            .bind(fixture.request_id.to_string())
            .execute(&db.pool)
            .await
            .unwrap();
        let before: String = sqlx::query_scalar(
            "SELECT to_jsonb(o)::TEXT FROM conversation_projection_outbox o WHERE request_id=$1",
        )
        .bind(fixture.request_id.to_string())
        .fetch_one(&db.pool)
        .await
        .unwrap();
        assert!(
            !db.claim_reviewed_session_body_rebuild(
                fixture.key.tenant_id,
                fixture.key.key_id,
                fixture.request_id,
                &request_locator,
                &response_locator,
                Uuid::now_v7(),
                &prepared_snapshot,
                owner,
                created_at,
                0,
            )
            .await
            .unwrap(),
            "changed inspection must not claim: {mutation}"
        );
        let after: String = sqlx::query_scalar(
            "SELECT to_jsonb(o)::TEXT FROM conversation_projection_outbox o WHERE request_id=$1",
        )
        .bind(fixture.request_id.to_string())
        .fetch_one(&db.pool)
        .await
        .unwrap();
        assert_eq!(before, after, "rejection must perform zero outbox writes");
    }
    sqlx::query("UPDATE conversation_projection_outbox SET semantic_snapshot_json=$2, semantic_payload_snapshot_json=NULL, lease_owner=$3, lease_expires_at=0, terminal_lease_owner=NULL, terminal_lease_expires_at=NULL WHERE request_id=$1")
        .bind(fixture.request_id.to_string()).bind(&prepared_snapshot).bind(owner.to_string()).execute(&db.pool).await.unwrap();
    sqlx::query("UPDATE request_records SET response_object=$2 WHERE id=$1")
        .bind(fixture.request_id.to_string())
        .bind(&response_locator)
        .execute(&db.pool)
        .await
        .unwrap();
    assert!(
        !db.claim_reviewed_session_body_rebuild(
            fixture.key.tenant_id,
            fixture.key.key_id,
            fixture.request_id,
            &request_locator,
            &response_locator,
            Uuid::now_v7(),
            &prepared_snapshot,
            owner,
            created_at + 1,
            0,
        )
        .await
        .unwrap()
    );
    assert!(
        !db.claim_exact_session_body_rebuild(
            fixture.key.tenant_id,
            fixture.key.key_id,
            fixture.request_id,
            None,
            &request_locator,
            &response_locator,
            Uuid::now_v7(),
            Some(&prepared_snapshot),
            Some(owner),
        )
        .await
        .unwrap(),
        "legacy prepared entry cannot bypass reviewed expiry"
    );
    let resumed_owner = Uuid::now_v7();
    assert!(
        !db.claim_exact_session_body_rebuild(
            fixture.key.tenant_id,
            fixture.key.key_id,
            fixture.request_id,
            None,
            &request_locator,
            &response_locator,
            resumed_owner,
            Some(&prepared_snapshot),
            Some(Uuid::now_v7())
        )
        .await
        .unwrap()
    );
    assert!(
        db.claim_reviewed_session_body_rebuild(
            fixture.key.tenant_id,
            fixture.key.key_id,
            fixture.request_id,
            &request_locator,
            &response_locator,
            resumed_owner,
            &prepared_snapshot,
            owner,
            created_at,
            0,
        )
        .await
        .unwrap()
    );
    let owner = resumed_owner;
    let raw_response = fixture
        .state
        .archive
        .raw_capture_reference(fixture.key.tenant_id, fixture.request_id, "response")
        .await
        .unwrap()
        .unwrap();
    let before_rejection: String = sqlx::query_scalar(
        "SELECT to_jsonb(o)::TEXT FROM conversation_projection_outbox o WHERE request_id=$1",
    )
    .bind(fixture.request_id.to_string())
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(
        db.bind_raw_capture_for_archive(
            fixture.key.tenant_id,
            fixture.request_id,
            "response",
            &raw_response,
            Uuid::now_v7()
        )
        .await
        .unwrap(),
        RawBinding::Rejected
    );
    let mut different = response.to_vec();
    different[0] = b'[';
    fixture
        .state
        .archive
        .put(&response_locator, Bytes::from(different))
        .await
        .unwrap();
    assert_eq!(
        db.bind_raw_capture_for_archive(
            fixture.key.tenant_id,
            fixture.request_id,
            "response",
            &raw_response,
            owner
        )
        .await
        .unwrap(),
        RawBinding::Rejected,
        "same length with different decoded bytes must not replace the original"
    );
    let after_rejection: String = sqlx::query_scalar(
        "SELECT to_jsonb(o)::TEXT FROM conversation_projection_outbox o WHERE request_id=$1",
    )
    .bind(fixture.request_id.to_string())
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(before_rejection, after_rejection);
    let unchanged_locator: String = sqlx::query_scalar(
        "SELECT response_object FROM request_records WHERE id=$1 AND created_at=$2",
    )
    .bind(fixture.request_id.to_string())
    .bind(created_at)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(unchanged_locator, response_locator);
    fixture
        .state
        .archive
        .put(&response_locator, response.clone())
        .await
        .unwrap();
    let unowned = format!("legacy-exact/{}/unowned.json", fixture.request_id);
    fixture
        .state
        .archive
        .put(&unowned, response.clone())
        .await
        .unwrap();
    sqlx::query("UPDATE request_records SET response_object=$2 WHERE id=$1 AND created_at=$3")
        .bind(fixture.request_id.to_string())
        .bind(&unowned)
        .bind(created_at)
        .execute(&db.pool)
        .await
        .unwrap();
    assert_eq!(
        db.bind_raw_capture_for_archive(
            fixture.key.tenant_id,
            fixture.request_id,
            "response",
            &raw_response,
            owner
        )
        .await
        .unwrap(),
        RawBinding::Rejected,
        "a bare legacy object has no immutable writer authority"
    );
    sqlx::query("UPDATE request_records SET response_object=$2 WHERE id=$1 AND created_at=$3")
        .bind(fixture.request_id.to_string())
        .bind(&response_locator)
        .bind(created_at)
        .execute(&db.pool)
        .await
        .unwrap();
    // Pause after immutable-source verification but before the SQL fence.
    // Changed pointer, owner, or receipt must never be adopted automatically.
    for mutation in [
        "UPDATE request_records SET response_object='gap://changed/response' WHERE id=$1",
        "UPDATE conversation_projection_outbox SET lease_owner='00000000-0000-0000-0000-000000000001' WHERE request_id=$1",
        "UPDATE archive_staging_attempts SET updated_at=updated_at+1 WHERE owner_id=$1 AND purpose='response'",
    ] {
        let gate = Database::gate_coverage_read_for_test(fixture.request_id);
        let task_db = db.clone();
        let tenant = fixture.key.tenant_id;
        let request_id = fixture.request_id;
        let object = raw_response.clone();
        let task = tokio::spawn(async move {
            task_db
                .bind_raw_capture_for_archive(tenant, request_id, "response", &object, owner)
                .await
        });
        let _guard = CoverageWorkerGuard {
            request: request_id,
            gate: gate.clone(),
            worker: task.abort_handle(),
        };
        tokio::time::timeout(std::time::Duration::from_secs(5), gate.0.notified())
            .await
            .unwrap();
        sqlx::query(mutation)
            .bind(request_id.to_string())
            .execute(&db.pool)
            .await
            .unwrap();
        let before: String = sqlx::query_scalar(
            "SELECT to_jsonb(o)::TEXT FROM conversation_projection_outbox o WHERE request_id=$1",
        )
        .bind(request_id.to_string())
        .fetch_one(&db.pool)
        .await
        .unwrap();
        gate.1.notify_one();
        assert_eq!(
            task.await.unwrap().unwrap(),
            RawBinding::Rejected,
            "inspection changed: {mutation}"
        );
        let after: String = sqlx::query_scalar(
            "SELECT to_jsonb(o)::TEXT FROM conversation_projection_outbox o WHERE request_id=$1",
        )
        .bind(request_id.to_string())
        .fetch_one(&db.pool)
        .await
        .unwrap();
        assert_eq!(before, after);
        sqlx::query("UPDATE request_records SET response_object=$2 WHERE id=$1 AND created_at=$3")
            .bind(request_id.to_string())
            .bind(&response_locator)
            .bind(created_at)
            .execute(&db.pool)
            .await
            .unwrap();
        sqlx::query("UPDATE conversation_projection_outbox SET lease_owner=$2 WHERE request_id=$1")
            .bind(request_id.to_string())
            .bind(owner.to_string())
            .execute(&db.pool)
            .await
            .unwrap();
    }
    let pending = db
        .session_body_locators(fixture.request_id)
        .await
        .unwrap()
        .pending;
    let rebuilt =
        crate::worker::recover_claimed_session_body(&fixture.state, owner, fixture.request_id)
            .await;
    let state: (Option<i64>, Option<String>, Option<i64>, Option<i64>) = sqlx::query_as(
        "SELECT projected_at, statistics_outcome, lease_expires_at, terminal_lease_expires_at FROM conversation_projection_outbox WHERE request_id=$1",
    ).bind(fixture.request_id.to_string()).fetch_one(&db.pool).await.unwrap();
    assert!(
        rebuilt.as_ref().is_ok_and(|done| *done),
        "exact canonical recovery: {rebuilt:?}; pending={pending}; state={state:?}"
    );
    let snapshot: String = sqlx::query_scalar("SELECT semantic_snapshot_json FROM conversation_projection_outbox WHERE request_id = $1 AND projected_at IS NOT NULL")
        .bind(fixture.request_id.to_string()).fetch_one(&db.pool).await.unwrap();
    let snapshot: serde_json::Value = serde_json::from_str(&snapshot).unwrap();
    assert!(
        snapshot["completed_snapshot_digest_v1"].as_str().is_some()
            || snapshot["leaf"].as_str().is_some()
    );
    let leaf: Option<String> = sqlx::query_scalar(
        "SELECT leaf_node_hash FROM conversation_observations WHERE request_id = $1",
    )
    .bind(fixture.request_id.to_string())
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert!(leaf.is_some());
    let authority = fixture
        .state
        .archive
        .semantic_archive_authority(
            fixture.key.tenant_id,
            fixture.request_id,
            leaf.as_deref().unwrap(),
        )
        .await
        .unwrap()
        .unwrap();
    let manifest = fixture
        .state
        .archive
        .get_semantic_manifest_streamed(fixture.key.tenant_id, &authority.publication.manifest)
        .await
        .unwrap();
    assert!(!manifest.coverage.observed_terminal);
    assert!(
        manifest
            .coverage
            .gaps
            .iter()
            .any(|g| g == "response_protocol_incomplete")
    );
    assert!(manifest.raw_sources.is_some());
    let financial_after: String = sqlx::query_scalar(
        "SELECT (to_jsonb(t) - 'session_id')::TEXT FROM terminal_projection_outbox t WHERE request_id = $1",
    )
    .bind(fixture.request_id.to_string())
    .fetch_one(&db.pool)
    .await
    .unwrap();
    let association: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM terminal_projection_outbox t JOIN conversation_observations o ON o.request_id = t.request_id AND o.key_id = t.key_id JOIN conversation_clusters c ON c.id = o.cluster_id AND c.tenant_id = t.tenant_id WHERE t.request_id = $1 AND t.session_id = o.cluster_id")
        .bind(fixture.request_id.to_string()).fetch_one(&db.pool).await.unwrap();
    assert_eq!(association, 1);
    assert_eq!(financial_before, financial_after);
    let ledger_after: (i64, i64) = sqlx::query_as("SELECT COUNT(*), COALESCE(SUM(amount_micros),0)::BIGINT FROM ledger_entries WHERE kind = 'usage' AND source = $1")
        .bind(fixture.identity.reservation_id.to_string()).fetch_one(&db.pool).await.unwrap();
    let balance_after: (i64, i64) = sqlx::query_as(
        "SELECT available_micros, reserved_micros FROM credit_accounts WHERE id = $1",
    )
    .bind(fixture.key.account_id.to_string())
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(ledger_before, ledger_after);
    assert_eq!(balance_before, balance_after);
    assert_eq!(
        fixture.state.archive.get(&request_locator).await.unwrap(),
        request
    );
    assert_eq!(
        fixture.state.archive.get(&response_locator).await.unwrap(),
        response
    );
    isolated.cleanup().await;
}

#[path = "rebuild_partition_tests.rs"]
mod rebuild_partition_tests;

#[tokio::test]
async fn postgres_blocked_local_archive_queues_yield_the_current_lease() {
    let url = std::env::var("MTC_TEST_POSTGRES_URL").expect("requires CI PostgreSQL");
    let isolated = PostgresTestDatabase::create(&url).await;
    let fixture = Fixture::new(isolated.url().to_owned(), false).await;
    let db = &fixture.state.db;
    fixture.capture().await;
    assert!(response_archive_spool::process_one_for_test(&fixture.state).await);
    assert!(response_archive_spool::process_one_for_test(&fixture.state).await);
    let key = fixture.key.key_id.to_string();
    let financial = fixture.projected_event_ids().await;
    for session in [None, Some("busy-session")] {
        let hints = ConversationHints {
            session_id: session.map(str::to_owned),
            ..Default::default()
        };
        sqlx::query("UPDATE conversation_projection_outbox SET hints_json=$1 WHERE request_id=$2")
            .bind(serde_json::to_string(&hints).unwrap())
            .bind(fixture.request_id.to_string())
            .execute(&db.pool)
            .await
            .unwrap();
        let owner = fixture.claim().await;
        let _busy = match session {
            Some(id) => db.archive_writers.locks.session(&key, id).await,
            None => db.archive_writers.locks.key(&key).await,
        };
        let completed = tokio::time::timeout(
            crate::worker::WRITE_INTERVAL * 10,
            crate::worker::archive_session_body(&fixture.state, owner, fixture.request_id),
        )
        .await
        .expect("a slow local owner must not retain a worker until lease expiry")
        .unwrap();
        assert!(!completed);
        let pending: bool = sqlx::query_scalar(
            "SELECT projected_at IS NULL AND lease_owner='terminal-v118'
             AND terminal_lease_owner IS NULL AND terminal_lease_expires_at > $2
             FROM conversation_projection_outbox WHERE request_id=$1",
        )
        .bind(fixture.request_id.to_string())
        .bind(unix_millis())
        .fetch_one(&db.pool)
        .await
        .unwrap();
        assert!(pending);
        assert_eq!(fixture.projected_event_ids().await, financial);
    }
    fixture.assert_completed(true).await;
    db.pool.close().await;
    isolated.cleanup().await;
}

#[tokio::test]
async fn postgres_identity_can_queue_a_parent_without_publishing_its_own_response() {
    let isolated = postgres_database(Some("identity reference locks require PostgreSQL"))
        .await
        .unwrap();
    let fixture = Fixture::new(isolated.url().to_owned(), false).await;
    let db = &fixture.state.db;
    let request = fixture.request_id.to_string();
    let hints = ConversationHints {
        session_id: Some("middle".into()),
        parent_turn_id: Some("earlier-response".into()),
        ..Default::default()
    };
    sqlx::query("UPDATE conversation_projection_outbox SET hints_json=$1,upstream_response_id='middle-response' WHERE request_id=$2")
        .bind(serde_json::to_string(&hints).unwrap()).bind(&request)
        .execute(&db.pool).await.unwrap();
    // A newer child is already waiting for this response. Publishing only
    // the middle identity must neither merge it nor require exclusive access.
    let child = Uuid::now_v7();
    let mut seed = db.pool.begin().await.unwrap();
    lock_request_stats_rebuild_in_transaction(&mut seed)
        .await
        .unwrap();
    db.record_conversation_observation_in_transaction(
        &mut seed,
        ConversationObservationInput {
            key: &fixture.key,
            request_id: child,
            request_json: &serde_json::json!({}),
            hints: &ConversationHints {
                session_id: Some("newer".into()),
                parent_turn_id: Some("middle-response".into()),
                ..Default::default()
            },
            client_name: None,
            upstream_response_id: None,
            observed_at: 1,
            attach_request_record: false,
            content_stored: true,
        },
    )
    .await
    .unwrap();
    seed.commit().await.unwrap();
    fixture.capture().await;
    assert!(response_archive_spool::process_one_for_test(&fixture.state).await);
    assert!(response_archive_spool::process_one_for_test(&fixture.state).await);
    let owner = fixture.claim().await;
    let mut online = db.pool.begin().await.unwrap();
    lock_request_stats_writer_in_transaction(&mut online)
        .await
        .unwrap();
    let mut body = db.pool.begin().await.unwrap();
    assert!(
        independent_body::try_lock(&mut body, fixture.request_id, owner)
            .await
            .unwrap()
            .is_none(),
        "a body that resolves the waiting child still requires an exclusive restart"
    );
    body.rollback().await.unwrap();
    let mut identity = db.pool.begin().await.unwrap();
    lock_request_stats_writer_in_transaction(&mut identity)
        .await
        .unwrap();
    sqlx::query("SET LOCAL plan_cache_mode = force_generic_plan")
        .execute(&mut *identity)
        .await
        .unwrap();
    let (at, projected): (i64, i64) = sqlx::query_as(
        "SELECT created_at,projected_at FROM terminal_projection_outbox WHERE request_id=$1",
    )
    .bind(&request)
    .fetch_one(&mut *identity)
    .await
    .unwrap();
    // Another transaction can revoke eligibility after the pre-read. Even
    // the correct timestamp cannot substitute for the locked state check.
    sqlx::query("UPDATE terminal_projection_outbox SET projected_at=NULL WHERE request_id=$1")
        .bind(&request)
        .execute(&db.pool)
        .await
        .unwrap();
    assert!(
        !independent_body::try_lock_membership(
            &mut identity,
            fixture.request_id,
            independent_body::Membership::Identity,
            at
        )
        .await
        .unwrap()
    );
    sqlx::query("UPDATE terminal_projection_outbox SET projected_at=$2 WHERE request_id=$1")
        .bind(&request)
        .bind(projected)
        .execute(&db.pool)
        .await
        .unwrap();
    // Flip the low bit to stay within the same UTC day even at midnight.
    for (time, expected) in [(at ^ 1, false), (at, true)] {
        assert_eq!(
            independent_body::try_lock_membership(
                &mut identity,
                fixture.request_id,
                independent_body::Membership::Identity,
                time
            )
            .await
            .unwrap(),
            expected
        );
    }
    let leaves: i64 = sqlx::query_scalar(
        "SELECT COUNT(DISTINCT l.relation) FROM pg_locks l JOIN pg_inherits i ON i.inhrelid=l.relation
         WHERE l.pid=pg_backend_pid() AND l.granted AND i.inhparent='request_records'::regclass",
    )
    .fetch_one(&mut *identity)
    .await
    .unwrap();
    assert_eq!(leaves, 1, "membership locked an unrelated request day");
    assert!(
        !independent_body::try_lock_membership(
            &mut identity,
            fixture.request_id,
            independent_body::Membership::Identity,
            at + 86_400_000
        )
        .await
        .unwrap()
    );
    let reference = format!(
        "{}:{}:{}:earlier-response",
        fixture.key.tenant_id, fixture.key.principal_id, fixture.key.key_id
    );
    let acquired: bool =
        sqlx::query_scalar("SELECT pg_try_advisory_xact_lock(hashtextextended($1,$2))")
            .bind(reference)
            .bind(CONVERSATION_REFERENCE_LOCK_SEED)
            .fetch_one(&mut *online)
            .await
            .unwrap();
    assert!(
        !acquired,
        "the parent cannot race the missing-parent lookup"
    );
    identity.rollback().await.unwrap();
    db.update_declared_conversation_identity_pages(None, None, 32)
        .await
        .unwrap();
    let mapped: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM conversation_observations o
         JOIN conversation_unresolved_explicit_parents u ON u.child_observation_id=o.id
         JOIN request_stats_facts f ON f.request_id=o.request_id AND f.session_id=o.cluster_id
         JOIN terminal_projection_outbox t ON t.request_id=f.request_id AND t.session_id=f.session_id
         JOIN conversation_projection_outbox p ON p.request_id=f.request_id
         WHERE o.request_id=$1 AND u.parent_reference='earlier-response'
           AND o.upstream_response_id IS NULL AND o.leaf_node_hash IS NULL AND p.projected_at IS NULL"
    ).bind(&request).fetch_one(&db.pool).await.unwrap();
    assert_eq!(mapped, 1);
    let mut body = db.pool.begin().await.unwrap();
    assert!(
        independent_body::try_lock(&mut body, fixture.request_id, owner)
            .await
            .unwrap()
            .is_none(),
        "enrichment must still reconcile children waiting for this response"
    );
    body.rollback().await.unwrap();
    // The same child can also be waiting for the very first response.
    // Remove only the middle turn's own parent inside a rolled-back fixture.
    let mut root = db.pool.begin().await.unwrap();
    sqlx::query("DELETE FROM conversation_unresolved_explicit_parents WHERE child_observation_id IN (SELECT id FROM conversation_observations WHERE request_id=$1)")
        .bind(&request).execute(&mut *root).await.unwrap();
    sqlx::query("UPDATE conversation_observations SET parent_turn_id=NULL WHERE request_id=$1")
        .bind(&request)
        .execute(&mut *root)
        .await
        .unwrap();
    sqlx::query("UPDATE conversation_projection_outbox SET hints_json=$1 WHERE request_id=$2")
        .bind(
            serde_json::to_string(&ConversationHints {
                session_id: Some("middle".into()),
                ..Default::default()
            })
            .unwrap(),
        )
        .bind(&request)
        .execute(&mut *root)
        .await
        .unwrap();
    let mode = independent_body::Membership::BodyBeforeMerge(owner);
    assert!(
        independent_body::try_lock_body(&mut root, fixture.request_id, mode)
            .await
            .unwrap()
            .is_some()
    );
    sqlx::query("UPDATE conversation_observations SET upstream_response_id='other-response' WHERE request_id=$1")
        .bind(&request).execute(&mut *root).await.unwrap();
    assert!(
        independent_body::try_lock_body(&mut root, fixture.request_id, mode)
            .await
            .unwrap()
            .is_none()
    );
    root.rollback().await.unwrap();
    db.update_claimed_conversation_identity(owner, fixture.request_id)
        .await
        .unwrap();
    for table in [
        "session_usage_totals",
        "session_usage_hourly",
        "session_usage_daily",
    ] {
        let totals: Vec<(i64, bool)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT s.requests,s.cost_micros=f.cost_micros FROM {table} s JOIN request_stats_facts f
             ON f.key_id=s.key_id AND f.session_id=s.session_id WHERE f.request_id=$1"
        )))
        .bind(&request)
        .fetch_all(&db.pool)
        .await
        .unwrap();
        assert_eq!(totals, [(1, true)], "{table}");
    }
    let financial = fixture.projected_event_ids().await;
    assert!(
        !crate::worker::archive_session_body(&fixture.state, owner, fixture.request_id)
            .await
            .unwrap()
    );
    let pending: bool = sqlx::query_scalar(
        "SELECT o.leaf_node_hash IS NOT NULL AND o.upstream_response_id IS NULL
          AND p.projected_at IS NULL AND p.statistics_outcome IS NULL
          AND p.terminal_lease_owner IS NULL AND u.parent_reference='earlier-response'
         FROM conversation_observations o JOIN conversation_projection_outbox p USING(request_id)
         JOIN conversation_unresolved_explicit_parents u ON u.child_observation_id=o.id
         WHERE o.request_id=$1",
    )
    .bind(&request)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert!(pending);
    assert_eq!(fixture.projected_event_ids().await, financial);
    online.rollback().await.unwrap();
    fixture.assert_completed(true).await;
    let resolved: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM conversation_observations c JOIN conversation_observations p
         ON p.cluster_id=c.cluster_id WHERE c.request_id=$1 AND p.request_id=$2
           AND NOT EXISTS (SELECT 1 FROM conversation_unresolved_explicit_parents u WHERE u.child_observation_id=c.id)"
    ).bind(child.to_string()).bind(&request).fetch_one(&db.pool).await.unwrap();
    assert_eq!(resolved, 1);
    db.pool.close().await;
    isolated.cleanup().await;
}

#[tokio::test]
async fn postgres_body_preserves_queued_parent_alongside_online_writer() {
    let isolated = postgres_database(Some("identity reference locks require PostgreSQL"))
        .await
        .unwrap();
    let fixture = Fixture::new(isolated.url().to_owned(), false).await;
    let db = &fixture.state.db;
    let request = fixture.request_id.to_string();
    let hints = ConversationHints {
        session_id: Some("middle".into()),
        parent_turn_id: Some("earlier-response".into()),
        ..Default::default()
    };
    sqlx::query("UPDATE conversation_projection_outbox SET hints_json=$1,upstream_response_id='middle-response' WHERE request_id=$2")
        .bind(serde_json::to_string(&hints).unwrap()).bind(&request)
        .execute(&db.pool).await.unwrap();
    fixture.capture().await;
    assert!(response_archive_spool::process_one_for_test(&fixture.state).await);
    assert!(response_archive_spool::process_one_for_test(&fixture.state).await);
    let owner = fixture.claim().await;
    let mut online = db.pool.begin().await.unwrap();
    lock_request_stats_writer_in_transaction(&mut online)
        .await
        .unwrap();
    db.update_claimed_conversation_identity(owner, fixture.request_id)
        .await
        .unwrap();
    let membership = || async {
        sqlx::query_as::<_, (String, String, i64, i64)>(
            "SELECT o.id,o.cluster_id,k.request_count,s.requests FROM conversation_observations o
             JOIN conversation_unresolved_explicit_parents u ON u.child_observation_id=o.id
             JOIN conversation_key_clusters k ON k.cluster_id=o.cluster_id AND k.key_id=o.key_id
             JOIN request_stats_facts f ON f.request_id=o.request_id AND f.session_id=o.cluster_id
             JOIN session_usage_totals s ON s.key_id=f.key_id AND s.session_id=f.session_id
               AND s.currency=f.currency AND s.cost_micros=f.cost_micros
             WHERE o.request_id=$1 AND u.parent_reference='earlier-response'",
        )
        .bind(&request)
        .fetch_one(&db.pool)
        .await
        .unwrap()
    };
    let before = membership().await;
    assert_eq!((before.2, before.3), (1, 1));
    // The next turn can resolve its parent immediately even while this
    // observation's own earlier parent and body are both outstanding.
    let mut next = db.pool.begin().await.unwrap();
    let parent = fetch_structured_conversation_candidate(
        &mut next,
        &fixture.key.tenant_id.to_string(),
        &fixture.key.principal_id.to_string(),
        &fixture.key.key_id.to_string(),
        &ConversationHints {
            session_id: hints.session_id.clone(),
            parent_turn_id: Some("middle-response".into()),
            ..Default::default()
        },
        (unix_millis(), &Uuid::now_v7().to_string(), false),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(parent.get::<String, _>("id"), before.0);
    assert!(parent.get::<Option<String>, _>("leaf_node_hash").is_none());
    next.rollback().await.unwrap();
    fixture.assert_completed_by(owner, true).await;
    assert_eq!(membership().await, before);
    online.rollback().await.unwrap();
    db.pool.close().await;
    isolated.cleanup().await;
}

#[tokio::test]
async fn postgres_independent_body_completes_alongside_online_writers() {
    independent_body_with_references(false).await;
    independent_body_with_references(true).await;
}

#[tokio::test]
async fn postgres_unnamed_prepared_body_completes_alongside_online_writer() {
    let url = std::env::var("MTC_TEST_POSTGRES_URL").expect("requires CI PostgreSQL");
    let isolated = PostgresTestDatabase::create(&url).await;
    let fixture = Fixture::new(isolated.url().to_owned(), false).await;
    let db = &fixture.state.db;
    fixture.capture().await;
    assert!(response_archive_spool::process_one_for_test(&fixture.state).await);
    assert!(response_archive_spool::process_one_for_test(&fixture.state).await);
    let owner = fixture.claim().await;
    // A row trigger would miss a speculative rewrite matching zero rows.
    sqlx::query(
        "CREATE FUNCTION reject_body_rewrite() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN RAISE EXCEPTION 'unexpected body rewrite on first publication'; END; $$",
    )
    .execute(&db.pool)
    .await
    .unwrap();
    sqlx::query(
        "CREATE TRIGGER reject_body_rewrite BEFORE UPDATE OF leaf_node_hash
         ON conversation_observations FOR EACH STATEMENT EXECUTE FUNCTION reject_body_rewrite()",
    )
    .execute(&db.pool)
    .await
    .unwrap();
    let mut online = db.pool.begin().await.unwrap();
    lock_request_stats_writer_in_transaction(&mut online)
        .await
        .unwrap();

    let projected = crate::db::stats_lock::REQUEST_STATS_WRITER_QUERIES_FOR_TEST
        .scope(std::cell::Cell::new(0), async {
            let result = tokio::time::timeout(
                std::time::Duration::from_secs(5),
                crate::worker::archive_session_body(&fixture.state, owner, fixture.request_id),
            )
            .await
            .expect("an unnamed body archive must not wait for an exclusive statistics gap")
            .unwrap();
            crate::db::stats_lock::REQUEST_STATS_WRITER_QUERIES_FOR_TEST.with(|count| {
                assert_eq!(
                    count.get(),
                    0,
                    "reuse the successful nonblocking stats gate"
                );
            });
            result
        })
        .await;
    assert!(projected);
    online.rollback().await.unwrap();

    let mapped = sqlx::query(
        "SELECT o.leaf_node_hash IS NOT NULL,
                r.conversation_cluster_id=o.cluster_id,
                f.session_id=o.cluster_id,
                k.request_count
         FROM conversation_observations o
         JOIN request_records r ON r.id=o.request_id
         JOIN request_stats_facts f ON f.request_id=o.request_id
         JOIN conversation_key_clusters k ON k.cluster_id=o.cluster_id
         WHERE o.request_id=$1",
    )
    .bind(fixture.request_id.to_string())
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert!(mapped.get::<bool, _>(0));
    assert!(mapped.get::<bool, _>(1));
    assert!(mapped.get::<bool, _>(2));
    assert_eq!(mapped.get::<i64, _>(3), 1);
    db.pool.close().await;
    isolated.cleanup().await;
}

async fn independent_body_with_references(with_parent: bool) {
    let url = std::env::var("MTC_TEST_POSTGRES_URL").expect("requires CI PostgreSQL");
    let isolated = PostgresTestDatabase::create(&url).await;
    let fixture = Fixture::new(isolated.url().to_owned(), false).await;
    let db = &fixture.state.db;
    let request = fixture.request_id.to_string();
    let hints = ConversationHints {
        session_id: Some("independent-body".into()),
        turn_id: with_parent.then(|| "current-turn".into()),
        parent_turn_id: with_parent.then(|| "prior-turn".into()),
        branch_id: with_parent.then(|| "current-branch".into()),
        ..Default::default()
    };
    sqlx::query("UPDATE conversation_projection_outbox SET hints_json=$1,upstream_response_id='resp-independent' WHERE request_id=$2")
        .bind(serde_json::to_string(&hints).unwrap()).bind(&request)
        .execute(&db.pool).await.unwrap();
    fixture.capture().await;
    assert!(response_archive_spool::process_one_for_test(&fixture.state).await);
    assert!(response_archive_spool::process_one_for_test(&fixture.state).await);
    // Streamed archives hash the canonical body, not the raw message JSON.
    // Seed the previous observation with the actual first node of that path.
    let source = db.session_body_locators(fixture.request_id).await.unwrap();
    let body = fixture
        .state
        .archive
        .prepare_session_body_streamed(
            fixture.key.tenant_id,
            fixture.request_id,
            hints.clone(),
            source.request,
            source.response,
            true,
        )
        .await
        .unwrap()
        .unwrap();
    assert!(body.nodes.len() > 1);
    let prefix = archived_session_snapshot(&body.atoms[..1], &body.nodes[..1]);
    let prior_request = Uuid::now_v7();
    let prior_hints = ConversationHints {
        session_id: hints.session_id.clone(),
        turn_id: hints.parent_turn_id.clone(),
        branch_id: with_parent.then(|| "prior-branch".into()),
        ..Default::default()
    };
    let mut seed = db.pool.begin().await.unwrap();
    lock_request_stats_rebuild_in_transaction(&mut seed)
        .await
        .unwrap();
    store_conversation_content_in_transaction(
        &mut seed,
        &fixture.key.tenant_id.to_string(),
        &body.atoms[..1],
        &body.nodes[..1],
        1,
    )
    .await
    .unwrap();
    db.record_conversation_observation_with_snapshot_in_transaction(
        &mut seed,
        ConversationObservationInput {
            key: &fixture.key,
            request_id: prior_request,
            request_json: &serde_json::json!({}),
            hints: &prior_hints,
            client_name: None,
            upstream_response_id: None,
            observed_at: 1,
            attach_request_record: false,
            content_stored: true,
        },
        Some(&prefix),
    )
    .await
    .unwrap();
    seed.commit().await.unwrap();
    let owner = fixture.claim().await;
    let mut writer = db.pool.begin().await.unwrap();
    lock_request_stats_writer_in_transaction(&mut writer)
        .await
        .unwrap();
    if with_parent {
        db.update_claimed_conversation_identity(owner, fixture.request_id)
            .await
            .unwrap();
    } else {
        db.update_declared_conversation_identity_pages(None, None, 32)
            .await
            .unwrap();
    }
    let mapped = sqlx::query_scalar::<_, i64>(
        "SELECT COUNT(*) FROM conversation_observations o
         JOIN request_stats_facts f ON f.request_id=o.request_id AND f.session_id=o.cluster_id
         JOIN conversation_projection_outbox p ON p.request_id=o.request_id
         WHERE o.request_id=$1 AND o.leaf_node_hash IS NULL AND p.projected_at IS NULL
           AND COALESCE(p.terminal_lease_owner,p.lease_owner)=$2",
    )
    .bind(&request)
    .bind(owner.to_string())
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(mapped, 1, "identity must commit alongside an online writer");
    // Replay through the other entry point before the body is acknowledged.
    db.update_claimed_conversation_identity(owner, fixture.request_id)
        .await
        .unwrap();
    db.update_declared_conversation_identity_pages(None, None, 32)
        .await
        .unwrap();
    for table in [
        "session_usage_totals",
        "session_usage_hourly",
        "session_usage_daily",
    ] {
        let sql = format!(
            "SELECT s.requests,s.cost_micros=f.cost_micros FROM {table} s
            JOIN request_stats_facts f ON f.key_id=s.key_id AND f.session_id=s.session_id
            WHERE f.request_id=$1"
        );
        let totals: Vec<(i64, bool)> = sqlx::query_as(sqlx::AssertSqlSafe(sql))
            .bind(&request)
            .fetch_all(&db.pool)
            .await
            .unwrap();
        assert_eq!(totals, [(1, true)], "{table}");
    }
    // Reopening a missing body does not invalidate the settled identity.
    // A fresh owner, changed response or turn reconciliation still cannot
    // take the same shortcut. Keep the online stats writer active throughout.
    let mut repair = db.pool.begin().await.unwrap();
    sqlx::query("UPDATE conversation_projection_outbox SET statistics_outcome='session_body' WHERE request_id=$1")
        .bind(&request).execute(&mut *repair).await.unwrap();
    assert!(
        independent_body::try_lock(&mut repair, fixture.request_id, Uuid::now_v7())
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        independent_body::try_lock(&mut repair, fixture.request_id, owner)
            .await
            .unwrap()
            .is_some(),
        !with_parent
    );
    sqlx::query("UPDATE conversation_observations SET upstream_response_id='another-response' WHERE request_id=$1")
        .bind(&request).execute(&mut *repair).await.unwrap();
    assert!(
        independent_body::try_lock(&mut repair, fixture.request_id, owner)
            .await
            .unwrap()
            .is_none()
    );
    repair.rollback().await.unwrap();
    writer.rollback().await.unwrap();
    for reference in [Some("resp-independent"), hints.turn_id.as_deref()]
        .into_iter()
        .flatten()
    {
        let mut pending_parent = db.pool.begin().await.unwrap();
        let inserted = sqlx::query("INSERT INTO conversation_unresolved_explicit_parents (child_observation_id,tenant_id,principal_id,key_id,parent_reference,subagent,created_at) SELECT o.id,p.tenant_id,p.principal_id,p.key_id,$3,0,p.observed_at FROM conversation_projection_outbox p JOIN conversation_observations o ON o.request_id=$2 AND o.key_id=p.key_id WHERE p.request_id=$1")
            .bind(&request).bind(prior_request.to_string()).bind(reference).execute(&mut *pending_parent).await.unwrap();
        assert_eq!(inserted.rows_affected(), 1);
        assert!(
            independent_body::try_lock(&mut pending_parent, fixture.request_id, owner)
                .await
                .unwrap()
                .is_none(),
            "resolving {reference} must use the exclusive transaction"
        );
        pending_parent.rollback().await.unwrap();
    }
    let mut online = db.pool.begin().await.unwrap();
    lock_request_stats_writer_in_transaction(&mut online)
        .await
        .unwrap();
    let mut same_session = db.pool.begin().await.unwrap();
    let expected_at: i64 =
        sqlx::query_scalar("SELECT created_at FROM terminal_projection_outbox WHERE request_id=$1")
            .bind(&request)
            .fetch_one(&mut *same_session)
            .await
            .unwrap();
    assert_eq!(
        independent_body::try_lock(&mut same_session, fixture.request_id, owner)
            .await
            .unwrap(),
        Some(expected_at)
    );
    // An independent stats writer can coexist; another writer of this
    // explicit session cannot enter until the first transaction finishes.
    let key: String =
        sqlx::query_scalar("SELECT key_id FROM conversation_projection_outbox WHERE request_id=$1")
            .bind(&request)
            .fetch_one(&mut *online)
            .await
            .unwrap();
    // Prepare the actual projected event under the body lock. Check relation
    // locks before comparing with the deliberately unbounded legacy lookup.
    sqlx::query("SET LOCAL plan_cache_mode = force_generic_plan")
        .execute(&mut *same_session)
        .await
        .unwrap();
    let cursor = crate::db::RequestEventCursor {
        event_id: Uuid::nil().to_string(),
        event_at: unix_millis(),
    };
    let tenant = fixture.key.tenant_id.to_string();
    let locked = projected_event_draft(
        &mut same_session,
        &cursor,
        &request,
        &tenant,
        &key,
        Some(expected_at),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(
        projected_event_draft(
            &mut same_session,
            &cursor,
            &request,
            &tenant,
            &key,
            Some(expected_at ^ 1),
        )
        .await
        .unwrap()
        .is_none(),
        "a different millisecond in the same partition cannot use the terminal fallback"
    );
    let leaves: i64 = sqlx::query_scalar(
        "SELECT COUNT(DISTINCT l.relation) FROM pg_locks l JOIN pg_inherits i ON i.inhrelid=l.relation
         WHERE l.pid=pg_backend_pid() AND l.granted AND i.inhparent='request_records'::regclass",
    )
    .fetch_one(&mut *same_session)
    .await
    .unwrap();
    assert_eq!(leaves, 1, "projected event scanned another request day");
    let ordinary = projected_event_draft(&mut same_session, &cursor, &request, &tenant, &key, None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        serde_json::to_value(locked).unwrap(),
        serde_json::to_value(ordinary).unwrap()
    );
    assert!(
        !sqlx::query_scalar::<_, bool>("SELECT pg_try_advisory_xact_lock(hashtextextended($1,$2))")
            .bind(format!("{key}:independent-body"))
            .bind(EXPLICIT_SESSION_LOCK_SEED)
            .fetch_one(&mut *online)
            .await
            .unwrap()
    );
    for reference in [
        hints.turn_id.as_deref(),
        hints.parent_turn_id.as_deref(),
        Some("resp-independent"),
    ]
    .into_iter()
    .flatten()
    {
        assert!(
            !sqlx::query_scalar::<_, bool>(
                "SELECT pg_try_advisory_xact_lock(hashtextextended($1,$2))"
            )
            .bind(format!(
                "{}:{}:{key}:{reference}",
                fixture.key.tenant_id, fixture.key.principal_id
            ))
            .bind(CONVERSATION_REFERENCE_LOCK_SEED)
            .fetch_one(&mut *online)
            .await
            .unwrap()
        );
    }
    same_session.rollback().await.unwrap();
    // Hold just the session lock (not the source rows) from another backend.
    // A confirmed rollback must leave the same prepared owner able to publish.
    let mut sibling = db.pool.begin().await.unwrap();
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1,$2))")
        .bind(format!("{key}:independent-body"))
        .bind(EXPLICIT_SESSION_LOCK_SEED)
        .execute(&mut *sibling)
        .await
        .unwrap();
    let gate = std::sync::Arc::new(tokio::sync::Barrier::new(2));
    let archive = archive_retry::FIRST_BUSY_ROLLBACK
        .scope(gate.clone(), fixture.assert_completed_by(owner, true));
    tokio::time::timeout(std::time::Duration::from_secs(15), async {
        tokio::join!(archive, async {
            gate.wait().await;
            sibling.rollback().await.unwrap();
            gate.wait().await;
        });
    })
    .await
    .expect("a brief sibling conflict must resolve without another claim");
    online.rollback().await.unwrap();
    let row = sqlx::query("SELECT o.upstream_response_id,k.request_count FROM conversation_observations o JOIN conversation_key_clusters k ON k.cluster_id=o.cluster_id AND k.key_id=o.key_id WHERE o.request_id=$1")
        .bind(request).fetch_one(&db.pool).await.unwrap();
    assert_eq!(
        row.get::<String, _>("upstream_response_id"),
        "resp-independent"
    );
    assert_eq!(row.get::<i64, _>("request_count"), 2);
    let edges: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM conversation_edges e JOIN conversation_observations o ON o.id=e.to_observation_id WHERE o.request_id=$1")
        .bind(fixture.request_id.to_string()).fetch_one(&db.pool).await.unwrap();
    assert_eq!(edges, 1, "enrichment preserves the semantic prefix edge");
    if with_parent {
        let branch: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM conversation_edges e
             JOIN conversation_observations parent ON parent.id=e.from_observation_id
             JOIN conversation_observations child ON child.id=e.to_observation_id
             WHERE child.request_id=$1 AND parent.request_id=$2 AND parent.cluster_id=child.cluster_id
             AND child.parent_turn_id=parent.turn_id AND e.relation_kind='branch'",
        )
        .bind(fixture.request_id.to_string())
        .bind(prior_request.to_string())
        .fetch_one(&db.pool)
        .await
        .unwrap();
        assert_eq!(branch, 1);
    }
    db.pool.close().await;
    isolated.cleanup().await;
}

#[tokio::test]
async fn postgres_concurrent_session_moves_conserve_one_unlinked_bucket() {
    let url = std::env::var("MTC_TEST_POSTGRES_URL").expect("requires CI PostgreSQL");
    let isolated = PostgresTestDatabase::create(&url).await;
    let fixture = Fixture::new(isolated.url().to_owned(), false).await;
    let db = &fixture.state.db;
    let first = fixture.request_id;
    let second = Uuid::now_v7();
    seed_identity_page_task(&fixture, second, Some("second-session"), true).await;
    let mut seed = db.pool.begin().await.unwrap();
    lock_request_stats_writer_in_transaction(&mut seed)
        .await
        .unwrap();
    let second_cost: i64 = sqlx::query_scalar(
        "INSERT INTO request_stats_facts (request_id,tenant_id,key_id,created_at,model,protocol,
            status_class,error_code,upstream_account_id,model_route_id,duration_ms,input_tokens,
            output_tokens,cached_input_tokens,cache_write_tokens,generation_units,currency,cost_micros,session_id)
         SELECT $1,tenant_id,key_id,created_at,model,protocol,status_class,error_code,
            upstream_account_id,model_route_id,duration_ms,input_tokens,output_tokens,cached_input_tokens,
            cache_write_tokens,generation_units,currency,cost_micros+7,session_id
         FROM request_stats_facts WHERE request_id=$2 AND session_id='unlinked:' || key_id
         RETURNING cost_micros")
        .bind(second.to_string()).bind(first.to_string()).fetch_one(&mut *seed).await.unwrap();
    crate::db::add_request_fact_to_session_rollup_in_transaction(&mut seed, &second.to_string(), 1)
        .await
        .unwrap();
    seed.commit().await.unwrap();

    let barrier = tokio::sync::Barrier::new(2);
    let migrate = |request: Uuid, session: Uuid| {
        let barrier = &barrier;
        async move {
            let mut tx = db.pool.begin().await.unwrap();
            lock_request_stats_writer_in_transaction(&mut tx)
                .await
                .unwrap();
            sqlx::query("UPDATE terminal_projection_outbox SET session_id=$1 WHERE request_id=$2")
                .bind(session.to_string())
                .bind(request.to_string())
                .execute(&mut *tx)
                .await
                .unwrap();
            barrier.wait().await;
            assert!(matches!(
                reclassify_request_session_in_transaction(&mut tx, request, false)
                    .await
                    .unwrap(),
                crate::db::session_rollup::SessionProjection::Complete
            ));
            tx.commit().await.unwrap();
        }
    };
    let a = Uuid::now_v7();
    let b = Uuid::now_v7();
    for (first_target, second_target) in [(a, b), (b, a)] {
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            tokio::join!(migrate(first, first_target), migrate(second, second_target));
        })
        .await
        .expect("shared-source and opposing moves must make progress");
    }
    let mut expected = vec![
        (b.to_string(), 1, second_cost - 7),
        (a.to_string(), 1, second_cost),
    ];
    expected.sort();
    for table in [
        "session_usage_totals",
        "session_usage_hourly",
        "session_usage_daily",
    ] {
        let sql = format!(
            "SELECT session_id,requests,cost_micros FROM {table} WHERE key_id=$1 ORDER BY session_id"
        );
        let totals: Vec<(String, i64, i64)> = sqlx::query_as(sqlx::AssertSqlSafe(sql))
            .bind(fixture.key.key_id.to_string())
            .fetch_all(&db.pool)
            .await
            .unwrap();
        assert_eq!(totals, expected, "{table}");
    }
    db.pool.close().await;
    isolated.cleanup().await;
}

#[tokio::test]
async fn postgres_incomplete_delta_restarts_only_under_exclusive_gate() {
    let url = std::env::var("MTC_TEST_POSTGRES_URL").expect("requires CI PostgreSQL");
    let isolated = PostgresTestDatabase::create(&url).await;
    let fixture = Fixture::new(isolated.url().to_owned(), false).await;
    let db = &fixture.state.db;
    let request = fixture.request_id.to_string();
    let hints = ConversationHints {
        session_id: Some("missing-daily".into()),
        ..Default::default()
    };
    sqlx::query("UPDATE conversation_projection_outbox SET hints_json=$1 WHERE request_id=$2")
        .bind(serde_json::to_string(&hints).unwrap())
        .bind(&request)
        .execute(&db.pool)
        .await
        .unwrap();
    fixture.capture().await;
    assert!(response_archive_spool::process_one_for_test(&fixture.state).await);
    assert!(response_archive_spool::process_one_for_test(&fixture.state).await);
    let owner = fixture.claim().await;
    let key = fixture.key.key_id.to_string();
    let missing = sqlx::query("DELETE FROM session_usage_daily WHERE key_id=$1")
        .bind(&key)
        .execute(&db.pool)
        .await
        .unwrap();
    assert_eq!(missing.rows_affected(), 1);
    let mut online = db.pool.begin().await.unwrap();
    lock_request_stats_writer_in_transaction(&mut online)
        .await
        .unwrap();
    assert_eq!(
        db.update_declared_conversation_identity_pages(None, None, 32)
            .await
            .unwrap(),
        (None, None),
        "an incomplete identity delta must roll back and keep its page while rebuilding is blocked"
    );
    let result =
        crate::worker::recover_claimed_session_body(&fixture.state, owner, fixture.request_id)
            .await;
    assert!(matches!(result, Err(AppError::Conflict(_))));
    let rollback: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM request_stats_facts f
        JOIN terminal_projection_outbox t USING(request_id) JOIN request_records r ON r.id=f.request_id
        JOIN session_usage_totals s ON s.session_id=f.session_id AND s.key_id=f.key_id
        JOIN session_usage_hourly h ON h.session_id=f.session_id AND h.key_id=f.key_id
        WHERE f.request_id=$1 AND f.session_id='unlinked:' || f.key_id AND t.session_id=f.session_id
          AND r.conversation_cluster_id IS NULL AND s.requests=1 AND h.requests=1
          AND s.cost_micros=f.cost_micros AND h.cost_micros=f.cost_micros
          AND NOT EXISTS (SELECT 1 FROM conversation_observations WHERE request_id=$1)")
        .bind(&request).fetch_one(&db.pool).await.unwrap();
    assert_eq!(rollback, 1);
    online.rollback().await.unwrap();
    fixture
        .assert_completed_by(fixture.claim().await, true)
        .await;
    let restored: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM session_usage_daily d
        JOIN request_stats_facts f ON d.session_id=f.session_id AND d.key_id=f.key_id
        WHERE f.request_id=$1 AND d.requests=1 AND d.cost_micros=f.cost_micros",
    )
    .bind(&request)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(restored, 1);
    db.pool.close().await;
    isolated.cleanup().await;
}

#[tokio::test]
async fn postgres_identity_update_busy_yields_and_preserves_page_cursor() {
    let url = std::env::var("MTC_TEST_POSTGRES_URL").expect("requires CI PostgreSQL");
    let isolated = PostgresTestDatabase::create(&url).await;
    let fixture = Fixture::new(isolated.url().to_owned(), false).await;
    let db = &fixture.state.db;
    let request = Uuid::now_v7();
    seed_identity_page_task(&fixture, request, Some("nonblocking-identity"), true).await;
    let owner = Uuid::now_v7();
    sqlx::query("UPDATE conversation_projection_outbox SET attempts=9,terminal_lease_owner=$2,terminal_lease_expires_at=$3 WHERE request_id=$1")
        .bind(request.to_string()).bind(owner.to_string()).bind(unix_millis()+300000)
        .execute(&db.pool).await.unwrap();
    let mut blocker = db.pool.begin().await.unwrap();
    lock_request_stats_rebuild_in_transaction(&mut blocker)
        .await
        .unwrap();
    let cursors = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        db.update_declared_conversation_identity_pages(None, None, 32),
    )
    .await
    .expect("busy archive must not wait on the writer gate")
    .unwrap();
    assert_eq!(
        cursors,
        (None, None),
        "busy page cannot advance over this identity"
    );
    let before_busy = unix_millis();
    let claimed = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        db.update_claimed_conversation_identity(owner, request),
    )
    .await
    .expect("claimed identity must release its connection while the gate is busy");
    assert!(matches!(claimed, Err(AppError::Conflict(_))));
    let row = sqlx::query("SELECT projected_at,terminal_lease_owner,terminal_lease_expires_at,lease_owner,lease_expires_at FROM conversation_projection_outbox WHERE request_id=$1")
        .bind(request.to_string()).fetch_one(&db.pool).await.unwrap();
    let retry_at = row.get::<i64, _>("terminal_lease_expires_at");
    assert!((before_busy + 1000..=unix_millis() + 2000).contains(&retry_at));
    assert!(row.get::<Option<i64>, _>("projected_at").is_none());
    assert!(
        row.get::<Option<String>, _>("terminal_lease_owner")
            .is_none()
    );
    assert_eq!(row.get::<String, _>("lease_owner"), "terminal-v118");
    assert_eq!(row.get::<i64, _>("lease_expires_at"), i64::MAX);
    let observations: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM conversation_observations WHERE request_id=$1")
            .bind(request.to_string())
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(observations, 0, "busy is a retry obligation, never an ACK");
    blocker.rollback().await.unwrap();
    let settled = Uuid::now_v7();
    seed_identity_page_task(&fixture, settled, Some("settled-after-scan"), true).await;
    assert!(
        db.update_conversation_identity_ids(&[settled.to_string(), settled.to_string()])
            .await
            .unwrap()
    );
    let linked: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM conversation_observations WHERE request_id=$1")
            .bind(settled.to_string())
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(
        linked, 1,
        "both settlement lanes can signal the same request"
    );
    db.update_declared_conversation_identity_pages(None, None, 32)
        .await
        .unwrap();
    let observations: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM conversation_observations WHERE request_id=$1")
            .bind(request.to_string())
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(
        observations, 1,
        "same page progresses after the gate is released"
    );
    fixture.state.db.pool.close().await;
    isolated.cleanup().await;
}

#[path = "active_primary_lease_tests.rs"]
mod active_primary_lease_tests;

#[tokio::test]
#[ignore = "requires isolated PostgreSQL, ClickHouse and RustFS acceptance services"]
async fn historical_retirement_waits_for_current_history_on_real_services() {
    historical_session_retirement_case(false).await;
    historical_session_retirement_case(true).await;
    run_postgres(Some("isolated request-copy pair"), request_copy_pair).await;
    run_postgres(Some("isolated request-only retirement"), |url| async move {
        Box::pin(exact_request_archive_case(url, false, true, true, true)).await;
    })
    .await;
}

async fn historical_retirement_fixture(url: String) -> Fixture {
    let mut config = Config::for_test(url);
    config.archive_backend = crate::config::ArchiveBackend::S3;
    config.s3_endpoint = Some(std::env::var("MTC_RUSTFS_TEST_ENDPOINT").unwrap());
    config.s3_bucket = Some(std::env::var("MTC_RUSTFS_TEST_BUCKET").unwrap());
    config.s3_access_key = Some(std::env::var("MTC_RUSTFS_TEST_ACCESS_KEY").unwrap());
    config.s3_secret_key = Some(std::env::var("MTC_RUSTFS_TEST_SECRET_KEY").unwrap());
    config.s3_region = "us-east-1".into();
    config.s3_allow_http = true;
    Fixture::new_with_config(
        config,
        true,
        None,
        None,
        ArchiveBeforeTerminal::Pending,
        true,
    )
    .await
}

async fn request_copy_pair(url: String) {
    use crate::worker::deliver_exact_request_archive_copy as deliver;
    use crate::worker::deliver_exact_request_archive_copy_at_revision as pinned;

    let endpoint = std::env::var("MTC_TEST_CLICKHOUSE_URL").unwrap();
    assert!(std::env::var("MTC_REQUEST_HISTORY_URL").unwrap() == endpoint);
    let first = historical_retirement_fixture(url.clone()).await;
    let second = historical_retirement_fixture(url).await;
    let db = &first.state.db;
    db.history_start().await.unwrap();
    sqlx::query("UPDATE request_history_activation SET phase='drained' WHERE id=1")
        .execute(&db.pool)
        .await
        .unwrap();
    let reader = crate::request_history::ClickHouse::reader_from_env(reqwest::Client::new())
        .unwrap()
        .unwrap();
    let target = reader.target_identity().await.unwrap();
    let (mut a, _) = exact_request_projection_fixture(&first).await;
    let payload = Bytes::from_static(br#"{"messages":[{"role":"user","content":"second"}]}"#);
    let (mut b, _) = exact_request_projection_with_payload(&second, payload).await;
    let ids = [&mut a, &mut b].map(|copy| {
        copy.expected_history_target = Some(target.clone());
        crate::request_history::HistoryIdentity {
            source: "native".into(),
            tenant_id: copy.tenant_id,
            key_id: copy.key_id,
            request_id: copy.request_id,
            created_at: copy.created_at,
        }
    });
    for copy in [&a, &b] {
        assert!(!db.request_copy_projection_matches(copy).await.unwrap());
    }
    // A committed prefix must survive a stop on B's live lease.
    let owner = Uuid::now_v7();
    sqlx::query(
        "UPDATE conversation_projection_outbox SET terminal_lease_owner=$1,
         terminal_lease_expires_at=$2 WHERE request_id=$3",
    )
    .bind(owner.to_string())
    .bind(i64::MAX)
    .bind(b.request_id.to_string())
    .execute(&db.pool)
    .await
    .unwrap();
    assert!(db.project_exact_request_copy(&a).await.unwrap());
    assert!(!db.project_exact_request_copy(&b).await.unwrap());
    assert!(db.request_copy_projection_matches(&a).await.unwrap());
    assert!(
        !db.finish_exact_request_copy_projection(&b, owner, Ok(false))
            .await
            .unwrap()
    );
    let prefix = db.history_native_heads(&ids).await.unwrap();
    assert!(db.project_exact_request_copy(&a).await.unwrap());
    assert_eq!(db.history_native_heads(&ids).await.unwrap(), prefix);
    assert!(db.project_exact_request_copy(&b).await.unwrap());
    let pending = db.history_native_heads(&ids).await.unwrap();
    assert_eq!(pending.len(), 2);
    assert!(pending.iter().all(|h| h.acknowledged_revision.is_none()));
    let reviewed = pending[0].revision;
    assert!(pinned(db, &a, Some(reviewed + 1)).await.is_err());
    assert_eq!(db.history_native_heads(&ids).await.unwrap(), pending);
    assert!(reader.baseline_snapshot(&ids[0]).await.unwrap().is_none());
    assert!(pinned(db, &a, Some(reviewed)).await.unwrap());
    let partial = db.history_native_heads(&ids).await.unwrap();
    assert_eq!(partial[0].acknowledged_revision, Some(pending[0].revision));
    assert_eq!(partial[1], pending[1]);
    // Lost acknowledgement: re-enter the production readback without a new head.
    assert!(pinned(db, &a, Some(reviewed + 1)).await.is_err());
    assert!(pinned(db, &a, Some(reviewed)).await.unwrap());
    assert!(deliver(db, &a).await.unwrap());
    assert_eq!(db.history_native_heads(&ids).await.unwrap(), partial);
    assert!(deliver(db, &b).await.unwrap());
    let done = db.history_native_heads(&ids).await.unwrap();
    assert_eq!(done[0], partial[0]);
    assert_eq!(done[1].acknowledged_revision, Some(pending[1].revision));
    for (copy, head) in [&a, &b].into_iter().zip(done) {
        assert!(head.acknowledged_hash.is_some());
        assert!(db.request_copy_projection_matches(copy).await.unwrap());
        let archive = &first.state.archive;
        assert_eq!(
            archive.get(&copy.old_locator).await.unwrap(),
            archive.get(&copy.request.object_locator).await.unwrap()
        );
    }
    // Deterministically commit a source correction between preparation and
    // ACK. The frozen row must remain pending, not become a stale receipt.
    let advance = || async {
        let id = a.request_id.to_string();
        let mut tx = db.begin_write_transaction().await.unwrap();
        sqlx::query(
            "UPDATE request_records SET input_tokens=COALESCE(input_tokens,0)+1
             WHERE id=$1 AND created_at=$2",
        )
        .bind(&id)
        .bind(a.created_at)
        .execute(&mut *tx)
        .await
        .unwrap();
        crate::db::history_immutable_outbox::capture_native_in_transaction(&mut tx, &id)
            .await
            .unwrap();
        tx.commit().await.unwrap();
        db.history_native_heads(&ids).await.unwrap()
    };
    let scope = crate::request_history::ExactHistoryExport {
        identity: ids[0].clone(),
        revision: advance().await[0].revision,
    };
    let prepared = db
        .history_pending_scoped(1, None, Some(&scope))
        .await
        .unwrap();
    assert_eq!(prepared.len(), 1);
    let advanced = advance().await;
    assert!(advanced[0].revision > scope.revision);
    assert!(matches!(
        db.history_acknowledge_refs(&[&prepared[0]], Some(scope.revision))
            .await,
        Err(crate::request_history::HistoryError::Changed)
    ));
    assert!(pinned(db, &a, Some(scope.revision)).await.is_err());
    assert_eq!(db.history_native_heads(&ids).await.unwrap(), advanced);
    let retained = db
        .history_pending_scoped(1, None, Some(&scope))
        .await
        .unwrap();
    assert_eq!(retained.len(), 1);
    assert!(scope.matches(&retained[0]));
    second.state.db.close().await;
    db.close().await;
}

async fn historical_session_retirement_case(handoff_mode: bool) {
    use crate::archive_staging::{
        ArchiveStagingIntentDigest, ArchiveStagingKey, ArchiveStagingLeaseOwner,
        ArchiveStagingOwner, ArchiveStagingPurpose, BeginArchiveStagingInput,
        BeginArchiveStagingResult,
    };
    run_postgres(
        Some("isolated historical retirement contract"),
        move |url| async move {
            let fixture = historical_retirement_fixture(url).await;
            let db = &fixture.state.db;
            let archive = &fixture.state.archive;
            let request = fixture.request_id;
            let tenant = fixture.key.tenant_id;
            // The legacy fixture is supplied as two original documents; a
            // generic spool tick does not guarantee either request root.
            let bytes = Bytes::from_static(
                br#"{"messages":[{"role":"user","content":"archive question"}]}"#,
            );
            let returned = Bytes::from_static(
                br#"{"choices":[{"message":{"role":"assistant","content":"archive assistant answer"},"finish_reason":"stop"}]}"#,
            );
            let key = ArchiveStagingKey::new(
                ArchiveStagingOwner::ProxyRequest(request),
                ArchiveStagingPurpose::Request,
                Uuid::now_v7(),
            )
            .unwrap();
            let BeginArchiveStagingResult::Created(lease) = db
                .begin_archive_staging_attempt(BeginArchiveStagingInput {
                    key,
                    intent_digest: ArchiveStagingIntentDigest::new("ab".repeat(32)).unwrap(),
                    lease_token: Uuid::now_v7(),
                    lease_owner: ArchiveStagingLeaseOwner::new("history-retirement-fixture")
                        .unwrap(),
                })
                .await
                .unwrap()
            else {
                panic!("fixture attempt must be new")
            };
            let old = format!("{}/body.json", lease.key.canonical_prefix());
            archive.put(&old, bytes.clone()).await.unwrap();
            let sibling = format!(
                "{}/carrier-{}",
                lease.key.canonical_prefix(),
                Uuid::now_v7()
            );
            let sibling_bytes = Bytes::from_static(b"independently owned live carrier");
            let sibling_owner =
                crate::archive::CarrierObjectOwner::new(lease.key, sibling.clone(), &sibling_bytes)
                    .unwrap();
            archive.begin_carrier_object(&sibling_owner).await.unwrap();
            archive.put(&sibling, sibling_bytes.clone()).await.unwrap();
            assert!(db.bind_archive_staging_attempt(&lease, &old).await.unwrap());
            assert_eq!(
                sqlx::query(
                    "UPDATE request_records SET request_object=$1 WHERE id=$2 AND tenant_id=$3"
                )
                .bind(&old)
                .bind(request.to_string())
                .bind(tenant.to_string())
                .execute(&db.pool)
                .await
                .unwrap()
                .rows_affected(),
                1,
            );
            let initial = archive.put_tenant_content(tenant, bytes.clone()).await.unwrap();
            let response = archive.put_tenant_content(tenant, returned).await.unwrap();
            for (side, object) in [("request", &initial), ("response", &response)] {
                assert!(matches!(
                    archive.settle_raw_capture(tenant, request, side, object).await.unwrap(),
                    crate::archive::RawPublicationSettlement::Published
                ));
            }
            let owner = fixture.claim().await;
            let carrier_key = ArchiveStagingKey::new(
                ArchiveStagingOwner::ProxyRequest(request),
                ArchiveStagingPurpose::Request,
                Uuid::now_v7(),
            )
            .unwrap();
            let BeginArchiveStagingResult::Created(carrier) = db
                .begin_archive_staging_attempt(BeginArchiveStagingInput {
                    key: carrier_key,
                    intent_digest: ArchiveStagingIntentDigest::new("bc".repeat(32)).unwrap(),
                    lease_token: Uuid::now_v7(),
                    lease_owner: ArchiveStagingLeaseOwner::new("carrier-retirement-fixture")
                        .unwrap(),
                })
                .await
                .unwrap()
            else {
                panic!("fixture carrier must be new")
            };
            let carrier_locator = format!(
                "{}/carrier-{}",
                carrier.key.canonical_prefix(),
                Uuid::now_v7()
            );
            let carrier_owner = crate::archive::CarrierObjectOwner::new(
                carrier.key,
                carrier_locator.clone(),
                &bytes,
            )
            .unwrap();
            archive.begin_carrier_object(&carrier_owner).await.unwrap();
            archive.put(&carrier_locator, bytes.clone()).await.unwrap();
            assert!(
                db.bind_archive_staging_attempt(&carrier, &carrier_locator)
                    .await
                    .unwrap()
            );
            let change_fixture_source = |locator: String| async move {
                sqlx::query(
                    "UPDATE request_records SET request_object=$1 WHERE id=$2 AND tenant_id=$3",
                )
                .bind(locator)
                .bind(request.to_string())
                .bind(tenant.to_string())
                .execute(&db.pool)
                .await
                .unwrap();
            };
            change_fixture_source(carrier_locator.clone()).await;
            assert_eq!(
                db.bind_raw_capture_for_archive(tenant, request, "request", &initial, owner)
                    .await
                    .unwrap(),
                RawBinding::Rejected
            );
            let unchanged: String =
                sqlx::query_scalar("SELECT request_object FROM request_records WHERE id=$1")
                    .bind(request.to_string())
                    .fetch_one(&db.pool)
                    .await
                    .unwrap();
            assert_eq!(
                unchanged, carrier_locator,
                "never attach an independently releasable carrier as a historical retirement source"
            );
            assert!(
                !db.historical_staging_retirement_held(carrier.key)
                    .await
                    .unwrap()
            );
            change_fixture_source(old.clone()).await;
            assert_eq!(
                db.bind_raw_capture_for_archive(tenant, request, "request", &initial, owner)
                    .await
                    .unwrap(),
                RawBinding::Bound
            );
            assert!(
                crate::worker::archive_session_body(&fixture.state, owner, request)
                    .await
                    .unwrap()
            );
            assert!(
                db.historical_staging_retirement_held(lease.key)
                    .await
                    .unwrap()
            );
            assert!(
                !db.release_bound_archive_staging_attempt(lease.key, &old)
                    .await
                    .unwrap()
            );
            // The projector installs object coverage. The separate real
            // recovery lane acknowledges that coverage in PG and hands the
            // request to semantic raw retirement.
            db.recover_semantic_coverage().await.unwrap();
            let pending: (Option<String>, String) = sqlx::query_as(
                "SELECT lease_owner, semantic_snapshot_json FROM conversation_projection_outbox WHERE request_id=$1",
            )
            .bind(request.to_string())
            .fetch_one(&db.pool)
            .await.unwrap();
            assert_eq!(pending.0.as_deref(), Some("semantic-raw-retire-v1"), "coverage recovery must hand off the exact retirement obligation");
            let pending: serde_json::Value = serde_json::from_str(&pending.1).unwrap();
            assert!(!pending["semantic_coverage_ack"]["publication"].is_null(), "the negative case must have acknowledged coverage, not merely missing coverage");
            let created_at = sqlx::query_scalar("SELECT created_at FROM request_record_locators WHERE id=$1")
                .bind(request.to_string()).fetch_one(&db.pool).await.unwrap();
            let mut exact = super::ExactSecondaryBodyClaim {
                bound_sources: None,
                expected_history_target: None,
                tenant_id: tenant,
                key_id: fixture.key.key_id,
                request_id: request,
                created_at,
                expected_terminal_lease_owner: None,
                expected_terminal_lease_expires_at: None,
                semantic_snapshot_sha256: String::new(),
                request: crate::archive::CasArchiveObject { object_locator: old.clone(), ..initial.clone() },
                response: response.clone(),
            };
            use crate::archive_reaper::{ArchiveReaper, ReviewedStagingCleanup};
            let reaper = ArchiveReaper::new(
                db.clone(), archive.clone(), ArchiveStagingLeaseOwner::new("history-retirement-reaper").unwrap(),
            );
            assert_eq!(reaper.reap_reviewed_staging(&exact, lease.key.attempt_id).await.unwrap(), ReviewedStagingCleanup::Protected);
            db.recover_semantic_raw_retirement().await.unwrap();
            assert_eq!(archive.get(&old).await.unwrap(), bytes);
            assert!(
                db.historical_staging_retirement_held(lease.key)
                    .await
                    .unwrap()
            );

            let clickhouse = crate::request_history::ClickHouse::new(
                reqwest::Client::new(),
                &std::env::var("MTC_TEST_CLICKHOUSE_URL").unwrap(),
                std::env::var("MTC_REQUEST_HISTORY_DATABASE").unwrap(),
                "default".into(),
                String::new(),
            )
            .unwrap();
            clickhouse.initialize().await.unwrap();
            db.history_start().await.unwrap();
            while !db.history_backfill_done().await.unwrap() {
                db.history_backfill_page(16).await.unwrap();
            }
            let (binding, sources) = db.reviewed_session_body_history_sources(&exact, None).await.unwrap().unwrap();
            let publication: crate::archive::SemanticPublication =
                serde_json::from_value(pending["semantic_coverage_ack"]["publication"].clone()).unwrap();
            let manifest = archive.get_tenant_content(
                tenant, &publication.manifest, publication.manifest.size_bytes as usize,
            ).await.unwrap();
            let handoff = tempfile::NamedTempFile::new().unwrap();
            std::fs::write(handoff.path(), &manifest).unwrap();
            assert!(!crate::worker::deliver_exact_secondary_session_history(db, &exact, Some(handoff.path())).await.unwrap());
            exact.expected_history_target = Some(clickhouse.target_identity().await.unwrap());
            assert_eq!(
                db.reviewed_session_body_history_sources(&exact, Some(handoff.path())).await.unwrap().unwrap(),
                (binding, sources.clone()),
            );
            let mut corrupted = manifest.to_vec();
            corrupted[0] ^= 1;
            std::fs::write(handoff.path(), &corrupted).unwrap();
            assert!(db.reviewed_session_body_history_sources(&exact, Some(handoff.path())).await.is_err());
            std::fs::write(handoff.path(), &manifest).unwrap();
            let mut stale = pending.clone();
            stale["semantic_coverage_ack"]["publication"]["revision"] = serde_json::json!(publication.revision + 1);
            sqlx::query("UPDATE conversation_projection_outbox SET semantic_snapshot_json=$1 WHERE request_id=$2")
                .bind(stale.to_string()).bind(request.to_string()).execute(&db.pool).await.unwrap();
            assert!(db.reviewed_session_body_history_sources(&exact, Some(handoff.path())).await.unwrap().is_none());
            sqlx::query("UPDATE conversation_projection_outbox SET semantic_snapshot_json=$1 WHERE request_id=$2")
                .bind(pending.to_string()).bind(request.to_string()).execute(&db.pool).await.unwrap();
            exact.expected_history_target = None;
            let identity = crate::request_history::HistoryIdentity {
                source: "native".into(), tenant_id: tenant, request_id: request,
                key_id: exact.key_id, created_at,
            };
            // This fixture starts History after archive. Backfill journals
            // that legacy source, but does not freeze a current exact head.
            // Use the same capture as the live projector before exact delivery.
            let mut capture = db.begin_write_transaction().await.unwrap();
            crate::db::history_immutable_outbox::capture_request_in_transaction(
                &mut capture, &request.to_string(),
            ).await.unwrap();
            capture.commit().await.unwrap();
            let before: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM request_history_export WHERE source <> 'native' OR request_id <> $1")
                .bind(request.to_string()).fetch_one(&db.pool).await.unwrap();
            let endpoint = std::env::var("MTC_TEST_CLICKHOUSE_URL").unwrap();
            let database_name = std::env::var("MTC_REQUEST_HISTORY_DATABASE").unwrap();
            let (writer, reader) = crate::request_history::exact_native::fixture_roles(&endpoint, &database_name).await;
            let delivered = crate::request_history::exact_native::deliver(db, &writer, &reader, &identity, None, None)
                .await.unwrap();
            assert!(
                writer.read_retirement_statistics(
                    &identity, delivered.revision, &crate::request_history::canonical_hash(&delivered).unwrap(),
                ).await.is_err(),
                "fixture writer must not have SELECT on the history table"
            );
            assert_eq!(delivered.identity, identity);
            assert_eq!(delivered.read_model["archive"]["request_object"].as_str(), Some(sources[0].object_locator.as_str()));
            assert_eq!(delivered.read_model["archive"]["response_object"].as_str(), Some(sources[1].object_locator.as_str()));
            let other: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM request_history_export WHERE source <> 'native' OR request_id <> $1")
                .bind(request.to_string()).fetch_one(&db.pool).await.unwrap();
            assert_eq!(other, before, "native delivery must leave other realms and identities queued");
            assert_eq!(reaper.reap_reviewed_staging(&exact, lease.key.attempt_id).await.unwrap(), ReviewedStagingCleanup::Protected, "delivery in shadow is not permission to retire");
            if handoff_mode {
                let mut wrong = reader.target_identity().await.unwrap();
                wrong.authority = Uuid::now_v7().to_string();
                exact.expected_history_target = Some(wrong);
                assert!(!reaper.prepare_reviewed_staging(&exact, lease.key.attempt_id, handoff.path()).await.unwrap());
                exact.expected_history_target = Some(reader.target_identity().await.unwrap());
                assert!(reaper.prepare_reviewed_staging(&exact, lease.key.attempt_id, handoff.path()).await.unwrap());
                assert!(reaper.prepare_reviewed_staging(&exact, lease.key.attempt_id, handoff.path()).await.unwrap());
                assert_eq!(archive.get(&old).await.unwrap(), bytes, "preparation cannot delete");
                let current: String = sqlx::query_scalar("SELECT semantic_snapshot_json FROM conversation_projection_outbox WHERE request_id=$1")
                    .bind(request.to_string()).fetch_one(&db.pool).await.unwrap();
                let mut changed: serde_json::Value = serde_json::from_str(&current).unwrap();
                for field in ["semantic_coverage_pending", "semantic_coverage_ack"] {
                    let value = if field == "semantic_coverage_ack" { &mut changed[field]["publication"] } else { &mut changed[field] };
                    value["revision"] = serde_json::json!(publication.revision + 1);
                }
                sqlx::query("UPDATE conversation_projection_outbox SET semantic_snapshot_json=$1 WHERE request_id=$2")
                    .bind(changed.to_string()).bind(request.to_string()).execute(&db.pool).await.unwrap();
                assert_eq!(reaper.reap_reviewed_staging(&exact, lease.key.attempt_id).await.unwrap(), ReviewedStagingCleanup::Protected);
                assert_eq!(archive.get(&old).await.unwrap(), bytes);
                sqlx::query("UPDATE conversation_projection_outbox SET semantic_snapshot_json=$1 WHERE request_id=$2")
                    .bind(current).bind(request.to_string()).execute(&db.pool).await.unwrap();
            } else {
            crate::request_history::migration::drain(db, &clickhouse, 16)
                .await
                .unwrap();
            let source = db
                .clone()
                .with_auxiliary_pool_max_connections(1)
                .independent_persistence_pool();
            let owner = Uuid::now_v7();
            let mut baseline = db
                .history_begin_source_snapshot(&source, owner)
                .await
                .unwrap();
            let epoch = baseline.receipt["epoch"].as_i64().unwrap();
            while baseline
                .verify_next_page(db, &clickhouse, &clickhouse, 16)
                .await
                .unwrap()
                != 0
            {}
            baseline
                .verify_surface_parity(db, &clickhouse)
                .await
                .unwrap();
            baseline.finish(db).await.unwrap();
            db.history_resume_delivery(owner, epoch).await.unwrap();
            source.close().await;
            // Complete the source transaction before waiting for the real
            // two-observation reaper grace. Keep the formal reader in Shadow.
            assert_eq!(sqlx::query_scalar::<_, String>("SELECT mode FROM request_history_state WHERE id=1")
                .fetch_one(&db.pool).await.unwrap(), "shadow");
            let target = serde_json::to_value(reader.target_identity().await.unwrap()).unwrap();
            let mut wrong = target.clone();
            wrong["authority"] = serde_json::json!(Uuid::now_v7());
            let set_target = "UPDATE request_history_baseline_runs SET target_identity=$1 WHERE owner=$2 AND epoch=$3";
            assert_eq!(sqlx::query(set_target).bind(wrong.to_string()).bind(owner.to_string())
                .bind(epoch).execute(&db.pool).await.unwrap().rows_affected(), 1);
            assert_eq!(reaper.reap_reviewed_staging(&exact, lease.key.attempt_id).await.unwrap(),
                ReviewedStagingCleanup::Protected);
            assert_eq!(sqlx::query(set_target).bind(target.to_string()).bind(owner.to_string())
                .bind(epoch).execute(&db.pool).await.unwrap().rows_affected(), 1);
            assert!(!db.recover_semantic_raw_retirement().await.unwrap(),
                "retry-clock rotation alone must not keep the reaper hot");
            assert!(db.historical_staging_retirement_held(lease.key).await.unwrap(),
                "ordinary recovery cannot authorize a Shadow deletion");
            }
            let isolated_reaper;
            let cleanup = if handoff_mode {
                // The cleanup worker can read the original manifest and staging
                // object, but its read store cannot fetch either remote CAS.
                let local = crate::archive::ArchiveStore::memory_for_test();
                assert_eq!(local.put_tenant_content(tenant, manifest.clone()).await.unwrap(), publication.manifest);
                assert!(local.verify_tenant_content(tenant, &sources[0]).await.is_err());
                assert!(local.verify_tenant_content(tenant, &sources[1]).await.is_err());
                isolated_reaper = ArchiveReaper::new(db.clone().with_archive(local), archive.clone(),
                    ArchiveStagingLeaseOwner::new("isolated-staging-reaper").unwrap());
                &isolated_reaper
            } else { &reaper };
            let history_head: (i64, Option<i64>, Option<String>) = sqlx::query_as(
                "SELECT head_revision, acknowledged_revision, acknowledged_hash FROM request_history_identities WHERE source='native' AND request_id=$1 AND tenant_id=$2 AND key_id=$3",
            ).bind(request.to_string()).bind(tenant.to_string()).bind(fixture.key.key_id.to_string())
                .fetch_one(&db.pool).await.expect("real delivery must create the exact native history head");
            assert_eq!(history_head.1, Some(history_head.0), "real delivery must acknowledge the current native revision");
            assert!(history_head.2.is_some(), "current native acknowledgement must carry its immutable digest");
            assert_eq!(cleanup.reap_reviewed_staging(&exact, carrier.key.attempt_id).await.unwrap(), ReviewedStagingCleanup::Protected);
            assert_eq!(cleanup.reap_reviewed_staging(&exact, lease.key.attempt_id).await.unwrap(), ReviewedStagingCleanup::FirstEmpty);
            if !handoff_mode {
                exact.expected_history_target = Some(reader.target_identity().await.unwrap());
                assert!(!reaper.prepare_reviewed_staging(&exact, lease.key.attempt_id, handoff.path()).await.unwrap(),
                    "a legacy verified marker is not a detached session receipt");
                exact.expected_history_target = None;
            }
            assert!(!db.historical_staging_retirement_held(lease.key).await.unwrap());
            db.recover_semantic_raw_retirement().await.unwrap();
            assert_eq!(
                db.reviewed_session_body_history_sources(&exact, None).await.unwrap().unwrap().1,
                sources,
                "exact Shadow cleanup must leave the published roots readable",
            );
            let first = db
                .archive_staging_attempt(lease.key.attempt_id)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(
                first.state,
                crate::archive_staging::ArchiveStagingState::CleanupPending
            );
            assert!(
                first.empty_observed_at.is_some(),
                "first exact HEAD does not close cleanup"
            );
            let retry_at = first.next_cleanup_at.unwrap();
            let wait = retry_at.saturating_sub(unix_millis()).saturating_add(100);
            tokio::time::sleep(std::time::Duration::from_millis(wait.max(0) as u64)).await;
            assert_eq!(cleanup.reap_reviewed_staging(&exact, lease.key.attempt_id).await.unwrap(), ReviewedStagingCleanup::Cleaned);
            let second = db
                .archive_staging_attempt(lease.key.attempt_id)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(
                second.state,
                crate::archive_staging::ArchiveStagingState::Cleaned
            );
            assert!(archive.get(&old).await.is_err());
            assert_eq!(archive.get(&sibling).await.unwrap(), sibling_bytes);
            assert!(
                !archive
                    .archive_staging_segment_is_empty(lease.key)
                    .await
                    .unwrap()
            );
            assert_eq!(archive.get(&initial.object_locator).await.unwrap(), bytes);
            assert_eq!(archive.get(&carrier_locator).await.unwrap(), bytes);
            if handoff_mode {
                // Emulate a completed archive task whose bare request was never
                // registered. The raw roots have already retired.
                use sha2::{Digest, Sha256};
                let bare = format!("staging/proxy/{request}/request/{request}/body.json");
                archive.put(&bare, bytes.clone()).await.unwrap();
                change_fixture_source(bare.clone()).await;
                let snapshot: String = sqlx::query_scalar(
                    "UPDATE conversation_projection_outbox SET lease_owner=NULL, lease_expires_at=NULL,
                     terminal_lease_owner=NULL, terminal_lease_expires_at=NULL
                     WHERE request_id=$1 RETURNING semantic_snapshot_json")
                    .bind(request.to_string()).fetch_one(&db.pool).await.unwrap();
                exact.request.object_locator = bare.clone();
                exact.response = sources[1].clone();
                exact.expected_history_target = Some(reader.target_identity().await.unwrap());
                assert!(!db.bind_reviewed_projected_request(&exact, Some(handoff.path())).await.unwrap(),
                    "the snapshot digest must be reviewed");
                exact.semantic_snapshot_sha256 = format!("{:x}", Sha256::digest(snapshot.as_bytes()));
                let mut locked = db.begin_write_transaction().await.unwrap();
                sqlx::query("SELECT id FROM request_records WHERE id=$1 FOR UPDATE")
                    .bind(request.to_string()).fetch_one(&mut *locked).await.unwrap();
                assert!(!db.bind_reviewed_projected_request(&exact, Some(handoff.path())).await.unwrap());
                locked.rollback().await.unwrap();
                assert!(db.archive_staging_attempt(request).await.unwrap().is_none());
                assert!(!db.bind_reviewed_projected_request(&exact, None).await.unwrap());
                let mut input = serde_json::json!({
                    "publication": publication, "key_id": exact.key_id, "created_at": created_at,
                    "semantic_snapshot_sha256": exact.semantic_snapshot_sha256,
                    "expected_history_target": exact.expected_history_target,
                });
                input["publication"]["revision"] = serde_json::json!(publication.revision + 1);
                assert!(db.reviewed_session_input(input.to_string().as_bytes()).await.is_err());
                input["publication"]["revision"] = serde_json::json!(publication.revision);
                let input = serde_json::to_vec(&input).unwrap();
                let reviewed = db.reviewed_session_input(&input).await.unwrap();
                assert!(db.bind_reviewed_projected_request(&reviewed, None).await.unwrap());
                assert!(db.bind_reviewed_projected_request(&exact, Some(handoff.path())).await.unwrap());
                let exact = db.reviewed_session_input(&input).await.unwrap();
                assert!(db.bind_reviewed_projected_request(&exact, None).await.unwrap());
                assert_eq!(db.reviewed_session_body_history_sources(&exact, None).await.unwrap().unwrap().1, sources);
                assert_eq!(reaper.reap_reviewed_staging(&exact, request).await.unwrap(),
                    ReviewedStagingCleanup::Protected, "a previous history ACK cannot release the new hold");
                assert_eq!(archive.get(&bare).await.unwrap(), bytes);
                let current = crate::request_history::exact_native::deliver(db, &writer, &reader, &identity, None, None)
                    .await.unwrap();
                assert!(current.revision > delivered.revision);
                assert!(db.prepare_reviewed_staging_cleanup(&exact, request, None).await.unwrap().is_some());
                assert_eq!(archive.get(&bare).await.unwrap(), bytes);
                assert_eq!(cleanup.reap_reviewed_staging(&exact, request).await.unwrap(),
                    ReviewedStagingCleanup::FirstEmpty);
            }
            fixture.state.db.close().await;
        },
    )
    .await;
}

#[tokio::test]
async fn postgres_exact_prefix_reuses_stored_nodes_and_checks_conflicts() {
    run_postgres(
        Some("exact prefixes require PostgreSQL"),
        exact_prefix_contract,
    )
    .await;
}

async fn exact_prefix_contract(url: String) {
    let db = Database::connect_with_max(&url, 4).await.unwrap();
    db.migrate().await.unwrap();
    let tenant = Uuid::now_v7().to_string();
    let messages: Vec<_> = (0..(MAX_CONVERSATION_FINGERPRINT_ATOMS + 512))
        .map(|i| serde_json::json!({"role":"user","content":format!("prefix {i}")}))
        .collect();
    let atoms = extract_atoms(&serde_json::json!({"messages":messages}));
    let nodes = build_prefix(&atoms);
    let snapshot = archived_session_snapshot(&atoms, &nodes);
    let leaf = snapshot.leaf.as_deref();
    let mut tx = db.pool.begin().await.unwrap();
    let split = MAX_CONVERSATION_FINGERPRINT_ATOMS - 1;
    store_conversation_content_in_transaction(
        &mut tx,
        &tenant,
        &atoms[..split],
        &nodes[..split],
        1,
    )
    .await
    .unwrap();
    let store_body = async |tx: &mut Transaction<'_, Any>| {
        let mut stored = prefix_storage::PrefixPaths::default();
        Database::store_archived_session_body_in_transaction(
            tx,
            &tenant,
            2,
            &atoms,
            &nodes,
            &[],
            Some(&mut stored),
        )
        .await
        .unwrap();
        stored
    };
    let stored = store_body(&mut tx).await;
    tx.commit().await.unwrap();
    assert_eq!(stored.node_count(), nodes.len());
    let mut read = db.pool.begin().await.unwrap();
    let fingerprint = prefix_storage::Fingerprint::from_hashes(&snapshot.atom_hashes);
    let candidates = sqlx::query("SELECT CAST($1 AS TEXT) AS atom_hashes_json")
        .bind(serde_json::to_string(&fingerprint).unwrap())
        .fetch_all(&mut *read)
        .await
        .unwrap();
    let prepared = prefix_storage::PreparedCandidatePaths::load(
        &mut read,
        tenant.clone(),
        &candidates,
        leaf,
        stored,
    )
    .await
    .unwrap();
    let graph = prepared
        .for_fresh_candidates(&tenant, &candidates, leaf)
        .unwrap();
    assert_eq!(graph.hashes(leaf, None).unwrap().len(), nodes.len());
    assert_eq!(
        prefix_storage::candidate_hashes(&candidates[0], graph).unwrap(),
        snapshot.atom_hashes
    );
    let accesses: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM pg_locks WHERE pid=pg_backend_pid() AND relation='context_nodes'::regclass")
            .fetch_one(&mut *read).await.unwrap();
    assert_eq!(accesses, 0, "neither root should reread the stored path");
    read.commit().await.unwrap();

    let mut replay = db.pool.begin().await.unwrap();
    // Any INSERT (even an all-conflict batch) would fail in this transaction.
    sqlx::query("SET TRANSACTION READ ONLY")
        .execute(&mut *replay)
        .await
        .unwrap();
    assert_eq!(store_body(&mut replay).await.node_count(), nodes.len());
    replay.commit().await.unwrap();

    let mut repair = db.pool.begin().await.unwrap();
    sqlx::query("DELETE FROM context_nodes WHERE tenant_id=$1 AND node_hash=$2")
        .bind(&tenant)
        .bind(&nodes[0].node_hash)
        .execute(&mut *repair)
        .await
        .unwrap();
    sqlx::query("DELETE FROM semantic_atoms WHERE tenant_id=$1 AND content_hash=$2")
        .bind(&tenant)
        .bind(&atoms[1].content_hash)
        .execute(&mut *repair)
        .await
        .unwrap();
    assert_eq!(store_body(&mut repair).await.node_count(), nodes.len());
    let repaired: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM context_nodes n JOIN semantic_atoms a ON a.tenant_id=n.tenant_id AND a.content_hash=n.atom_hash WHERE n.tenant_id=$1",
    ).bind(&tenant).fetch_one(&mut *repair).await.unwrap();
    assert_eq!(repaired, nodes.len() as i64);
    repair.commit().await.unwrap();

    let mut tx = db.pool.begin().await.unwrap();
    let mut branch = atoms[..=split].to_vec();
    let shared = 40;
    branch[shared] = atoms[split + 1].clone();
    let fork = build_prefix(&branch);
    store_conversation_content_in_transaction(
        &mut tx,
        &tenant,
        &branch[shared..],
        &fork[shared..],
        2,
    )
    .await
    .unwrap();
    // Two different depths share most of their missing ancestry. Both
    // branches diverge from the stored exact chain well beyond one page.
    let fork_at = 805;
    let mut sibling = branch[..972].to_vec();
    sibling[fork_at] = atoms[split + 2].clone();
    let sibling_nodes = build_prefix(&sibling);
    store_conversation_content_in_transaction(
        &mut tx,
        &tenant,
        &sibling[fork_at..],
        &sibling_nodes[fork_at..],
        2,
    )
    .await
    .unwrap();
    let stored = store_body(&mut tx).await;
    let hashes = bounded_atom_hashes(&branch);
    let sibling_hashes = bounded_atom_hashes(&sibling);
    // A known prefix wins before an unrelated long branch. A fresh reorder
    // must request preparation of that branch before selection can proceed.
    let mut ordered = sqlx::query(
        "SELECT CAST($1 AS TEXT) AS atom_hashes_json UNION ALL SELECT CAST($2 AS TEXT)",
    )
    .bind(serde_json::to_string(&fingerprint).unwrap())
    .bind(serde_json::to_string(&prefix_storage::Fingerprint::from_hashes(&hashes)).unwrap())
    .fetch_all(&mut *tx)
    .await
    .unwrap();
    let known = store_body(&mut tx).await;
    let pruned = prefix_storage::PreparedCandidatePaths::load(
        &mut tx,
        tenant.clone(),
        &ordered,
        leaf,
        known,
    )
    .await
    .unwrap();
    let graph = pruned
        .for_fresh_candidates(&tenant, &ordered, leaf)
        .unwrap();
    assert!(graph.page_sizes.is_empty());
    assert_eq!(graph.node_count(), nodes.len());
    ordered.reverse();
    assert!(matches!(
        pruned.for_fresh_candidates(&tenant, &ordered, leaf),
        Err(ConversationContentError::CandidatesChanged)
    ));
    let candidates = sqlx::query(
        "SELECT CAST($1 AS TEXT) AS atom_hashes_json UNION ALL SELECT CAST($2 AS TEXT)",
    )
    .bind(serde_json::to_string(&prefix_storage::Fingerprint::from_hashes(&hashes)).unwrap())
    .bind(
        serde_json::to_string(&prefix_storage::Fingerprint::from_hashes(&sibling_hashes)).unwrap(),
    )
    .fetch_all(&mut *tx)
    .await
    .unwrap();
    let prepared = prefix_storage::PreparedCandidatePaths::load(
        &mut tx,
        tenant.clone(),
        &candidates,
        leaf,
        stored,
    )
    .await
    .unwrap();
    let graph = prepared
        .for_fresh_candidates(&tenant, &candidates, leaf)
        .unwrap();
    assert_eq!(
        prefix_storage::candidate_hashes(&candidates[0], graph).unwrap(),
        hashes
    );
    assert_eq!(
        prefix_storage::candidate_hashes(&candidates[1], graph).unwrap(),
        sibling_hashes
    );
    let expected = branch.len() - shared + sibling.len() - fork_at;
    assert_eq!(graph.node_count(), nodes.len() + expected);
    assert_eq!(graph.page_sizes.iter().sum::<usize>(), expected);
    // A loaded sibling is not an ancestor of the current leaf.
    let unseen = sqlx::query("SELECT CAST($1 AS TEXT) AS atom_hashes_json")
        .bind(
            serde_json::to_string(&prefix_storage::Fingerprint::from_hashes(&[
                "unseen".to_owned()
            ]))
            .unwrap(),
        )
        .fetch_one(&mut *tx)
        .await
        .unwrap();
    let mut changed = candidates;
    changed.push(unseen);
    assert!(matches!(
        prepared.for_fresh_candidates(&tenant, &changed, leaf),
        Err(ConversationContentError::CandidatesChanged)
    ));
    let budget = CONVERSATION_INSERT_BATCH_BIND_LIMIT / CONTEXT_NODE_INSERT_BIND_COUNT;
    assert!(graph.page_sizes.iter().all(|count| *count <= budget));
    assert!(graph.page_sizes.len() > 1);
    sqlx::query("UPDATE context_nodes SET atom_hash='corrupt' WHERE tenant_id=$1 AND depth=2")
        .bind(&tenant)
        .execute(&mut *tx)
        .await
        .unwrap();
    let stored = store_body(&mut tx).await;
    assert!(
        prefix_storage::PreparedCandidatePaths::load(&mut tx, tenant, &[], leaf, stored)
            .await
            .is_err()
    );
    tx.rollback().await.unwrap();
    db.close().await;
}

#[tokio::test]
async fn postgres_archive_heartbeat_defers_only_while_the_committed_lease_covers_the_next_tick() {
    run_postgres(None, contended_archive_heartbeat_contract).await;
}

async fn contended_archive_heartbeat_contract(url: String) {
    let fixture = Fixture::new(url.clone(), true).await;
    let db = &fixture.state.db;
    let projector = Database::connect_for_conversation_projector(&url, 2, 2)
        .await
        .unwrap();
    let request = fixture.request_id;
    let owner = Uuid::now_v7();
    let period = std::time::Duration::from_secs(30);
    for (remaining, expected) in [(300_000, true), (15_000, false)] {
        let until = unix_millis() + remaining;
        sqlx::query("UPDATE conversation_projection_outbox SET projected_at=NULL, lease_owner='terminal-v118', lease_expires_at=9223372036854775807, terminal_lease_owner=$1, terminal_lease_expires_at=$2 WHERE request_id=$3")
                .bind(owner.to_string()).bind(until).bind(request.to_string())
                .execute(&db.pool).await.unwrap();
        let mut tx = db.pool.begin().await.unwrap();
        sqlx::query(
            "SELECT request_id FROM conversation_projection_outbox WHERE request_id=$1 FOR UPDATE",
        )
        .bind(request.to_string())
        .fetch_one(&mut *tx)
        .await
        .unwrap();
        let actual = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            projector.heartbeat_session_body_archive(owner, request, period),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(actual, expected);
        tx.commit().await.unwrap();
        let unchanged: i64 = sqlx::query_scalar("SELECT terminal_lease_expires_at FROM conversation_projection_outbox WHERE request_id=$1")
                .bind(request.to_string()).fetch_one(&db.pool).await.unwrap();
        assert_eq!(unchanged, until);
    }
    assert!(
        !projector
            .heartbeat_session_body_archive(Uuid::now_v7(), request, period)
            .await
            .unwrap()
    );
    assert!(
        projector
            .heartbeat_session_body_archive(owner, request, period)
            .await
            .unwrap()
    );
    sqlx::query("UPDATE conversation_projection_outbox SET projected_at=$1 WHERE request_id=$2")
        .bind(unix_millis())
        .bind(request.to_string())
        .execute(&db.pool)
        .await
        .unwrap();
    assert!(
        !projector
            .heartbeat_session_body_archive(owner, request, period)
            .await
            .unwrap()
    );
    projector.close().await;
}

#[tokio::test]
async fn exact_secondary_session_body_claim_rejects_stale_or_concurrent_input() {
    run_sqlite(exact_secondary_claim_contract).await;
    run_postgres(None, exact_secondary_claim_contract).await;
}

async fn exact_secondary_claim_contract(url: String) {
    use crate::archive_staging::{
        ArchiveStagingIntentDigest, ArchiveStagingKey, ArchiveStagingLeaseOwner,
        ArchiveStagingOwner, ArchiveStagingPurpose, BeginArchiveStagingInput,
        BeginArchiveStagingResult,
    };
    use sha2::{Digest, Sha256};
    let fixture = Fixture::new(url, true).await;
    let db = &fixture.state.db;
    let id = fixture.request_id.to_string();
    let archive = &fixture.state.archive;
    let request_bytes = Bytes::from_static(
        br#"{"messages":[{"role":"user","content":"reviewed original question"}]}"#,
    );
    let response_bytes = Bytes::from_static(
        br#"{"choices":[{"message":{"role":"assistant","content":"reviewed original answer"},"finish_reason":"stop"}]}"#,
    );
    let mut raw_objects = Vec::new();
    for (side, bytes) in [("request", &request_bytes), ("response", &response_bytes)] {
        let object = archive
            .put_tenant_content(fixture.key.tenant_id, bytes.clone())
            .await
            .unwrap();
        archive
            .publish_raw_capture(fixture.key.tenant_id, fixture.request_id, side, &object)
            .await
            .unwrap();
        raw_objects.push(object);
    }
    let key = ArchiveStagingKey::new(
        ArchiveStagingOwner::ProxyRequest(fixture.request_id),
        ArchiveStagingPurpose::Request,
        fixture.request_id,
    )
    .unwrap();
    let BeginArchiveStagingResult::Created(lease) = db
        .begin_archive_staging_attempt(BeginArchiveStagingInput {
            key,
            intent_digest: ArchiveStagingIntentDigest::new("ab".repeat(32)).unwrap(),
            lease_token: Uuid::now_v7(),
            lease_owner: ArchiveStagingLeaseOwner::new("exact-secondary-fixture").unwrap(),
        })
        .await
        .unwrap()
    else {
        panic!("fixture attempt must be new")
    };
    let mut request = raw_objects[0].clone();
    request.object_locator = format!("staging/proxy/{id}/request/{id}/body.json");
    archive
        .put(&request.object_locator, request_bytes.clone())
        .await
        .unwrap();
    assert!(db.abandon_archive_staging_attempt(&lease).await.unwrap());
    let response = raw_objects[1].clone();
    let created_at: i64 =
        sqlx::query_scalar("SELECT created_at FROM request_record_locators WHERE id=$1")
            .bind(&id)
            .fetch_one(&db.pool)
            .await
            .unwrap();
    sqlx::query("UPDATE request_records SET request_object=$1,response_object=$2,completed_at=$3,status_code=200,error_code=NULL WHERE id=$4 AND created_at=$3")
        .bind(&request.object_locator).bind(&response.object_locator).bind(created_at).bind(&id)
        .execute(&db.pool).await.unwrap();
    let snapshot = "{}";
    sqlx::query("UPDATE conversation_projection_outbox SET projected_at=NULL,semantic_snapshot_json=$1,lease_owner='terminal-v118',lease_expires_at=9223372036854775807,terminal_lease_owner=NULL,terminal_lease_expires_at=NULL WHERE request_id=$2")
        .bind(snapshot).bind(&id).execute(&db.pool).await.unwrap();
    let mut exact = super::ExactSecondaryBodyClaim {
        bound_sources: None,
        expected_history_target: None,
        tenant_id: fixture.key.tenant_id,
        key_id: fixture.key.key_id,
        request_id: fixture.request_id,
        created_at,
        expected_terminal_lease_owner: None,
        expected_terminal_lease_expires_at: None,
        semantic_snapshot_sha256: String::new(),
        request,
        response,
    };
    assert!(
        !db.claim_exact_secondary_session_body(&exact, Uuid::now_v7())
            .await
            .unwrap()
    );
    exact.semantic_snapshot_sha256 = format!("{:x}", Sha256::digest(snapshot.as_bytes()));
    exact.created_at += 1;
    assert!(
        !db.claim_exact_secondary_session_body(&exact, Uuid::now_v7())
            .await
            .unwrap()
    );
    exact.created_at -= 1;
    for snapshot in [None, Some("")] {
        sqlx::query("UPDATE conversation_projection_outbox SET semantic_snapshot_json=$1,semantic_payload_snapshot_json='{}' WHERE request_id=$2")
            .bind(snapshot)
            .bind(&id)
            .execute(&db.pool)
            .await
            .unwrap();
        exact.semantic_snapshot_sha256 = format!(
            "{:x}",
            Sha256::digest(snapshot.unwrap_or_default().as_bytes())
        );
        assert!(
            !db.claim_exact_secondary_session_body(&exact, Uuid::now_v7())
                .await
                .unwrap(),
            "NULL or empty snapshots must be rejected: {snapshot:?}"
        );
    }
    sqlx::query("UPDATE conversation_projection_outbox SET semantic_snapshot_json=$1,semantic_payload_snapshot_json=NULL WHERE request_id=$2")
        .bind(snapshot)
        .bind(&id)
        .execute(&db.pool)
        .await
        .unwrap();
    exact.semantic_snapshot_sha256 = format!("{:x}", Sha256::digest(snapshot.as_bytes()));
    if matches!(db.backend, DatabaseBackend::PostgreSql) {
        let reviewed = super::ReviewedTerminalBody {
            tenant_id: exact.tenant_id,
            key_id: exact.key_id,
            request_id: exact.request_id,
            created_at: exact.created_at,
            expected_terminal_lease_owner: None,
            expected_terminal_lease_expires_at: None,
            semantic_snapshot_sha256: &exact.semantic_snapshot_sha256,
            request_locator: &exact.request.object_locator,
            response_locator: Some(&exact.response.object_locator),
        };
        let mut transaction = db.begin_write_transaction().await.unwrap();
        sqlx::query("SET LOCAL statement_timeout='7s'")
            .execute(&mut *transaction)
            .await
            .unwrap();
        assert!(
            db.lock_reviewed_terminal_body(&mut transaction, reviewed, unix_millis())
                .await
                .unwrap()
        );
        let statement_timeout: String = sqlx::query_scalar("SHOW statement_timeout")
            .fetch_one(&mut *transaction)
            .await
            .unwrap();
        assert_eq!(statement_timeout, "7s");
        transaction.rollback().await.unwrap();
    }
    let owner = Uuid::now_v7();
    let contender = Uuid::now_v7();
    let (first, second) = tokio::join!(
        db.claim_exact_secondary_session_body(&exact, owner),
        db.claim_exact_secondary_session_body(&exact, contender),
    );
    assert_ne!(first.unwrap(), second.unwrap());
    let actual: (String, Option<i64>, String, String) = sqlx::query_as("SELECT lease_owner,projected_at,semantic_snapshot_json,terminal_lease_owner FROM conversation_projection_outbox WHERE request_id=$1")
        .bind(&id).fetch_one(&db.pool).await.unwrap();
    assert_eq!(actual.0, "terminal-v118");
    assert_eq!(actual.1, None);
    assert_eq!(actual.2, snapshot);
    assert!(actual.3 == owner.to_string() || actual.3 == contender.to_string());

    let winner = Uuid::parse_str(&actual.3).unwrap();
    db.release_exact_secondary_session_body(&exact, winner)
        .await
        .unwrap();
    // The command opens a separate maintenance connection rather than
    // inheriting the serving application's initialized schema track.
    let recovery_db = crate::db::Database::connect_for_conversation_projector(
        &fixture.state.config.database_url,
        2,
        2,
    )
    .await
    .unwrap()
    .with_archive(archive.clone());
    archive.remove_raw_body_for_test(&raw_objects[0]).await;
    assert!(
        archive
            .raw_capture_reference(exact.tenant_id, exact.request_id, "request")
            .await
            .unwrap()
            .is_some(),
        "the typed root still declares the reviewed request"
    );
    assert!(
        crate::worker::recover_exact_secondary_session_body(&recovery_db, archive, &exact)
            .await
            .is_err(),
        "missing typed content must reject the reviewed operation"
    );
    let untouched = db.session_body_locators(exact.request_id).await.unwrap();
    assert_eq!(untouched.request, exact.request.object_locator);
    assert_eq!(
        untouched.response.as_deref(),
        Some(exact.response.object_locator.as_str())
    );
    let still_reviewed: (Option<i64>, String, Option<String>, Option<i64>) = sqlx::query_as(
        "SELECT projected_at,semantic_snapshot_json,terminal_lease_owner,terminal_lease_expires_at FROM conversation_projection_outbox WHERE request_id=$1",
    )
    .bind(&id).fetch_one(&db.pool).await.unwrap();
    assert_eq!(still_reviewed, (None, snapshot.to_string(), None, None));

    let attempt_state = "SELECT state, backend_identity, historical_retirement FROM archive_staging_attempts WHERE attempt_id=$1";
    let before: (String, Option<String>, Option<String>) = sqlx::query_as(attempt_state)
        .bind(&id)
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!(before, ("cleanup_pending".to_string(), None, None));

    archive
        .put_tenant_content(exact.tenant_id, request_bytes.clone())
        .await
        .unwrap();
    let projected_count = || async {
        sqlx::query_scalar::<_, i64>(
            "SELECT COUNT(*) FROM request_events WHERE request_id=$1 AND event_kind='projected'",
        )
        .bind(&id)
        .fetch_one(&db.pool)
        .await
        .unwrap()
    };
    let before_events = projected_count().await;
    let recovery =
        crate::worker::recover_exact_secondary_session_body(&recovery_db, archive, &exact);
    let recovered = if matches!(db.backend, DatabaseBackend::PostgreSql) {
        // Sequence changes survive rollback. Two acknowledgements under a
        // held cursor prove a second final transaction reached publication.
        sqlx::raw_sql(
            "CREATE SEQUENCE exact_write_acks;
             CREATE FUNCTION count_exact_ack() RETURNS trigger LANGUAGE plpgsql AS $$
             BEGIN PERFORM nextval('exact_write_acks'); RETURN NEW; END $$;
             CREATE TRIGGER exact_ack AFTER UPDATE OF projected_at ON conversation_projection_outbox
             FOR EACH ROW WHEN (OLD.projected_at IS NULL AND NEW.projected_at IS NOT NULL)
             EXECUTE FUNCTION count_exact_ack()",
        )
        .execute(&db.pool)
        .await
        .unwrap();
        let mut gate = db.pool.begin().await.unwrap();
        crate::db::requests::lifecycle::lock_request_event_cursor(&mut gate)
            .await
            .unwrap();
        let release = async {
            loop {
                let attempts: i64 = sqlx::query_scalar("SELECT last_value FROM exact_write_acks")
                    .fetch_one(&mut *gate)
                    .await
                    .unwrap();
                if attempts >= 2 {
                    break;
                }
                tokio::time::sleep(crate::worker::WRITE_INTERVAL).await;
            }
            assert_eq!(projected_count().await, before_events);
            gate.rollback().await.unwrap();
        };
        tokio::time::timeout(std::time::Duration::from_secs(30), async {
            tokio::join!(recovery, release).0
        })
        .await
        .expect("prepared exact archive retries after a real cursor conflict")
    } else {
        recovery.await
    };
    assert_eq!(
        recovered.unwrap(),
        (true, true),
        "the original reviewed input can retry after the actual content returns"
    );
    assert_eq!(
        crate::worker::recover_exact_secondary_session_body(&recovery_db, archive, &exact)
            .await
            .unwrap(),
        (false, false),
        "an already published manifest must not acquire the archive lease again",
    );
    assert_eq!(projected_count().await, before_events + 1);
    let bound = db.session_body_locators(exact.request_id).await.unwrap();
    assert_eq!(bound.request, raw_objects[0].object_locator);
    assert_eq!(
        bound.response.as_deref(),
        Some(raw_objects[1].object_locator.as_str())
    );
    let (state, backend, marker): (String, Option<String>, Option<String>) =
        sqlx::query_as(attempt_state)
            .bind(&id)
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(state, "cleanup_pending");
    assert_eq!(backend, None);
    let hold: crate::db::archive_staging::HistoricalStagingHold =
        serde_json::from_str(marker.as_deref().unwrap()).unwrap();
    assert_eq!(hold.attempt_id, id);
    assert_eq!(hold.purpose, "request");
    assert_eq!(hold.old_locator, exact.request.object_locator);
    assert!(hold.bare);
    assert_eq!(hold.backend_identity, None);
    assert_eq!(
        archive
            .get_bounded(&hold.old_locator, request_bytes.len())
            .await
            .unwrap(),
        request_bytes
    );
    for (object, bytes) in raw_objects.iter().zip([request_bytes, response_bytes]) {
        let actual = archive
            .get_tenant_content(exact.tenant_id, object, bytes.len())
            .await
            .unwrap();
        assert_eq!(actual, bytes);
    }
    let leaf: String = sqlx::query_scalar(
        "SELECT leaf_node_hash FROM conversation_observations WHERE request_id=$1",
    )
    .bind(&id)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert!(
        archive
            .semantic_archive_authority(exact.tenant_id, exact.request_id, &leaf)
            .await
            .unwrap()
            .is_some()
    );
}

#[tokio::test]
async fn exact_request_archive_binding_requires_published_readable_root() {
    run_sqlite(exact_request_archive_root_contract).await;
    run_postgres(None, exact_request_archive_root_contract).await;
}

async fn exact_request_archive_root_contract(url: String) {
    // The case includes the real-service branch even when services is false.
    // Keep its state out of the enclosing SQLite and PostgreSQL test futures.
    for (competing, terminal) in [(true, false), (false, false), (false, true)] {
        Box::pin(exact_request_archive_case(
            url.clone(),
            competing,
            terminal,
            false,
            false,
        ))
        .await;
    }
    Box::pin(exact_request_archive_case(url, false, true, false, true)).await;
}

async fn exact_request_archive_case(
    url: String,
    competing: bool,
    terminal: bool,
    services: bool,
    project: bool,
) {
    use crate::archive_staging::{
        ArchiveStagingIntentDigest, ArchiveStagingKey, ArchiveStagingLeaseOwner,
        ArchiveStagingOwner, ArchiveStagingPurpose, BeginArchiveStagingInput,
        BeginArchiveStagingResult,
    };
    use sha2::{Digest, Sha256};
    let fixture = if services {
        Box::pin(historical_retirement_fixture(url)).await
    } else {
        Box::pin(Fixture::new(url, true)).await
    };
    let db = &fixture.state.db;
    let archive = &fixture.state.archive;
    let rid = fixture.request_id;
    let id = rid.to_string();
    let tenant = fixture.key.tenant_id;
    let owner = Uuid::now_v7();
    let old = format!("staging/proxy/{id}/request/{id}/body.json");
    let gap = format!("gap://{id}/response");
    let staging = ArchiveStagingKey::new(
        ArchiveStagingOwner::ProxyRequest(rid),
        ArchiveStagingPurpose::Request,
        rid,
    )
    .unwrap();
    let BeginArchiveStagingResult::Created(lease) = db
        .begin_archive_staging_attempt(BeginArchiveStagingInput {
            key: staging,
            intent_digest: ArchiveStagingIntentDigest::new("ab".repeat(32)).unwrap(),
            lease_token: Uuid::now_v7(),
            lease_owner: ArchiveStagingLeaseOwner::new("exact-request-root-fixture").unwrap(),
        })
        .await
        .unwrap()
    else {
        panic!("expected a new legacy staging fixture");
    };
    let payload = if project {
        Bytes::from_static(br#"{"messages":[{"role":"user","content":"actual reviewed request"}]}"#)
    } else {
        Bytes::from_static(b"complete reviewed request")
    };
    assert!(db.abandon_archive_staging_attempt(&lease).await.unwrap());
    let candidate = archive
        .put_tenant_content(tenant, payload.clone())
        .await
        .unwrap();
    let created_at: i64 =
        sqlx::query_scalar("SELECT created_at FROM request_record_locators WHERE id=$1")
            .bind(&id)
            .fetch_one(&db.pool)
            .await
            .unwrap();
    sqlx::query("UPDATE request_records SET request_object=$1,response_object=$2,completed_at=$3,status_code=200,error_code=NULL WHERE id=$4 AND created_at=$3")
            .bind(&old).bind(&gap).bind(created_at).bind(&id).execute(&db.pool).await.unwrap();
    let initial = if project && !services {
        r#"{"leaf":null,"atom_hashes":[]}"#
    } else {
        "{}"
    };
    sqlx::query("UPDATE conversation_projection_outbox SET projected_at=NULL,terminal_lease_owner=$1,terminal_lease_expires_at=$2,lease_owner='terminal-v118',lease_expires_at=$2,semantic_snapshot_json=$4,attempts=7 WHERE request_id=$3")
            .bind(owner.to_string()).bind(i64::MAX).bind(&id).bind(initial).execute(&db.pool).await.unwrap();
    let mut exact = crate::db::ExactRequestArchiveCopy {
        tenant_id: tenant,
        key_id: fixture.key.key_id,
        request_id: rid,
        created_at,
        lease_owner: (!terminal).then_some(owner),
        semantic_snapshot_sha256: terminal
            .then(|| format!("{:x}", Sha256::digest(initial.as_bytes()))),
        expected_history_target: None,
        old_locator: old.clone(),
        response_gap: Some(gap.clone()),
        request: candidate.clone(),
    };

    assert!(
        db.bind_exact_request_archive_copy(&exact).await.is_err(),
        "an absent old source cannot be verified"
    );
    assert!(
        !db.exact_request_archive_copy_is_bound(&exact)
            .await
            .unwrap()
    );
    archive.put(&old, payload).await.unwrap();
    assert!(
        !db.bind_exact_request_archive_copy(&exact).await.unwrap(),
        "missing root"
    );
    let original_root = if competing {
        archive
            .put_tenant_content(tenant, Bytes::from_static(b"competing request"))
            .await
            .unwrap()
    } else {
        candidate.clone()
    };
    archive
        .publish_raw_capture(tenant, rid, "request", &original_root)
        .await
        .unwrap();
    if services {
        db.history_start().await.unwrap();
        sqlx::query("UPDATE request_history_activation SET phase='drained' WHERE id=1")
            .execute(&db.pool)
            .await
            .unwrap();
    }
    if terminal {
        assert!(
            !db.bind_exact_request_archive_copy(&exact).await.unwrap(),
            "never take a live terminal lease"
        );
        sqlx::query("UPDATE conversation_projection_outbox SET terminal_lease_owner=NULL,terminal_lease_expires_at=NULL WHERE request_id=$1")
                .bind(&id).execute(&db.pool).await.unwrap();
        let stale = crate::db::ExactRequestArchiveCopy {
            semantic_snapshot_sha256: Some("0".repeat(64)),
            ..exact.clone()
        };
        assert!(!db.bind_exact_request_archive_copy(&stale).await.unwrap());
        let (left, right) = tokio::join!(
            db.bind_exact_request_archive_copy(&exact),
            db.bind_exact_request_archive_copy(&exact)
        );
        assert_ne!(left.unwrap(), right.unwrap());
    } else {
        assert_eq!(
            db.bind_exact_request_archive_copy(&exact).await.unwrap(),
            !competing
        );
    }
    assert!(
        !db.bind_exact_request_archive_copy(&exact).await.unwrap(),
        "a repeated recovery cannot apply another transition"
    );
    assert_eq!(
        db.exact_request_archive_copy_is_bound(&exact)
            .await
            .unwrap(),
        !competing
    );

    let (request, response): (String, Option<String>) = sqlx::query_as(
        "SELECT request_object,response_object FROM request_records WHERE id=$1 AND created_at=$2",
    )
    .bind(&id)
    .bind(created_at)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    let hold: Option<String> = sqlx::query_scalar(
        "SELECT historical_retirement FROM archive_staging_attempts WHERE attempt_id=$1",
    )
    .bind(&id)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(response.as_deref(), Some(gap.as_str()));
    assert_eq!(
        request,
        if competing {
            old.clone()
        } else {
            candidate.object_locator.clone()
        }
    );
    assert_eq!(hold.is_some(), !competing);
    assert!(archive.source_object_exists(&old).await.unwrap());
    if project {
        if services {
            let (writer, reader) = crate::request_history::exact_native::fixture_roles(
                &std::env::var("MTC_TEST_CLICKHOUSE_URL").unwrap(),
                &std::env::var("MTC_REQUEST_HISTORY_DATABASE").unwrap(),
            )
            .await;
            let identity = crate::request_history::HistoryIdentity {
                source: "native".into(),
                tenant_id: tenant,
                key_id: exact.key_id,
                request_id: rid,
                created_at,
            };
            crate::request_history::exact_native::deliver(
                db, &writer, &reader, &identity, None, None,
            )
            .await
            .unwrap();
            exact.expected_history_target = Some(reader.target_identity().await.unwrap());
            assert!(
                db.confirm_request_copy_readback(&exact, &reader)
                    .await
                    .unwrap()
                    .is_none()
            );
            assert_eq!(
                sqlx::query_scalar::<_, String>(
                    "SELECT historical_retirement FROM archive_staging_attempts WHERE attempt_id=$1"
                )
                .bind(&id)
                .fetch_one(&db.pool)
                .await
                .unwrap(),
                hold.clone().unwrap()
            );
        }
        let stale = crate::db::ExactRequestArchiveCopy {
            semantic_snapshot_sha256: Some("0".repeat(64)),
            ..exact.clone()
        };
        assert!(!db.project_exact_request_copy(&stale).await.unwrap());
        sqlx::query("UPDATE conversation_projection_outbox SET terminal_lease_owner=$1,terminal_lease_expires_at=$2 WHERE request_id=$3")
            .bind(owner.to_string()).bind(i64::MAX).bind(&id).execute(&db.pool).await.unwrap();
        assert!(!db.project_exact_request_copy(&exact).await.unwrap());
        sqlx::query("UPDATE conversation_projection_outbox SET terminal_lease_expires_at=1 WHERE request_id=$1")
            .bind(&id).execute(&db.pool).await.unwrap();
        if !services {
            let hints = db.session_body_locators(rid).await.unwrap().hints;
            let body = archive
                .prepare_session_body_with_exact_sources(
                    Some(db.clone()),
                    tenant,
                    rid,
                    hints,
                    candidate.object_locator.clone(),
                    None,
                    false,
                    None,
                )
                .await
                .unwrap()
                .unwrap();
            let mut prefix =
                serde_json::to_value(super::archived_session_snapshot(&body.atoms, &body.nodes))
                    .unwrap();
            let update = "UPDATE conversation_projection_outbox SET semantic_snapshot_json=$1 WHERE request_id=$2";
            prefix["other_receipt"] = serde_json::json!(true);
            sqlx::query(update)
                .bind(prefix.to_string())
                .bind(&id)
                .execute(&db.pool)
                .await
                .unwrap();
            assert!(!db.project_exact_request_copy(&exact).await.unwrap());
            prefix.as_object_mut().unwrap().remove("other_receipt");
            sqlx::query(update)
                .bind(prefix.to_string())
                .bind(&id)
                .execute(&db.pool)
                .await
                .unwrap();
            assert!(!db.project_exact_request_copy(&stale).await.unwrap());
        }
        // Legacy workers could retire the bare object before projecting its
        // conversation. Only the verified CAS copy remains at first empty.
        let first_empty = if !services {
            exact.expected_history_target = Some(crate::request_history::HistoryTargetIdentity {
                database: "fixture".into(),
                table: "request_history_v1".into(),
                authority: Uuid::now_v7().to_string(),
                schema_hash: "cd".repeat(32),
            });
            let target = crate::db::semantic_archive_binding::RequestCopyAuthority::Pinned {
                activation_epoch: 1,
            };
            let marker = exact.receipt(Some((1, &"ab".repeat(32), &target))).unwrap();
            archive
                .delete_archive_staging_object(staging, &old)
                .await
                .unwrap();
            assert!(!archive.source_object_exists(&old).await.unwrap());
            let observed = unix_millis();
            sqlx::query(
                "UPDATE archive_staging_attempts SET historical_retirement=$1,
                empty_observed_at=$2,next_cleanup_at=$3 WHERE attempt_id=$4",
            )
            .bind(&marker)
            .bind(observed)
            .bind(observed + 60000)
            .bind(&id)
            .execute(&db.pool)
            .await
            .unwrap();
            let mut wrong_target = exact.clone();
            wrong_target.expected_history_target = None;
            assert!(!db.project_exact_request_copy(&wrong_target).await.unwrap());
            Some((marker, observed, observed + 60000))
        } else {
            None
        };
        if !services && matches!(db.backend, DatabaseBackend::PostgreSql) {
            let hints = ConversationHints {
                session_id: Some("reviewed-first-attachment".into()),
                ..Default::default()
            };
            sqlx::query(
                "UPDATE conversation_projection_outbox SET hints_json=$1 WHERE request_id=$2",
            )
            .bind(serde_json::to_string(&hints).unwrap())
            .bind(&id)
            .execute(&db.pool)
            .await
            .unwrap();
            let before: i64 = sqlx::query_scalar("SELECT f.cost_micros FROM request_stats_facts f
                JOIN terminal_projection_outbox t USING(request_id) JOIN request_records r ON r.id=f.request_id
                WHERE f.request_id=$1 AND f.session_id='unlinked:' || f.key_id AND t.session_id=f.session_id
                  AND r.conversation_cluster_id IS NULL AND NOT EXISTS
                  (SELECT 1 FROM conversation_observations o WHERE o.request_id=f.request_id)")
                .bind(&id).fetch_one(&db.pool).await.unwrap();
            assert!(before > 0);
            // The sequence survives rollback. Only the first old-session
            // subtraction encounters a real 55P03 inside session_usage_delta.
            for statement in [
                "CREATE TABLE rollup_lock_probe (id integer)",
                "CREATE SEQUENCE rollup_subtractions",
                "CREATE FUNCTION contend_on_first_subtraction() RETURNS trigger LANGUAGE plpgsql AS $$
                 BEGIN
                     IF NOT EXISTS (
                         SELECT 1 FROM conversation_projection_outbox p
                         JOIN request_stats_facts f ON f.request_id=p.request_id
                         WHERE p.key_id=OLD.key_id AND p.tenant_id=OLD.tenant_id
                           AND p.projected_at IS NOT NULL AND f.session_id<>OLD.session_id
                     ) THEN
                         RAISE EXCEPTION 'shared subtraction preceded archive acknowledgement';
                     END IF;
                     IF nextval('rollup_subtractions') = 1 THEN
                         LOCK TABLE rollup_lock_probe IN ACCESS EXCLUSIVE MODE NOWAIT;
                     END IF;
                     RETURN NEW;
                 END $$",
                "CREATE TRIGGER contend_on_subtraction BEFORE UPDATE ON session_usage_totals
                 FOR EACH ROW WHEN (NEW.requests < OLD.requests)
                 EXECUTE FUNCTION contend_on_first_subtraction()",
            ] {
                sqlx::query(statement).execute(&db.pool).await.unwrap();
            }
            let mut online = db.pool.begin().await.unwrap();
            lock_request_stats_writer_in_transaction(&mut online)
                .await
                .unwrap();
            sqlx::query("LOCK TABLE rollup_lock_probe IN ACCESS SHARE MODE")
                .execute(&mut *online)
                .await
                .unwrap();
            tokio::time::timeout(std::time::Duration::from_secs(10), async {
                assert!(db.project_exact_request_copy(&exact).await.unwrap());
                assert!(db.project_exact_request_copy(&exact).await.unwrap());
            })
            .await
            .expect("first attachment and replay must coexist with online writers");
            online.rollback().await.unwrap();
            let subtractions: i64 =
                sqlx::query_scalar("SELECT last_value FROM rollup_subtractions")
                    .fetch_one(&db.pool)
                    .await
                    .unwrap();
            assert_eq!(
                subtractions, 2,
                "one rolled-back delta and one successful retry"
            );
            let session: String = sqlx::query_scalar("SELECT o.cluster_id FROM conversation_observations o
                JOIN request_stats_facts f USING(request_id) JOIN terminal_projection_outbox t USING(request_id)
                JOIN request_records r ON r.id=f.request_id WHERE o.request_id=$1
                  AND o.cluster_id=f.session_id AND t.session_id=f.session_id
                  AND r.conversation_cluster_id=f.session_id AND f.cost_micros=$2")
                .bind(&id).bind(before).fetch_one(&db.pool).await.unwrap();
            for table in [
                "session_usage_totals",
                "session_usage_hourly",
                "session_usage_daily",
            ] {
                let sql =
                    format!("SELECT session_id,requests,cost_micros FROM {table} WHERE key_id=$1");
                let totals: Vec<(String, i64, i64)> = sqlx::query_as(sqlx::AssertSqlSafe(sql))
                    .bind(fixture.key.key_id.to_string())
                    .fetch_all(&db.pool)
                    .await
                    .unwrap();
                assert_eq!(totals, vec![(session.clone(), 1, before)], "{table}");
            }
        } else {
            assert!(db.project_exact_request_copy(&exact).await.unwrap());
        }
        assert!(db.project_exact_request_copy(&exact).await.unwrap());
        assert!(!db.project_exact_request_copy(&stale).await.unwrap());
        let row = sqlx::query("SELECT c.semantic_snapshot_json, c.attempts, o.leaf_node_hash,
                    r.response_object, r.request_object FROM conversation_projection_outbox c
                    JOIN conversation_observations o ON o.request_id=c.request_id
                    JOIN request_records r ON r.id=c.request_id WHERE c.request_id=$1
                    AND c.projected_at IS NOT NULL AND c.lease_owner IS NULL AND c.terminal_lease_owner IS NULL")
            .bind(&id).fetch_one(&db.pool).await.unwrap();
        assert_eq!(row.get::<String, _>("response_object"), gap);
        assert_eq!(
            row.get::<String, _>("request_object"),
            candidate.object_locator
        );
        assert_eq!(row.get::<i64, _>("attempts"), 8);
        let receipt: serde_json::Value =
            serde_json::from_str(&row.get::<String, _>("semantic_snapshot_json")).unwrap();
        assert!(receipt.get("semantic_coverage_pending").is_none());
        let partial = &receipt["request_only_session_v1"];
        assert_eq!(partial["leaf"], row.get::<String, _>("leaf_node_hash"));
        let page = archive
            .read_semantic_view_page(
                tenant,
                rid,
                partial["publication"]["revision"].as_u64().unwrap(),
                None,
            )
            .await
            .unwrap();
        assert_eq!(page.instances.len(), 1);
        assert!(!page.coverage.observed_terminal);
        assert!(
            page.coverage
                .gaps
                .iter()
                .any(|gap| gap == "response_missing")
        );
        assert!(
            archive
                .raw_capture_reference(tenant, rid, "response")
                .await
                .unwrap()
                .is_none()
        );
        if let Some(expected) = first_empty {
            let current: (String, i64, i64) = sqlx::query_as(
                "SELECT historical_retirement,empty_observed_at,next_cleanup_at
                 FROM archive_staging_attempts WHERE attempt_id=$1 AND state='cleanup_pending'",
            )
            .bind(&id)
            .fetch_one(&db.pool)
            .await
            .unwrap();
            assert_eq!(current, expected);
            assert!(!archive.source_object_exists(&old).await.unwrap());
        } else {
            assert!(archive.source_object_exists(&old).await.unwrap());
        }
    }
    if services {
        let endpoint = std::env::var("MTC_TEST_CLICKHOUSE_URL").unwrap();
        let name = std::env::var("MTC_REQUEST_HISTORY_DATABASE").unwrap();
        let (writer, reader) =
            crate::request_history::exact_native::fixture_roles(&endpoint, &name).await;
        let identity = crate::request_history::HistoryIdentity {
            source: "native".into(),
            tenant_id: tenant,
            key_id: exact.key_id,
            request_id: rid,
            created_at,
        };
        let delivered = crate::request_history::exact_native::deliver(
            db, &writer, &reader, &identity, None, None,
        )
        .await
        .unwrap();
        assert_eq!(
            delivered.read_model["archive"]["request_object"],
            candidate.object_locator
        );
        assert_eq!(delivered.read_model["archive"]["response_object"], gap);
        let verify = async |copy: &crate::db::ExactRequestArchiveCopy, request, revision| {
            Box::pin(crate::archive_reaper::verify_request_copy_with_reader(
                (*fixture.state.config).clone(),
                copy,
                request,
                revision,
                |_| Ok(reader.clone()),
            ))
            .await
            .unwrap()
        };
        // Even taking and releasing a lease or rewriting an identical ACK
        // would change a row version. Keep the original, unverified hold.
        let versions = || {
            sqlx::query_scalar::<_, String>(
                "SELECT ROW(a.xmin, h.xmin, c.xmin, r.xmin)::text
                 FROM archive_staging_attempts a
                 JOIN request_history_identities h ON h.source='native' AND h.request_id=a.attempt_id
                 JOIN conversation_projection_outbox c ON c.request_id=h.request_id
                 JOIN request_records r ON r.id=h.request_id AND r.created_at=h.created_at
                 WHERE a.attempt_id=$1 AND a.historical_retirement=$2
                   AND a.state='cleanup_pending' AND a.empty_observed_at IS NULL
                   AND a.lease_token IS NULL AND a.cleaned_at IS NULL",
            )
            .bind(&id)
            .bind(hold.as_deref().unwrap())
            .fetch_one(&db.pool)
        };
        let before = versions().await.unwrap();
        let mut expected = reader.target_identity().await.unwrap();
        expected.authority = Uuid::now_v7().to_string();
        exact.expected_history_target = Some(expected);
        assert!(!verify(&exact, rid, delivered.revision).await);
        assert!(
            db.confirm_request_copy_readback(&exact, &reader)
                .await
                .unwrap()
                .is_none()
        );
        exact.expected_history_target = Some(reader.target_identity().await.unwrap());
        assert!(!verify(&exact, Uuid::now_v7(), delivered.revision).await);
        assert!(!verify(&exact, rid, delivered.revision + 1).await);
        let mut wrong_body = exact.clone();
        wrong_body.request.size_bytes += 1;
        assert!(!verify(&wrong_body, rid, delivered.revision).await);
        let mut wrong_snapshot = exact.clone();
        wrong_snapshot.semantic_snapshot_sha256 = Some("0".repeat(64));
        assert!(!verify(&wrong_snapshot, rid, delivered.revision).await);
        assert!(verify(&exact, rid, delivered.revision).await);
        assert_eq!(versions().await.unwrap(), before);
        assert!(archive.source_object_exists(&old).await.unwrap());
        let mut tx = db.begin_write_transaction().await.unwrap();
        sqlx::query("INSERT INTO request_history_baseline_runs (owner,epoch,ceiling,source_snapshot,status,created_at,updated_at,read_model_version,activation_epoch) VALUES ($1,1,1,'pending','active',1,1,$2,1)")
            .bind(Uuid::now_v7().to_string()).bind(crate::request_history::READ_MODEL_VERSION).execute(&mut *tx).await.unwrap();
        assert!(
            db.lock_request_copy_authority(
                &mut tx,
                exact.expected_history_target.as_ref().unwrap()
            )
            .await
            .unwrap()
            .is_none()
        );
        tx.rollback().await.unwrap();
        let marker = db
            .confirm_request_copy_readback(&exact, &reader)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            db.confirm_request_copy_readback(&exact, &reader)
                .await
                .unwrap()
                .as_ref(),
            Some(&marker)
        );
        let mut frozen = db.request_archive_refs(exact.key_id, rid).await.unwrap();
        frozen.request_object = old.clone();
        frozen.response_object = Some(gap.clone());
        let claimed = db
            .claim_reviewed_staging_cleanup(
                ArchiveStagingLeaseOwner::new("request-only-proof").unwrap(),
                staging,
                &marker,
                crate::archive::ArchiveStagingObjectStore::staging_cleanup_scope(archive),
            )
            .await
            .unwrap()
            .unwrap();
        let crate::archive_staging::ArchiveStagingReferenceProof::Unreferenced(proof) = db
            .prove_archive_staging_unreferenced(claimed)
            .await
            .unwrap()
        else {
            panic!("expected a provisional proof")
        };
        let reaper = crate::archive_reaper::ArchiveReaper::new(
            db.clone(),
            archive.clone(),
            ArchiveStagingLeaseOwner::new("request-only-retirement").unwrap(),
        );
        sqlx::query("UPDATE request_records SET request_object=$1 WHERE id=$2 AND created_at=$3")
            .bind(&old)
            .bind(&id)
            .bind(created_at)
            .execute(&db.pool)
            .await
            .unwrap();
        assert!(!db.reviewed_staging_root_is_readable(&proof).await.unwrap());
        assert!(
            archive.source_object_exists(&old).await.unwrap(),
            "a new reference fences an already-authorized cleanup"
        );
        sqlx::query("UPDATE request_records SET request_object=$1 WHERE id=$2 AND created_at=$3")
            .bind(&candidate.object_locator)
            .bind(&id)
            .bind(created_at)
            .execute(&db.pool)
            .await
            .unwrap();
        let wait_for_retry = || async {
            let attempt = db.archive_staging_attempt(rid).await.unwrap().unwrap();
            let delay = attempt
                .next_cleanup_at
                .unwrap()
                .saturating_sub(unix_millis())
                .saturating_add(100);
            tokio::time::sleep(std::time::Duration::from_millis(delay.max(0) as u64)).await;
        };
        wait_for_retry().await;
        assert_eq!(
            reaper
                .reap_reviewed_request_copy(&exact, rid)
                .await
                .unwrap(),
            crate::archive_reaper::ReviewedStagingCleanup::FirstEmpty
        );
        assert!(!archive.source_object_exists(&old).await.unwrap());
        let first = db.archive_staging_attempt(rid).await.unwrap().unwrap();
        assert!(first.empty_observed_at.is_some());
        let advance_statistics = || async {
            let mut tx = db.begin_write_transaction().await.unwrap();
            sqlx::query(
                "UPDATE request_records SET input_tokens=COALESCE(input_tokens,0)+1
                 WHERE id=$1 AND created_at=$2",
            )
            .bind(&id)
            .bind(created_at)
            .execute(&mut *tx)
            .await
            .unwrap();
            crate::db::history_immutable_outbox::capture_native_in_transaction(&mut tx, &id)
                .await
                .unwrap();
            tx.commit().await.unwrap();
        };
        advance_statistics().await;
        let pending_revision = sqlx::query_scalar::<_, i64>(
            "SELECT head_revision FROM request_history_identities
             WHERE source='native' AND request_id=$1 AND head_revision IS DISTINCT FROM acknowledged_revision",
        )
        .bind(&id)
        .fetch_one(&db.pool)
        .await
        .unwrap();
        assert!(!verify(&exact, rid, pending_revision).await);
        assert!(
            db.confirm_request_copy_readback(&exact, &reader)
                .await
                .unwrap()
                .is_none(),
            "an unacknowledged head cannot refresh the first observation"
        );
        let advanced = crate::request_history::exact_native::deliver(
            db, &writer, &reader, &identity, None, None,
        )
        .await
        .unwrap();
        assert!(advanced.revision > delivered.revision);
        let read_marker = || async {
            sqlx::query_scalar::<_, String>(
                "SELECT historical_retirement FROM archive_staging_attempts WHERE attempt_id=$1",
            )
            .bind(&id)
            .fetch_one(&db.pool)
            .await
            .unwrap()
        };
        assert_eq!(read_marker().await, marker);
        let hold: crate::db::archive_staging::HistoricalStagingHold =
            serde_json::from_str(marker.strip_prefix("verified:").unwrap()).unwrap();
        let old_ack = hold.request_copy_v1.unwrap();
        let wrong_target = crate::db::semantic_archive_binding::RequestCopyAuthority::Pinned {
            activation_epoch: i64::MAX,
        };
        let replace_marker =
            "UPDATE archive_staging_attempts SET historical_retirement=$1 WHERE attempt_id=$2";
        for rejected in [
            exact.receipt(Some((
                advanced.revision + 1,
                &old_ack.hash,
                &old_ack.target,
            ))),
            exact.receipt(Some((advanced.revision, &old_ack.hash, &old_ack.target))),
            exact.receipt(Some((old_ack.revision, &old_ack.hash, &wrong_target))),
        ] {
            let rejected = rejected.unwrap();
            sqlx::query(replace_marker)
                .bind(&rejected)
                .bind(&id)
                .execute(&db.pool)
                .await
                .unwrap();
            assert!(
                db.confirm_request_copy_readback(&exact, &reader)
                    .await
                    .unwrap()
                    .is_none()
            );
            assert_eq!(read_marker().await, rejected);
        }
        sqlx::query(replace_marker)
            .bind(&marker)
            .bind(&id)
            .execute(&db.pool)
            .await
            .unwrap();
        let (left, right) = tokio::join!(
            db.confirm_request_copy_readback(&exact, &reader),
            db.confirm_request_copy_readback(&exact, &reader),
        );
        let refreshed = read_marker().await;
        assert_ne!(refreshed, marker);
        assert_eq!(left.unwrap().or(right.unwrap()), Some(refreshed.clone()));
        let current = db.archive_staging_attempt(rid).await.unwrap().unwrap();
        assert_eq!(current.empty_observed_at, first.empty_observed_at);
        assert_eq!(current.next_cleanup_at, first.next_cleanup_at);
        wait_for_retry().await;
        assert!(
            db.claim_reviewed_staging_cleanup(
                ArchiveStagingLeaseOwner::new("stale-request-proof").unwrap(),
                staging,
                &marker,
                crate::archive::ArchiveStagingObjectStore::staging_cleanup_scope(archive),
            )
            .await
            .unwrap()
            .is_none()
        );
        assert_eq!(
            reaper
                .reap_reviewed_request_copy(&exact, rid)
                .await
                .unwrap(),
            crate::archive_reaper::ReviewedStagingCleanup::Cleaned
        );
        advance_statistics().await;
        let later = crate::request_history::exact_native::deliver(
            db, &writer, &reader, &identity, None, None,
        )
        .await
        .unwrap();
        assert!(later.revision > advanced.revision);
        assert_eq!(
            reaper
                .reap_reviewed_request_copy(&exact, rid)
                .await
                .unwrap(),
            crate::archive_reaper::ReviewedStagingCleanup::Cleaned
        );
        assert_eq!(read_marker().await, refreshed);
        let resolved = db
            .resolve_history_raw_archive_roots(tenant, exact.key_id, frozen.clone())
            .await
            .unwrap();
        assert_eq!(resolved.request_object, candidate.object_locator);
        assert_eq!(resolved.response_object.as_deref(), Some(gap.as_str()));
        assert_eq!(
            db.resolve_history_raw_archive_roots(tenant, Uuid::now_v7(), frozen.clone())
                .await
                .unwrap()
                .request_object,
            old
        );
        frozen.view.created_at += 1;
        assert_eq!(
            db.resolve_history_raw_archive_roots(tenant, exact.key_id, frozen)
                .await
                .unwrap()
                .request_object,
            old
        );
        assert!(
            db.exact_request_archive_root_is_readable(&exact)
                .await
                .unwrap()
        );
        assert!(
            db.exact_request_archive_copy_is_bound(&exact)
                .await
                .unwrap()
        );
    }
    if terminal && !project {
        let untouched: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM conversation_projection_outbox
                WHERE request_id=$1 AND projected_at IS NULL AND attempts=7 AND lease_owner='terminal-v118'
                  AND lease_expires_at=9223372036854775807 AND terminal_lease_owner IS NULL
                  AND terminal_lease_expires_at IS NULL AND semantic_snapshot_json='{}'")
                .bind(&id).fetch_one(&db.pool).await.unwrap();
        assert_eq!(untouched, 1);
    }
}

async fn exact_request_projection_fixture(
    fixture: &Fixture,
) -> (crate::db::ExactRequestArchiveCopy, i64) {
    exact_request_projection_with_payload(
        fixture,
        Bytes::from_static(br#"{"messages":[{"role":"user","content":"reviewed request"}]}"#),
    )
    .await
}

async fn exact_request_projection_with_payload(
    fixture: &Fixture,
    payload: Bytes,
) -> (crate::db::ExactRequestArchiveCopy, i64) {
    use crate::archive_staging::{
        ArchiveStagingIntentDigest, ArchiveStagingKey, ArchiveStagingLeaseOwner,
        ArchiveStagingOwner, ArchiveStagingPurpose, BeginArchiveStagingInput,
        BeginArchiveStagingResult,
    };
    use sha2::{Digest, Sha256};

    let db = &fixture.state.db;
    let archive = &fixture.state.archive;
    let rid = fixture.request_id;
    let id = rid.to_string();
    let tenant = fixture.key.tenant_id;
    let old = format!("staging/proxy/{id}/request/{id}/body.json");
    let gap = format!("gap://{id}/response");
    let staging = ArchiveStagingKey::new(
        ArchiveStagingOwner::ProxyRequest(rid),
        ArchiveStagingPurpose::Request,
        rid,
    )
    .unwrap();
    let BeginArchiveStagingResult::Created(lease) = db
        .begin_archive_staging_attempt(BeginArchiveStagingInput {
            key: staging,
            intent_digest: ArchiveStagingIntentDigest::new("ab".repeat(32)).unwrap(),
            lease_token: Uuid::now_v7(),
            lease_owner: ArchiveStagingLeaseOwner::new("request-copy-regression").unwrap(),
        })
        .await
        .unwrap()
    else {
        panic!("expected a new request staging fixture")
    };
    assert!(db.abandon_archive_staging_attempt(&lease).await.unwrap());
    let candidate = archive
        .put_tenant_content(tenant, payload.clone())
        .await
        .unwrap();
    archive.put(&old, payload).await.unwrap();
    let created_at: i64 =
        sqlx::query_scalar("SELECT created_at FROM request_record_locators WHERE id=$1")
            .bind(&id)
            .fetch_one(&db.pool)
            .await
            .unwrap();
    sqlx::query(
        "UPDATE request_records SET request_object=$1,response_object=$2,completed_at=$3,
         status_code=200,error_code=NULL WHERE id=$4 AND created_at=$3",
    )
    .bind(&old)
    .bind(&gap)
    .bind(created_at)
    .bind(&id)
    .execute(&db.pool)
    .await
    .unwrap();
    let initial = serde_json::to_string(&archived_session_snapshot(&[], &[])).unwrap();
    sqlx::query(
        "UPDATE conversation_projection_outbox SET projected_at=NULL,
         terminal_lease_owner=NULL,terminal_lease_expires_at=NULL,
         lease_owner='terminal-v118',lease_expires_at=9223372036854775807,
         semantic_snapshot_json=$1,semantic_payload_snapshot_json=NULL,attempts=7
         WHERE request_id=$2",
    )
    .bind(&initial)
    .bind(&id)
    .execute(&db.pool)
    .await
    .unwrap();
    archive
        .publish_raw_capture(tenant, rid, "request", &candidate)
        .await
        .unwrap();
    let exact = crate::db::ExactRequestArchiveCopy {
        tenant_id: tenant,
        key_id: fixture.key.key_id,
        request_id: rid,
        created_at,
        lease_owner: None,
        semantic_snapshot_sha256: Some(format!("{:x}", Sha256::digest(initial.as_bytes()))),
        expected_history_target: None,
        old_locator: old,
        response_gap: Some(gap),
        request: candidate,
    };
    assert!(
        db.bind_exact_request_archive_copy(&exact).await.unwrap(),
        "reviewed request copy must bind before projection"
    );
    (exact, created_at)
}

async fn prepare_exact_request_body(
    fixture: &Fixture,
    exact: &crate::db::ExactRequestArchiveCopy,
) -> crate::archive::PreparedSessionBody {
    let db = &fixture.state.db;
    let context = db.session_body_locators(exact.request_id).await.unwrap();
    assert!(context.response_complete);
    fixture
        .state
        .archive
        .prepare_session_body_with_exact_sources(
            Some(db.clone()),
            exact.tenant_id,
            exact.request_id,
            context.hints,
            exact.request.object_locator.clone(),
            None,
            false,
            None,
        )
        .await
        .unwrap()
        .unwrap()
}

async fn retained_request_copy_fixture(fixture: &Fixture) -> crate::db::ExactRequestArchiveCopy {
    request_copy_prefix_fixture(fixture, None).await
}

fn legacy_request_document(first: &str) -> Value {
    serde_json::json!({"messages":[
        {"role":"user","content":first},
        {"role":"user","content":[{"type":"image_url","image_url":{"url":"data:image/png;base64,YWJj"}}]}
    ]})
}

async fn request_copy_prefix_fixture(
    fixture: &Fixture,
    legacy: Option<Value>,
) -> crate::db::ExactRequestArchiveCopy {
    let db = &fixture.state.db;
    let (exact, _) = if legacy.is_some() {
        exact_request_projection_with_payload(
            fixture,
            Bytes::from(legacy_request_document("first").to_string()),
        )
        .await
    } else {
        exact_request_projection_fixture(fixture).await
    };
    let mut body = prepare_exact_request_body(fixture, &exact).await;
    if let Some(document) = legacy {
        let mut historical = crate::conversation::SessionBody::from_request_document(document);
        for (turn, part, bytes) in historical.take_media_bytes() {
            let object = fixture
                .state
                .archive
                .put_tenant_content(exact.tenant_id, Bytes::from(bytes))
                .await
                .unwrap();
            historical.set_media_locator(turn, part, object.object_locator);
        }
        let (mut atoms, nodes, media) = historical.into_archive_parts();
        assert_eq!(media.len(), 1);
        assert_ne!(nodes.last(), body.nodes.last());
        let reference = db
            .store_body_reference(exact.tenant_id, atoms[1].content.to_string())
            .await
            .unwrap();
        atoms[1].content = serde_json::from_str(&reference).unwrap();
        body.atoms = atoms;
        body.nodes = nodes;
        body.media = media;
    }
    persist_request_copy_prefix(db, &exact, body).await;
    exact
}

async fn persist_request_copy_prefix(
    db: &Database,
    exact: &crate::db::ExactRequestArchiveCopy,
    body: crate::archive::PreparedSessionBody,
) {
    let owner = Uuid::now_v7();
    sqlx::query(
        "UPDATE conversation_projection_outbox SET terminal_lease_owner=$1,
         terminal_lease_expires_at=$2,attempts=attempts+1 WHERE request_id=$3",
    )
    .bind(owner.to_string())
    .bind(unix_millis() + 60_000)
    .bind(exact.request_id.to_string())
    .execute(&db.pool)
    .await
    .unwrap();
    assert!(
        db.prepare_archived_body(
            owner,
            exact.request_id,
            body.atoms,
            &body.nodes,
            &body.media,
            Some(exact.tenant_id),
            None,
        )
        .await
        .unwrap()
        .is_some()
    );
    sqlx::query(
        "UPDATE conversation_projection_outbox SET terminal_lease_owner=NULL,
         terminal_lease_expires_at=NULL WHERE request_id=$1",
    )
    .bind(exact.request_id.to_string())
    .execute(&db.pool)
    .await
    .unwrap();
}

#[tokio::test]
async fn postgres_request_copy_rebuilds_exactly_reviewed_nonlegacy_prefix() {
    run_postgres(
        Some("reviewed prefix regression requires PostgreSQL"),
        reviewed_nonlegacy_prefix_contract,
    )
    .await;
}

async fn reviewed_nonlegacy_prefix_contract(url: String) {
    use sha2::{Digest, Sha256};
    let fixture = Fixture::new(url, true).await;
    let db = &fixture.state.db;
    let (mut exact, _) = exact_request_projection_with_payload(
        &fixture,
        Bytes::from_static(br#"{"messages":[{"role":"user","content":"one"},{"role":"assistant","content":"two"}]}"#),
    ).await;
    let mut body = prepare_exact_request_body(&fixture, &exact).await;
    let full = archived_session_snapshot(&body.atoms, &body.nodes);
    assert_eq!(full.atom_hashes.len(), 2);
    body.atoms.truncate(1);
    body.nodes.truncate(1);
    persist_request_copy_prefix(db, &exact, body).await;
    let read =
        "SELECT semantic_snapshot_json FROM conversation_projection_outbox WHERE request_id=$1";
    let id = exact.request_id.to_string();
    let prior: String = sqlx::query_scalar(read)
        .bind(&id)
        .fetch_one(&db.pool)
        .await
        .unwrap();
    // An empty review cannot replace this shorter, otherwise valid SQL graph.
    assert!(!db.project_exact_request_copy(&exact).await.unwrap());
    exact.semantic_snapshot_sha256 = Some(format!("{:x}", Sha256::digest(prior.as_bytes())));
    assert!(db.project_exact_request_copy(&exact).await.unwrap());
    assert!(db.project_exact_request_copy(&exact).await.unwrap());
    let current: String = sqlx::query_scalar(read)
        .bind(&id)
        .fetch_one(&db.pool)
        .await
        .unwrap();
    let value: Value = serde_json::from_str(&current).unwrap();
    let session = &value["request_only_session_v1"];
    assert_eq!(session["leaf"].as_str(), full.leaf.as_deref());
    assert_eq!(
        session["prior_snapshot_sha256"].as_str(),
        exact.semantic_snapshot_sha256.as_deref()
    );
    assert!(value.get("atom_hashes").is_none());
    assert_eq!(
        value["completed_snapshot_digest_v1"]
            .as_str()
            .unwrap()
            .len(),
        64
    );
    let (observed_leaf, observed_fingerprint): (Option<String>, String) = sqlx::query_as(
        "SELECT leaf_node_hash,atom_hashes_json FROM conversation_observations
             WHERE request_id=$1",
    )
    .bind(&id)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(observed_leaf.as_deref(), full.leaf.as_deref());
    let observed_fingerprint = prefix_storage::decode(&observed_fingerprint).unwrap();
    let expected_fingerprint = prefix_storage::Fingerprint::from_hashes(&full.atom_hashes);
    assert_eq!(
        observed_fingerprint.context_prefix_v1,
        expected_fingerprint.context_prefix_v1
    );
    assert_eq!(
        observed_fingerprint.atom_count,
        expected_fingerprint.atom_count
    );
}

#[tokio::test]
async fn postgres_request_copy_binds_mixed_legacy_prefix_to_raw_request() {
    run_postgres(
        Some("legacy prefix regression requires PostgreSQL"),
        mixed_legacy_request_copy_contract,
    )
    .await;
}

#[tokio::test]
async fn postgres_request_copy_rejects_another_requests_valid_legacy_graph() {
    run_postgres(
        Some("foreign legacy prefix regression requires PostgreSQL"),
        foreign_legacy_request_copy_contract,
    )
    .await;
}

async fn foreign_legacy_request_copy_contract(url: String) {
    let fixture = Fixture::new(url, true).await;
    let db = &fixture.state.db;
    let exact =
        request_copy_prefix_fixture(&fixture, Some(legacy_request_document("another request")))
            .await;
    let state = "SELECT semantic_snapshot_json,attempts FROM conversation_projection_outbox
        WHERE request_id=$1 AND projected_at IS NULL AND terminal_lease_owner IS NULL";
    let id = exact.request_id.to_string();
    let before: (String, i64) = sqlx::query_as(state)
        .bind(&id)
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert!(!db.project_exact_request_copy(&exact).await.unwrap());
    let after: (String, i64) = sqlx::query_as(state)
        .bind(&id)
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!(before, after);
}

async fn mixed_legacy_request_copy_contract(url: String) {
    let fixture = Fixture::new(url, true).await;
    let db = &fixture.state.db;
    let exact = request_copy_prefix_fixture(&fixture, Some(legacy_request_document("first"))).await;
    let id = exact.request_id.to_string();
    let snapshot =
        "SELECT semantic_snapshot_json FROM conversation_projection_outbox WHERE request_id=$1";
    let previous: String = sqlx::query_scalar(snapshot)
        .bind(&id)
        .fetch_one(&db.pool)
        .await
        .unwrap();
    let prefix: ConversationSemanticSnapshot = serde_json::from_str(&previous).unwrap();
    let hash = &prefix.atom_hashes[prefix.atom_hashes.len() - 2];
    let tenant = exact.tenant_id.to_string();
    let inline: String = sqlx::query_scalar(
        "SELECT content_json FROM semantic_atoms WHERE tenant_id=$1 AND content_hash=$2",
    )
    .bind(&tenant)
    .bind(hash)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    let update = "UPDATE semantic_atoms SET content_json=$3 WHERE tenant_id=$1 AND content_hash=$2";
    sqlx::query(update)
        .bind(&tenant)
        .bind(hash)
        .bind(inline.replace("first", "changed"))
        .execute(&db.pool)
        .await
        .unwrap();
    assert!(!db.project_exact_request_copy(&exact).await.unwrap());
    sqlx::query(update)
        .bind(&tenant)
        .bind(hash)
        .bind(&inline)
        .execute(&db.pool)
        .await
        .unwrap();
    // The CAS object and its length are valid, but it describes the first
    // turn, not the second one whose semantic identity the graph commits to.
    let second = &prefix.atom_hashes[1];
    let original: String = sqlx::query_scalar(
        "SELECT content_json FROM semantic_atoms WHERE tenant_id=$1 AND content_hash=$2",
    )
    .bind(&tenant)
    .bind(second)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    let wrong = db
        .store_body_reference(exact.tenant_id, inline)
        .await
        .unwrap();
    sqlx::query(update)
        .bind(&tenant)
        .bind(second)
        .bind(wrong)
        .execute(&db.pool)
        .await
        .unwrap();
    assert!(!db.project_exact_request_copy(&exact).await.unwrap());
    sqlx::query(update)
        .bind(&tenant)
        .bind(second)
        .bind(original)
        .execute(&db.pool)
        .await
        .unwrap();
    assert!(db.project_exact_request_copy(&exact).await.unwrap());
    assert!(db.project_exact_request_copy(&exact).await.unwrap());
    let current: String = sqlx::query_scalar(snapshot)
        .bind(&id)
        .fetch_one(&db.pool)
        .await
        .unwrap();
    let receipt: Value = serde_json::from_str(&current).unwrap();
    let session = &receipt["request_only_session_v1"];
    assert!(session.get("retained_prefix_json_v1").is_none());
    assert_ne!(session["leaf"].as_str(), prefix.leaf.as_deref());
}

async fn interrupted_request_prefix_contract(database_url: String) {
    let fixture = Fixture::new(database_url, true).await;
    let db = &fixture.state.db;
    let exact = retained_request_copy_fixture(&fixture).await;
    // A retained prefix needs no content insert. This makes the recovery path
    // fail if it silently reparses and writes the body again.
    for statement in [
        "CREATE FUNCTION reject_request_copy_prefix_insert() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN RAISE EXCEPTION USING ERRCODE='P0001', MESSAGE='request copy reparsed persisted prefix'; END $$",
        "CREATE TRIGGER reject_request_copy_atom_insert BEFORE INSERT ON semantic_atoms
         FOR EACH ROW EXECUTE FUNCTION reject_request_copy_prefix_insert()",
        "CREATE TRIGGER reject_request_copy_node_insert BEFORE INSERT ON context_nodes
         FOR EACH ROW EXECUTE FUNCTION reject_request_copy_prefix_insert()",
    ] {
        sqlx::query(statement).execute(&db.pool).await.unwrap();
    }
    let observations_before: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM conversation_observations WHERE request_id=$1")
            .bind(exact.request_id.to_string())
            .fetch_one(&db.pool)
            .await
            .unwrap();
    let attempts_before: i64 = sqlx::query_scalar(
        "SELECT attempts FROM conversation_projection_outbox WHERE request_id=$1",
    )
    .bind(exact.request_id.to_string())
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert!(db.project_exact_request_copy(&exact).await.unwrap());
    assert!(db.project_exact_request_copy(&exact).await.unwrap());
    let observations_after: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM conversation_observations WHERE request_id=$1")
            .bind(exact.request_id.to_string())
            .fetch_one(&db.pool)
            .await
            .unwrap();
    let (attempts_after, snapshot): (i64, String) = sqlx::query_as(
        "SELECT attempts,semantic_snapshot_json FROM conversation_projection_outbox
         WHERE request_id=$1 AND projected_at IS NOT NULL",
    )
    .bind(exact.request_id.to_string())
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(
        observations_after,
        observations_before + 1,
        "interrupted recovery publishes one observation, and the repeat is idempotent"
    );
    assert_eq!(attempts_after, attempts_before + 1);
    let snapshot: serde_json::Value = serde_json::from_str(&snapshot).unwrap();
    assert!(snapshot["request_only_session_v1"].is_object());
}

async fn semantic_atom_lock_retry_contract(database_url: String) {
    let fixture = Fixture::new(database_url, true).await;
    let db = &fixture.state.db;
    let (exact, _) = exact_request_projection_fixture(&fixture).await;
    for statement in [
        "CREATE TABLE semantic_atom_lock_probe (id integer)",
        "CREATE SEQUENCE semantic_atom_lock_attempts",
        "CREATE FUNCTION contend_on_first_semantic_atom() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN
             IF nextval('semantic_atom_lock_attempts') = 1 THEN
                 LOCK TABLE semantic_atom_lock_probe IN ACCESS EXCLUSIVE MODE NOWAIT;
             END IF;
             RETURN NEW;
         END $$",
        "CREATE TRIGGER contend_on_first_semantic_atom BEFORE INSERT ON semantic_atoms
         FOR EACH ROW EXECUTE FUNCTION contend_on_first_semantic_atom()",
    ] {
        sqlx::query(statement).execute(&db.pool).await.unwrap();
    }
    let mut blocker = db.pool.begin().await.unwrap();
    sqlx::query("LOCK TABLE semantic_atom_lock_probe IN ACCESS SHARE MODE")
        .execute(&mut *blocker)
        .await
        .unwrap();
    tokio::time::timeout(
        std::time::Duration::from_secs(10),
        db.project_exact_request_copy(&exact),
    )
    .await
    .unwrap()
    .unwrap();
    blocker.rollback().await.unwrap();
    let attempts: i64 = sqlx::query_scalar("SELECT last_value FROM semantic_atom_lock_attempts")
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!(
        attempts, 2,
        "one rolled-back insert and one successful retry"
    );
    let observations: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM conversation_observations WHERE request_id=$1")
            .bind(exact.request_id.to_string())
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(observations, 1);
    assert!(db.request_copy_projection_matches(&exact).await.unwrap());
}

const REQUEST_COPY_HEARTBEAT_TEST_INTERVAL: std::time::Duration =
    std::time::Duration::from_millis(50);

#[tokio::test]
async fn postgres_retained_request_copy_heartbeats_while_gated() {
    run_postgres(
        Some("request copy retained-prefix heartbeat regression requires PostgreSQL"),
        retained_request_copy_heartbeat_contract,
    )
    .await;
}

async fn retained_request_copy_heartbeat_contract(database_url: String) {
    let fixture = Fixture::new(database_url, true).await;
    let db = &fixture.state.db;
    let exact = retained_request_copy_fixture(&fixture).await;
    install_request_copy_heartbeat_observer(db, exact.request_id).await;
    let mut blocker = db.pool.begin().await.unwrap();
    crate::db::stats_lock::lock_request_stats_rebuild_in_transaction(&mut blocker)
        .await
        .unwrap();
    let projection_db = db.clone();
    let projection_exact = exact.clone();
    let retry = std::sync::Arc::new(tokio::sync::Notify::new());
    let projection = tokio::spawn(archive_retry::COPY_LOCK_RETRY.scope(
        retry.clone(),
        async move {
            projection_db
                .project_exact_request_copy_at_interval(
                    &projection_exact,
                    REQUEST_COPY_HEARTBEAT_TEST_INTERVAL,
                )
                .await
        },
    ));
    let owners = wait_for_request_copy_heartbeat_cycles(db, exact.request_id, 3).await;
    assert_eq!(owners.len(), 1, "one owner must own every renewal");
    let active_owner: String = sqlx::query_scalar(
        "SELECT terminal_lease_owner FROM conversation_projection_outbox
         WHERE request_id=$1 AND projected_at IS NULL",
    )
    .bind(exact.request_id.to_string())
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(active_owner, owners[0]);
    // Reproduce the heartbeat's row lock while allowing the writer past the
    // stats gate. The owner and source must survive the rolled-back attempt.
    let mut heartbeat = db.pool.begin().await.unwrap();
    sqlx::query("SELECT request_id FROM conversation_projection_outbox WHERE request_id=$1 FOR NO KEY UPDATE")
        .bind(exact.request_id.to_string())
        .fetch_one(&mut *heartbeat)
        .await
        .unwrap();
    blocker.rollback().await.unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(10), retry.notified())
        .await
        .expect("a busy lease row must retry the prepared write");
    heartbeat.rollback().await.unwrap();
    assert!(
        tokio::time::timeout(std::time::Duration::from_secs(10), projection)
            .await
            .expect("retained request copy must resume after releasing the stats gate")
            .unwrap()
            .unwrap()
    );
    assert!(db.request_copy_projection_matches(&exact).await.unwrap());
    let (projected, owner, expires): (Option<i64>, Option<String>, Option<i64>) = sqlx::query_as(
        "SELECT projected_at,terminal_lease_owner,terminal_lease_expires_at
             FROM conversation_projection_outbox WHERE request_id=$1",
    )
    .bind(exact.request_id.to_string())
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert!(projected.is_some());
    assert!(owner.is_none());
    assert!(expires.is_none());
}

#[tokio::test]
async fn postgres_rebuilt_request_copy_heartbeats_while_blocked() {
    run_postgres(
        Some("request copy rebuild heartbeat regression requires PostgreSQL"),
        rebuilt_request_copy_heartbeat_contract,
    )
    .await;
}

async fn rebuilt_request_copy_heartbeat_contract(database_url: String) {
    let fixture = Fixture::new(database_url, true).await;
    let db = &fixture.state.db;
    let (exact, _) = exact_request_projection_fixture(&fixture).await;
    let body = prepare_exact_request_body(&fixture, &exact).await;
    let mut expected_atoms: Vec<String> = body
        .atoms
        .iter()
        .map(|atom| atom.content_hash.clone())
        .collect();
    expected_atoms.sort();
    expected_atoms.dedup();
    install_request_copy_heartbeat_observer(db, exact.request_id).await;

    let probe_lock = Uuid::now_v7().as_u128() as i64;
    let tenant = exact.tenant_id.to_string();
    for statement in [
        "CREATE SEQUENCE exact_request_copy_write_attempts".to_owned(),
        format!(
            "CREATE FUNCTION block_exact_request_copy_write() RETURNS trigger LANGUAGE plpgsql AS $body$
             BEGIN
                 IF NEW.tenant_id = '{tenant}'
                    AND current_setting('mtc.exact_request_copy_blocked', true) IS DISTINCT FROM '1' THEN
                     PERFORM set_config('mtc.exact_request_copy_blocked', '1', true);
                     PERFORM nextval('exact_request_copy_write_attempts');
                     PERFORM pg_advisory_xact_lock({probe_lock});
                 END IF;
                 RETURN NEW;
             END $body$"
        ),
        "CREATE TRIGGER block_exact_request_copy_write BEFORE INSERT ON semantic_atoms
         FOR EACH ROW EXECUTE FUNCTION block_exact_request_copy_write()".to_owned(),
    ] {
        sqlx::query(sqlx::AssertSqlSafe(statement))
            .execute(&db.pool)
            .await
            .unwrap();
    }
    let mut blocker = db.pool.begin().await.unwrap();
    sqlx::query("SELECT pg_advisory_xact_lock($1)")
        .bind(probe_lock)
        .execute(&mut *blocker)
        .await
        .unwrap();

    let projection_db = db.clone();
    let projection_exact = exact.clone();
    let projection = tokio::spawn(async move {
        projection_db
            .project_exact_request_copy_at_interval(
                &projection_exact,
                REQUEST_COPY_HEARTBEAT_TEST_INTERVAL,
            )
            .await
    });
    wait_for_sequence_call(db, "exact_request_copy_write_attempts").await;
    let owners = wait_for_request_copy_heartbeat_cycles(db, exact.request_id, 3).await;
    assert_eq!(owners.len(), 1, "one owner must own every renewal");
    let active_owner: String = sqlx::query_scalar(
        "SELECT terminal_lease_owner FROM conversation_projection_outbox
         WHERE request_id=$1 AND projected_at IS NULL",
    )
    .bind(exact.request_id.to_string())
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(active_owner, owners[0]);

    blocker.rollback().await.unwrap();
    assert!(
        tokio::time::timeout(std::time::Duration::from_secs(10), projection)
            .await
            .expect("rebuilt request copy must resume after releasing its blocker")
            .unwrap()
            .unwrap()
    );
    let (attempts, called): (i64, bool) =
        sqlx::query_as("SELECT last_value,is_called FROM exact_request_copy_write_attempts")
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!((attempts, called), (1, true));
    let mut actual_atoms: Vec<String> = sqlx::query_scalar(
        "SELECT content_hash FROM semantic_atoms WHERE tenant_id=$1 ORDER BY content_hash",
    )
    .bind(&tenant)
    .fetch_all(&db.pool)
    .await
    .unwrap();
    actual_atoms.sort();
    assert_eq!(actual_atoms, expected_atoms);
    let observations: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM conversation_observations WHERE request_id=$1")
            .bind(exact.request_id.to_string())
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(observations, 1);
    assert!(db.request_copy_projection_matches(&exact).await.unwrap());
}

#[tokio::test]
async fn exact_request_copy_false_after_commit_is_readable() {
    run_sqlite(exact_request_copy_commit_confirmation_contract).await;
    run_postgres(
        Some("request copy commit-confirmation race regression requires PostgreSQL"),
        exact_request_copy_commit_confirmation_contract,
    )
    .await;
}

async fn exact_request_copy_commit_confirmation_contract(database_url: String) {
    let fixture = Fixture::new(database_url, true).await;
    let db = &fixture.state.db;
    let (exact, _) = exact_request_projection_fixture(&fixture).await;
    let losing_owner = Uuid::now_v7();
    sqlx::query(
        "UPDATE conversation_projection_outbox SET terminal_lease_owner=$1,
         terminal_lease_expires_at=$2 WHERE request_id=$3",
    )
    .bind(losing_owner.to_string())
    .bind(unix_millis() + 60_000)
    .bind(exact.request_id.to_string())
    .execute(&db.pool)
    .await
    .unwrap();
    assert!(
        !db.finish_exact_request_copy_projection(&exact, losing_owner, Ok(false))
            .await
            .unwrap()
    );
    let (owner, expires): (Option<String>, Option<i64>) = sqlx::query_as(
        "SELECT terminal_lease_owner,terminal_lease_expires_at
         FROM conversation_projection_outbox WHERE request_id=$1",
    )
    .bind(exact.request_id.to_string())
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert!(owner.is_none());
    assert!(expires.is_none());

    assert!(db.project_exact_request_copy(&exact).await.unwrap());
    // The final transaction can commit the projection and clear its owner before the
    // archive task observes the acknowledgement. A concurrently failing
    // heartbeat returns Ok(false) in that state; the committed row is final.
    let request_id = exact.request_id;
    let lost_ack_owner = Uuid::now_v7();
    let (started_tx, started_rx) = tokio::sync::oneshot::channel();
    tokio::time::pause();
    let archive_result = tokio::spawn(async move {
        Database::drive_archive_with_heartbeat(
            lost_ack_owner,
            request_id,
            async move {
                started_tx.send(()).unwrap();
                std::future::pending::<Result<bool, AppError>>().await
            },
            || async { Ok::<bool, AppError>(false) },
        )
        .await
    });
    started_rx.await.unwrap();
    tokio::time::advance(Database::ARCHIVE_HEARTBEAT_INTERVAL).await;
    tokio::time::resume();
    let archive_result = tokio::time::timeout(std::time::Duration::from_secs(5), archive_result)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(!archive_result);
    assert!(
        db.finish_exact_request_copy_projection(&exact, lost_ack_owner, Ok(false))
            .await
            .unwrap()
    );
}

async fn install_request_copy_heartbeat_observer(db: &Database, request_id: Uuid) {
    let id = request_id.to_string();
    for statement in [
        "CREATE TABLE exact_request_copy_heartbeat_events (
             request_id TEXT NOT NULL,
             owner TEXT NOT NULL,
             expires_at BIGINT NOT NULL
         )"
        .to_owned(),
        format!(
            "CREATE FUNCTION record_exact_request_copy_heartbeat() RETURNS trigger LANGUAGE plpgsql AS $body$
             BEGIN
                 IF NEW.request_id = '{id}'
                    AND OLD.terminal_lease_owner IS NOT NULL
                    AND NEW.terminal_lease_owner = OLD.terminal_lease_owner
                    AND NEW.terminal_lease_expires_at > OLD.terminal_lease_expires_at
                    AND NEW.projected_at IS NULL THEN
                     INSERT INTO exact_request_copy_heartbeat_events
                     VALUES (NEW.request_id, NEW.terminal_lease_owner, NEW.terminal_lease_expires_at);
                 END IF;
                 RETURN NEW;
             END $body$"
        ),
        "CREATE TRIGGER record_exact_request_copy_heartbeat
         AFTER UPDATE OF terminal_lease_expires_at ON conversation_projection_outbox
         FOR EACH ROW EXECUTE FUNCTION record_exact_request_copy_heartbeat()".to_owned(),
    ] {
        sqlx::query(sqlx::AssertSqlSafe(statement))
            .execute(&db.pool)
            .await
            .unwrap();
    }
}

async fn wait_for_sequence_call(db: &Database, sequence: &str) {
    let statement = format!("SELECT is_called FROM {sequence}");
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            let called: bool = sqlx::query_scalar(sqlx::AssertSqlSafe(statement.clone()))
                .fetch_one(&db.pool)
                .await
                .unwrap();
            if called {
                return;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("request copy did not reach the blocked write");
}

async fn wait_for_request_copy_heartbeat_cycles(
    db: &Database,
    request_id: Uuid,
    expected: i64,
) -> Vec<String> {
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            let count: i64 = sqlx::query_scalar(
                "SELECT COUNT(*) FROM exact_request_copy_heartbeat_events WHERE request_id=$1",
            )
            .bind(request_id.to_string())
            .fetch_one(&db.pool)
            .await
            .unwrap();
            if count >= expected {
                return sqlx::query_scalar(
                    "SELECT DISTINCT owner FROM exact_request_copy_heartbeat_events
                     WHERE request_id=$1 ORDER BY owner",
                )
                .bind(request_id.to_string())
                .fetch_all(&db.pool)
                .await
                .unwrap();
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("request copy did not renew its claimed lease for multiple cycles")
}

async fn completed_request_copy_contract(database_url: String) {
    let archive_directory = tempfile::tempdir().unwrap();
    let mut config = Config::for_test(database_url);
    config.archive_backend = crate::config::ArchiveBackend::Filesystem;
    config.archive_path = Some(archive_directory.path().to_string_lossy().into_owned());
    let fixture = Fixture::new_with_config(
        config,
        true,
        None,
        None,
        ArchiveBeforeTerminal::Pending,
        true,
    )
    .await;
    let db = &fixture.state.db;
    let archive = &fixture.state.archive;
    let (exact, _) = exact_request_projection_with_payload(
        &fixture,
        Bytes::from_static(
            br#"{"messages":[{"role":"user","content":"one"},{"role":"assistant","content":"two"}]}"#,
        ),
    )
    .await;
    let body = prepare_exact_request_body(&fixture, &exact).await;
    let owner = fixture.claim().await;
    let prefix = db
        .prepare_archived_body(
            owner,
            exact.request_id,
            body.atoms,
            &body.nodes,
            &body.media,
            Some(exact.tenant_id),
            None,
        )
        .await
        .unwrap()
        .unwrap();
    if matches!(db.backend, DatabaseBackend::PostgreSql) {
        prefix_storage::tests::assert_committed(
            &db.archive_writers.prefixes,
            exact.tenant_id,
            &body.nodes,
        );
    }
    assert!(
        db.archive_prepared_conversation(owner, exact.request_id, prefix)
            .await
            .unwrap()
    );
    let receipt: String = sqlx::query_scalar(
        "SELECT semantic_snapshot_json FROM conversation_projection_outbox
         WHERE request_id=$1 AND projected_at IS NOT NULL",
    )
    .bind(exact.request_id.to_string())
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(receipt.len(), 99);
    let receipt_value: serde_json::Value = serde_json::from_str(&receipt).unwrap();
    assert_eq!(receipt_value.as_object().unwrap().len(), 1);
    // The old completion can still recover normally, but does not prove the
    // input SHA-256, even if the caller passes the completion digest itself.
    for candidate in [
        exact.clone(),
        crate::db::ExactRequestArchiveCopy {
            semantic_snapshot_sha256: Some(
                receipt_value["completed_snapshot_digest_v1"]
                    .as_str()
                    .unwrap()
                    .to_owned(),
            ),
            ..exact.clone()
        },
    ] {
        assert!(
            !db.read_request_copy_projection(
                &candidate,
                crate::db::object_bodies::RequestCopyCheck::ReadOnly,
            )
            .await
            .unwrap()
        );
    }
    assert_eq!(
        receipt_value["completed_snapshot_digest_v1"]
            .as_str()
            .unwrap()
            .len(),
        64
    );
    let outbox_before: (i64, i64, Option<String>, Option<String>, Option<String>) = sqlx::query_as(
        "SELECT projected_at,attempts,semantic_snapshot_json,lease_owner,
             terminal_lease_owner FROM conversation_projection_outbox WHERE request_id=$1",
    )
    .bind(exact.request_id.to_string())
    .fetch_one(&db.pool)
    .await
    .unwrap();
    let observation_before: (String, String, Option<String>, String, i64) = sqlx::query_as(
        "SELECT id,cluster_id,leaf_node_hash,atom_hashes_json,created_at
         FROM conversation_observations WHERE request_id=$1",
    )
    .bind(exact.request_id.to_string())
    .fetch_one(&db.pool)
    .await
    .unwrap();
    let staging_before: (String, i64, Option<i64>, Option<i64>, i64) = sqlx::query_as(
        "SELECT state,updated_at,empty_observed_at,next_cleanup_at,cleanup_failures
         FROM archive_staging_attempts WHERE attempt_id=$1",
    )
    .bind(exact.request_id.to_string())
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert!(db.project_exact_request_copy(&exact).await.unwrap());
    assert!(db.project_exact_request_copy(&exact).await.unwrap());
    let outbox_after: (i64, i64, Option<String>, Option<String>, Option<String>) = sqlx::query_as(
        "SELECT projected_at,attempts,semantic_snapshot_json,lease_owner,
             terminal_lease_owner FROM conversation_projection_outbox WHERE request_id=$1",
    )
    .bind(exact.request_id.to_string())
    .fetch_one(&db.pool)
    .await
    .unwrap();
    let observation_after: (String, String, Option<String>, String, i64) = sqlx::query_as(
        "SELECT id,cluster_id,leaf_node_hash,atom_hashes_json,created_at
         FROM conversation_observations WHERE request_id=$1",
    )
    .bind(exact.request_id.to_string())
    .fetch_one(&db.pool)
    .await
    .unwrap();
    let staging_after: (String, i64, Option<i64>, Option<i64>, i64) = sqlx::query_as(
        "SELECT state,updated_at,empty_observed_at,next_cleanup_at,cleanup_failures
         FROM archive_staging_attempts WHERE attempt_id=$1",
    )
    .bind(exact.request_id.to_string())
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(outbox_after, outbox_before);
    assert_eq!(observation_after, observation_before);
    assert_eq!(staging_after, staging_before);

    let leaf = observation_before.2.clone().unwrap();
    let authority = archive
        .semantic_archive_authority(exact.tenant_id, exact.request_id, &leaf)
        .await
        .unwrap()
        .unwrap();
    let manifest_locator = authority.publication.manifest.object_locator.clone();
    let encoded_atom: String = sqlx::query_scalar(
        "SELECT content_json FROM semantic_atoms WHERE tenant_id=$1 ORDER BY content_hash LIMIT 1",
    )
    .bind(exact.tenant_id.to_string())
    .fetch_one(&db.pool)
    .await
    .unwrap();
    let atom =
        serde_json::from_str::<crate::archive::ConversationBodyReference>(&encoded_atom).unwrap();
    let atom_locator = atom.conversation_body_v1.object_locator;

    // A shared atom can still reference the historical turn including origin.
    // A valid CAS reference alone must not authorize a different turn.
    let text = db
        .read_body_reference(exact.tenant_id, &encoded_atom)
        .await
        .unwrap();
    let mut turn: Value = serde_json::from_str(&text).unwrap();
    turn["origin"] = serde_json::json!("request");
    let update_atom =
        "UPDATE semantic_atoms SET content_json=$3 WHERE tenant_id=$1 AND content_hash=$2";
    for matches in [true, false] {
        if !matches {
            turn["role"] = serde_json::json!("different");
        }
        let reference = db
            .store_body_reference(exact.tenant_id, turn.to_string())
            .await
            .unwrap();
        let result = sqlx::query(update_atom)
            .bind(exact.tenant_id.to_string())
            .bind(&atom.conversation_body_v1.blake3_digest)
            .bind(reference)
            .execute(&db.pool)
            .await
            .unwrap();
        assert_eq!(result.rows_affected(), 1);
        assert_eq!(
            db.request_copy_projection_matches(&exact).await.unwrap(),
            matches
        );
    }
    sqlx::query(update_atom)
        .bind(exact.tenant_id.to_string())
        .bind(&atom.conversation_body_v1.blake3_digest)
        .bind(&encoded_atom)
        .execute(&db.pool)
        .await
        .unwrap();

    let mut digest_receipt = receipt_value.clone();
    let original_digest = digest_receipt["completed_snapshot_digest_v1"]
        .as_str()
        .unwrap()
        .to_owned();
    let mut changed = original_digest.into_bytes();
    changed[0] = if changed[0] == b'0' { b'1' } else { b'0' };
    digest_receipt["completed_snapshot_digest_v1"] =
        serde_json::Value::String(String::from_utf8(changed).unwrap());
    sqlx::query(
        "UPDATE conversation_projection_outbox SET semantic_snapshot_json=$1 WHERE request_id=$2",
    )
    .bind(digest_receipt.to_string())
    .bind(exact.request_id.to_string())
    .execute(&db.pool)
    .await
    .unwrap();
    assert!(!db.request_copy_projection_matches(&exact).await.unwrap());
    sqlx::query(
        "UPDATE conversation_projection_outbox SET semantic_snapshot_json=$1 WHERE request_id=$2",
    )
    .bind(&receipt)
    .bind(exact.request_id.to_string())
    .execute(&db.pool)
    .await
    .unwrap();

    let mut extra_receipt = receipt_value.clone();
    extra_receipt["unexpected"] = serde_json::json!(true);
    sqlx::query(
        "UPDATE conversation_projection_outbox SET semantic_snapshot_json=$1 WHERE request_id=$2",
    )
    .bind(extra_receipt.to_string())
    .bind(exact.request_id.to_string())
    .execute(&db.pool)
    .await
    .unwrap();
    assert!(!db.request_copy_projection_matches(&exact).await.unwrap());
    sqlx::query(
        "UPDATE conversation_projection_outbox SET semantic_snapshot_json=$1 WHERE request_id=$2",
    )
    .bind(&receipt)
    .bind(exact.request_id.to_string())
    .execute(&db.pool)
    .await
    .unwrap();

    sqlx::query("UPDATE conversation_observations SET leaf_node_hash=$1 WHERE request_id=$2")
        .bind("0".repeat(64))
        .bind(exact.request_id.to_string())
        .execute(&db.pool)
        .await
        .unwrap();
    assert!(!db.request_copy_projection_matches(&exact).await.unwrap());
    sqlx::query("UPDATE conversation_observations SET leaf_node_hash=$1 WHERE request_id=$2")
        .bind(&leaf)
        .bind(exact.request_id.to_string())
        .execute(&db.pool)
        .await
        .unwrap();

    let original_context_atom: String =
        sqlx::query_scalar("SELECT atom_hash FROM context_nodes WHERE tenant_id=$1 AND depth=1")
            .bind(exact.tenant_id.to_string())
            .fetch_one(&db.pool)
            .await
            .unwrap();
    sqlx::query("UPDATE context_nodes SET atom_hash='corrupt' WHERE tenant_id=$1 AND depth=1")
        .bind(exact.tenant_id.to_string())
        .execute(&db.pool)
        .await
        .unwrap();
    assert!(!db.request_copy_projection_matches(&exact).await.unwrap());
    sqlx::query("UPDATE context_nodes SET atom_hash=$1 WHERE tenant_id=$2 AND depth=1")
        .bind(&original_context_atom)
        .bind(exact.tenant_id.to_string())
        .execute(&db.pool)
        .await
        .unwrap();

    for locator in [manifest_locator, atom_locator] {
        let path = archive_directory.path().join(&locator);
        let original = std::fs::read(&path).unwrap();
        std::fs::write(&path, b"tampered archive object").unwrap();
        assert!(!db.request_copy_projection_matches(&exact).await.unwrap());
        std::fs::write(&path, original).unwrap();
        assert!(db.request_copy_projection_matches(&exact).await.unwrap());
    }
}

#[tokio::test]
async fn postgres_interrupted_request_copy_reuses_verified_prefix() {
    run_postgres(
        Some("interrupted request prefix regression requires PostgreSQL"),
        interrupted_request_prefix_contract,
    )
    .await;
}

#[tokio::test]
async fn postgres_request_copy_retries_semantic_atom_lock_conflict() {
    run_postgres(
        Some("semantic atom lock retry regression requires PostgreSQL"),
        semantic_atom_lock_retry_contract,
    )
    .await;
}

#[tokio::test]
async fn completed_request_copy_receipt_is_readable_without_reprocessing() {
    run_sqlite(completed_request_copy_contract).await;
    run_postgres(
        Some("completed request copy regression requires PostgreSQL"),
        completed_request_copy_contract,
    )
    .await;
}
