use super::*;

pub(super) async fn seed_spool_request<'e>(
    executor: impl sqlx::Executor<'e, Database = sqlx::Any>,
    fixture_request_id: Uuid,
    id: ArchiveSpoolIdentity,
) {
    // Carry the tracked fixture identity into a distinct canonical request and locator.
    let seeded = sqlx::query(
        "WITH seeded AS (
            INSERT INTO request_records (
                id, tenant_id, key_id, created_at, protocol, model,
                input_tokens, output_tokens, cost_micros, request_object, reservation_id
            )
            SELECT $1, tenant_id, key_id, created_at, protocol, model, 0, 0, 0, $2, reservation_id
            FROM request_records
            WHERE id = $3 AND tenant_id = $4 AND reservation_id = $5 AND created_at = 1
            RETURNING id, tenant_id, key_id, created_at
        )
        INSERT INTO request_record_locators (id, tenant_id, key_id, created_at)
        SELECT id, tenant_id, key_id, created_at FROM seeded",
    )
    .bind(id.request_id.to_string())
    .bind(format!("gap://{}/request", id.request_id))
    .bind(fixture_request_id.to_string())
    .bind(id.tenant_id.to_string())
    .bind(id.reservation_id.to_string())
    .execute(executor)
    .await
    .unwrap();
    assert_eq!(seeded.rows_affected(), 1);
}

#[tokio::test]
async fn postgres_archive_backlog_uses_ready_indexes_and_recovers_unsettled_uploads() {
    let fixture = PgFixture::new()
        .await
        .expect("archive recovery PostgreSQL regression requires MTC_TEST_POSTGRES_URL");
    sqlx::query("INSERT INTO response_archive_spools (request_id, tenant_id, reservation_id, state, next_attempt_at, created_at, updated_at, expires_at, cleaned_at) SELECT md5(sequence::text), $1, $2, 'bound', 0, 0, 0, 9223372036854775807, 0 FROM generate_series(1, 10000) sequence")
        .bind(fixture.id.tenant_id.to_string())
        .bind(fixture.id.reservation_id.to_string())
        .execute(&fixture.db.pool).await.unwrap();
    sqlx::query("UPDATE response_archive_spool_budget SET cipher_bytes = $1")
        .bind(2_i64 * 1024 * 1024 * 1024)
        .execute(&fixture.db.pool)
        .await
        .unwrap();
    fixture.capture().await;
    assert!(
        fixture
            .db
            .seal_response_archive_spool(fixture.id, 1, 1)
            .await
            .unwrap()
    );
    // The uploading branch needs a populated backlog: with no uploading rows,
    // PostgreSQL can cheaply prove emptiness through the legacy claim index.
    // Future leases keep these plan-only rows out of the recovery claim below.
    sqlx::query("INSERT INTO response_archive_spools (request_id, tenant_id, reservation_id, state, lease_expires_at, next_attempt_at, created_at, updated_at, expires_at) SELECT md5('uploading-' || sequence::text), $1, $2, 'uploading', 9223372036854775807 - sequence, sequence, 0, 0, 9223372036854775807 FROM generate_series(1, 10000) sequence")
        .bind(fixture.id.tenant_id.to_string())
        .bind(fixture.id.reservation_id.to_string())
        .execute(&fixture.db.pool).await.unwrap();
    sqlx::query("ANALYZE response_archive_spools")
        .execute(&fixture.db.pool)
        .await
        .unwrap();
    for (predicate, ordering, index) in [
        (
            "state = 'pending' AND next_attempt_at <= 9223372036854775807",
            "next_attempt_at",
            "response_archive_spool_pending_ready",
        ),
        (
            "state = 'uploading' AND lease_expires_at <= 9223372036854775807",
            "lease_expires_at",
            "response_archive_spool_uploading_ready",
        ),
    ] {
        let query = format!(
            "EXPLAIN (COSTS OFF) SELECT request_id FROM response_archive_spools WHERE cleaned_at IS NULL AND {predicate} ORDER BY {ordering}, request_id LIMIT 1"
        );
        let plan: Vec<String> = sqlx::query_scalar(sqlx::AssertSqlSafe(query))
            .fetch_all(&fixture.db.pool)
            .await
            .unwrap();
        let plan = plan.join("\n");
        assert!(plan.contains(index), "{plan}");
        assert!(!plan.contains("Seq Scan"), "{plan}");
    }
    let task = fixture
        .db
        .claim_response_archive_spool(Uuid::new_v4())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(task.identity, fixture.id);
    assert!(!task.successful_terminal);
    sqlx::query("UPDATE response_archive_spools SET attempts = 10 WHERE request_id = $1")
        .bind(fixture.id.request_id.to_string())
        .execute(&fixture.db.pool)
        .await
        .unwrap();
    fixture
        .db
        .retry_response_archive_spool(&task, "upload_timeout")
        .await
        .unwrap();
    assert_eq!(
        fixture
            .db
            .cleanup_response_archive_spools(32)
            .await
            .unwrap(),
        0
    );
    sqlx::query("UPDATE response_archive_spools SET next_attempt_at = 0 WHERE request_id = $1")
        .bind(fixture.id.request_id.to_string())
        .execute(&fixture.db.pool)
        .await
        .unwrap();
    let replacement = fixture
        .db
        .claim_response_archive_spool(Uuid::new_v4())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(replacement.identity, fixture.id);
    assert_ne!(replacement.lease_token, task.lease_token);
    assert!(
        fixture
            .db
            .load_response_archive_spool_batch(&task, 0)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        fixture
            .db
            .load_response_archive_spool_batch(&replacement, 0)
            .await
            .unwrap()
            .len(),
        1
    );
    let retained: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM response_archive_spools WHERE request_id = $1 AND attempts = 11 AND cleaned_at IS NULL")
        .bind(fixture.id.request_id.to_string()).fetch_one(&fixture.db.pool).await.unwrap();
    assert_eq!(retained, 1);
    fixture.finish().await;
}

#[tokio::test]
async fn postgres_unverified_legacy_retention_allows_live_producer_progress() {
    let Some(fixture) = PgFixture::new().await else {
        return;
    };
    assert!(
        fixture
            .db
            .begin_response_archive_spool(fixture.id)
            .await
            .unwrap()
    );
    for seq in 0..65 {
        assert!(
            fixture
                .db
                .append_response_archive_spool(fixture.id, seq, 1, "x")
                .await
                .unwrap()
        );
    }
    sqlx::query("UPDATE response_archive_spools SET expires_at = 0")
        .execute(&fixture.db.pool)
        .await
        .unwrap();
    let live = ArchiveSpoolIdentity {
        request_id: Uuid::new_v4(),
        ..fixture.id
    };
    seed_spool_request(&fixture.db.pool, fixture.id.request_id, live).await;
    assert!(fixture.db.begin_response_archive_spool(live).await.unwrap());

    let before = budget(&fixture.db).await;
    // Any decrement would fail: source retention must avoid mutating the
    // budget while a live producer continues to append independently.
    sqlx::raw_sql("CREATE FUNCTION forbid_unverified_gc() RETURNS trigger LANGUAGE plpgsql AS $body$ BEGIN IF NEW.cipher_bytes < OLD.cipher_bytes THEN RAISE EXCEPTION 'unverified_source_deletion'; END IF; RETURN NEW; END $body$; CREATE TRIGGER forbid_unverified_gc BEFORE UPDATE ON response_archive_spool_budget FOR EACH ROW EXECUTE FUNCTION forbid_unverified_gc();")
        .execute(&fixture.db.pool).await.unwrap();
    assert_eq!(
        tokio::time::timeout(
            Duration::from_secs(5),
            fixture.db.cleanup_response_archive_spools(1)
        )
        .await
        .unwrap()
        .unwrap(),
        0
    );
    tokio::time::timeout(Duration::from_secs(5), async {
        for seq in 0..32 {
            assert!(
                fixture
                    .db
                    .append_response_archive_spool(live, seq, 1, "x")
                    .await
                    .unwrap()
            );
        }
    })
    .await
    .expect("retaining historical source must allow live producers to progress");
    let old_chunks: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM response_archive_spool_chunks WHERE request_id = $1",
    )
    .bind(fixture.id.request_id.to_string())
    .fetch_one(&fixture.db.pool)
    .await
    .unwrap();
    let live_chunks: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM response_archive_spool_chunks WHERE request_id = $1",
    )
    .bind(live.request_id.to_string())
    .fetch_one(&fixture.db.pool)
    .await
    .unwrap();
    assert_eq!(old_chunks, 65);
    assert_eq!(live_chunks, 32);
    assert_eq!(
        budget(&fixture.db).await,
        before + 32 * (CHUNK_OVERHEAD + 1)
    );
    fixture.finish().await;
}

#[tokio::test]
async fn postgres_large_tiny_chunk_and_audit_inventory_has_bounded_indexed_gc() {
    let Some(fixture) = PgFixture::new().await else {
        return;
    };
    // Eight legal spools, each below 65,536 chunks; ~448k tiny chunks consume
    // ~219MiB of the configured 256MiB accounting budget, including overhead.
    let count = 56_000_i64;
    let per_spool = SPOOL_OVERHEAD + count * (CHUNK_OVERHEAD + 1);
    let mut seed = fixture.db.pool.begin().await.unwrap();
    sqlx::query("SET LOCAL statement_timeout = 60000")
        .execute(&mut *seed)
        .await
        .unwrap();
    for _ in 0..8 {
        let id = ArchiveSpoolIdentity {
            request_id: Uuid::new_v4(),
            ..fixture.id
        };
        seed_spool_request(&mut *seed, fixture.id.request_id, id).await;
        let request = id.request_id.to_string();
        sqlx::query("INSERT INTO response_archive_spools (request_id, tenant_id, reservation_id, state, chunk_count, byte_count, cipher_bytes, next_attempt_at, created_at, updated_at, expires_at) VALUES ($1, $2, $3, 'capturing', $4, $4, $5, 0, 0, 0, 0)")
            .bind(&request).bind(fixture.id.tenant_id.to_string()).bind(fixture.id.reservation_id.to_string())
            .bind(count).bind(per_spool).execute(&mut *seed).await.unwrap();
        sqlx::query("INSERT INTO response_archive_spool_chunks (request_id, seq, ciphertext, byte_count) SELECT $1, seq, 'x', 1 FROM generate_series(0::BIGINT, $2::BIGINT - 1) seq")
            .bind(&request).bind(count).execute(&mut *seed).await.unwrap();
    }
    sqlx::query("UPDATE response_archive_spool_budget SET cipher_bytes = $1")
        .bind(8 * per_spool)
        .execute(&mut *seed)
        .await
        .unwrap();
    // Historical audit rows are retained indefinitely but excluded from GC's
    // partial indexes. Generate the pressure fixture in SQL, not 448k RPCs.
    sqlx::query("INSERT INTO response_archive_spools (request_id, tenant_id, reservation_id, state, next_attempt_at, created_at, updated_at, expires_at, cleaned_at) SELECT md5('spool-audit-' || seq::TEXT)::UUID::TEXT, $1, $2, 'gap', 0, 0, 0, 0, 1 FROM generate_series(1, 448000) seq")
        .bind(fixture.id.tenant_id.to_string()).bind(fixture.id.reservation_id.to_string())
        .execute(&mut *seed).await.unwrap();
    sqlx::query("ANALYZE response_archive_spools")
        .execute(&mut *seed)
        .await
        .unwrap();
    sqlx::query("ANALYZE response_archive_spool_chunks")
        .execute(&mut *seed)
        .await
        .unwrap();
    seed.commit().await.unwrap();
    let plan = sqlx::query("EXPLAIN (FORMAT TEXT) SELECT request_id FROM response_archive_spools WHERE cleaned_at IS NULL AND expires_at <= 1 ORDER BY expires_at, request_id LIMIT 1")
        .fetch_all(&fixture.db.pool).await.unwrap().into_iter()
        .map(|row| row.get::<String, _>(0)).collect::<Vec<_>>().join("\n");
    assert!(plan.contains("response_archive_spool_expiry"), "{plan}");
    assert!(!plan.contains("Seq Scan"), "{plan}");
    for _ in 1..=3 {
        assert_eq!(
            fixture.db.cleanup_response_archive_spools(1).await.unwrap(),
            0
        );
        let remaining: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM response_archive_spool_chunks")
                .fetch_one(&fixture.db.pool)
                .await
                .unwrap();
        assert_eq!(remaining, 8 * count);
        assert_eq!(budget(&fixture.db).await, 8 * per_spool);
    }
    // Bounded test: no requirement to synchronously drain all 448k rows.
    fixture.finish().await;
}

#[tokio::test]
async fn postgres_unverified_legacy_gc_does_not_wait_for_or_mutate_global_budget() {
    let Some(fixture) = PgFixture::new().await else {
        return;
    };
    assert!(
        fixture
            .db
            .begin_response_archive_spool(fixture.id)
            .await
            .unwrap()
    );
    for seq in 0..65 {
        assert!(
            fixture
                .db
                .append_response_archive_spool(fixture.id, seq, 1, "x")
                .await
                .unwrap()
        );
    }
    sqlx::query("UPDATE response_archive_spools SET expires_at = 0")
        .execute(&fixture.db.pool)
        .await
        .unwrap();
    let before = budget(&fixture.db).await;
    let mut producer = fixture.db.pool.begin().await.unwrap();
    sqlx::query(
        "SELECT cipher_bytes FROM response_archive_spool_budget WHERE singleton = 1 FOR UPDATE",
    )
    .fetch_one(&mut *producer)
    .await
    .unwrap();
    assert_eq!(
        tokio::time::timeout(
            Duration::from_secs(5),
            fixture.db.cleanup_response_archive_spools(1)
        )
        .await
        .expect("unverified source retention must not wait for the locked global budget")
        .unwrap(),
        0
    );
    let mut spool_probe = fixture.db.pool.begin().await.unwrap();
    sqlx::query(
        "SELECT request_id FROM response_archive_spools WHERE request_id = $1 FOR UPDATE NOWAIT",
    )
    .bind(fixture.id.request_id.to_string())
    .fetch_one(&mut *spool_probe)
    .await
    .unwrap();
    spool_probe.rollback().await.unwrap();
    let remaining: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM response_archive_spool_chunks")
        .fetch_one(&fixture.db.pool)
        .await
        .unwrap();
    assert_eq!(remaining, 65);
    assert_eq!(budget(&fixture.db).await, before);
    producer.rollback().await.unwrap();
    assert_eq!(
        fixture.db.cleanup_response_archive_spools(1).await.unwrap(),
        0
    );
    assert_eq!(budget(&fixture.db).await, before);
    fixture.finish().await;
}

#[tokio::test]
async fn postgres_gc_skips_a_locked_oldest_spool_and_cleans_the_next_one() {
    let Some(fixture) = PgFixture::new().await else {
        return;
    };
    assert!(
        fixture
            .db
            .begin_response_archive_spool(fixture.id)
            .await
            .unwrap()
    );
    let second = ArchiveSpoolIdentity {
        request_id: Uuid::new_v4(),
        ..fixture.id
    };
    seed_spool_request(&fixture.db.pool, fixture.id.request_id, second).await;
    assert!(
        fixture
            .db
            .begin_response_archive_spool(second)
            .await
            .unwrap()
    );
    sqlx::query("UPDATE response_archive_spools SET expires_at = CASE request_id WHEN $1 THEN -2 ELSE -1 END")
        .bind(fixture.id.request_id.to_string())
        .execute(&fixture.db.pool)
        .await
        .unwrap();
    let mut blocker = fixture.db.pool.begin().await.unwrap();
    sqlx::query("SELECT request_id FROM response_archive_spools WHERE request_id = $1 FOR UPDATE")
        .bind(fixture.id.request_id.to_string())
        .fetch_one(&mut *blocker)
        .await
        .unwrap();

    let cleaned = tokio::time::timeout(
        Duration::from_secs(1),
        fixture
            .db
            .cleanup_response_archive_spools_for(32, Duration::from_millis(100)),
    )
    .await
    .expect("GC must skip a locked spool instead of requiring task cancellation")
    .unwrap();
    assert_eq!(cleaned, 1);
    let cleaned_id: String = sqlx::query_scalar(
        "SELECT request_id FROM response_archive_spools WHERE cleaned_at IS NOT NULL",
    )
    .fetch_one(&fixture.db.pool)
    .await
    .unwrap();
    assert_eq!(cleaned_id, second.request_id.to_string());
    assert_eq!(budget(&fixture.db).await, SPOOL_OVERHEAD);

    blocker.rollback().await.unwrap();
    assert_eq!(
        fixture.db.cleanup_response_archive_spools(1).await.unwrap(),
        1
    );
    assert_eq!(budget(&fixture.db).await, 0);
    fixture.finish().await;
}

#[tokio::test]
async fn postgres_generation_174_gc_does_not_deadlock_with_gateway_owner() {
    let Some(fixture) = PgFixture::new().await else {
        return;
    };
    let request_id = fixture.id.request_id.to_string();
    let tenant_id = fixture.id.tenant_id.to_string();
    let reservation_id = fixture.id.reservation_id.to_string();
    let locator = format!("gap://{request_id}/request");
    sqlx::query(
        "UPDATE response_archive_spool_budget SET cipher_bytes = $1, request_cipher_bytes = $1 WHERE singleton = 1",
    )
    .bind(SPOOL_OVERHEAD)
    .execute(&fixture.db.pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO request_archive_spools (request_id, tenant_id, reservation_id, state, chunk_count, byte_count, cipher_bytes, next_attempt_at, created_at, updated_at, expires_at) VALUES ($1, $2, $3, 'capturing', 0, 0, $4, 0, 0, 0, 0)",
    )
    .bind(&request_id)
    .bind(&tenant_id)
    .bind(&reservation_id)
    .bind(SPOOL_OVERHEAD)
    .execute(&fixture.db.pool)
    .await
    .unwrap();

    let mut cleanup_db = fixture.db.clone();
    cleanup_db.deferred_operational_events_test = (true, false);
    cleanup_db.schema_track = std::sync::Arc::new(std::sync::OnceLock::new());
    cleanup_db
        .schema_track
        .set(crate::db::capability::SchemaTrack::StartedDuty { generation: 174 })
        .unwrap();

    // Match the gateway source writer: own the request record first, then
    // upsert the request spool for the same identity.
    let mut gateway = fixture.db.pool.begin().await.unwrap();
    sqlx::query(
        "SELECT id FROM request_records WHERE id = $1 AND created_at = 1 FOR NO KEY UPDATE",
    )
    .bind(&request_id)
    .fetch_one(&mut *gateway)
    .await
    .unwrap();
    let cleanup = tokio::spawn(async move {
        cleanup_db
            .cleanup_response_archive_spools_for(1, Duration::from_secs(2))
            .await
    });

    // Give the legacy generation-174 path time to take the spool lock and
    // reach the started-duty source lock. A fixed path finishes immediately.
    let _ = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if cleanup.is_finished() {
                break;
            }
            let blocked: i64 = sqlx::query_scalar(
                "SELECT COUNT(*) FROM pg_stat_activity WHERE application_name = $1 AND wait_event_type = 'Lock' AND query LIKE 'SELECT reservation_id,protocol,model,request_object,started_event_pending%'",
            )
            .bind(&fixture.schema)
            .fetch_one(&fixture.admin)
            .await
            .unwrap();
            if blocked != 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;

    let digest = "0".repeat(64);
    let inserted = sqlx::query(
        "INSERT INTO request_archive_spools (request_id, tenant_id, reservation_id, state, chunk_count, byte_count, cipher_bytes, attempts, next_attempt_at, created_at, updated_at, expires_at, cleaned_at, last_error_code, bound_locator, body_byte_count, body_blake3) VALUES ($1, $2, $3, $4, 0, 0, 0, 0, $5, $5, $5, $10, $5, $6, $7, $8, $9) ON CONFLICT(request_id) DO UPDATE SET state = excluded.state, bound_locator = excluded.bound_locator, last_error_code = excluded.last_error_code, updated_at = excluded.updated_at, body_byte_count = COALESCE(excluded.body_byte_count, request_archive_spools.body_byte_count), body_blake3 = COALESCE(excluded.body_blake3, request_archive_spools.body_blake3) WHERE request_archive_spools.tenant_id = excluded.tenant_id AND request_archive_spools.reservation_id = excluded.reservation_id AND request_archive_spools.cipher_bytes = 0 AND ((request_archive_spools.state = 'capturing' AND excluded.state IN ('bound', 'gap')) OR (request_archive_spools.state = 'gap' AND excluded.state = 'bound'))",
    )
    .bind(&request_id)
    .bind(&tenant_id)
    .bind(&reservation_id)
    .bind("bound")
    .bind(2_i64)
    .bind(Option::<String>::None)
    .bind(Some(locator))
    .bind(Some(0_i64))
    .bind(Some(digest))
    .bind(i64::MAX)
    .execute(&mut *gateway)
    .await;
    let gateway_result = match inserted {
        Ok(_) => gateway.commit().await,
        Err(error) => {
            let _ = gateway.rollback().await;
            Err(error)
        }
    };
    let cleaned = tokio::time::timeout(Duration::from_secs(5), cleanup)
        .await
        .expect("cleanup must not wait on a deadlock")
        .expect("cleanup task must finish")
        .expect("cleanup must not receive PostgreSQL 40P01");

    assert!(
        gateway_result.is_ok(),
        "gateway write failed: {gateway_result:?}"
    );
    assert_eq!(cleaned, 0);
    fixture.finish().await;
}

#[tokio::test]
async fn postgres_cancelled_cleanup_caller_leaves_batch_owned_until_commit_finishes() {
    let Some(fixture) = PgFixture::new().await else {
        return;
    };
    assert!(
        fixture
            .db
            .begin_response_archive_spool(fixture.id)
            .await
            .unwrap()
    );
    sqlx::query("UPDATE response_archive_spools SET expires_at = 0")
        .execute(&fixture.db.pool)
        .await
        .unwrap();
    fixture.install_commit_barrier().await;
    let mut blocker = fixture.admin.acquire().await.unwrap();
    sqlx::query("SELECT pg_advisory_lock($1)")
        .bind(fixture.gate)
        .execute(&mut *blocker)
        .await
        .unwrap();
    let db = fixture.db.clone();
    fixture
        .cancel_at_commit(tokio::spawn(async move {
            db.cleanup_response_archive_spools_for(1, Duration::ZERO)
                .await
        }))
        .await;

    sqlx::query("SELECT pg_advisory_unlock($1)")
        .bind(fixture.gate)
        .execute(&mut *blocker)
        .await
        .unwrap();
    drop(blocker);
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let cleaned: Option<i64> = sqlx::query_scalar(
                "SELECT cleaned_at FROM response_archive_spools WHERE request_id = $1",
            )
            .bind(fixture.id.request_id.to_string())
            .fetch_one(&fixture.db.pool)
            .await
            .unwrap();
            if cleaned.is_some() {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("detached cleanup batch must finish its blocked commit");
    assert_eq!(budget(&fixture.db).await, 0);
    assert_eq!(
        fixture.db.cleanup_response_archive_spools(1).await.unwrap(),
        0
    );
    fixture.finish().await;
}

#[tokio::test]
async fn postgres_batch_reader_obeys_limits_without_waiting_for_global_budget() {
    let Some(fixture) = PgFixture::new().await else {
        return;
    };
    assert!(
        fixture
            .db
            .begin_response_archive_spool(fixture.id)
            .await
            .unwrap()
    );
    // One more than the batch count limit, then three large ciphertext chunks.
    for seq in 0..LOAD_CHUNK_LIMIT + 1 {
        assert!(
            fixture
                .db
                .append_response_archive_spool(fixture.id, seq, 1, "x")
                .await
                .unwrap()
        );
    }
    let large = "x".repeat(CIPHER_CHUNK_LIMIT);
    for seq in LOAD_CHUNK_LIMIT + 1..LOAD_CHUNK_LIMIT + 4 {
        assert!(
            fixture
                .db
                .append_response_archive_spool(fixture.id, seq, 1, &large)
                .await
                .unwrap()
        );
    }
    assert!(
        fixture
            .db
            .seal_response_archive_spool(fixture.id, LOAD_CHUNK_LIMIT + 4, LOAD_CHUNK_LIMIT + 4)
            .await
            .unwrap()
    );
    fixture.terminal().await;
    let task = fixture
        .db
        .claim_response_archive_spool(Uuid::new_v4())
        .await
        .unwrap()
        .unwrap();
    let mut producer = fixture.db.pool.begin().await.unwrap();
    sqlx::query(
        "SELECT cipher_bytes FROM response_archive_spool_budget WHERE singleton = 1 FOR UPDATE",
    )
    .fetch_one(&mut *producer)
    .await
    .unwrap();
    let batch = tokio::time::timeout(
        Duration::from_secs(1),
        fixture.db.load_response_archive_spool_batch(&task, 0),
    )
    .await
    .expect("snapshot batch reader must not acquire the global budget lock")
    .unwrap();
    assert_eq!(batch.len(), LOAD_CHUNK_LIMIT as usize);
    assert_eq!(batch.first().unwrap().seq, 0);
    assert_eq!(batch.last().unwrap().seq, LOAD_CHUNK_LIMIT - 1);
    let large_batch = fixture
        .db
        .load_response_archive_spool_batch(&task, LOAD_CHUNK_LIMIT + 1)
        .await
        .unwrap();
    assert_eq!(large_batch.len(), 2);
    assert_eq!(
        large_batch
            .iter()
            .map(|chunk| chunk.ciphertext.len())
            .sum::<usize>(),
        LOAD_BYTE_LIMIT as usize
    );
    let tail = fixture
        .db
        .load_response_archive_spool_batch(&task, LOAD_CHUNK_LIMIT + 3)
        .await
        .unwrap();
    assert_eq!(tail.len(), 1);
    assert_eq!(tail[0].seq, LOAD_CHUNK_LIMIT + 3);
    assert!(
        fixture
            .db
            .load_response_archive_spool_batch(&task, -1)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        fixture
            .db
            .load_response_archive_spool_batch(&task, task.chunk_count)
            .await
            .unwrap()
            .is_empty()
    );
    let mut alien = task.clone();
    alien.identity.tenant_id = Uuid::new_v4();
    assert!(
        fixture
            .db
            .load_response_archive_spool_batch(&alien, 0)
            .await
            .unwrap()
            .is_empty()
    );
    alien = task.clone();
    alien.lease_token = Uuid::new_v4();
    assert!(
        fixture
            .db
            .load_response_archive_spool_batch(&alien, 0)
            .await
            .unwrap()
            .is_empty()
    );
    producer.rollback().await.unwrap();
    sqlx::query("UPDATE response_archive_spools SET lease_expires_at = 0")
        .execute(&fixture.db.pool)
        .await
        .unwrap();
    assert!(
        fixture
            .db
            .load_response_archive_spool_batch(&task, 0)
            .await
            .unwrap()
            .is_empty()
    );
    fixture.finish().await;
}
