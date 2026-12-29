use super::*;
use std::time::Duration;

fn draft(now: i64) -> EventDraft {
    EventDraft {
        event_id: Uuid::nil().to_string(),
        tenant_id: Uuid::now_v7().to_string(),
        key_id: Uuid::now_v7().to_string(),
        request_id: Uuid::now_v7().to_string(),
        event_at: now,
        event_kind: "started".into(),
        protocol: "openai".into(),
        model: "prepared-event-contract".into(),
        status_code: None,
        duration_ms: None,
        input_tokens: 0,
        output_tokens: 0,
        cost_micros: 0,
        error_code: None,
    }
}

#[tokio::test]
#[ignore = "requires CI PostgreSQL"]
async fn postgres_event_partition_locks_retry_locator_and_preserve_exact_revision_bytes() {
    let url = std::env::var("MTC_TEST_POSTGRES_URL").unwrap();
    let isolated = crate::db::test_support::PostgresTestDatabase::create(&url).await;
    let db = Database::connect(isolated.url()).await.unwrap();
    db.migrate().await.unwrap();
    db.history_start().await.unwrap();
    let now = unix_millis();
    let event = draft(now);
    let mut tx = db.pool.begin().await.unwrap();
    let mut prepared = event.clone().prepare(&mut tx).await.unwrap();
    prepared.capture.as_mut().unwrap().0["nested"] =
        serde_json::json!({"revision":null,"text":"\"revision\":null\n雪"});
    let mut cursor = crate::db::allocate_request_event_cursor(
        &mut tx,
        now,
        &event.tenant_id,
        &event.key_id,
        &event.request_id,
    )
    .await
    .unwrap();
    let claimed = cursor.clone();
    prepared.insert(&mut tx, &mut cursor, true).await.unwrap();
    assert_ne!(cursor.event_id, claimed.event_id);
    let (count, locators): (i64, i64) = sqlx::query_as(
        "SELECT (SELECT COUNT(*) FROM request_events WHERE request_id=$1),
                (SELECT COUNT(*) FROM request_event_locators WHERE request_id=$1)",
    )
    .bind(&event.request_id)
    .fetch_one(&mut *tx)
    .await
    .unwrap();
    assert_eq!((count, locators), (1, 2));
    let (revision, snapshot): (i64, String) = sqlx::query_as(
        "SELECT x.revision,o.snapshot FROM request_history_export x
         JOIN request_history_immutable_outbox o ON o.revision=x.revision
         WHERE x.source='event' AND x.request_id=$1",
    )
    .bind(&cursor.event_id)
    .fetch_one(&mut *tx)
    .await
    .unwrap();
    let mut envelope: Value = serde_json::from_str(&snapshot).unwrap();
    assert_eq!(envelope["revision"], revision);
    assert_eq!(
        envelope["payload"]["nested"]["text"],
        "\"revision\":null\n雪"
    );
    assert_eq!(snapshot, serde_json::to_string(&envelope).unwrap());
    let identity = serde_json::from_value(envelope.clone()).unwrap();
    insert_postgres_capture(&mut tx, &identity, &envelope, true)
        .await
        .unwrap();
    envelope["payload"]["nested"]["revision"] = revision.into();
    assert!(matches!(
        insert_postgres_capture(&mut tx, &identity, &envelope, true).await,
        Err(AppError::Storage {
            code: "history_envelope_revision_conflict",
            ..
        })
    ));
    let mut changed = identity;
    changed.tenant_id = Uuid::now_v7();
    assert!(matches!(
        insert_postgres_capture(&mut tx, &changed, &envelope, true).await,
        Err(AppError::Storage {
            code: "history_identity_changed",
            ..
        })
    ));
    tx.rollback().await.unwrap();
    db.close().await;
    isolated.cleanup().await;
}

#[tokio::test]
#[ignore = "requires CI PostgreSQL"]
async fn postgres_event_partition_locks_reuse_the_projector_cursor_until_commit() {
    async fn acquisitions(tx: &mut Transaction<'_, Any>) -> i64 {
        sqlx::query_scalar(
            "SELECT COALESCE(SUM(generic_plans + custom_plans), 0)::bigint
             FROM pg_prepared_statements WHERE statement IN
             ('SELECT pg_try_advisory_xact_lock($1, $2)', 'SELECT pg_advisory_xact_lock($1, $2)')",
        )
        .persistent(false)
        .fetch_one(&mut **tx)
        .await
        .unwrap()
    }

    let url = std::env::var("MTC_TEST_POSTGRES_URL").expect("CI PostgreSQL required");
    let isolated = crate::db::test_support::PostgresTestDatabase::create(&url).await;
    let mut endpoint = url::Url::parse(isolated.url()).unwrap();
    endpoint
        .query_pairs_mut()
        .append_pair("statement-cache-capacity", "64");
    let db = Database::connect(endpoint.as_str()).await.unwrap();
    db.migrate().await.unwrap();
    for path in ["ordinary", "ordered", "queued"] {
        let mut tx = db.pool.begin().await.unwrap();
        let now = unix_millis();
        let mut event = draft(now);
        event.event_kind = "projected".into();
        let prepared = event.prepare(&mut tx).await.unwrap();
        let before = acquisitions(&mut tx).await;
        let mut publication = EventPublication::new(&mut tx);
        match path {
            "ordered" => assert!(publication.try_lock().await.unwrap()),
            "queued" => publication.lock().await.unwrap(),
            _ => {}
        }
        assert_eq!(
            publication
                .publish_pair(None, Some(prepared), now, now)
                .await
                .unwrap(),
            (0, 1)
        );
        assert_eq!(acquisitions(&mut tx).await - before, 1, "{path}");
        let mut other = db.pool.begin().await.unwrap();
        assert!(
            !crate::db::requests::try_request_event_cursor(&mut other)
                .await
                .unwrap()
        );
        tx.commit().await.unwrap();
        assert!(
            crate::db::requests::try_request_event_cursor(&mut other)
                .await
                .unwrap()
        );
        other.rollback().await.unwrap();
    }
    db.close().await;
    isolated.cleanup().await;
}

#[tokio::test]
#[ignore = "requires CI PostgreSQL"]
async fn postgres_event_partition_locks_prune_old_leaves_and_preserve_pair_order() {
    let url = std::env::var("MTC_TEST_POSTGRES_URL").expect("CI PostgreSQL required");
    let isolated = crate::db::test_support::PostgresTestDatabase::create(&url).await;
    let db = Database::connect(isolated.url()).await.unwrap();
    db.migrate().await.unwrap();
    sqlx::query(
        "CREATE TABLE cursor_old_events PARTITION OF request_events FOR VALUES FROM (0) TO (1000)",
    )
    .execute(&db.pool)
    .await
    .unwrap();
    let now = unix_millis();
    let mut previous = None;
    for (first_now, second_now) in [(now, now), (now, now - 1), (now - 1, 0)] {
        let mut tx = db.pool.begin().await.unwrap();
        sqlx::query("SET LOCAL plan_cache_mode=force_generic_plan")
            .execute(&mut *tx)
            .await
            .unwrap();
        let first = draft(first_now);
        let mut second = first.clone();
        second.event_kind = "finished".into();
        let request_id = first.request_id.clone();
        let first = first.prepare(&mut tx).await.unwrap();
        let second = second.prepare(&mut tx).await.unwrap();
        assert_eq!(
            PreparedEventCapture::publish_pair(
                &mut tx,
                Some(first),
                Some(second),
                first_now,
                second_now
            )
            .await
            .unwrap(),
            (1, 1)
        );
        // A second tip read after the clock rolls back to zero would
        // lock this leaf, even though the first insert is already newer.
        let old_leaf_locked: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM pg_locks WHERE pid=pg_backend_pid() AND granted AND relation='cursor_old_events'::regclass)",
        )
        .fetch_one(&mut *tx)
        .await
        .unwrap();
        assert!(!old_leaf_locked);
        tx.commit().await.unwrap();
        let events: Vec<(i64, String, String)> = sqlx::query_as("SELECT event_at,event_id,event_kind FROM request_events WHERE request_id=$1 ORDER BY event_at,event_id")
            .bind(request_id).fetch_all(&db.pool).await.unwrap();
        assert_eq!(events.len(), 2);
        assert_eq!(events[0].2, "started");
        assert_eq!(events[1].2, "finished");
        for (at, id, _) in events {
            assert!(at >= now);
            let cursor = (at, id);
            assert!(previous.as_ref().is_none_or(|p| p < &cursor));
            previous = Some(cursor);
        }
    }
    db.close().await;
    isolated.cleanup().await;
}

#[tokio::test]
#[ignore = "requires CI PostgreSQL"]
async fn postgres_history_off_locked_export_does_not_stop_independent_sse_commits() {
    let url = std::env::var("MTC_TEST_POSTGRES_URL").expect("CI PostgreSQL required");
    let isolated = crate::db::test_support::PostgresTestDatabase::create(&url).await;
    let db = Database::connect(isolated.url()).await.unwrap();
    db.migrate().await.unwrap();
    let mode: String = sqlx::query_scalar("SELECT mode FROM request_history_state WHERE id=1")
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!(mode, "off");
    let mut gate = db.pool.begin().await.unwrap();
    sqlx::query("LOCK TABLE request_history_export IN ACCESS EXCLUSIVE MODE")
        .execute(&mut *gate)
        .await
        .unwrap();
    let now = unix_millis();
    let mut previous = None;
    for _ in 0..2 {
        let first = draft(now);
        let request = first.request_id.clone();
        let mut second = draft(now);
        second.tenant_id = first.tenant_id.clone();
        second.key_id = first.key_id.clone();
        second.request_id = request.clone();
        second.event_kind = "finished".into();
        tokio::time::timeout(Duration::from_secs(5), async {
            let mut tx = db.pool.begin().await.unwrap();
            let first = first.prepare(&mut tx).await.unwrap();
            let second = second.prepare(&mut tx).await.unwrap();
            assert_eq!(
                PreparedEventCapture::publish_pair(&mut tx, Some(first), Some(second), now, now)
                    .await
                    .unwrap(),
                (1, 1)
            );
            tx.commit().await.unwrap();
        })
        .await
        .expect("unrelated export maintenance must not stall paired SSE commits in off mode");
        let cursors: Vec<(i64, String, String)> = sqlx::query_as("SELECT e.event_at,e.event_id,e.event_kind FROM request_events e JOIN request_event_locators l ON l.id=e.event_id AND l.request_id=e.request_id WHERE e.request_id=$1 ORDER BY e.event_at,e.event_id")
            .bind(request).fetch_all(&db.pool).await.unwrap();
        assert_eq!(cursors.len(), 2);
        assert_eq!(cursors[0].2, "started");
        assert_eq!(cursors[1].2, "finished");
        for (at, id, _) in cursors {
            let cursor = (at, id);
            assert!(previous.as_ref().is_none_or(|p| p < &cursor));
            previous = Some(cursor);
        }
    }
    let rolled_back = draft(now);
    let rollback_id = rolled_back.request_id.clone();
    let mut rollback = db.pool.begin().await.unwrap();
    let first = rolled_back.prepare(&mut rollback).await.unwrap();
    let mut second = draft(now);
    second.request_id = rollback_id.clone();
    second.tenant_id = first.draft.tenant_id.clone();
    second.key_id = first.draft.key_id.clone();
    let second = second.prepare(&mut rollback).await.unwrap();
    assert_eq!(
        PreparedEventCapture::publish_pair(&mut rollback, Some(first), Some(second), now, now)
            .await
            .unwrap(),
        (1, 1)
    );
    rollback.rollback().await.unwrap();
    let counts: (i64, i64) = sqlx::query_as("SELECT (SELECT COUNT(*) FROM request_events WHERE request_id=$1),(SELECT COUNT(*) FROM request_event_locators WHERE request_id=$1)")
        .bind(rollback_id).fetch_one(&db.pool).await.unwrap();
    assert_eq!(counts, (0, 0));
    gate.rollback().await.unwrap();
    let first = draft(now);
    let first_id = first.request_id.clone();
    let second = draft(now);
    let second_id = second.request_id.clone();
    let mut old_tx = db.pool.begin().await.unwrap();
    let first = first.prepare(&mut old_tx).await.unwrap();
    let second = second.prepare(&mut old_tx).await.unwrap();
    old_tx.commit().await.unwrap();
    sqlx::query("UPDATE request_history_state SET mode='shadow' WHERE id=1")
        .execute(&db.pool)
        .await
        .unwrap();
    // A moved pair must reject before waiting on the cursor or inserting its first row.
    let mut cursor_gate = db.pool.begin().await.unwrap();
    crate::db::requests::lock_request_event_cursor(&mut cursor_gate)
        .await
        .unwrap();
    let mut new_tx = db.pool.begin().await.unwrap();
    assert!(
        tokio::time::timeout(
            Duration::from_secs(5),
            PreparedEventCapture::publish_pair(&mut new_tx, Some(first), Some(second), now, now)
        )
        .await
        .expect("changed mode must reject before the cursor gate")
        .is_err()
    );
    new_tx.commit().await.unwrap();
    cursor_gate.rollback().await.unwrap();
    for request in [first_id, second_id] {
        let counts: (i64, i64) = sqlx::query_as("SELECT (SELECT COUNT(*) FROM request_events WHERE request_id=$1),(SELECT COUNT(*) FROM request_event_locators WHERE request_id=$1)")
            .bind(request).fetch_one(&db.pool).await.unwrap();
        assert_eq!(counts, (0, 0));
    }
    db.close().await;
    isolated.cleanup().await;
}

#[tokio::test]
#[ignore = "requires CI PostgreSQL"]
async fn postgres_slow_event_preparation_preserves_cursor_progress_originals_and_rollback() {
    let url = std::env::var("MTC_TEST_POSTGRES_URL").expect("CI PostgreSQL required");
    let isolated = crate::db::test_support::PostgresTestDatabase::create(&url).await;
    let database = Database::connect(isolated.url()).await.unwrap();
    database.migrate().await.unwrap();
    sqlx::query("UPDATE request_history_state SET mode='shadow' WHERE id=1")
        .execute(&database.pool)
        .await
        .unwrap();
    let now = unix_millis();
    let first = draft(now);
    let second = draft(now);
    let first_id = first.request_id.clone();
    let mut gate = database.pool.begin().await.unwrap();
    sqlx::query("LOCK TABLE generation_jobs IN ACCESS EXCLUSIVE MODE")
        .execute(&mut *gate)
        .await
        .unwrap();
    let mut preparing = database.pool.begin().await.unwrap();
    let preparing_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *preparing)
        .await
        .unwrap();
    let work = tokio::spawn(async move {
        let prepared = first.prepare(&mut preparing).await.unwrap();
        (preparing, prepared)
    });
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let waiting: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE pid=$1 AND wait_event_type='Lock' AND wait_event='relation')")
                .bind(preparing_pid).fetch_one(&database.pool).await.unwrap();
            if waiting { break; }
            tokio::task::yield_now().await;
        }
    }).await.expect("draft reaches real parent-table lock");
    // Another independent writer can commit a cursor while preparation is held.
    let mut writer = database.pool.begin().await.unwrap();
    let second_cursor = tokio::time::timeout(Duration::from_secs(5), async {
        let cursor = crate::db::allocate_request_event_cursor(&mut writer, now, &second.tenant_id, &second.key_id, &second.request_id).await.unwrap();
        let mut row = second.clone(); row.event_id=cursor.event_id.clone(); row.event_at=cursor.event_at;
        row.bind(sqlx::query("INSERT INTO request_events (event_id,tenant_id,key_id,request_id,event_at,event_kind,protocol,model,status_code,duration_ms,input_tokens,output_tokens,cost_micros,error_code) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14)"))
            .execute(&mut *writer).await.unwrap();
        writer.commit().await.unwrap();
        cursor
    }).await.expect("parent capture holds no global cursor lock");
    gate.rollback().await.unwrap();
    let (mut transaction, prepared) = work.await.unwrap();
    PreparedEventCapture::publish(&mut transaction, Some(prepared), now)
        .await
        .unwrap();
    transaction.commit().await.unwrap();
    let row = sqlx::query("SELECT event_id,event_at FROM request_events WHERE request_id=$1")
        .bind(&first_id)
        .fetch_one(&database.pool)
        .await
        .unwrap();
    let event_id: String = row.try_get("event_id").unwrap();
    let event_at: i64 = row.try_get("event_at").unwrap();
    assert!((event_at, &event_id) > (second_cursor.event_at, &second_cursor.event_id));
    let mut compare = database.pool.begin().await.unwrap();
    // Reusing the original capture must match the prepared immutable bytes exactly.
    super::super::capture_event_in_transaction(&mut compare, &event_id, event_at)
        .await
        .unwrap();
    compare.rollback().await.unwrap();
    let rolled = draft(now);
    let rolled_id = rolled.request_id.clone();
    let mut rollback = database.pool.begin().await.unwrap();
    let prepared = rolled.prepare(&mut rollback).await.unwrap();
    PreparedEventCapture::publish(&mut rollback, Some(prepared), now)
        .await
        .unwrap();
    rollback.rollback().await.unwrap();
    let counts: (i64,i64,i64) = sqlx::query_as("SELECT (SELECT COUNT(*) FROM request_events WHERE request_id=$1),(SELECT COUNT(*) FROM request_event_locators WHERE request_id=$1),(SELECT COUNT(*) FROM request_history_immutable_outbox WHERE snapshot LIKE $2)")
        .bind(&rolled_id).bind(format!("%{rolled_id}%")).fetch_one(&database.pool).await.unwrap();
    assert_eq!(counts, (0, 0, 0));
    assert_eq!(
        PreparedEventCapture::publish(&mut database.pool.begin().await.unwrap(), None, now)
            .await
            .unwrap(),
        0
    );
    database.close().await;
    isolated.cleanup().await;
}

#[tokio::test]
async fn postgres_frozen_operational_events_preserve_identity_and_order_on_replay() {
    async fn publish(
        tx: &mut Transaction<'_, Any>,
        envelope: &str,
        identity: (&str, &str, &str),
    ) -> Result<bool, AppError> {
        let mode = FrozenOperationalEvents::try_lock_mode(tx).await?.unwrap();
        FrozenOperationalEvents::prepare_delivery(
            &mode,
            envelope,
            identity,
            TerminalEventAuthority::Operational,
        )?
        .try_publish(tx)
        .await
    }
    let Ok(url) = std::env::var("MTC_TEST_POSTGRES_URL") else {
        assert!(std::env::var_os("CI").is_none(), "PostgreSQL required");
        return;
    };
    let isolated = crate::db::test_support::PostgresTestDatabase::create(&url).await;
    let db = Database::connect(isolated.url()).await.unwrap();
    db.migrate().await.unwrap();
    db.history_start().await.unwrap();
    let now = unix_millis();
    let started = draft(now);
    let mut finished = started.clone();
    finished.event_kind = "finished".into();
    finished.status_code = Some(200);
    finished.duration_ms = Some(1);
    let mut accept = db.pool.begin().await.unwrap();
    let prepared_started = started.clone().prepare(&mut accept).await.unwrap();
    let prepared_finished = finished.prepare(&mut accept).await.unwrap();
    let envelope =
        FrozenOperationalEvents::freeze(&mut accept, Some(prepared_started), prepared_finished)
            .await
            .unwrap();
    accept.commit().await.unwrap();
    let identity = (
        started.tenant_id.as_str(),
        started.key_id.as_str(),
        started.request_id.as_str(),
    );
    let mut interrupted = db.pool.begin().await.unwrap();
    assert!(
        publish(
            &mut interrupted,
            &envelope,
            (identity.0, identity.1, "wrong")
        )
        .await
        .is_err()
    );
    // Invalid input must not acquire the cursor. A valid pair must yield
    // immediately to a different writer, without inserting either event.
    let mut other = db.pool.begin().await.unwrap();
    assert!(
        crate::db::requests::try_request_event_cursor(&mut other)
            .await
            .unwrap()
    );
    assert!(
        !tokio::time::timeout(
            Duration::from_secs(2),
            publish(&mut interrupted, &envelope, identity)
        )
        .await
        .unwrap()
        .unwrap()
    );
    other.rollback().await.unwrap();
    assert!(
        publish(&mut interrupted, &envelope, identity)
            .await
            .unwrap()
    );
    interrupted.rollback().await.unwrap();
    // Keep the started revision and discard only the finished revision, so
    // this exercises rollback after the first immutable envelope was inserted.
    let mut rejected = db.pool.begin().await.unwrap();
    sqlx::raw_sql(
        "CREATE FUNCTION fixture_skip_finished_revision() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            IF NEW.source = 'event' AND EXISTS (
                SELECT 1 FROM request_events
                WHERE event_id = NEW.request_id AND event_kind = 'finished'
            ) THEN RETURN NULL;
            END IF;
            RETURN NEW;
        END; $$;
        CREATE TRIGGER fixture_skip_finished_revision BEFORE INSERT ON request_history_export
        FOR EACH ROW EXECUTE FUNCTION fixture_skip_finished_revision();",
    )
    .execute(&mut *rejected)
    .await
    .unwrap();
    let error = publish(&mut rejected, &envelope, identity)
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        AppError::Storage {
            code: "history_operational_event_revision_missing",
            ..
        }
    ));
    rejected.rollback().await.unwrap();
    let counts: (i64, i64, i64, i64) = sqlx::query_as(
        "SELECT (SELECT COUNT(*) FROM request_events WHERE request_id=$1),
                (SELECT COUNT(*) FROM request_event_locators WHERE request_id=$1),
                (SELECT COUNT(*) FROM request_history_export WHERE source='event'),
                (SELECT COUNT(*) FROM request_history_immutable_outbox WHERE source='event')",
    )
    .bind(identity.2)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(counts, (0, 0, 0, 0));

    let mut replay = db.pool.begin().await.unwrap();
    assert!(publish(&mut replay, &envelope, identity).await.unwrap());
    replay.commit().await.unwrap();
    let events: Vec<(String, i64, i64, i64)> = sqlx::query_as(
        "SELECT event_kind,input_tokens,output_tokens,cost_micros FROM request_events WHERE request_id=$1 ORDER BY event_at,event_id",
    )
    .bind(identity.2)
    .fetch_all(&db.pool)
    .await
    .unwrap();
    assert_eq!(
        events,
        vec![("started".into(), 0, 0, 0), ("finished".into(), 0, 0, 0)]
    );

    let rows: Vec<(String, String, i64, i64, String)> = sqlx::query_as(
        "SELECT e.event_kind,e.event_id,e.event_at,x.revision,o.snapshot
         FROM request_events e
         JOIN request_history_export x ON x.source='event' AND x.request_id=e.event_id AND x.created_at=e.event_at
         JOIN request_history_immutable_outbox o ON o.revision=x.revision AND o.source=x.source AND o.request_id=x.request_id
         WHERE e.request_id=$1 ORDER BY e.event_at,e.event_id",
    )
    .bind(identity.2)
    .fetch_all(&db.pool)
    .await
    .unwrap();
    assert_eq!(rows.len(), 2);
    assert!(rows[0].3 < rows[1].3);
    let frozen: Value = serde_json::from_str(&envelope).unwrap();
    assert_eq!(frozen["mode"], "shadow");
    for (kind, event_id, event_at, revision, snapshot) in rows {
        let snapshot: Value = serde_json::from_str(&snapshot).unwrap();
        let mut payload = frozen[kind.as_str()]["capture"][0].clone();
        let object = payload.as_object_mut().unwrap();
        object.insert("event_id".into(), event_id.clone().into());
        object.insert("event_at".into(), event_at.into());
        assert_eq!(snapshot["payload"], payload);
        assert_eq!(
            snapshot["archive_identity"],
            frozen[kind.as_str()]["capture"][1]
        );
        assert_eq!(snapshot["revision"], revision);
        assert_eq!(snapshot["originals"]["event"]["request_id"], identity.2);
        assert_eq!(snapshot["originals"]["event"]["event_id"], event_id);
    }
    db.close().await;
    isolated.cleanup().await;
}
