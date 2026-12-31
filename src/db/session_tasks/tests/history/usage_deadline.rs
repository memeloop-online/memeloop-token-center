use super::*;
use tokio::time::{Duration, sleep, timeout};

async fn blocked_reader(blocker: &mut Transaction<'_, Any>, table: &str) -> i32 {
    loop {
        if let Some(pid) = sqlx::query_scalar(
            "SELECT pid FROM pg_locks WHERE database=(SELECT oid FROM pg_database WHERE datname=current_database())
             AND relation=$1::text::regclass AND NOT granted",
        ).bind(table).fetch_optional(&mut **blocker).await.unwrap() {
            return pid;
        }
        sleep(Duration::from_millis(10)).await;
    }
}

async fn advance_deadline(ms: u64) {
    tokio::time::pause();
    tokio::time::advance(Duration::from_millis(ms)).await;
    tokio::time::resume();
}

async fn saturated_reads(state: &crate::AppState, token: &str, key: Uuid, thread: Uuid) {
    let reader = &state.observation_db;
    let held = [
        reader.pool.acquire().await.unwrap(),
        reader.pool.acquire().await.unwrap(),
    ];
    let app = crate::api::router(state.clone());
    let managed = post(
        &app,
        "/internal/v1/sessions/resolve",
        &state.config.service_token,
        json!({"tenant_external_id":"snapshot","key_id":key,"explicit_session_ids":[thread],"usage_only":true}),
    );
    let own = post(
        &app,
        SELF_RESOLVE,
        token,
        json!({"explicit_session_ids":[thread]}),
    );
    let advance = async {
        // Check real saturation before advancing just the local deadline.
        timeout(Duration::from_secs(2), async {
            while reader.pool.diagnostics().snapshot().0 != 2 {
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("managed tenant resolution and self mode lookup must both wait here");
        advance_deadline(4501).await;
    };
    let (managed, own, ()) = timeout(Duration::from_secs(7), async {
        tokio::join!(managed, own, advance)
    })
    .await
    .expect("mode selection must not outlive the scoped deadline");
    for (status, body) in [managed, own] {
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert!(body.get("thread_usage").is_none());
    }
    assert_eq!(reader.pool.diagnostics().snapshot().0, 0);
    assert_eq!(reader.pool.scoped_threads.len(), 0);
    for connection in held {
        connection.finish();
    }
}

async fn checkout_and_execution_share_one_budget(
    state: &crate::AppState,
    token: &str,
    thread: Uuid,
) {
    let reader = &state.observation_db;
    let mut blocker = state.db.pool.begin().await.unwrap();
    sqlx::query("LOCK TABLE conversation_observations IN ACCESS EXCLUSIVE MODE")
        .execute(&mut *blocker)
        .await
        .unwrap();
    let first = reader.pool.acquire().await.unwrap();
    let second = reader.pool.acquire().await.unwrap();
    let app = crate::api::router(state.clone());
    let request = post(
        &app,
        SELF_RESOLVE,
        token,
        json!({"explicit_session_ids":[thread]}),
    );
    let phases = async {
        while reader.pool.diagnostics().snapshot().0 != 1 {
            sleep(Duration::from_millis(10)).await;
        }
        advance_deadline(2500).await;
        first.finish();
        let _ = blocked_reader(&mut blocker, "conversation_observations").await;
        assert_eq!(reader.pool.long_read.available_permits(), 0);
        assert_eq!(reader.pool.scoped_threads.len(), 1);
        advance_deadline(2100).await;
    };
    // A reset at SELECT would require >=7s; never release the SQL blocker
    // or the second connection to make this request succeed.
    let ((status, body), ()) = timeout(Duration::from_millis(6500), async {
        tokio::join!(request, phases)
    })
    .await
    .expect("checkout must consume the SELECT budget");
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert!(body.get("thread_usage").is_none());
    assert_eq!(reader.pool.long_read.available_permits(), 1);
    assert_eq!(reader.pool.scoped_threads.len(), 0);
    second.finish();
    blocker.rollback().await.unwrap();
}

async fn thread_behind_summary(
    state: &crate::AppState,
    owner: &AuthenticatedKey,
    thread: Uuid,
    other: Uuid,
) {
    let reader = &state.observation_db;
    let mut blocker = state.db.pool.begin().await.unwrap();
    sqlx::query("LOCK TABLE request_egress_attempts IN ACCESS EXCLUSIVE MODE")
        .execute(&mut *blocker)
        .await
        .unwrap();
    let mut first = std::pin::pin!(reader.request_egress_summary(0, 1));
    tokio::select! {
        _ = &mut first => panic!("egress must wait for the table lock"),
        _ = blocked_reader(&mut blocker, "request_egress_attempts") => {}
    }
    let ids = [thread.to_string()];
    let read = || reader.resolve_session_threads(owner.tenant_id, Some(owner.key_id), &ids, true);
    let other_ids = [other.to_string()];
    let read_other =
        || reader.resolve_session_threads(owner.tenant_id, Some(owner.key_id), &other_ids, true);
    let queued = |count| async move {
        while reader.pool.scoped_threads.len() != count {
            sleep(Duration::from_millis(10)).await;
        }
    };
    // A thread can time out while waiting, without cancelling the summary
    // or keeping a place in the queue ahead of its successor.
    let (expired, ()) = tokio::join!(read(), async {
        queued(1).await;
        advance_deadline(4501).await;
    });
    assert!(matches!(expired, Err(AppError::Overloaded)));
    assert_eq!(reader.pool.scoped_threads.len(), 0);
    let mut waiting = std::pin::pin!(read());
    tokio::select! {
        _ = &mut waiting => panic!("a summary must not reject the first thread"),
        _ = queued(1) => {}
    }
    // Drop only the second waiter. Its identity must be reusable while the
    // first thread is still registered behind the blocked summary.
    tokio::select! {
        _ = read_other() => panic!("a different thread must queue, not finish or be rejected"),
        _ = queued(2) => {}
    }
    assert_eq!(reader.pool.scoped_threads.len(), 1);
    let mut second = std::pin::pin!(read_other());
    tokio::select! {
        _ = &mut second => panic!("a cancelled thread must be able to queue again"),
        _ = queued(2) => {}
    }
    assert!(matches!(
        timeout(Duration::from_secs(1), read()).await.unwrap(),
        Err(AppError::Overloaded)
    ));
    assert_eq!(reader.pool.scoped_threads.len(), 2);
    assert_eq!(reader.pool.long_read.available_permits(), 0);
    // The summary owns one of two connections. Neither waiter may take the spare.
    timeout(
        Duration::from_secs(1),
        sqlx::query("SELECT 1").execute(&reader.pool),
    )
    .await
    .expect("distinct queued threads must leave the ordinary connection available")
    .unwrap();
    let filter = crate::db::StatsFilter {
        from_created_at: Some(0),
        to_created_at: Some(1),
        ..Default::default()
    };
    let mut later = std::pin::pin!(reader.model_request_counts(None, &filter));
    assert!(futures_util::poll!(later.as_mut()).is_pending());
    blocker.rollback().await.unwrap();
    first.await.unwrap();
    // Poll only the FIFO head: overtaking it would strand the sole permit
    // in a later future and keep the expected head from completing.
    let usage = waiting.await.unwrap();
    assert_eq!(
        usage["thread_usage"][0]["explicit_session_id"],
        json!(thread)
    );
    assert_eq!(usage["thread_usage"][0]["observed_requests"], 1);
    assert_eq!(reader.pool.scoped_threads.len(), 1);
    let usage = second.await.unwrap();
    assert_eq!(
        usage["thread_usage"][0]["explicit_session_id"],
        json!(other)
    );
    assert_eq!(usage["thread_usage"][0]["observed_requests"], 1);
    assert_eq!(reader.pool.scoped_threads.len(), 0);
    later.await.unwrap();
    assert_eq!(reader.pool.long_read.available_permits(), 1);
}

#[tokio::test]
async fn postgres_thread_usage_shared_deadline_and_real_http_cancellation() {
    let Ok(url) = std::env::var("MTC_TEST_POSTGRES_URL") else {
        return;
    };
    let fixture = crate::db::test_support::PostgresTestDatabase::create(&url).await;
    let mut state =
        crate::AppState::initialize(crate::config::Config::for_test(fixture.url().to_owned()))
            .await
            .unwrap();
    let (owner, token) = credential(&state, "snapshot").await;
    let db = &state.db;
    let thread = Uuid::now_v7();
    session(db, &owner, thread).await;
    let reader = db
        .clone()
        .with_auxiliary_pool_max_connections(2)
        .observation_reader();
    state.observation_db = std::sync::Arc::new(reader.clone());
    let app = crate::api::router(state.clone());
    let scope = json!({"explicit_session_ids":[thread]});
    let (status, actual) = post(&app, SELF_RESOLVE, &token, scope.clone()).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(actual["thread_usage"][0]["observed_requests"], 1);
    saturated_reads(&state, &token, owner.key_id, thread).await;
    checkout_and_execution_share_one_budget(&state, &token, thread).await;
    let other = Uuid::now_v7();
    session(db, &owner, other).await;
    timeout(
        Duration::from_secs(10),
        thread_behind_summary(&state, &owner, thread, other),
    )
    .await
    .expect("scoped thread must progress before the later summary");
    for reset in [true, false] {
        let mut blocker = db.pool.begin().await.unwrap();
        sqlx::query("LOCK TABLE conversation_observations IN ACCESS EXCLUSIVE MODE")
            .execute(&mut *blocker)
            .await
            .unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(crate::server::serve(
            listener,
            app.clone(),
            std::future::pending(),
        ));
        let socket = tokio::net::TcpStream::connect(address).await.unwrap();
        let (mut client, connection) = http2::client::handshake(socket).await.unwrap();
        let connection = tokio::spawn(connection);
        let request = Request::post(format!("http://{address}{SELF_RESOLVE}"))
            .header("authorization", format!("Bearer {token}"))
            .header("content-type", "application/json")
            .body(())
            .unwrap();
        let (response, mut stream) = client.send_request(request, false).unwrap();
        stream.send_data(scope.to_string().into(), true).unwrap();
        let pid = timeout(
            Duration::from_secs(3),
            blocked_reader(&mut blocker, "conversation_observations"),
        )
        .await
        .unwrap();
        assert_eq!(reader.pool.long_read.available_permits(), 0);
        assert_eq!(reader.pool.scoped_threads.len(), 1);
        let rejected = timeout(
            Duration::from_secs(1),
            reader.resolve_session_threads(
                owner.tenant_id,
                Some(owner.key_id),
                &[thread.to_string()],
                true,
            ),
        )
        .await
        .unwrap();
        assert!(matches!(rejected, Err(AppError::Overloaded)));
        assert_eq!(reader.pool.scoped_threads.len(), 1);
        timeout(
            Duration::from_secs(1),
            sqlx::query("SELECT 1").execute(&reader.pool),
        )
        .await
        .unwrap()
        .unwrap();
        if reset {
            stream.send_reset(http2::Reason::CANCEL);
        } else {
            connection.abort();
        }
        drop(response);
        timeout(Duration::from_secs(3), async {
            while reader.pool.long_read.available_permits() != 1
                || reader.pool.scoped_threads.len() != 0
                || sqlx::query_scalar::<_, bool>(
                    "SELECT EXISTS (SELECT 1 FROM pg_locks WHERE pid=$1)",
                )
                .bind(pid)
                .fetch_one(&mut *blocker)
                .await
                .unwrap()
            {
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("cancelled reader must exit before releasing the blocker");
        if reset {
            assert!(!connection.is_finished());
        }
        connection.abort();
        let _ = connection.await;
        blocker.rollback().await.unwrap();
        server.abort();
        let _ = server.await;
    }
    let (status, recovered) = post(&app, "/internal/v1/sessions/resolve", &state.config.service_token,
        json!({"tenant_external_id":"snapshot","key_id":owner.key_id,"explicit_session_ids":[thread],"usage_only":true})).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(recovered, actual);
    assert_eq!(reader.pool.scoped_threads.len(), 0);
    reader.close().await;
    db.close().await;
    fixture.cleanup().await;
}
