//! Isolated real-service acceptance for the exact incremental delivery loop.
use super::*;
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

async fn wait_for(mut predicate: impl AsyncFnMut() -> bool) {
    tokio::time::timeout(Duration::from_secs(45), async {
        while !predicate().await {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("bounded delivery condition");
}

async fn request_visible(database: &Database, tenant: Uuid, key: Uuid, request: Uuid) -> bool {
    let detail = database
        .logical_session_detail(
            tenant,
            key,
            &format!("unlinked:{key}"),
            crate::db::ConversationDetailFilter {
                limit: 100,
                before_created_at: None,
                before_request_id: None,
            },
        )
        .await
        .unwrap();
    detail
        .requests
        .iter()
        .any(|row| row.request.request_id == request)
}

fn start_delivery(
    database: Database,
    client: ClickHouse,
) -> (
    tokio::sync::oneshot::Sender<()>,
    tokio::task::JoinHandle<()>,
) {
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let task = tokio::spawn(async move {
        let source = database.history_delivery_pool();
        let lease = source.history_delivery_pool();
        crate::request_history::delivery::run_until(&source, &lease, &client, 1, stopped).await;
        lease.close().await;
        source.close().await;
    });
    (stop, task)
}

#[tokio::test]
#[ignore = "requires isolated GHA PostgreSQL and ClickHouse"]
async fn incremental_delivery_real_services_session_takeover_and_recovery() {
    let _ = tracing_subscriber::fmt()
        .with_test_writer()
        .with_max_level(tracing::Level::INFO)
        .try_init();
    let postgres = std::env::var("MTC_TEST_POSTGRES_URL").unwrap();
    let endpoint = std::env::var("MTC_TEST_CLICKHOUSE_URL").unwrap();
    let admin = sqlx::PgPool::connect(&postgres).await.unwrap();
    let schema = format!("delivery_{}", Uuid::now_v7().simple());
    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE SCHEMA {schema}")))
        .execute(&admin)
        .await
        .unwrap();
    let mut url = url::Url::parse(&postgres).unwrap();
    url.query_pairs_mut()
        .append_pair("options", &format!("-csearch_path={schema}"));
    let database = Database::connect(url.as_str()).await.unwrap();
    database.migrate().await.unwrap();
    database.history_start().await.unwrap();
    let client = ClickHouse::new(
        database
            .http_clients
            .handle(crate::http_settings::HttpPurpose::General),
        &endpoint,
        std::env::var("MTC_REQUEST_HISTORY_DATABASE").unwrap_or_else(|_| "default".into()),
        "default".into(),
        String::new(),
    )
    .unwrap();
    client.initialize().await.unwrap();
    // Only the isolated fixture installs its existing baseline/read protocol.
    let (_, baseline_request, _) = seed(&database).await;
    finish(&database, baseline_request).await;
    while !database.history_backfill_done().await.unwrap() {
        database.history_backfill_page(16).await.unwrap();
    }

    // Fixture-only installation of the existing reader before new work exists.
    crate::request_history::migration::drain(&database, &client, 16)
        .await
        .unwrap();
    prove_activation_baseline(&database, &client).await;
    let verification = crate::request_history::migration::verify(&database, &client)
        .await
        .unwrap();
    assert_eq!(verification["cutover_ready"], true);
    database.history_switch_watermark(&client).await.unwrap();

    let (key, request, credential) = seed(&database).await;
    let state = crate::AppState::initialize(crate::config::Config::for_test(url.to_string()))
        .await
        .unwrap();
    let app = crate::api::router(state);
    use tower::ServiceExt;
    finish(&database, request).await;
    let filter = crate::db::LogicalSessionListFilter {
        key_id: Some(key.key_id),
        limit: 100,
        ..Default::default()
    };
    let before = database
        .operator_recent_sessions("history-tenant", filter.clone())
        .await
        .unwrap();
    assert!(before.iter().all(|session| session.requests == 0));
    assert!(
        !request_visible(&database, key.tenant_id, key.key_id, request).await,
        "installed reader must not expose the undelivered request ID"
    );
    let pg: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM request_records WHERE id=$1")
        .bind(request.to_string())
        .fetch_one(&database.pool)
        .await
        .unwrap();
    assert_eq!(pg, 1);

    // An unavailable target must leave durable work intact while unrelated
    // PostgreSQL HTTP-facing projection queries remain available.
    let available = Arc::new(AtomicBool::new(false));
    let gate = available.clone();
    let forwarded = endpoint.clone();
    let proxy = axum::Router::new().fallback(axum::routing::any(
        move |query: axum::extract::RawQuery,
              headers: axum::http::HeaderMap,
              body: axum::body::Bytes| {
            let gate = gate.clone();
            let endpoint = forwarded.clone();
            async move {
                if !gate.load(Ordering::Acquire) {
                    return (axum::http::StatusCode::SERVICE_UNAVAILABLE, Vec::new());
                }
                let response = reqwest::Client::new()
                    .post(format!(
                        "{}?{}",
                        endpoint.trim_end_matches('/'),
                        query.0.unwrap_or_default()
                    ))
                    .header(
                        "X-ClickHouse-Database",
                        headers.get("X-ClickHouse-Database").unwrap().clone(),
                    )
                    .header(
                        axum::http::header::AUTHORIZATION,
                        headers
                            .get(axum::http::header::AUTHORIZATION)
                            .unwrap()
                            .clone(),
                    )
                    .body(body)
                    .send()
                    .await
                    .unwrap();
                (response.status(), response.bytes().await.unwrap().to_vec())
            }
        },
    ));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let proxy_endpoint = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        axum::serve(listener, proxy).await.unwrap();
    });
    let gated = ClickHouse::new(
        database
            .http_clients
            .handle(crate::http_settings::HttpPurpose::General),
        &proxy_endpoint,
        std::env::var("MTC_REQUEST_HISTORY_DATABASE").unwrap_or_else(|_| "default".into()),
        "default".into(),
        String::new(),
    )
    .unwrap();
    let owner = Uuid::now_v7();
    let fence = database.history_fence_delivery(owner).await.unwrap();
    let (newer_key, newer_request, _) = seed(&database).await;
    finish(&database, newer_request).await;
    let newer_revision: i64 =
        sqlx::query_scalar("SELECT MIN(revision) FROM request_history_export WHERE request_id=$1")
            .bind(newer_request.to_string())
            .fetch_one(&database.pool)
            .await
            .unwrap();
    assert!(newer_revision > fence["ceiling"].as_i64().unwrap());
    let pending = database.history_pending_count().await.unwrap();
    let gated_identity = gated.clone();
    let (stop, task) = start_delivery(database.clone(), gated);
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert_eq!(database.history_pending_count().await.unwrap(), pending);
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM request_records WHERE id=$1")
            .bind(request.to_string())
            .fetch_one(&database.pool)
            .await
            .unwrap(),
        1
    );
    // Liveness remains a real HTTP success while the target is unavailable;
    // the authenticated reader also completes (it still sees the old target).
    for path in ["/livez", "/self/v1/requests"] {
        let response = tokio::time::timeout(
            Duration::from_secs(10),
            app.clone().oneshot(
                axum::http::Request::builder()
                    .uri(path)
                    .header("authorization", format!("Bearer {credential}"))
                    .body(axum::body::Body::empty())
                    .unwrap(),
            ),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(response.status(), axum::http::StatusCode::OK);
    }
    eprintln!("delivery acceptance: recover target and await exact request {request}");
    available.store(true, Ordering::Release);
    assert_eq!(
        gated_identity.target_identity().await.unwrap(),
        client.target_identity().await.unwrap(),
        "recovered fault proxy must retain the installed database and target authority"
    );
    wait_for(async || request_visible(&database, key.tenant_id, key.key_id, request).await).await;
    assert!(
        !request_visible(
            &database,
            newer_key.tenant_id,
            newer_key.key_id,
            newer_request
        )
        .await,
        "above-ceiling request ID must remain invisible"
    );
    assert!(
        database.history_pending_count().await.unwrap() > 0,
        "ceiling must preserve newer and unrelated queued work"
    );
    let still_queued: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM request_history_export WHERE revision=$1")
            .bind(newer_revision)
            .fetch_one(&database.pool)
            .await
            .unwrap();
    assert_eq!(
        still_queued, 1,
        "specific above-ceiling revision must remain queued"
    );
    let detail = database
        .logical_session_detail(
            key.tenant_id,
            key.key_id,
            &format!("unlinked:{}", key.key_id),
            crate::db::ConversationDetailFilter {
                limit: 100,
                before_created_at: None,
                before_request_id: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(detail.requests.len(), 1);
    assert!(
        database
            .operator_recent_sessions("foreign-tenant", filter.clone())
            .await
            .unwrap()
            .is_empty()
    );
    stop.send(()).unwrap();
    task.await.unwrap();
    database
        .history_resume_delivery(owner, fence["epoch"].as_i64().unwrap())
        .await
        .unwrap();

    // Force ACK failure *after* real ClickHouse append, then interrupt and
    // restart the exact loop. The immutable outbox must survive and FINAL
    // readers must expose one request despite replayed inserts.
    sqlx::query("CREATE FUNCTION delivery_reject_ack() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'fixture_ack_interruption'; END $$").execute(&database.pool).await.unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE TRIGGER delivery_reject_ack BEFORE DELETE ON request_history_immutable_outbox FOR EACH ROW WHEN (OLD.request_id='{}') EXECUTE FUNCTION delivery_reject_ack()", newer_request))).execute(&database.pool).await.unwrap();
    eprintln!(
        "delivery acceptance: inject exact ACK failure and await newer request {newer_request}"
    );
    let (stop, task) = start_delivery(database.clone(), client.clone());
    let newer_filter = crate::db::LogicalSessionListFilter {
        key_id: Some(newer_key.key_id),
        limit: 100,
        ..Default::default()
    };
    wait_for(async || {
        request_visible(
            &database,
            newer_key.tenant_id,
            newer_key.key_id,
            newer_request,
        )
        .await
    })
    .await;
    stop.send(()).unwrap();
    task.await.unwrap();
    assert!(database.history_pending_count().await.unwrap() > 0);
    let newer_unacked: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM request_history_immutable_outbox WHERE request_id=$1",
    )
    .bind(newer_request.to_string())
    .fetch_one(&database.pool)
    .await
    .unwrap();
    assert!(
        newer_unacked > 0,
        "interrupted exact request remains unacknowledged"
    );
    sqlx::query("DROP TRIGGER delivery_reject_ack ON request_history_immutable_outbox")
        .execute(&database.pool)
        .await
        .unwrap();
    eprintln!("delivery acceptance: restart and await durable queue ACK");
    let (stop, task) = start_delivery(database.clone(), client);
    wait_for(async || database.history_pending_count().await.unwrap() == 0).await;
    stop.send(()).unwrap();
    task.await.unwrap();
    let sessions = database
        .operator_recent_sessions("history-tenant", filter)
        .await
        .unwrap();
    assert_eq!(sessions.len(), 1);
    assert_eq!(sessions[0].requests, 1);
    let newer_sessions = database
        .operator_recent_sessions("history-tenant", newer_filter)
        .await
        .unwrap();
    assert_eq!(newer_sessions.len(), 1);
    assert_eq!(newer_sessions[0].requests, 1);
    let newer_detail = database
        .logical_session_detail(
            newer_key.tenant_id,
            newer_key.key_id,
            &format!("unlinked:{}", newer_key.key_id),
            crate::db::ConversationDetailFilter {
                limit: 100,
                before_created_at: None,
                before_request_id: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(newer_detail.requests.len(), 1);
    assert_eq!(newer_detail.requests[0].request.request_id, newer_request);
    let newer_acked: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM request_history_immutable_outbox WHERE request_id=$1",
    )
    .bind(newer_request.to_string())
    .fetch_one(&database.pool)
    .await
    .unwrap();
    assert_eq!(newer_acked, 0);
    server.abort();
    database.close().await;
    sqlx::query(sqlx::AssertSqlSafe(format!("DROP SCHEMA {schema} CASCADE")))
        .execute(&admin)
        .await
        .unwrap();
}

#[tokio::test]
#[ignore = "requires GHA PostgreSQL"]
async fn incremental_delivery_real_services_connection_limits() {
    let source = Database::connect_with_max(&std::env::var("MTC_TEST_POSTGRES_URL").unwrap(), 1)
        .await
        .unwrap()
        .history_delivery_pool();
    let lease = source.history_delivery_pool();
    let ordinary = Database::connect_with_max(&std::env::var("MTC_TEST_POSTGRES_URL").unwrap(), 1)
        .await
        .unwrap();
    assert_eq!(
        sqlx::query_scalar::<_, String>("SHOW statement_timeout")
            .fetch_one(&ordinary.pool)
            .await
            .unwrap(),
        "0"
    );
    for pool in [&source.pool, &lease.pool] {
        assert_eq!(
            sqlx::query_scalar::<_, String>("SHOW statement_timeout")
                .fetch_one(pool)
                .await
                .unwrap(),
            "15s"
        );
        assert_eq!(
            sqlx::query_scalar::<_, String>("SHOW lock_timeout")
                .fetch_one(pool)
                .await
                .unwrap(),
            "1s"
        );
        assert!(pool.size() <= 1);
        pool.acquire().await.unwrap().close().await.unwrap();
        assert_eq!(
            sqlx::query_scalar::<_, String>("SHOW statement_timeout")
                .fetch_one(pool)
                .await
                .unwrap(),
            "15s",
            "replacement socket keeps bounded timeout"
        );
        assert_eq!(
            sqlx::query_scalar::<_, String>("SHOW lock_timeout")
                .fetch_one(pool)
                .await
                .unwrap(),
            "1s"
        );
    }
    let mut held = source.pool.begin().await.unwrap();
    sqlx::query("SELECT pg_advisory_xact_lock(11901190)")
        .execute(&mut *held)
        .await
        .unwrap();
    let started = std::time::Instant::now();
    assert!(
        sqlx::query("SELECT pg_advisory_xact_lock(11901190)")
            .execute(&lease.pool)
            .await
            .is_err()
    );
    assert!(started.elapsed() < Duration::from_secs(5));
    held.rollback().await.unwrap();
    ordinary.close().await;
    lease.close().await;
    source.close().await;
}
