use std::sync::atomic::Ordering;

use axum::http::{Request, StatusCode};
use tokio::time::{Duration, sleep, timeout};

const WAIT: Duration = Duration::from_secs(3);
const MODELS: &str = "/internal/v1/stats/model-requests?from_created_at=0&to_created_at=8035200000";
const EGRESS: &str = "/internal/v1/requests/egress-summary?start=0&end=8035200000";

async fn advance(ms: u64) {
    tokio::time::pause();
    tokio::time::advance(Duration::from_millis(ms)).await;
    tokio::time::resume();
}

#[tokio::test]
async fn postgres_summary_reads_share_admission_and_cancel_on_reset_or_deadline() {
    let Ok(url) = std::env::var("MTC_TEST_POSTGRES_URL") else {
        return;
    };
    let fixture = crate::db::test_support::PostgresTestDatabase::create(&url).await;
    let mut state =
        crate::AppState::initialize(crate::config::Config::for_test(fixture.url().to_owned()))
            .await
            .unwrap();
    let reader = state
        .db
        .clone()
        .with_auxiliary_pool_max_connections(2)
        .observation_reader();
    state.observation_db = std::sync::Arc::new(reader.clone());
    let pool = &reader.pool;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(crate::server::serve(
        listener,
        crate::api::router(state.clone()),
        std::future::pending(),
    ));
    let socket = tokio::net::TcpStream::connect(address).await.unwrap();
    let (mut client, connection) = http2::client::handshake(socket).await.unwrap();
    let connection = tokio::spawn(connection);
    let request = |path: &str| {
        Request::get(format!("http://{address}{path}"))
            .header(
                "authorization",
                format!("Bearer {}", state.config.service_token),
            )
            .body(())
            .unwrap()
    };
    let mut blocker = state.db.pool.begin().await.unwrap();
    sqlx::query("LOCK TABLE request_stats_facts, request_egress_attempts IN ACCESS EXCLUSIVE MODE")
        .execute(&mut *blocker)
        .await
        .unwrap();
    for (path, table) in [
        (EGRESS, "request_egress_attempts"),
        (MODELS, "request_stats_facts"),
    ] {
        for reset in [true, false] {
            let mut selected = pool.acquire().await.unwrap();
            let spare = pool.acquire().await.unwrap();
            let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
                .fetch_one(&mut *selected)
                .await
                .unwrap();
            let (response, mut stream) = client.send_request(request(path), true).unwrap();
            timeout(WAIT, async {
                while pool.diagnostics().snapshot().0 != 1 {
                    sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("the handler must wait on the observation pool");
            if !reset {
                advance(8000).await;
            }
            // Release exactly one known observation backend. Neither another
            // session waiting for the same relation nor a preflight query
            // proves that this request has entered its streaming aggregate.
            selected.finish();
            let mut foreign = false;
            timeout(WAIT, async {
                loop {
                    let waiters = sqlx::query_scalar::<_, i32>(
                        "SELECT pid FROM pg_locks WHERE database=(SELECT oid FROM pg_database WHERE datname=current_database())
                         AND relation=$1::text::regclass AND NOT granted
                         AND pg_backend_pid() = ANY(pg_blocking_pids(pid))",
                    ).bind(table).fetch_all(&mut *blocker).await.unwrap();
                    foreign |= waiters.iter().any(|&other| other != pid);
                    if waiters.contains(&pid) {
                        break;
                    }
                    sleep(Duration::from_millis(10)).await;
                }
            }).await.unwrap_or_else(|_| panic!("missing observer lock: {table} reset={reset} pid={pid} foreign={foreign}"));
            sqlx::query("SELECT pg_stat_clear_snapshot()")
                .execute(&mut *blocker)
                .await
                .unwrap();
            let phase: String = sqlx::query_scalar(
                "SELECT CASE WHEN position('request_history_state' IN query) > 0 THEN 'mode'
                             WHEN position('AS recorded_attempts' IN query) > 0 THEN 'egress'
                             WHEN position('WITH native_window' IN query) > 0 THEN 'models'
                             ELSE 'other' END FROM pg_stat_activity WHERE pid=$1",
            )
            .bind(pid)
            .fetch_one(&mut *blocker)
            .await
            .unwrap();
            let streams = pool.diagnostics().direct_stream.load(Ordering::Relaxed);
            let permits = pool.long_read.available_permits();
            eprintln!(
                "summary lock table={table} reset={reset} pid={pid} phase={phase} foreign={foreign} streams={streams} permits={permits}"
            );
            assert_eq!(phase, if path == EGRESS { "egress" } else { "models" });
            assert_eq!(streams, 1);
            assert_eq!(permits, 0);
            spare.finish();
            timeout(WAIT, sqlx::query("SELECT 1").execute(pool))
                .await
                .unwrap()
                .unwrap();
            if reset {
                stream.send_reset(http2::Reason::CANCEL);
                drop(response);
            } else {
                // The first eight seconds were spent on checkout (before the
                // egress mode lookup). A fresh SELECT budget would still hang.
                advance(7100).await;
                let result = timeout(WAIT, response).await.unwrap().unwrap();
                assert_eq!(result.status(), StatusCode::SERVICE_UNAVAILABLE);
            }
            timeout(WAIT, async {
                while pool.long_read.available_permits() != 1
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
            .expect("the blocked backend must exit with the table lock still held");
            assert!(!connection.is_finished());
        }
    }
    blocker.rollback().await.unwrap();
    for path in [MODELS, EGRESS] {
        let (response, _stream) = client.send_request(request(path), true).unwrap();
        let result = timeout(WAIT, response).await.unwrap().unwrap();
        assert_eq!(result.status(), StatusCode::OK);
    }
    connection.abort();
    let _ = connection.await;
    server.abort();
    let _ = server.await;
    reader.close().await;
    state.db.close().await;
    fixture.cleanup().await;
}
