use std::{net::SocketAddr, sync::atomic::Ordering};

use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    time::{Duration, sleep, timeout},
};

const WAIT: Duration = Duration::from_secs(5);

async fn list(address: SocketAddr, token: &str, requests: bool, opt_in: bool) -> TcpStream {
    let (target, body) = if requests {
        (
            "POST /internal/v1/requests/query",
            r#"{"paged":true,"limit":100,"ast":{"conditions":[]}}"#,
        )
    } else {
        ("GET /internal/v1/upstreams?limit=100", "")
    };
    let metadata = if opt_in {
        "X-MTC-Cancel-On-Close: 1\r\n"
    } else {
        ""
    };
    let mut socket = TcpStream::connect(address).await.unwrap();
    socket.write_all(format!(
        "{target} HTTP/1.1\r\nHost: localhost\r\nSec-Fetch-Site: same-origin\r\n{metadata}Authorization: Bearer {token}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    ).as_bytes()).await.unwrap();
    socket
}

#[tokio::test]
async fn postgres_http1_browser_leave_closes_both_blocked_list_backends() {
    let Ok(url) = std::env::var("MTC_TEST_POSTGRES_URL") else {
        return;
    };
    let fixture = crate::db::test_support::PostgresTestDatabase::create(&url).await;
    let state =
        crate::AppState::initialize(crate::config::Config::for_test(fixture.url().to_owned()))
            .await
            .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(crate::server::serve(
        listener,
        crate::api::router(state.clone()),
        std::future::pending(),
    ));
    let pool = &state.db.pool;
    let token = &state.config.service_token;
    let mut blocker = pool.begin().await.unwrap();
    sqlx::query("LOCK TABLE ONLY session_archive_unlinked_requests, ONLY upstream_accounts IN ACCESS EXCLUSIVE MODE")
        .execute(&mut *blocker).await.unwrap();
    let requests = list(address, token, true, true).await;
    let upstreams = list(address, token, false, true).await;
    let pids = timeout(WAIT, async {
        loop {
            sqlx::query("SELECT pg_stat_clear_snapshot()")
                .execute(&mut *blocker).await.unwrap();
            let rows = sqlx::query_as::<_, (bool, i32)>(
                "SELECT l.relation='upstream_accounts'::regclass, a.pid
                 FROM pg_stat_activity a JOIN pg_locks l USING(pid)
                 WHERE a.datname=current_database() AND a.state='active' AND a.wait_event_type='Lock'
                   AND NOT l.granted AND l.mode='AccessShareLock' AND pg_backend_pid()=ANY(pg_blocking_pids(a.pid))
                   AND ((l.relation='session_archive_unlinked_requests'::regclass AND a.query LIKE '%operational_completed_at%financial_state%')
                     OR (l.relation='upstream_accounts'::regclass AND a.query LIKE '%WITH page AS MATERIALIZED%FROM upstream_accounts a%'))
                 ORDER BY 1",
            ).fetch_all(&mut *blocker).await.unwrap();
            if let [(false, requests), (true, upstreams)] = rows.as_slice() {
                assert_ne!(requests, upstreams);
                break (*requests, *upstreams);
            }
            sleep(Duration::from_millis(20)).await;
        }
    }).await.expect("both list statements must be blocked by this transaction");

    // A same-origin peer without the opt-in is still entitled to a response,
    // even with the same SQL, the same lock and FIN before the other two.
    let mut keep = list(address, token, false, false).await;
    let survivor = timeout(WAIT, async {
        loop {
            if let Some(pid) = sqlx::query_scalar::<_, i32>(
                "SELECT pid FROM pg_locks WHERE relation='upstream_accounts'::regclass
                 AND pid<>$1 AND mode='AccessShareLock' AND NOT granted
                 AND pg_backend_pid()=ANY(pg_blocking_pids(pid))",
            )
            .bind(pids.1)
            .fetch_optional(&mut *blocker)
            .await
            .unwrap()
            {
                break pid;
            }
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the half-close control must reach the same blocker");
    let before = pool.diagnostics().cancel_detached.load(Ordering::Relaxed);
    keep.shutdown().await.unwrap();
    drop((requests, upstreams));
    timeout(WAIT, async {
        loop {
            sqlx::query("SELECT pg_stat_clear_snapshot()")
                .execute(&mut *blocker)
                .await
                .unwrap();
            if sqlx::query_scalar::<_, bool>(
                "SELECT NOT EXISTS(SELECT 1 FROM pg_stat_activity WHERE pid IN ($1,$2))",
            )
            .bind(pids.0)
            .bind(pids.1)
            .fetch_one(&mut *blocker)
            .await
            .unwrap()
            {
                break;
            }
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("both original PG sessions must exit before unlock");
    assert_eq!(
        pool.diagnostics().cancel_detached.load(Ordering::Relaxed),
        before + 2
    );
    assert!(
        sqlx::query_scalar::<_, bool>("SELECT pg_backend_pid()=ANY(pg_blocking_pids($1))",)
            .bind(survivor)
            .fetch_one(&mut *blocker)
            .await
            .unwrap()
    );
    blocker.rollback().await.unwrap();

    // Read the original response and prove a fresh opted-in read still works.
    for mut peer in [keep, list(address, token, true, true).await] {
        let mut status = [0; 12];
        timeout(WAIT, peer.read_exact(&mut status))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(&status, b"HTTP/1.1 200");
    }
    server.abort();
    let _ = server.await;
    state.db.close().await;
    fixture.cleanup().await;
}
