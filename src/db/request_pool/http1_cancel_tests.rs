use std::{net::SocketAddr, sync::atomic::Ordering};

use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    time::{Duration, sleep, timeout},
};

const WAIT: Duration = Duration::from_secs(5);

const REQUESTS: &str = "POST /internal/v1/requests/query";
const UPSTREAMS: &str = "GET /internal/v1/upstreams?limit=100";
const STATS: &str = "GET /self/v1/stats";

async fn read(address: SocketAddr, token: &str, target: &str, opt_in: bool) -> TcpStream {
    let body = if target == REQUESTS {
        r#"{"paged":true,"limit":100,"ast":{"conditions":[]}}"#
    } else {
        ""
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
    let issued = state
        .db
        .create_key(
            crate::db::CreateKeyInput {
                tenant_external_id: "stats-cancel".into(),
                principal_external_id: "socket".into(),
                alias: "socket".into(),
                currency: "USD".into(),
                policy: crate::model::KeyPolicy::default(),
                initial_balance: rust_decimal::Decimal::ZERO,
                idempotency_key: None,
            },
            state.config.key_pepper.as_bytes(),
        )
        .await
        .unwrap();
    let mut blocker = pool.begin().await.unwrap();
    sqlx::query("LOCK TABLE ONLY session_archive_unlinked_requests, ONLY upstream_accounts, ONLY request_stats_facts IN ACCESS EXCLUSIVE MODE")
        .execute(&mut *blocker).await.unwrap();
    let stats = read(address, &issued.key, STATS, true).await;
    let requests = read(address, token, REQUESTS, true).await;
    let upstreams = read(address, token, UPSTREAMS, true).await;
    let pids = timeout(WAIT, async {
        loop {
            sqlx::query("SELECT pg_stat_clear_snapshot()")
                .execute(&mut *blocker).await.unwrap();
            let rows = sqlx::query_as::<_, (i32, i32)>(
                "SELECT CASE l.relation WHEN 'session_archive_unlinked_requests'::regclass THEN 1
                                       WHEN 'upstream_accounts'::regclass THEN 2 ELSE 3 END, a.pid
                 FROM pg_stat_activity a JOIN pg_locks l USING(pid)
                 WHERE a.datname=current_database() AND a.state='active' AND a.wait_event_type='Lock'
                   AND NOT l.granted AND l.mode='AccessShareLock' AND pg_backend_pid()=ANY(pg_blocking_pids(a.pid))
                   AND ((l.relation='session_archive_unlinked_requests'::regclass AND a.query LIKE '%operational_completed_at%financial_state%')
                     OR (l.relation='upstream_accounts'::regclass AND a.query LIKE '%WITH page AS MATERIALIZED%FROM upstream_accounts a%')
                     OR (l.relation='request_stats_facts'::regclass AND a.query LIKE '%key_window AS MATERIALIZED%operational_candidates AS MATERIALIZED%'))
                 ORDER BY 1",
            ).fetch_all(&mut *blocker).await.unwrap();
            if let [(1, requests), (2, upstreams), (3, stats)] = rows.as_slice() {
                assert_ne!(requests, upstreams);
                break (*requests, *upstreams, *stats);
            }
            sleep(Duration::from_millis(20)).await;
        }
    }).await.expect("both lists and the portal aggregate must be blocked by this transaction");

    // A same-origin peer without the opt-in is still entitled to a response,
    // even with the same SQL, the same lock and FIN before the other peers.
    let mut keep = read(address, token, UPSTREAMS, false).await;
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
    let observer = state.observation_db.pool.diagnostics();
    let stats_before = observer.cancel_detached.load(Ordering::Relaxed);
    keep.shutdown().await.unwrap();
    drop((requests, upstreams, stats));
    timeout(WAIT, async {
        loop {
            sqlx::query("SELECT pg_stat_clear_snapshot()")
                .execute(&mut *blocker)
                .await
                .unwrap();
            if sqlx::query_scalar::<_, bool>(
                "SELECT NOT EXISTS(SELECT 1 FROM pg_stat_activity WHERE pid IN ($1,$2,$3))",
            )
            .bind(pids.0)
            .bind(pids.1)
            .bind(pids.2)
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
    .expect("all three original PG sessions must exit before unlock");
    assert_eq!(
        observer.cancel_detached.load(Ordering::Relaxed),
        stats_before + 1
    );
    assert_eq!(
        pool.diagnostics().cancel_detached.load(Ordering::Relaxed),
        before + 2
    );
    // An ingress may conceal the disconnect. With the peer still connected,
    // expire the existing summary budget rather than waiting for real time.
    let mut hidden = read(address, &issued.key, STATS, false).await;
    timeout(WAIT, async {
        while !sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS(SELECT 1 FROM pg_locks WHERE relation='request_stats_facts'::regclass
             AND NOT granted AND pg_backend_pid()=ANY(pg_blocking_pids(pid)))",
        )
        .fetch_one(&mut *blocker)
        .await
        .unwrap()
        {
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the connected peer must reach the statistics lock");
    tokio::time::pause();
    tokio::time::advance(Duration::from_millis(15_100)).await;
    tokio::time::resume();
    let mut status = [0; 12];
    timeout(WAIT, hidden.read_exact(&mut status))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(&status, b"HTTP/1.1 503");
    assert_eq!(
        observer.cancel_detached.load(Ordering::Relaxed),
        stats_before + 2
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
    for mut peer in [
        keep,
        read(address, token, REQUESTS, true).await,
        read(address, &issued.key, STATS, true).await,
    ] {
        let mut status = [0; 12];
        timeout(WAIT, peer.read_exact(&mut status))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(&status, b"HTTP/1.1 200");
    }
    server.abort();
    let _ = server.await;
    state.observation_db.close().await;
    state.db.close().await;
    fixture.cleanup().await;
}
