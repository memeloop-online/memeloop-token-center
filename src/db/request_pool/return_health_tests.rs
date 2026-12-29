use super::*;
use std::time::Duration;
struct RelayGuard(tokio::task::JoinHandle<()>);
impl Drop for RelayGuard {
    fn drop(&mut self) {
        self.0.abort();
    }
}

enum RelayCase {
    Return,
    Begin,
    Handoff,
    Close,
}

pub(super) async fn postgres_return_health_timeout_releases_slot(url: &str) {
    run_return_health_case(url, RelayCase::Return).await;
    run_return_health_case(url, RelayCase::Begin).await;
    run_return_health_case(url, RelayCase::Handoff).await;
    run_return_health_case(url, RelayCase::Close).await;
}

async fn await_disposal(pool: &RequestPool, phase: &str) {
    // Dropping a PoolConnection schedules maintenance. Its close/health
    // budget and a subsequent connection's setup budget are independent.
    tokio::time::timeout(Duration::from_secs(5), async {
        while pool.size() != 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{phase}: old slot was not released before replacement checkout"));
    assert_eq!(pool.active_transactions(), 0, "{phase}");
}

async fn check_cancelled_handoff(
    url: &str,
    relay: &str,
    gate: &tokio::sync::watch::Sender<bool>,
    blocked: &tokio::sync::Notify,
) {
    let db = crate::db::Database::connect_with_max(relay, 1)
        .await
        .unwrap();
    let pool = &db.pool;
    let observer = AnyPoolOptions::new()
        .max_connections(1)
        .connect(url)
        .await
        .unwrap();
    let mut connection = pool.acquire().await.unwrap();
    let pid = sqlx::query_scalar::<_, i32>("SELECT pg_backend_pid()")
        .fetch_all(&mut *connection)
        .await
        .unwrap()[0];
    let returned = pool.diagnostics().snapshot().4;
    let mut slot = None;
    gate.send(true).unwrap();
    {
        let mut begin = Box::pin(
            db.begin_write_for_handoff(Some(db.completed_read(connection)), Some(&mut slot)),
        );
        tokio::select! {
            _ = blocked.notified() => {},
            _ = &mut begin => panic!("handoff completed before BEGIN reached the relay gate"),
            _ = tokio::time::sleep(Duration::from_secs(5)) => panic!("missing BEGIN response"),
        }
        assert_eq!(pool.active_transactions(), 0);
        tokio::time::timeout(Duration::from_secs(5), async {
            while !sqlx::query_scalar::<_, bool>(
                "SELECT EXISTS(SELECT 1 FROM pg_stat_activity
                 WHERE pid=$1 AND state='idle in transaction' AND query='BEGIN')",
            )
            .bind(pid)
            .fetch_one(&observer)
            .await
            .unwrap()
            {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the server accepted BEGIN before cancellation");
    }
    // Resume transport immediately, so a return-health timeout cannot mask reuse.
    gate.send(false).unwrap();
    assert!(slot.is_none(), "an unconfirmed checkout must not escape");
    await_disposal(pool, "cancelled handoff BEGIN").await;
    assert_eq!(pool.diagnostics().snapshot().4, returned);
    tokio::time::timeout(Duration::from_secs(5), async {
        while sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE pid=$1)",
        )
        .bind(pid)
        .fetch_one(&observer)
        .await
        .unwrap()
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("cancelled backend must exit");
    check_confirmed_handoff(&db, pid).await;
    observer.close().await;
    db.close().await;
}

async fn check_confirmed_handoff(db: &crate::db::Database, cancelled_pid: i32) {
    let pool = &db.pool;
    let mut slot = None;
    let mut tx = db
        .begin_write_for_handoff(None, Some(&mut slot))
        .await
        .unwrap();
    assert_eq!(pool.active_transactions(), 1);
    let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *tx)
        .await
        .unwrap();
    assert_ne!(pid, cancelled_pid);
    tx.commit().await.unwrap();
    assert_eq!(pool.active_transactions(), 0);
    assert!(slot.is_some());
    drop(slot.take());

    let mut connection = pool.acquire().await.unwrap();
    let reused: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *connection)
        .await
        .unwrap();
    assert_eq!(reused, pid, "a confirmed handoff can return normally");
    connection.close_on_drop();
    let tx = db
        .begin_write_for_handoff(Some(db.completed_read(connection)), Some(&mut slot))
        .await
        .unwrap();
    assert_eq!(pool.active_transactions(), 1);
    tx.rollback().await.unwrap();
    assert_eq!(pool.active_transactions(), 0);
    assert!(slot.is_some());
    drop(slot.take());
    await_disposal(pool, "handoff preserves explicit close-on-drop").await;

    let tx = db
        .begin_write_for_handoff(None, Some(&mut slot))
        .await
        .unwrap();
    assert_eq!(pool.active_transactions(), 1);
    drop(tx);
    assert_eq!(pool.active_transactions(), 0);
    assert!(slot.is_some());
}

async fn run_return_health_case(url: &str, case: RelayCase) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let cancel_begin = matches!(case, RelayCase::Begin);
    let block_close = matches!(case, RelayCase::Close);
    let mut endpoint = url::Url::parse(url).unwrap();
    let host = endpoint.host_str().unwrap().to_owned();
    let port = endpoint.port().unwrap_or(5432);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let relay_port = listener.local_addr().unwrap().port();
    let (gate, paused) = tokio::sync::watch::channel(false);
    let blocked = Arc::new(tokio::sync::Notify::new());
    let relay_blocked = blocked.clone();
    let relay = RelayGuard(tokio::spawn(async move {
        let mut first = true;
        let mut connections = tokio::task::JoinSet::new();
        loop {
            let (client, _) = listener.accept().await.unwrap();
            let gate_this_connection = first;
            first = false;
            let host = host.clone();
            let mut paused = paused.clone();
            let relay_blocked = relay_blocked.clone();
            connections.spawn(async move {
                let server = tokio::net::TcpStream::connect((host.as_str(), port))
                    .await
                    .unwrap();
                let (mut client_read, mut client_write) = client.into_split();
                let (mut server_read, mut server_write) = server.into_split();
                let mut upstream_paused = paused.clone();
                let upstream = async {
                    let mut bytes = vec![0; 65536];
                    loop {
                        let n = match client_read.read(&mut bytes).await {
                            Ok(0) | Err(_) => return,
                            Ok(n) => n,
                        };
                        loop {
                            let waiting = block_close
                                && gate_this_connection
                                && *upstream_paused.borrow_and_update();
                            if !waiting {
                                break;
                            }
                            relay_blocked.notify_one();
                            if upstream_paused.changed().await.is_err() {
                                return;
                            }
                        }
                        if server_write.write_all(&bytes[..n]).await.is_err() {
                            return;
                        }
                    }
                };
                let downstream = async {
                    let mut buffer = vec![0; 65536];
                    loop {
                        let count = match server_read.read(&mut buffer).await {
                            Ok(0) | Err(_) => return,
                            Ok(count) => count,
                        };
                        loop {
                            let is_paused =
                                !block_close && gate_this_connection && *paused.borrow_and_update();
                            if !is_paused {
                                break;
                            }
                            relay_blocked.notify_one();
                            if paused.changed().await.is_err() {
                                return;
                            }
                        }
                        if client_write.write_all(&buffer[..count]).await.is_err() {
                            return;
                        }
                    }
                };
                tokio::pin!(upstream, downstream);
                tokio::select! { _ = &mut upstream => {}, _ = &mut downstream => {} }
            });
        }
    }));
    endpoint.set_host(Some("127.0.0.1")).unwrap();
    endpoint.set_port(Some(relay_port)).unwrap();
    if matches!(case, RelayCase::Handoff) {
        check_cancelled_handoff(url, endpoint.as_str(), &gate, &blocked).await;
        return;
    }
    let pool = RequestPool::from(
        AnyPoolOptions::new()
            .max_connections(1)
            .acquire_timeout(Duration::from_millis(150))
            .connect(endpoint.as_str())
            .await
            .unwrap(),
    );
    let mut connection = pool.acquire().await.unwrap();
    let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *connection)
        .await
        .unwrap();
    gate.send(true).unwrap();
    if block_close {
        let query_text = format!("SELECT 1 /*{}*/", "x".repeat(32 * 1024 * 1024));
        let mut sending =
            Box::pin(sqlx::raw_sql(sqlx::AssertSqlSafe(query_text)).execute(&mut *connection));
        tokio::select! {
            _ = blocked.notified() => {},
            result = &mut sending => panic!("large query completed before relay gate: {result:?}"),
        }
        assert!(
            tokio::time::timeout(Duration::from_millis(50), sending.as_mut())
                .await
                .is_err(),
            "client write is blocked behind the real transport gate"
        );
        drop(sending);
        let closing = connection.into_pool().close();
        let result = tokio::time::timeout(Duration::from_secs(5), closing)
            .await
            .expect("close health budget releases a blocked socket");
        assert!(matches!(result, Err(sqlx::Error::Protocol(_))));
        assert_eq!(pool.size(), 0);
        gate.send(false).unwrap();
        pool.close().await;
        drop(relay);
        return;
    }
    let pending_begin = if cancel_begin {
        Some(tokio::spawn(async move {
            Transaction::begin(connection.into_pool(), None).await
        }))
    } else {
        connection.finish();
        None
    };
    tokio::time::timeout(Duration::from_secs(5), blocked.notified())
        .await
        .expect("real PostgreSQL ping response reached the relay gate");
    if let Some(pending) = pending_begin {
        pending.abort();
        assert!(pending.await.unwrap_err().is_cancelled());
    } else {
        assert_eq!(pool.diagnostics.direct_owned.load(Ordering::Relaxed), 0);
        assert_eq!(pool.diagnostics.return_requested.load(Ordering::Relaxed), 1);
        assert_eq!(pool.size(), 1);
        assert_eq!(pool.num_idle(), 0);
    }
    eprintln!("return-health phase=await-old-slot-release cancel_begin={cancel_begin}");
    await_disposal(&pool, "stalled return or cancelled BEGIN").await;
    gate.send(false).unwrap();
    eprintln!("return-health phase=replacement-checkout cancel_begin={cancel_begin}");
    let mut reused = tokio::time::timeout(Duration::from_secs(5), pool.acquire())
        .await
        .expect("replacement checkout stays within the outer health budget")
        .expect("replacement checkout succeeds with the original 150ms acquisition budget");
    eprintln!("return-health phase=replacement-acquired cancel_begin={cancel_begin}");
    let reused_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *reused)
        .await
        .unwrap();
    assert_ne!(
        reused_pid, pid,
        "a fresh backend replaces the stalled returned connection"
    );
    let status: String =
        sqlx::query_scalar("SELECT state FROM pg_stat_activity WHERE pid = pg_backend_pid()")
            .fetch_one(&mut *reused)
            .await
            .unwrap();
    assert_eq!(
        status, "active",
        "replacement is outside the cancelled BEGIN transaction"
    );
    let same_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *reused)
        .await
        .unwrap();
    assert_eq!(same_pid, reused_pid);
    reused.finish();
    let mut healthy = pool.acquire().await.unwrap();
    let healthy_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *healthy)
        .await
        .unwrap();
    assert_eq!(
        healthy_pid, reused_pid,
        "healthy maintenance preserves backend reuse"
    );
    healthy.finish();
    if cancel_begin {
        let mut transaction = pool.begin().await.unwrap();
        assert_eq!(pool.active_transactions(), 1);
        let transaction_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *transaction)
            .await
            .unwrap();
        assert_eq!(transaction_pid, reused_pid);
        transaction.commit().await.unwrap();
        assert_eq!(pool.active_transactions(), 0);
        let mut normal = pool.acquire().await.unwrap();
        let normal_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *normal)
            .await
            .unwrap();
        assert_eq!(normal_pid, reused_pid, "confirmed BEGIN keeps normal reuse");
        {
            let borrowed = sqlx::Connection::begin(&mut *normal).await.unwrap();
            assert_eq!(
                pool.active_transactions(),
                0,
                "borrowed transactions do not inflate pooled ownership"
            );
            borrowed.rollback().await.unwrap();
        }
        normal.close_on_drop();
        let mut marked = Transaction::begin(normal.into_pool(), None).await.unwrap();
        sqlx::query("SELECT 1").execute(&mut *marked).await.unwrap();
        marked.commit().await.unwrap();
        await_disposal(&pool, "committed BEGIN with explicit close-on-drop").await;
        let mut replacement = pool
            .acquire()
            .await
            .expect("fresh checkout after explicit close must meet the original 150ms budget");
        let marked_replacement: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *replacement)
            .await
            .unwrap();
        assert_ne!(
            marked_replacement, normal_pid,
            "successful BEGIN preserves caller close-on-drop"
        );
        let old_exists: bool =
            sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE pid=$1)")
                .bind(pid)
                .fetch_one(&mut *replacement)
                .await
                .unwrap();
        assert!(!old_exists, "cancelled BEGIN backend exited");
        replacement.finish();
    }
    pool.close().await;
    drop(relay);
}
