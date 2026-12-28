use super::*;
use memeloop_token_center::{AppState, config::Config, generation};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use std::time::Duration;

#[tokio::test]
async fn dispatched_shutdown_is_durable_even_when_database_writes_are_blocked() {
    let (directory, database, key, upstream_id, price) = fixture().await;
    let database_url = format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("generation.db").display()
    );
    let pool = AnyPool::connect(&database_url).await.unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let requests = Arc::new(AtomicUsize::new(0));
    let observed = Arc::new(tokio::sync::Notify::new());
    let app = axum::Router::new().route(
        "/api/v3/contents/generations/tasks",
        axum::routing::post({
            let requests = requests.clone();
            let observed = observed.clone();
            move |_: axum::body::Bytes| {
                let requests = requests.clone();
                let observed = observed.clone();
                async move {
                    requests.fetch_add(1, Ordering::SeqCst);
                    observed.notify_one();
                    std::future::pending::<axum::Json<serde_json::Value>>().await
                }
            }
        }),
    );
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    sqlx::query("UPDATE upstream_accounts SET driver = 'volcengine-seedance', config_json = $1 WHERE id = $2")
        .bind(json!({"base_url": format!("http://{address}")}).to_string())
        .bind(upstream_id.to_string()).execute(&pool).await.unwrap();
    let mut config = Config::for_test(database_url.clone());
    config.key_pepper = String::from_utf8(PEPPER.to_vec()).unwrap();
    let state = AppState::initialize(config).await.unwrap();
    let reservation = reserve(&database, &key, &price).await;
    let mut create = input(&key, upstream_id, reservation.clone(), &price);
    create.driver = "volcengine-seedance".to_owned();
    let job = database.create_generation_job(create).await.unwrap();
    // An unreadable archive is a pre-dispatch failure. Once storage recovers
    // the same queued job must still be able to send exactly once.
    assert!(
        generation::process_one(&state, "archive-unavailable")
            .await
            .unwrap()
    );
    let queued = database
        .generation_job(key.key_id, job.job_id)
        .await
        .unwrap();
    assert_eq!(queued.status, "queued");
    assert!(queued.upstream_job_id.is_none());
    assert_eq!(requests.load(Ordering::SeqCst), 0);
    let request_object = state
        .archive
        .put_content(bytes::Bytes::from_static(b"{\"input\":{}}"))
        .await
        .unwrap();
    let ready = sqlx::query("UPDATE generation_jobs SET request_object = $1, next_attempt_at = 0 WHERE id = $2 AND submission_nonce IS NULL AND lease_owner IS NULL")
        .bind(request_object)
        .bind(job.job_id.to_string())
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(ready.rows_affected(), 1);
    let (stop, shutdown) = tokio::sync::watch::channel(false);
    let worker_state = state.clone();
    let worker = tokio::spawn(async move {
        generation::process_one_until_shutdown(&worker_state, "shutdown-provider-worker", shutdown)
            .await
    });
    tokio::time::timeout(Duration::from_secs(10), observed.notified())
        .await
        .unwrap();
    let guarded = database
        .generation_job(key.key_id, job.job_id)
        .await
        .unwrap();
    assert_eq!(guarded.status, "submitting");
    assert_eq!(
        guarded.error_code.as_deref(),
        Some("shutdown_delivery_unknown")
    );
    assert!(guarded.upstream_job_id.is_none());
    // No shutdown-time write is possible. The pre-dispatch commit is sufficient.
    let mut lock = pool.acquire().await.unwrap();
    sqlx::query("BEGIN IMMEDIATE")
        .execute(&mut *lock)
        .await
        .unwrap();
    stop.send(true).unwrap();
    assert!(
        !tokio::time::timeout(Duration::from_secs(2), worker)
            .await
            .unwrap()
            .unwrap()
            .unwrap()
    );
    sqlx::query("ROLLBACK").execute(&mut *lock).await.unwrap();
    drop(lock);
    // Even without a diagnostic code, an expired submitting attempt is
    // operator-reconcilable, never an invitation to send again or refund.
    sqlx::query("UPDATE generation_jobs SET error_code = NULL, lease_expires_at = 0, next_attempt_at = 0, created_at = 0 WHERE id = $1")
        .bind(job.job_id.to_string()).execute(&pool).await.unwrap();
    let tenant: String = sqlx::query_scalar("SELECT external_id FROM tenants WHERE id = $1")
        .bind(key.tenant_id.to_string())
        .fetch_one(&pool)
        .await
        .unwrap();
    let unresolved = database
        .list_generation_quarantine(&tenant, 1, None)
        .await
        .unwrap();
    assert_eq!(unresolved[0].job_id, job.job_id);
    let restarted = AppState::initialize({
        let mut config = Config::for_test(database_url);
        config.key_pepper = String::from_utf8(PEPPER.to_vec()).unwrap();
        config
    })
    .await
    .unwrap();
    assert!(
        !generation::process_one(&restarted, "restarted-worker")
            .await
            .unwrap()
    );
    assert!(
        database
            .cancel_generation_job(key.key_id, job.job_id)
            .await
            .is_err()
    );
    let row = sqlx::query("SELECT status, actual_micros FROM usage_reservations WHERE id = $1")
        .bind(reservation.id.to_string())
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(row.get::<String, _>("status"), "reserved");
    assert_eq!(row.get::<Option<i64>, _>("actual_micros"), None);
    assert_eq!(
        database.key_view(&key).await.unwrap().available_balance,
        "9.75"
    );
    assert_eq!(requests.load(Ordering::SeqCst), 1);
    server.abort();
    let _ = server.await;
}

#[tokio::test]
async fn only_the_dispatch_owner_and_nonce_can_clear_quarantine_with_an_ack() {
    let (_directory, database, key, upstream_id, price) = fixture().await;
    let reservation = reserve(&database, &key, &price).await;
    let job = database
        .create_generation_job(input(&key, upstream_id, reservation, &price))
        .await
        .unwrap();
    database
        .claim_generation_job("original")
        .await
        .unwrap()
        .unwrap();
    let nonce = Uuid::now_v7();
    assert!(
        database
            .mark_generation_submitting(job.job_id, "other", nonce)
            .await
            .is_err()
    );
    database
        .mark_generation_submitting(job.job_id, "original", nonce)
        .await
        .unwrap();
    let guarded = database
        .generation_job(key.key_id, job.job_id)
        .await
        .unwrap();
    assert_eq!(guarded.status, "submitting");
    assert_eq!(
        guarded.error_code.as_deref(),
        Some("shutdown_delivery_unknown")
    );
    assert!(
        database
            .reschedule_generation_job(job.job_id, "original", 500, Some("upstream_retry"))
            .await
            .is_err()
    );
    for (worker, submitted_nonce) in [("other", nonce), ("original", Uuid::now_v7())] {
        assert!(
            database
                .mark_generation_submitted(job.job_id, worker, submitted_nonce, "stale")
                .await
                .is_err()
        );
    }
    database
        .mark_generation_submitted(job.job_id, "original", nonce, "confirmed-provider-job")
        .await
        .unwrap();
    let acknowledged = database
        .generation_job(key.key_id, job.job_id)
        .await
        .unwrap();
    assert_eq!(acknowledged.status, "running");
    assert_eq!(acknowledged.error_code, None);
    assert_eq!(
        acknowledged.upstream_job_id.as_deref(),
        Some("confirmed-provider-job")
    );
    assert_eq!(
        database.key_view(&key).await.unwrap().available_balance,
        "9.75"
    );
}
