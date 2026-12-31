use std::{any::Any, fmt, panic::AssertUnwindSafe, str::FromStr, sync::Arc, time::Duration};

use cucumber::{World, given, then, when};
use futures_util::{FutureExt, StreamExt};
use memeloop_token_center::{
    AppState, api,
    archive_staging::{
        ArchiveStagingIntentDigest, ArchiveStagingKey, ArchiveStagingLeaseOwner,
        ArchiveStagingOwner, ArchiveStagingPurpose, BeginArchiveStagingInput,
        BeginArchiveStagingResult,
    },
    config::Config,
    crypto,
    model::{ArchivedGenerationAsset, GenerationStagedAssets},
    worker,
};
use reqwest::{Client, Method, StatusCode};
use serde_json::{Value, json};
use sqlx::{AnyConnection, AnyPool, Connection, Row};
use tempfile::TempDir;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::{Mutex, watch},
    task::JoinHandle,
};
use uuid::Uuid;
use wiremock::{
    Mock, MockServer, ResponseTemplate,
    matchers::{body_partial_json, header, header_exists, method, path, query_param},
};

#[path = "steps/cloud_entitlements.rs"]
mod cloud_entitlements;
#[path = "steps/logical_sessions.rs"]
mod logical_sessions;
#[path = "steps/security_acceptance.rs"]
mod security_acceptance;
#[path = "steps/storage_recovery.rs"]
mod storage_recovery;
#[path = "steps/storage_recovery_legacy.rs"]
mod storage_recovery_legacy;
#[path = "steps/storage_recovery_scheduler.rs"]
mod storage_recovery_scheduler;
#[path = "steps/tkmarket_seedance.rs"]
mod tkmarket_seedance;
#[path = "steps/wasu_wan.rs"]
mod wasu_wan;

#[derive(World)]
struct TokenCenterWorld {
    recovery: Option<storage_recovery::RecoveryState>,
    client: Client,
    service_url: String,
    state: Option<AppState>,
    mock: Option<MockServer>,
    asset_mock: Option<MockServer>,
    temp_dir: Option<TempDir>,
    server_task: Option<JoinHandle<()>>,
    worker_shutdown: Option<watch::Sender<bool>>,
    worker_task: Option<JoinHandle<()>>,
    current_key: String,
    old_key: String,
    stable_key_id: Option<Uuid>,
    full_context_request_ids: Vec<Uuid>,
    full_context_scenario: bool,
    stable_account_id: Option<Uuid>,
    oauth_upstream_id: Option<Uuid>,
    oauth_generation: i64,
    cursor_session_token: String,
    cursor_login_url: String,
    cursor_account_id: Option<Uuid>,
    cursor_generation: i64,
    cursor_updated_at: i64,
    cursor_mock_origin: String,
    cursor_proxy_url: String,
    cursor_proxy_hosts: Arc<Mutex<Vec<String>>>,
    cursor_proxy_task: Option<JoinHandle<()>>,
    current_service_token: String,
    old_service_token: String,
    stable_service_id: Option<Uuid>,
    generation_job_id: Option<Uuid>,
    synchronous_request_id: Option<Uuid>,
    provider_asset_expires_at: Arc<std::sync::OnceLock<i64>>,
    image_route_id: Option<Uuid>,
    image_route_updated_at: i64,
    matrix_global_service_token: String,
    matrix_scoped_service_token: String,
    matrix_first_key: String,
    matrix_second_key: String,
    matrix_first_request_id: Option<Uuid>,
    matrix_second_request_id: Option<Uuid>,
    expected_policy: Value,
    expected_balance: String,
    status: Option<StatusCode>,
    response_retry_after: Option<String>,
    response: Value,
    synchronous_response_body: Vec<u8>,
    synchronous_response_content_length: Option<usize>,
    provider_asset_reads_repeatable: bool,
    provider_asset_repeatability_declared: bool,
}

impl Default for TokenCenterWorld {
    fn default() -> Self {
        Self {
            recovery: None,
            client: Client::new(),
            service_url: String::new(),
            state: None,
            mock: None,
            asset_mock: None,
            temp_dir: None,
            server_task: None,
            worker_shutdown: None,
            worker_task: None,
            current_key: String::new(),
            old_key: String::new(),
            stable_key_id: None,
            full_context_request_ids: Vec::new(),
            full_context_scenario: false,
            stable_account_id: None,
            oauth_upstream_id: None,
            oauth_generation: 0,
            cursor_session_token: String::new(),
            cursor_login_url: String::new(),
            cursor_account_id: None,
            cursor_generation: 0,
            cursor_updated_at: 0,
            cursor_mock_origin: String::new(),
            cursor_proxy_url: String::new(),
            cursor_proxy_hosts: Arc::new(Mutex::new(Vec::new())),
            cursor_proxy_task: None,
            current_service_token: String::new(),
            old_service_token: String::new(),
            stable_service_id: None,
            generation_job_id: None,
            synchronous_request_id: None,
            provider_asset_expires_at: Arc::default(),
            image_route_id: None,
            image_route_updated_at: 0,
            matrix_global_service_token: String::new(),
            matrix_scoped_service_token: String::new(),
            matrix_first_key: String::new(),
            matrix_second_key: String::new(),
            matrix_first_request_id: None,
            matrix_second_request_id: None,
            expected_policy: Value::Null,
            expected_balance: String::new(),
            status: None,
            response_retry_after: None,
            response: Value::Null,
            synchronous_response_body: Vec::new(),
            synchronous_response_content_length: None,
            provider_asset_reads_repeatable: true,
            provider_asset_repeatability_declared: true,
        }
    }
}

impl fmt::Debug for TokenCenterWorld {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("TokenCenterWorld")
            .field("service_url", &self.service_url)
            .field("stable_key_id", &self.stable_key_id)
            .field("status", &self.status)
            .field("response", &self.response)
            .finish()
    }
}

impl Drop for TokenCenterWorld {
    fn drop(&mut self) {
        if let Some(task) = self.server_task.take() {
            task.abort();
        }
        if let Some(shutdown) = self.worker_shutdown.take() {
            let _ = shutdown.send(true);
        }
        if let Some(task) = self.worker_task.take() {
            task.abort();
        }
        if let Some(task) = self.cursor_proxy_task.take() {
            task.abort();
        }
    }
}

async fn spawn_cursor_socks5h_proxy(
    target: std::net::SocketAddr,
) -> (String, String, Arc<Mutex<Vec<String>>>, JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let proxy_address = listener.local_addr().unwrap();
    // A direct connection to the advertised port cannot reach the mock server.
    // Successful HTTP operations therefore prove proxy use even with pooling.
    let direct = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let target_port = direct.local_addr().unwrap().port();
    let requested_hosts = Arc::new(Mutex::new(Vec::new()));
    let recorded = requested_hosts.clone();
    let task = tokio::spawn(async move {
        loop {
            let (mut client, _) = tokio::select! {
                connection = listener.accept() => match connection {
                    Ok(connection) => connection,
                    Err(_) => return,
                },
                connection = direct.accept() => {
                    drop(connection);
                    recorded.lock().await.push("direct-bypass".to_owned());
                    continue;
                }
            };
            let recorded = recorded.clone();
            tokio::spawn(async move {
                let mut greeting = [0_u8; 2];
                client.read_exact(&mut greeting).await.unwrap();
                assert_eq!(greeting[0], 5);
                let mut methods = vec![0_u8; usize::from(greeting[1])];
                client.read_exact(&mut methods).await.unwrap();
                assert!(methods.contains(&0));
                client.write_all(&[5, 0]).await.unwrap();

                let mut request = [0_u8; 4];
                client.read_exact(&mut request).await.unwrap();
                assert_eq!(&request, &[5, 1, 0, 3]);
                let mut hostname_length = [0_u8; 1];
                client.read_exact(&mut hostname_length).await.unwrap();
                let mut hostname = vec![0_u8; usize::from(hostname_length[0])];
                client.read_exact(&mut hostname).await.unwrap();
                let hostname = String::from_utf8(hostname).unwrap();
                let mut port = [0_u8; 2];
                client.read_exact(&mut port).await.unwrap();
                assert_eq!(u16::from_be_bytes(port), target_port);
                recorded.lock().await.push(hostname);

                let mut upstream = TcpStream::connect(target).await.unwrap();
                client
                    .write_all(&[5, 0, 0, 1, 0, 0, 0, 0, 0, 0])
                    .await
                    .unwrap();
                tokio::io::copy_bidirectional(&mut client, &mut upstream)
                    .await
                    .unwrap();
            });
        }
    });
    (
        format!("socks5h://{proxy_address}"),
        format!("http://localhost:{target_port}"),
        requested_hosts,
        task,
    )
}

fn spawn_test_worker(state: AppState) -> (watch::Sender<bool>, JoinHandle<()>) {
    let (shutdown, receiver) = watch::channel(false);
    let task = tokio::spawn(worker::run_until_shutdown(state, receiver));
    (shutdown, task)
}

fn restart_test_worker(world: &mut TokenCenterWorld) {
    let state = world.state.clone().expect("test state");
    let (worker_shutdown, worker_task) = spawn_test_worker(state);
    world.worker_shutdown = Some(worker_shutdown);
    world.worker_task = Some(worker_task);
}

async fn stop_test_worker(world: &mut TokenCenterWorld) {
    let shutdown_error = world
        .worker_shutdown
        .take()
        .and_then(|shutdown| shutdown.send(true).err());
    let worker_error = match world.worker_task.take() {
        Some(task) => task.await.err(),
        None => None,
    };

    if let Some(error) = shutdown_error {
        panic!("generation worker shutdown receiver dropped before shutdown: {error}");
    }
    if let Some(error) = worker_error {
        panic!("generation worker did not shut down cleanly: {error}");
    }
}

// Let the SQLite writers and background workers make progress between reads.
async fn pause_archive_poll(delay: &mut Duration) {
    tokio::time::sleep(*delay).await;
    *delay = (*delay * 2).min(Duration::from_millis(100));
}

async fn wait_for_bound_proxy_archives(world: &TokenCenterWorld, request_ids: &[Uuid]) {
    assert!(
        !request_ids.is_empty(),
        "archive barrier requires a request"
    );
    let token = if world.matrix_global_service_token.is_empty() {
        "test-service-token"
    } else {
        &world.matrix_global_service_token
    };
    // A raw root may bind before terminal completion, so its archive event can
    // precede the finished event. Verify durable completed references through
    // the authorized detail API rather than depending on event arrival order.
    let mut completed_reads = 0;
    let mut phase = "starting";
    let mut pending = request_ids.to_vec();
    let result = tokio::time::timeout(Duration::from_secs(5), async {
        // During fault recovery a detail probe itself reads both object roots.
        // Observe their PUTs within the same deadline before checking the API.
        if let Some(recovery) = &world.recovery {
            for &id in request_ids {
                recovery.proxy.wait_for_raw_puts(id, &mut phase).await;
            }
        }
        let mut delay = Duration::from_millis(10);
        while !pending.is_empty() {
            let mut remaining = Vec::new();
            for request_id in &pending {
                phase = "detail request";
                let response = world
                    .client
                    .get(format!(
                        "{}/internal/v1/requests/{request_id}",
                        world.service_url
                    ))
                    .bearer_auth(token)
                    .send()
                    .await
                    .expect("proxy archive detail");
                assert_eq!(response.status(), StatusCode::OK);
                phase = "detail body";
                let detail: Value = response.json().await.expect("proxy archive detail JSON");
                completed_reads += 1;
                if detail["archive_complete"] != true {
                    remaining.push(*request_id);
                }
            }
            pending = remaining;
            if !pending.is_empty() {
                phase = "incomplete detail";
                pause_archive_poll(&mut delay).await;
            }
        }
    })
    .await;
    assert!(
        result.is_ok(),
        "proxy originals reached durable completed references: pending={pending:?}, phase={phase}, completed detail reads={completed_reads}, worker finished={}",
        world
            .worker_task
            .as_ref()
            .is_some_and(JoinHandle::is_finished)
    );
}

fn panic_message(panic: Box<dyn Any + Send>) -> String {
    match panic.downcast::<String>() {
        Ok(message) => *message,
        Err(panic) => match panic.downcast::<&str>() {
            Ok(message) => (*message).to_owned(),
            Err(_) => "mock verification panicked without a string message".to_owned(),
        },
    }
}

async fn verify_test_mock(name: &str, mock: MockServer) -> Option<String> {
    let verification = AssertUnwindSafe(mock.verify()).catch_unwind().await;
    let failure = verification.err().map(panic_message);
    // `MockServer::Drop` verifies again. Clearing the expectations makes the explicit result
    // above the only diagnostic and lets every server finish cleanup without another panic.
    mock.reset().await;
    failure.map(|failure| format!("{name} mock verification failed:\n{failure}"))
}

async fn verify_test_mocks(world: &mut TokenCenterWorld) {
    let mocks = [
        ("upstream", world.mock.take()),
        ("asset", world.asset_mock.take()),
    ];
    let mut failures = Vec::new();

    for (name, mock) in mocks {
        if let Some(mock) = mock
            && let Some(failure) = verify_test_mock(name, mock).await
        {
            failures.push(failure);
        }
    }

    if !failures.is_empty() {
        panic!("Mock verification failures:\n{}", failures.join("\n\n"));
    }
}

async fn finish_scenario(world: Option<&mut TokenCenterWorld>) {
    let Some(world) = world else {
        return;
    };

    storage_recovery::release_faults(world);

    // A generation worker can still make an upstream request after a scenario's final step.
    // Stop and join it before inspecting mock expectations, so any failure belongs to this hook.
    stop_test_worker(world).await;
    verify_test_mocks(world).await;
    storage_recovery::cleanup(world).await;
}

type PanicHook = dyn for<'a> Fn(&std::panic::PanicHookInfo<'a>) + Send + Sync + 'static;

struct PanicHookSilencer {
    previous: Option<Box<PanicHook>>,
}

impl PanicHookSilencer {
    fn new() -> Self {
        let previous = std::panic::take_hook();
        std::panic::set_hook(Box::new(|_| {}));
        Self {
            previous: Some(previous),
        }
    }
}

impl Drop for PanicHookSilencer {
    fn drop(&mut self) {
        if let Some(previous) = self.previous.take() {
            std::panic::set_hook(previous);
        }
    }
}

async fn assert_lifecycle_contract() {
    let (shutdown, mut receiver) = watch::channel(false);
    let worker = tokio::spawn(async move {
        receiver.changed().await.expect("worker shutdown signal");
        assert!(*receiver.borrow(), "worker received shutdown");
    });
    let mock = MockServer::start().await;
    Mock::given(method("DELETE"))
        .respond_with(ResponseTemplate::new(204))
        .expect(1)
        .mount(&mock)
        .await;
    let asset_mock = MockServer::start().await;
    Mock::given(method("GET"))
        .respond_with(ResponseTemplate::new(200))
        .expect(1)
        .mount(&asset_mock)
        .await;

    let mut world = TokenCenterWorld::default();
    world.worker_shutdown = Some(shutdown);
    world.worker_task = Some(worker);
    world.mock = Some(mock);
    world.asset_mock = Some(asset_mock);
    let verification = {
        // This preflight runs before Cucumber starts concurrent scenarios. Its deliberately
        // unsatisfied mocks prove the hook's diagnostic path without polluting a passing run.
        let _panic_hook = PanicHookSilencer::new();
        AssertUnwindSafe(finish_scenario(Some(&mut world)))
            .catch_unwind()
            .await
    };
    let failure = verification
        .expect_err("unsatisfied mock expectations must fail in the scenario after hook");
    assert!(world.worker_shutdown.is_none());
    assert!(world.worker_task.is_none());
    assert!(world.mock.is_none());
    assert!(world.asset_mock.is_none());

    let message = failure
        .downcast_ref::<String>()
        .map(String::as_str)
        .or_else(|| failure.downcast_ref::<&str>().copied())
        .expect("wiremock verification panic contains a message");
    assert!(
        message.contains("upstream mock verification failed"),
        "{message}"
    );
    assert!(
        message.contains("asset mock verification failed"),
        "{message}"
    );
    assert!(
        message.contains("Number of matched incoming requests: 0"),
        "{message}"
    );
}

#[path = "support/polling.rs"]
mod polling_fixture;

static SQLITE_SCHEMA: std::sync::OnceLock<std::path::PathBuf> = std::sync::OnceLock::new();

// Snapshot only the empty, migrated schema. VACUUM INTO includes committed WAL
// pages without copying an open database. Each world still boots normally.
async fn prepare_sqlite_schema() -> TempDir {
    let dir = tempfile::tempdir().expect("Cucumber schema directory");
    let source = dir.path().join("source.db");
    let snapshot = dir.path().join("schema.db");
    let url = format!("sqlite://{}?mode=rwc", source.display());
    let db = memeloop_token_center::db::Database::connect_for_migration(&url, 1)
        .await
        .expect("open Cucumber schema source");
    Box::pin(db.migrate())
        .await
        .expect("migrate Cucumber schema");
    drop(db);
    let options = sqlx::sqlite::SqliteConnectOptions::new().filename(source);
    let mut connection = sqlx::SqliteConnection::connect_with(&options)
        .await
        .expect("open migrated Cucumber schema");
    sqlx::query("VACUUM INTO ?")
        .bind(snapshot.to_str().expect("SQLite snapshot path"))
        .execute(&mut connection)
        .await
        .expect("snapshot migrated Cucumber schema");
    connection.close().await.unwrap();
    SQLITE_SCHEMA.set(snapshot).expect("one schema per run");
    dir
}

#[given("a token center backed by SQLite and memory object storage")]
async fn start_test_service(world: &mut TokenCenterWorld) {
    let temp_dir = tempfile::tempdir().expect("temporary SQLite scenario directory");
    let database_path = temp_dir.path().join("token-center.db");
    tokio::fs::copy(
        SQLITE_SCHEMA.get().expect("Cucumber schema"),
        &database_path,
    )
    .await
    .expect("copy isolated SQLite scenario schema");
    let database_url = format!("sqlite://{}?mode=rwc", database_path.display());
    let mock = MockServer::start().await;
    let mut config = Config::for_test(database_url);
    config.responses_request_spool_path = temp_dir.path().join("spool").display().to_string();
    config.upstream_openai_url = Some(mock.uri());
    config.upstream_anthropic_url = Some(mock.uri());
    let mut state = AppState::initialize(config)
        .await
        .expect("initialize test service");
    let (proxy, origin, hosts, task) = spawn_cursor_socks5h_proxy(*mock.address()).await;
    polling_fixture::register(&mut state, &format!("{origin}/cursor/auth"));
    world.cursor_mock_origin = origin;
    world.cursor_proxy_url = proxy;
    world.cursor_proxy_hosts = hosts;
    world.cursor_proxy_task = Some(task);
    start_test_http_service(world, state, mock).await;
    world.temp_dir = Some(temp_dir);
}

async fn start_test_http_service(world: &mut TokenCenterWorld, state: AppState, mock: MockServer) {
    let test_state = state.clone();
    let (worker_shutdown, worker_task) = spawn_test_worker(state.clone());
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind test server");
    let address = listener.local_addr().expect("test server address");
    let server_task = tokio::spawn(async move {
        axum::serve(listener, api::router(state))
            .await
            .expect("serve test application");
    });

    world.service_url = format!("http://{address}");
    world.state = Some(test_state);
    world.mock = Some(mock);
    world.server_task = Some(server_task);
    world.worker_shutdown = Some(worker_shutdown);
    world.worker_task = Some(worker_task);
}

#[given("the mock SiliconFlow upstream completes a text to video request")]
async fn mock_siliconflow_video_generation(world: &mut TokenCenterWorld) {
    let asset_server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/sf-result.mp4"))
        .and(header("range", "bytes=0-0"))
        .respond_with(
            ResponseTemplate::new(206)
                .insert_header("content-type", "video/mp4")
                .insert_header("content-range", "bytes 0-0/25")
                .set_body_bytes(b"s"),
        )
        .with_priority(1)
        .expect(1)
        .mount(&asset_server)
        .await;
    Mock::given(method("GET"))
        .and(path("/sf-result.mp4"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("content-type", "video/mp4")
                .set_body_bytes(b"siliconflow-video-content"),
        )
        .with_priority(10)
        .expect(1)
        .mount(&asset_server)
        .await;
    let asset_url = asset_server.uri();
    let server = world.mock.as_ref().expect("mock server");
    Mock::given(method("POST"))
        .and(path("/v1/video/submit"))
        .and(header("authorization", "Bearer siliconflow-secret"))
        .and(header_exists("idempotency-key"))
        .and(body_partial_json(json!({
            "model": "Wan-AI/Wan2.2-T2V-A14B",
            "prompt": "a fox in the wind",
            "image_size": "1280x720",
            "negative_prompt": "blur",
            "seed": 42
        })))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(json!({"requestId": "sf-request-1"})),
        )
        .expect(1)
        .mount(server)
        .await;
    Mock::given(method("POST"))
        .and(path("/v1/video/status"))
        .and(header("authorization", "Bearer siliconflow-secret"))
        .and(body_partial_json(json!({"requestId": "sf-request-1"})))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "status": "Succeed",
            "reason": "provider-sensitive-reason-must-not-persist",
            "results": {
                "videos": [{"url": format!("{asset_url}/sf-result.mp4?token=siliconflow-sensitive")}],
                "timings": {"inference": 123},
                "seed": 42
            }
        })))
        .mount(server)
        .await;
    world.asset_mock = Some(asset_server);
}

#[given("the mock SiliconFlow upstream returns an undeclared one-use video URL")]
async fn mock_siliconflow_one_use_video_generation(world: &mut TokenCenterWorld) {
    world.provider_asset_repeatability_declared = false;
    let asset_server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/one-use.mp4"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("content-type", "video/mp4")
                .set_body_bytes(b"one-use-video"),
        )
        .expect(0)
        .mount(&asset_server)
        .await;
    let asset_url = asset_server.uri();
    let server = world.mock.as_ref().expect("mock server");
    Mock::given(method("POST"))
        .and(path("/v1/video/submit"))
        .and(header("authorization", "Bearer siliconflow-secret"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"requestId": "sf-one-use"})))
        .expect(1)
        .mount(server)
        .await;
    Mock::given(method("POST"))
        .and(path("/v1/video/status"))
        .and(header("authorization", "Bearer siliconflow-secret"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "status": "Succeed",
            "results": {"videos": [{"url": format!("{asset_url}/one-use.mp4?token=must-not-leak")}]}
        })))
        .mount(server)
        .await;
    world.asset_mock = Some(asset_server);
}

#[when("the service creates a job-priced SiliconFlow video route and key")]
async fn create_siliconflow_video_route_and_key(world: &mut TokenCenterWorld) {
    let mock_url = world.mock.as_ref().expect("mock server").uri();
    let mut provider_config = json!({
        "base_url": format!("{mock_url}/v1"),
        "network_scope": "private",
        "video_api": "siliconflow-v1",
        "video_models": ["Wan-AI/Wan2.2-T2V-A14B"],
        "result_origins": [world.asset_mock.as_ref().expect("asset mock").uri()]
    });
    if world.provider_asset_repeatability_declared {
        provider_config["provider_asset_reads_repeatable"] =
            json!(world.provider_asset_reads_repeatable);
    }
    let response = world
        .client
        .post(format!("{}/internal/v1/upstreams", world.service_url))
        .bearer_auth("test-service-token")
        .json(&json!({
            "name": "siliconflow-shared-account",
            "driver": "http-json",
            "config": provider_config,
            "credential": {"type": "api_key", "value": "siliconflow-secret"}
        }))
        .send()
        .await
        .expect("create SiliconFlow upstream");
    let status = response.status();
    let response_body = response.text().await.expect("SiliconFlow account response");
    assert_eq!(status, StatusCode::CREATED, "{response_body}");
    let account: Value = serde_json::from_str(&response_body).expect("SiliconFlow account JSON");
    let response = world
        .client
        .post(format!("{}/internal/v1/model-routes", world.service_url))
        .bearer_auth("test-service-token")
        .json(&json!({
            "public_model": "siliconflow-video-public",
            "upstream_account_ids": [account["id"]],
            "upstream_model": "Wan-AI/Wan2.2-T2V-A14B",
            "protocol": "generation",
            "custom_model_confirmed": true
        }))
        .send()
        .await
        .expect("create SiliconFlow video route");
    assert_eq!(response.status(), StatusCode::CREATED);
    let response = world
        .client
        .post(format!(
            "{}/internal/v1/generation-prices/USD/siliconflow-video-public",
            world.service_url
        ))
        .bearer_auth("test-service-token")
        .json(&json!({"billing_unit": "job", "price_per_unit": "0.2"}))
        .send()
        .await
        .expect("create SiliconFlow video price");
    assert_eq!(response.status(), StatusCode::OK);
    let response = world
        .client
        .post(format!("{}/internal/v1/keys", world.service_url))
        .bearer_auth("test-service-token")
        .json(&json!({
            "principal_external_id": "siliconflow-video-user",
            "alias": "siliconflow-video",
            "currency": "USD",
            "initial_balance": "10",
            "policy": {}
        }))
        .send()
        .await
        .expect("create SiliconFlow video key");
    assert_eq!(response.status(), StatusCode::CREATED);
    let key: Value = response.json().await.expect("SiliconFlow video key JSON");
    world.stable_key_id = key["key_id"]
        .as_str()
        .and_then(|value| Uuid::parse_str(value).ok());
    world.current_key = key["key"].as_str().expect("SiliconFlow key").to_owned();
    grant_fixture_model(
        world,
        "default",
        &key,
        "siliconflow-video-public",
        "generation",
    )
    .await;
}

#[when("the client creates and replays a SiliconFlow text to video generation")]
async fn create_and_replay_siliconflow_video(world: &mut TokenCenterWorld) {
    // Keep the admission/replay pair in the durable queued state. The worker is
    // restarted only after the replay has observed the exact admitted payload;
    // the following step then drives and verifies the real upstream work.
    stop_test_worker(world).await;
    let body = json!({
        "model": "siliconflow-video-public",
        "input": {"parameters": {
            "prompt": "a fox in the wind",
            "image_size": "1280x720",
            "negative_prompt": "blur",
            "seed": 42
        }}
    });
    let first = world
        .client
        .post(format!("{}/v1/videos/generations", world.service_url))
        .bearer_auth(&world.current_key)
        .header("idempotency-key", "siliconflow-video-idempotency")
        .json(&body)
        .send()
        .await
        .expect("create SiliconFlow video");
    world.status = Some(first.status());
    world.response = first.json().await.expect("SiliconFlow admission JSON");
    world.generation_job_id = world.response["job_id"]
        .as_str()
        .and_then(|value| Uuid::parse_str(value).ok());
    let replay = world
        .client
        .post(format!("{}/v1/videos/generations", world.service_url))
        .bearer_auth(&world.current_key)
        .header("idempotency-key", "siliconflow-video-idempotency")
        .json(&body)
        .send()
        .await
        .expect("replay SiliconFlow video");
    assert_eq!(replay.status(), StatusCode::OK);
    let replay: Value = replay.json().await.expect("SiliconFlow replay JSON");
    assert_eq!(replay, world.response);
    restart_test_worker(world);
}

#[then("the SiliconFlow video is proxied with safe metadata and job billing")]
async fn siliconflow_video_succeeds(world: &mut TokenCenterWorld) {
    let job_id = world
        .generation_job_id
        .expect("SiliconFlow generation job id");
    for _ in 0..80 {
        let value = world
            .client
            .get(format!(
                "{}/self/v1/generations/{job_id}",
                world.service_url
            ))
            .bearer_auth(&world.current_key)
            .send()
            .await
            .expect("SiliconFlow generation status")
            .json::<Value>()
            .await
            .expect("SiliconFlow generation status JSON");
        if value["status"] == "succeeded" {
            assert_eq!(value["driver"], "http-json");
            assert_eq!(value["billing_unit"], "job");
            assert_eq!(value["billed_units"], 1);
            assert_eq!(value["cost"], "0.2");
            assert_eq!(value["assets"].as_array().map(Vec::len), Some(1));
            assert_eq!(value["result"]["provider"], json!({"status": "Succeed"}));
            let public = value.to_string();
            for secret in [
                "siliconflow-sensitive",
                "provider-sensitive-reason",
                "sf-result.mp4",
                "objects/blake3/",
            ] {
                assert!(!public.contains(secret), "leaked {secret}");
            }
            let asset_id = value["assets"][0]["asset_id"]
                .as_str()
                .expect("SiliconFlow asset id");
            let asset = world
                .client
                .get(format!(
                    "{}/self/v1/generations/{job_id}/assets/{asset_id}",
                    world.service_url
                ))
                .bearer_auth(&world.current_key)
                .send()
                .await
                .expect("download SiliconFlow archive");
            assert_eq!(asset.status(), StatusCode::OK);
            assert_eq!(
                asset.bytes().await.expect("SiliconFlow archive bytes"),
                b"siliconflow-video-content".as_slice()
            );
            let requests = world
                .mock
                .as_ref()
                .expect("mock server")
                .received_requests()
                .await
                .expect("mock request recording");
            assert_eq!(
                requests
                    .iter()
                    .filter(|request| request.url.path() == "/v1/video/submit")
                    .count(),
                1
            );
            let submit = requests
                .iter()
                .find(|request| request.url.path() == "/v1/video/submit")
                .expect("one SiliconFlow submit request");
            assert_eq!(
                serde_json::from_slice::<Value>(&submit.body).expect("SiliconFlow submit JSON"),
                json!({
                    "model": "Wan-AI/Wan2.2-T2V-A14B",
                    "prompt": "a fox in the wind",
                    "image_size": "1280x720",
                    "negative_prompt": "blur",
                    "seed": 42
                })
            );
            let asset_requests = world
                .asset_mock
                .as_ref()
                .expect("asset mock")
                .received_requests()
                .await
                .expect("asset mock request recording");
            assert_eq!(asset_requests.len(), 2);
            assert!(
                asset_requests
                    .iter()
                    .all(|request| request.headers.get("authorization").is_none()),
                "the API credential must not cross from the API origin to the result CDN"
            );
            assert!(asset_requests.iter().any(|request| {
                request
                    .headers
                    .get("range")
                    .and_then(|value| value.to_str().ok())
                    == Some("bytes=0-0")
            }));
            assert_generation_stats(world, "siliconflow-video-public", "0.2").await;
            world.response = value;
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    }
    panic!(
        "SiliconFlow generation did not complete: {}",
        world.response
    );
}

#[then("the undeclared one-use video fails uncharged without a validation GET")]
async fn siliconflow_one_use_video_fails_unconsumed(world: &mut TokenCenterWorld) {
    assert_generation_failure_is_sanitized_and_refunded(
        world,
        "generation_asset_unavailable",
        &["must-not-leak", "one-use.mp4"],
    )
    .await;
    let requests = world
        .asset_mock
        .as_ref()
        .expect("one-use asset mock")
        .received_requests()
        .await
        .expect("one-use asset request recording");
    assert!(
        requests.is_empty(),
        "one-use asset URL must not be consumed"
    );
}

#[given("the mock Seedance upstream completes a five second video")]
async fn mock_seedance_generation(world: &mut TokenCenterWorld) {
    Mock::given(method("POST"))
        .and(path("/api/v3/contents/generations/tasks"))
        .and(header("authorization", "Bearer seedance-secret"))
        .and(header_exists("idempotency-key"))
        .and(body_partial_json(json!({"model": "seedance-upstream"})))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"id": "cgt-test"})))
        .mount(world.mock.as_ref().expect("mock server"))
        .await;
    let mock_url = world.mock.as_ref().expect("mock server").uri();
    Mock::given(method("GET"))
        .and(path("/api/v3/contents/generations/tasks/cgt-test"))
        .and(header("authorization", "Bearer seedance-secret"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "id": "cgt-test",
            "status": "succeeded",
            "duration": "5",
            "content": {
                "video_url": format!("{mock_url}/assets/video.mp4?token=seedance-sensitive-token"),
                "internal_path": "/provider/private/video.mp4"
            },
            "provider_token": "seedance-sensitive-envelope-token",
            "usage": {"completion_tokens": 1234, "total_tokens": 1234}
        })))
        .mount(world.mock.as_ref().expect("mock server"))
        .await;
    Mock::given(method("GET"))
        .and(path("/assets/video.mp4"))
        .and(header("range", "bytes=0-0"))
        .respond_with(
            ResponseTemplate::new(206)
                .insert_header("content-type", "video/mp4")
                .insert_header("content-range", "bytes 0-0/18")
                .set_body_bytes(b"m"),
        )
        .with_priority(1)
        .mount(world.mock.as_ref().expect("mock server"))
        .await;
    Mock::given(method("GET"))
        .and(path("/assets/video.mp4"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("content-type", "video/mp4")
                .set_body_bytes(b"mock-video-content"),
        )
        .with_priority(10)
        .mount(world.mock.as_ref().expect("mock server"))
        .await;
}

#[given("the mock Seedance upstream keeps a generation running until cancellation")]
async fn mock_cancellable_seedance_generation(world: &mut TokenCenterWorld) {
    let server = world.mock.as_ref().expect("mock server");
    Mock::given(method("POST"))
        .and(path("/api/v3/contents/generations/tasks"))
        .and(header("authorization", "Bearer seedance-secret"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"id": "cgt-cancellable"})))
        .expect(1)
        .mount(server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/v3/contents/generations/tasks/cgt-cancellable"))
        .and(header("authorization", "Bearer seedance-secret"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "id": "cgt-cancellable",
            "status": "running"
        })))
        .mount(server)
        .await;
    Mock::given(method("DELETE"))
        .and(path("/api/v3/contents/generations/tasks/cgt-cancellable"))
        .and(header("authorization", "Bearer seedance-secret"))
        .respond_with(ResponseTemplate::new(204))
        .expect(1)
        .mount(server)
        .await;
}

#[given("the mock Seedance upstream returns an ambiguous server error after one submission")]
async fn mock_seedance_ambiguous_submission(world: &mut TokenCenterWorld) {
    let server = world.mock.as_ref().expect("mock server");
    Mock::given(method("POST"))
        .and(path("/api/v3/contents/generations/tasks"))
        .and(header("authorization", "Bearer seedance-secret"))
        .and(header_exists("idempotency-key"))
        .respond_with(ResponseTemplate::new(500).set_body_json(json!({
            "error": "provider may have accepted this request",
            "token": "ambiguous-submission-sensitive-token"
        })))
        .expect(1)
        .mount(server)
        .await;
}

#[given("the mock Seedance upstream reports sixty seconds for a five second reservation")]
async fn mock_seedance_usage_exceeds_contract(world: &mut TokenCenterWorld) {
    let server = world.mock.as_ref().expect("mock server");
    Mock::given(method("POST"))
        .and(path("/api/v3/contents/generations/tasks"))
        .and(header("authorization", "Bearer seedance-secret"))
        .and(header_exists("idempotency-key"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"id": "cgt-over-contract"})))
        .expect(1)
        .mount(server)
        .await;
    let mock_url = server.uri();
    Mock::given(method("GET"))
        .and(path("/api/v3/contents/generations/tasks/cgt-over-contract"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "id": "cgt-over-contract",
            "status": "succeeded",
            "duration": "60",
            "content": {
                "video_url": format!("{mock_url}/assets/must-not-download.mp4?token=must-not-leak")
            }
        })))
        .mount(server)
        .await;
    Mock::given(method("GET"))
        .and(path("/assets/must-not-download.mp4"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("content-type", "video/mp4")
                .set_body_bytes(b"must-not-be-archived"),
        )
        .expect(0)
        .mount(server)
        .await;
}

#[given("the mock Seedance upstream rejects the generation request")]
async fn mock_seedance_rejection(world: &mut TokenCenterWorld) {
    Mock::given(method("POST"))
        .and(path("/api/v3/contents/generations/tasks"))
        .and(header("authorization", "Bearer seedance-secret"))
        .and(header_exists("idempotency-key"))
        .respond_with(ResponseTemplate::new(400).set_body_json(json!({
            "error": {"message": "rejected: provider-sensitive-token"},
            "internal_url": "https://provider.invalid/private?token=must-not-persist"
        })))
        .expect(1)
        .mount(world.mock.as_ref().expect("mock server"))
        .await;
}

#[given("the mock Seedance upstream reports success without a video asset")]
async fn mock_seedance_success_without_asset(world: &mut TokenCenterWorld) {
    let server = world.mock.as_ref().expect("mock server");
    Mock::given(method("POST"))
        .and(path("/api/v3/contents/generations/tasks"))
        .and(header("authorization", "Bearer seedance-secret"))
        .and(header_exists("idempotency-key"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"id": "cgt-missing-asset"})))
        .mount(server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/v3/contents/generations/tasks/cgt-missing-asset"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "id": "cgt-missing-asset",
            "status": "succeeded",
            "duration": "5",
            "content": {
                "internal_path": "/provider/private/missing.mp4",
                "token": "missing-seedance-sensitive-token"
            }
        })))
        .mount(server)
        .await;
}

#[given("the mock Seedance upstream returns a malicious job id")]
async fn mock_seedance_malicious_job_id(world: &mut TokenCenterWorld) {
    Mock::given(method("POST"))
        .and(path("/api/v3/contents/generations/tasks"))
        .and(header("authorization", "Bearer seedance-secret"))
        .and(header_exists("idempotency-key"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "id": "../private?token=invalid-upstream-id-secret"
        })))
        .mount(world.mock.as_ref().expect("mock server"))
        .await;
}

#[when("the service creates a metered Seedance route and key")]
async fn create_seedance_route_and_key(world: &mut TokenCenterWorld) {
    let mock_url = world.mock.as_ref().expect("mock server").uri();
    let response = world
        .client
        .post(format!("{}/internal/v1/upstreams", world.service_url))
        .bearer_auth("test-service-token")
        .json(&json!({
            "name": "seedance",
            "driver": "volcengine-seedance",
            "config": {"base_url": mock_url, "network_scope": "private"},
            "credential": {"type": "api_key", "value": "seedance-secret"}
        }))
        .send()
        .await
        .expect("create Seedance upstream");
    let status = response.status();
    let response_body = response.text().await.expect("Seedance account response");
    assert!(
        status == StatusCode::CREATED,
        "Seedance account failed with {status}: {response_body}"
    );
    let account: Value = serde_json::from_str(&response_body).expect("Seedance account JSON");
    let response = world
        .client
        .post(format!("{}/internal/v1/model-routes", world.service_url))
        .bearer_auth("test-service-token")
        .json(&json!({
            "public_model": "seedance-public",
            "upstream_account_ids": [account["id"]],
            "upstream_model": "seedance-upstream",
            "protocol": "generation",
            "custom_model_confirmed": true
        }))
        .send()
        .await
        .expect("create Seedance route");
    assert_eq!(response.status(), StatusCode::CREATED);
    let response = world
        .client
        .post(format!(
            "{}/internal/v1/generation-prices/USD/seedance-public",
            world.service_url
        ))
        .bearer_auth("test-service-token")
        .json(&json!({"billing_unit": "second", "price_per_unit": "0.1"}))
        .send()
        .await
        .expect("create Seedance price");
    assert_eq!(response.status(), StatusCode::OK);
    let response = world
        .client
        .post(format!("{}/internal/v1/keys", world.service_url))
        .bearer_auth("test-service-token")
        .json(&json!({
            "principal_external_id": "video-user",
            "alias": "video",
            "currency": "USD",
            "initial_balance": "10",
            "policy": {}
        }))
        .send()
        .await
        .expect("create Seedance key");
    assert_eq!(response.status(), StatusCode::CREATED);
    let key: Value = response.json().await.expect("Seedance key JSON");
    world.stable_key_id = key["key_id"]
        .as_str()
        .and_then(|value| Uuid::parse_str(value).ok());
    world.current_key = key["key"].as_str().expect("Seedance key").to_owned();
    grant_fixture_model(world, "default", &key, "seedance-public", "generation").await;
}

#[when("the client creates a five second Seedance generation")]
async fn create_seedance_generation(world: &mut TokenCenterWorld) {
    let response = world
        .client
        .post(format!("{}/v1/videos/generations", world.service_url))
        .bearer_auth(&world.current_key)
        .json(&json!({
            "model": "seedance-public",
            "input": {
                "duration": 5,
                "content": [{"type": "text", "text": "a fox in the wind"}]
            }
        }))
        .send()
        .await
        .expect("create Seedance generation");
    world.status = Some(response.status());
    world.response = response.json().await.expect("generation response JSON");
    world.generation_job_id = world.response["job_id"]
        .as_str()
        .and_then(|value| Uuid::parse_str(value).ok());
}

#[then("the generation succeeds with a proxied video costing 0.5")]
async fn generation_succeeds(world: &mut TokenCenterWorld) {
    let job_id = world.generation_job_id.expect("generation job id");
    for _ in 0..30 {
        let response = world
            .client
            .get(format!(
                "{}/self/v1/generations/{job_id}",
                world.service_url
            ))
            .bearer_auth(&world.current_key)
            .send()
            .await
            .expect("generation status");
        assert_eq!(response.status(), StatusCode::OK);
        let value: Value = response.json().await.expect("generation status JSON");
        if value["status"] == "succeeded" {
            assert_eq!(value["billed_units"], 5);
            assert_eq!(value["cost"], "0.5");
            assert_eq!(value["assets"].as_array().map(Vec::len), Some(1));
            assert_eq!(value["result"]["assets"], value["assets"]);
            assert_eq!(
                value["result"]["provider"],
                json!({"status": "succeeded", "duration": 5})
            );
            assert!(!value.to_string().contains("objects/blake3/"));
            assert!(!value.to_string().contains("seedance-sensitive"));
            assert!(!value.to_string().contains("provider/private"));
            let stored = world
                .state
                .as_ref()
                .expect("test state")
                .db
                .generation_job(world.stable_key_id.expect("Seedance key id"), job_id)
                .await
                .expect("stored successful Seedance generation");
            let stored_result = stored.result.expect("safe Seedance result").to_string();
            assert!(!stored_result.contains("seedance-sensitive"));
            assert!(!stored_result.contains("provider/private"));
            assert_generation_stats(world, "seedance-public", "0.5").await;
            world.response = value;
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    }
    panic!("generation did not complete: {}", world.response);
}

#[then(
    "the ambiguous Seedance submission stays quarantined without a second upstream POST or refund"
)]
async fn seedance_ambiguous_submission_fails_closed(world: &mut TokenCenterWorld) {
    let job_id = world.generation_job_id.expect("generation job id");
    for _ in 0..40 {
        let value = world
            .client
            .get(format!(
                "{}/self/v1/generations/{job_id}",
                world.service_url
            ))
            .bearer_auth(&world.current_key)
            .send()
            .await
            .expect("ambiguous generation status")
            .json::<Value>()
            .await
            .expect("ambiguous generation status JSON");
        if value["error_code"] == "shutdown_delivery_unknown"
            && world
                .state
                .as_ref()
                .expect("test state")
                .db
                .generation_quarantine("default", job_id)
                .await
                .expect("durable quarantine")
                .lease_expires_at
                .is_none()
        {
            assert_eq!(value["status"], "submitting");
            assert_eq!(value["billed_units"], Value::Null);
            assert_eq!(value["cost"], "0");
            assert_eq!(value["result"], Value::Null);
            assert_eq!(value["assets"], json!([]));
            assert!(
                !value
                    .to_string()
                    .contains("ambiguous-submission-sensitive-token")
            );
            world.response = value;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    }
    assert_eq!(world.response["error_code"], "shutdown_delivery_unknown");
    let key = world
        .client
        .get(format!("{}/self/v1/key", world.service_url))
        .bearer_auth(&world.current_key)
        .send()
        .await
        .expect("key after ambiguous delivery")
        .json::<Value>()
        .await
        .expect("key JSON after ambiguous delivery");
    assert_eq!(key["available_balance"], "9.5");
    let requests = world
        .mock
        .as_ref()
        .expect("mock server")
        .received_requests()
        .await
        .expect("request recording enabled");
    let posts = requests
        .iter()
        .filter(|request| {
            request.method.as_str() == "POST"
                && request.url.path() == "/api/v3/contents/generations/tasks"
        })
        .collect::<Vec<_>>();
    assert_eq!(posts.len(), 1);
    let idempotency_key = posts[0]
        .headers
        .get("idempotency-key")
        .expect("upstream idempotency header")
        .to_str()
        .expect("ASCII idempotency header");
    assert_eq!(
        idempotency_key,
        world
            .generation_job_id
            .expect("generation job id")
            .to_string()
    );
}

#[then("the over-contract Seedance usage charges the reservation ceiling without an asset")]
async fn seedance_usage_exceeds_contract_is_bounded(world: &mut TokenCenterWorld) {
    let job_id = world.generation_job_id.expect("generation job id");
    for _ in 0..30 {
        let value = world
            .client
            .get(format!(
                "{}/self/v1/generations/{job_id}",
                world.service_url
            ))
            .bearer_auth(&world.current_key)
            .send()
            .await
            .expect("over-contract generation status")
            .json::<Value>()
            .await
            .expect("over-contract generation status JSON");
        if value["status"] == "failed" {
            assert_eq!(value["error_code"], "upstream_usage_exceeds_contract");
            assert_eq!(value["billed_units"], 5);
            assert_eq!(value["cost"], "0.5");
            assert_eq!(value["assets"], json!([]));
            assert_eq!(value["result"], Value::Null);
            assert!(!value.to_string().contains("must-not-leak"));
            let key = world
                .client
                .get(format!("{}/self/v1/key", world.service_url))
                .bearer_auth(&world.current_key)
                .send()
                .await
                .expect("key after over-contract generation")
                .json::<Value>()
                .await
                .expect("key after over-contract generation JSON");
            assert_eq!(key["available_balance"], "9.5");
            world.response = value;
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    }
    panic!("over-contract generation did not fail: {}", world.response);
}

#[then("the rejected generation fails once and refunds its entire reservation")]
async fn rejected_generation_is_refunded(world: &mut TokenCenterWorld) {
    let job_id = world.generation_job_id.expect("generation job id");
    for _ in 0..30 {
        let value = world
            .client
            .get(format!(
                "{}/self/v1/generations/{job_id}",
                world.service_url
            ))
            .bearer_auth(&world.current_key)
            .send()
            .await
            .expect("rejected generation status")
            .json::<Value>()
            .await
            .expect("rejected generation status JSON");
        if value["status"] == "failed" {
            assert_eq!(value["billed_units"], 0);
            assert_eq!(value["cost"], "0");
            assert_eq!(value["error_code"], "generation_rejected");
            assert_eq!(value["result"], Value::Null);
            assert!(!value.to_string().contains("provider-sensitive-token"));
            assert!(!value.to_string().contains("provider.invalid"));
            let stored = world
                .state
                .as_ref()
                .expect("test state")
                .db
                .generation_job(world.stable_key_id.expect("Seedance key id"), job_id)
                .await
                .expect("stored rejected generation");
            assert_eq!(stored.result, None);
            let key = world
                .client
                .get(format!("{}/self/v1/key", world.service_url))
                .bearer_auth(&world.current_key)
                .send()
                .await
                .expect("key after rejected generation")
                .json::<Value>()
                .await
                .expect("key JSON after rejected generation");
            assert_eq!(key["available_balance"], "10");
            world.response = value;
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    }
    panic!("rejected generation did not fail: {}", world.response);
}

#[then("the assetless Seedance success fails safely and refunds its entire reservation")]
async fn assetless_seedance_success_is_refunded(world: &mut TokenCenterWorld) {
    assert_generation_failure_is_sanitized_and_refunded(
        world,
        "seedance_missing_asset",
        &["missing-seedance-sensitive-token", "provider/private"],
    )
    .await;
}

#[then("the malicious Seedance job id is neither stored nor exposed")]
async fn malicious_seedance_job_id_is_rejected(world: &mut TokenCenterWorld) {
    let job_id = world.generation_job_id.expect("generation job id");
    for _ in 0..40 {
        let value = world
            .client
            .get(format!(
                "{}/self/v1/generations/{job_id}",
                world.service_url
            ))
            .bearer_auth(&world.current_key)
            .send()
            .await
            .expect("malicious id generation status")
            .json::<Value>()
            .await
            .expect("malicious id generation JSON");
        if value["error_code"] == "shutdown_delivery_unknown"
            && world
                .state
                .as_ref()
                .expect("test state")
                .db
                .generation_quarantine("default", job_id)
                .await
                .expect("durable quarantine")
                .lease_expires_at
                .is_none()
        {
            assert_eq!(value["status"], "submitting");
            assert_eq!(value["upstream_job_id"], Value::Null);
            assert_eq!(value["billed_units"], Value::Null);
            assert_eq!(value["cost"], "0");
            assert_eq!(value["assets"], json!([]));
            assert_eq!(value["result"], Value::Null);
            assert!(!value.to_string().contains("invalid-upstream-id-secret"));
            assert!(!value.to_string().contains("../private"));
            let stored = world
                .state
                .as_ref()
                .expect("test state")
                .db
                .generation_job(world.stable_key_id.expect("Seedance key id"), job_id)
                .await
                .expect("stored malicious id generation");
            assert_eq!(stored.upstream_job_id, None);
            assert!(!format!("{stored:?}").contains("invalid-upstream-id-secret"));
            let key = world
                .client
                .get(format!("{}/self/v1/key", world.service_url))
                .bearer_auth(&world.current_key)
                .send()
                .await
                .expect("key after invalid provider ACK")
                .json::<Value>()
                .await
                .expect("key JSON after invalid provider ACK");
            assert_eq!(key["available_balance"], "9.5");
            let posts = world
                .mock
                .as_ref()
                .expect("mock server")
                .received_requests()
                .await
                .expect("request recording enabled")
                .into_iter()
                .filter(|request| {
                    request.method.as_str() == "POST"
                        && request.url.path() == "/api/v3/contents/generations/tasks"
                })
                .count();
            assert_eq!(posts, 1);
            world.response = value;
            return;
        }
        world.response = value;
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    }
    panic!(
        "malicious upstream job id was not rejected: {}",
        world.response
    );
}

#[given("the mock ComfyUI upstream completes an image workflow")]
async fn mock_comfyui_generation(world: &mut TokenCenterWorld) {
    Mock::given(method("POST"))
        .and(path("/prompt"))
        .and(header_exists("idempotency-key"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"prompt_id": "comfy-test"})))
        .mount(world.mock.as_ref().expect("mock server"))
        .await;
    Mock::given(method("GET"))
        .and(path("/history/comfy-test"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "comfy-test": {
                "status": {"status_str": "success", "completed": true},
                "provider_token": "successful-comfy-sensitive-token",
                "internal_path": "/provider/private/comfy-success.png",
                "outputs": {
                    "9": {"images": [{"filename": "result.png", "subfolder": "", "type": "output"}]}
                }
            }
        })))
        .mount(world.mock.as_ref().expect("mock server"))
        .await;
    Mock::given(method("GET"))
        .and(path("/view"))
        .and(header("range", "bytes=0-0"))
        .respond_with(
            ResponseTemplate::new(206)
                .insert_header("content-type", "image/png")
                .insert_header("content-range", "bytes 0-0/16")
                .set_body_bytes(b"m"),
        )
        .with_priority(1)
        .mount(world.mock.as_ref().expect("mock server"))
        .await;
    Mock::given(method("GET"))
        .and(path("/view"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("content-type", "image/png")
                .set_body_bytes(b"mock-png-content"),
        )
        .with_priority(10)
        .mount(world.mock.as_ref().expect("mock server"))
        .await;
}

#[given("the mock ComfyUI upstream keeps a generation running until cancellation")]
async fn mock_cancellable_comfyui_generation(world: &mut TokenCenterWorld) {
    let server = world.mock.as_ref().expect("mock server");
    Mock::given(method("POST"))
        .and(path("/prompt"))
        .and(header_exists("idempotency-key"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(json!({"prompt_id": "comfy-cancellable"})),
        )
        .expect(1)
        .mount(server)
        .await;
    Mock::given(method("GET"))
        .and(path("/history/comfy-cancellable"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({})))
        .mount(server)
        .await;
    Mock::given(method("POST"))
        .and(path("/queue"))
        .and(body_partial_json(json!({"delete": ["comfy-cancellable"]})))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"deleted": 1})))
        .expect(1)
        .mount(server)
        .await;
}

#[given("the mock ComfyUI upstream returns two images for a three image request")]
async fn mock_comfyui_megapixel_generation(world: &mut TokenCenterWorld) {
    let server = world.mock.as_ref().expect("mock server");
    Mock::given(method("POST"))
        .and(path("/prompt"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(json!({"prompt_id": "comfy-megapixel"})),
        )
        .expect(1)
        .mount(server)
        .await;
    Mock::given(method("GET"))
        .and(path("/history/comfy-megapixel"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "comfy-megapixel": {
                "status": {"status_str": "success", "completed": true},
                "outputs": {"9": {"images": [
                    {"filename": "mp-0.png", "subfolder": "", "type": "output"},
                    {"filename": "mp-1.png", "subfolder": "", "type": "output"}
                ]}}
            }
        })))
        .mount(server)
        .await;
    Mock::given(method("GET"))
        .and(path("/view"))
        .and(header("range", "bytes=0-0"))
        .respond_with(
            ResponseTemplate::new(206)
                .insert_header("content-type", "image/png")
                .insert_header("content-range", "bytes 0-0/18")
                .set_body_bytes(b"m"),
        )
        .expect(2)
        .mount(server)
        .await;
}

#[given("the mock ComfyUI upstream reports success without generated assets")]
async fn mock_comfyui_success_without_assets(world: &mut TokenCenterWorld) {
    let server = world.mock.as_ref().expect("mock server");
    Mock::given(method("POST"))
        .and(path("/prompt"))
        .and(header_exists("idempotency-key"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(json!({"prompt_id": "comfy-no-assets"})),
        )
        .mount(server)
        .await;
    Mock::given(method("GET"))
        .and(path("/history/comfy-no-assets"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "comfy-no-assets": {
                "status": {"status_str": "success", "completed": true},
                "outputs": {
                    "9": {
                        "text": ["provider-sensitive-comfy-token"],
                        "internal_path": "/provider/private/comfy-output.png"
                    }
                }
            }
        })))
        .mount(server)
        .await;
}

#[given("the mock ComfyUI upstream returns seventeen generated assets")]
async fn mock_comfyui_oversized_manifest(world: &mut TokenCenterWorld) {
    let server = world.mock.as_ref().expect("mock server");
    Mock::given(method("POST"))
        .and(path("/prompt"))
        .and(header_exists("idempotency-key"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(json!({"prompt_id": "comfy-too-many"})),
        )
        .expect(1)
        .mount(server)
        .await;
    let images = (0..17)
        .map(|index| {
            json!({
                "filename": format!("result-{index}.png"),
                "subfolder": "",
                "type": "output"
            })
        })
        .collect::<Vec<_>>();
    Mock::given(method("GET"))
        .and(path("/history/comfy-too-many"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "comfy-too-many": {
                "status": {"status_str": "success", "completed": true},
                "outputs": {"9": {"images": images}}
            }
        })))
        .mount(server)
        .await;
    Mock::given(method("GET"))
        .and(path("/view"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("content-type", "image/png")
                .set_body_bytes(b"must-not-download-oversized-manifest"),
        )
        .expect(0)
        .mount(server)
        .await;
}

#[when("the service creates a metered ComfyUI route and key")]
async fn create_comfyui_route_and_key(world: &mut TokenCenterWorld) {
    create_metered_comfyui_route_and_key(
        world,
        "comfy-public",
        "workflow-v1",
        json!({
            "3": {"class_type": "KSampler", "inputs": {"seed": {"$mtc_param": "seed"}}},
            "9": {"class_type": "SaveImage", "inputs": {"filename_prefix": "MTC"}}
        }),
        "image-user",
        "image",
    )
    .await;
}

async fn create_metered_comfyui_route_and_key(
    world: &mut TokenCenterWorld,
    public_model: &str,
    workflow_id: &str,
    workflow_template: Value,
    principal: &str,
    alias: &str,
) {
    let mock_url = world.mock.as_ref().expect("mock server").uri();
    let response = world
        .client
        .post(format!("{}/internal/v1/upstreams", world.service_url))
        .bearer_auth("test-service-token")
        .json(&json!({
            "name": public_model,
            "driver": "comfyui",
            "config": {
                "base_url": mock_url,
                "api_prefix": "",
                "workflow_id": workflow_id,
                "workflow_template": workflow_template
            },
            "credential": {"type": "none"}
        }))
        .send()
        .await
        .expect("create ComfyUI upstream");
    assert_eq!(response.status(), StatusCode::CREATED);
    let account: Value = response.json().await.expect("ComfyUI account JSON");
    let response = world
        .client
        .post(format!("{}/internal/v1/model-routes", world.service_url))
        .bearer_auth("test-service-token")
        .json(&json!({
            "public_model": public_model,
            "upstream_account_ids": [account["id"]],
            "upstream_model": workflow_id,
            "protocol": "generation",
            "custom_model_confirmed": true
        }))
        .send()
        .await
        .expect("create ComfyUI route");
    assert_eq!(response.status(), StatusCode::CREATED);
    let response = world
        .client
        .post(format!(
            "{}/internal/v1/generation-prices/USD/{public_model}",
            world.service_url,
        ))
        .bearer_auth("test-service-token")
        .json(&json!({"billing_unit": "job", "price_per_unit": "0.2"}))
        .send()
        .await
        .expect("create ComfyUI price");
    assert_eq!(response.status(), StatusCode::OK);
    let response = world
        .client
        .post(format!("{}/internal/v1/keys", world.service_url))
        .bearer_auth("test-service-token")
        .json(&json!({
            "principal_external_id": principal,
            "alias": alias,
            "currency": "USD",
            "initial_balance": "10",
            "policy": {}
        }))
        .send()
        .await
        .expect("create ComfyUI key");
    assert_eq!(response.status(), StatusCode::CREATED);
    let key: Value = response.json().await.expect("ComfyUI key JSON");
    world.stable_key_id = key["key_id"]
        .as_str()
        .and_then(|value| Uuid::parse_str(value).ok());
    world.current_key = key["key"].as_str().expect("ComfyUI key").to_owned();
    grant_fixture_model(world, "default", &key, public_model, "generation").await;
}

#[when("the service creates a megapixel-priced ComfyUI route and key")]
async fn create_megapixel_comfyui_route_and_key(world: &mut TokenCenterWorld) {
    let mock_url = world.mock.as_ref().expect("mock server").uri();
    let upstream = world
        .client
        .post(format!("{}/internal/v1/upstreams", world.service_url))
        .bearer_auth("test-service-token")
        .json(&json!({
            "name": "comfy-megapixel",
            "driver": "comfyui",
            "config": {
                "base_url": mock_url,
                "api_prefix": "",
                "workflow_id": "workflow-megapixel-v1",
                "workflow_template": {"1": {"inputs": {
                    "width": {"$mtc_param": "width"},
                    "height": {"$mtc_param": "height"},
                    "batch_size": {"$mtc_param": "batch_size"}
                }}}
            },
            "credential": {"type": "none"}
        }))
        .send()
        .await
        .expect("create megapixel ComfyUI upstream");
    assert_eq!(upstream.status(), StatusCode::CREATED);
    let upstream = upstream
        .json::<Value>()
        .await
        .expect("megapixel upstream JSON");
    let route = world
        .client
        .post(format!("{}/internal/v1/model-routes", world.service_url))
        .bearer_auth("test-service-token")
        .json(&json!({
            "public_model": "comfy-megapixel-public",
            "upstream_account_ids": [upstream["id"]],
            "upstream_model": "workflow-megapixel-v1",
            "protocol": "generation",
            "custom_model_confirmed": true
        }))
        .send()
        .await
        .expect("create megapixel route");
    assert_eq!(route.status(), StatusCode::CREATED);
    let price = world
        .client
        .post(format!(
            "{}/internal/v1/generation-prices/USD/comfy-megapixel-public",
            world.service_url
        ))
        .bearer_auth("test-service-token")
        .json(&json!({"billing_unit": "megapixel", "price_per_unit": "1"}))
        .send()
        .await
        .expect("create megapixel price");
    assert_eq!(price.status(), StatusCode::OK);
    let key = world
        .client
        .post(format!("{}/internal/v1/keys", world.service_url))
        .bearer_auth("test-service-token")
        .json(&json!({
            "principal_external_id": "megapixel-user",
            "alias": "megapixel-user",
            "currency": "USD",
            "initial_balance": "10",
            "policy": {
                "tokens_per_minute": 10000000
            }
        }))
        .send()
        .await
        .expect("create megapixel key");
    assert_eq!(key.status(), StatusCode::CREATED);
    let key = key.json::<Value>().await.expect("megapixel key JSON");
    world.current_key = key["key"].as_str().expect("megapixel key").to_owned();
    grant_fixture_model(
        world,
        "default",
        &key,
        "comfy-megapixel-public",
        "generation",
    )
    .await;
}

#[when("the client creates a three-output ComfyUI megapixel generation")]
async fn create_comfyui_megapixel_generation(world: &mut TokenCenterWorld) {
    let response = world
        .client
        .post(format!("{}/v1/images/generations", world.service_url))
        .bearer_auth(&world.current_key)
        .header("idempotency-key", "comfy-megapixel-three")
        .json(&json!({
            "model": "comfy-megapixel-public",
            "input": {"parameters": {"width": 1024, "height": 512, "batch_size": 3}}
        }))
        .send()
        .await
        .expect("create megapixel generation");
    world.status = Some(response.status());
    world.response = response.json().await.expect("megapixel generation JSON");
    world.generation_job_id = world.response["job_id"]
        .as_str()
        .and_then(|value| Uuid::parse_str(value).ok());
    assert_eq!(
        world.status,
        Some(StatusCode::ACCEPTED),
        "{}",
        world.response
    );
}

#[then("the ComfyUI generation bills exactly 1.048576 megapixels and refunds the unused output")]
async fn comfyui_megapixel_bills_actual_outputs(world: &mut TokenCenterWorld) {
    let job_id = world.generation_job_id.expect("megapixel job id");
    let mut detail = Value::Null;
    for _ in 0..120 {
        let response = world
            .client
            .get(format!(
                "{}/self/v1/generations/{job_id}",
                world.service_url
            ))
            .bearer_auth(&world.current_key)
            .send()
            .await
            .expect("poll megapixel generation");
        assert_eq!(response.status(), StatusCode::OK);
        detail = response
            .json::<Value>()
            .await
            .expect("megapixel detail JSON");
        if detail["status"] == "succeeded" {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    assert_eq!(detail["status"], "succeeded", "{detail}");
    assert_eq!(detail["billing_unit"], "megapixel");
    assert_eq!(detail["estimated_units"], 1_572_864);
    assert_eq!(detail["billed_units"], 1_048_576);
    assert_eq!(detail["cost"], "1.048576");
    assert_eq!(detail["assets"].as_array().map(Vec::len), Some(2));

    let key = world
        .client
        .get(format!("{}/self/v1/key", world.service_url))
        .bearer_auth(&world.current_key)
        .send()
        .await
        .expect("read megapixel balance");
    assert_eq!(key.status(), StatusCode::OK);
    let key = key.json::<Value>().await.expect("megapixel key view JSON");
    assert_eq!(key["available_balance"], "8.951424");
}

#[when("the client creates a ComfyUI image generation")]
async fn create_comfyui_generation(world: &mut TokenCenterWorld) {
    let response = world
        .client
        .post(format!("{}/v1/images/generations", world.service_url))
        .bearer_auth(&world.current_key)
        .json(&json!({
            "model": "comfy-public",
            "input": {
                "parameters": {"seed": 42}
            }
        }))
        .send()
        .await
        .expect("create ComfyUI generation");
    world.status = Some(response.status());
    world.response = response.json().await.expect("ComfyUI generation JSON");
    world.generation_job_id = world.response["job_id"]
        .as_str()
        .and_then(|value| Uuid::parse_str(value).ok());
}

#[then("cancelling the running ComfyUI generation is idempotent and refunds exactly once")]
async fn running_comfyui_cancellation_is_safe(world: &mut TokenCenterWorld) {
    let job_id = world.generation_job_id.expect("ComfyUI generation job id");
    let detail_url = format!("{}/self/v1/generations/{job_id}", world.service_url);
    for _ in 0..100 {
        let detail = world
            .client
            .get(&detail_url)
            .bearer_auth(&world.current_key)
            .send()
            .await
            .expect("poll running generation");
        assert_eq!(detail.status(), StatusCode::OK);
        let detail = detail
            .json::<Value>()
            .await
            .expect("running generation JSON");
        if detail["status"] == "running" {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }

    let cancellation = world
        .client
        .delete(&detail_url)
        .bearer_auth(&world.current_key)
        .send()
        .await
        .expect("request running generation cancellation");
    assert_eq!(cancellation.status(), StatusCode::OK);
    let cancellation = cancellation
        .json::<Value>()
        .await
        .expect("cancelling generation JSON");
    assert_eq!(cancellation["status"], "cancelling", "{cancellation}");

    let mut terminal = Value::Null;
    for _ in 0..100 {
        let detail = world
            .client
            .get(&detail_url)
            .bearer_auth(&world.current_key)
            .send()
            .await
            .expect("poll cancelled generation");
        assert_eq!(detail.status(), StatusCode::OK);
        terminal = detail
            .json::<Value>()
            .await
            .expect("cancelled generation JSON");
        if terminal["status"] == "cancelled" {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    assert_eq!(terminal["status"], "cancelled", "{terminal}");
    assert_eq!(terminal["cost"], "0");
    assert_eq!(terminal["error_code"], "cancelled_by_user");

    let replay = world
        .client
        .delete(&detail_url)
        .bearer_auth(&world.current_key)
        .send()
        .await
        .expect("replay generation cancellation");
    assert_eq!(replay.status(), StatusCode::OK);
    let replay = replay
        .json::<Value>()
        .await
        .expect("replayed cancellation JSON");
    assert_eq!(replay["status"], "cancelled");

    let key = world
        .client
        .get(format!("{}/self/v1/key", world.service_url))
        .bearer_auth(&world.current_key)
        .send()
        .await
        .expect("read key after cancellation");
    assert_eq!(key.status(), StatusCode::OK);
    let key = key
        .json::<Value>()
        .await
        .expect("key JSON after cancellation");
    assert_eq!(key["available_balance"], "10");
    let limits = world
        .client
        .get(format!("{}/self/v1/key/limits", world.service_url))
        .bearer_auth(&world.current_key)
        .send()
        .await
        .expect("read limits after cancellation");
    assert_eq!(limits.status(), StatusCode::OK);
    let limits = limits
        .json::<Value>()
        .await
        .expect("limits JSON after cancellation");
    assert_eq!(limits["concurrency"]["active"], 0);
}

#[then("cancelling the running Seedance generation is idempotent and refunds exactly once")]
async fn running_seedance_cancellation_is_safe(world: &mut TokenCenterWorld) {
    running_comfyui_cancellation_is_safe(world).await;
}

async fn create_generation_admission_key(
    world: &TokenCenterWorld,
    principal: &str,
    allowed_model: &str,
    initial_balance: &str,
    requests_per_minute: u32,
    tokens_per_minute: u64,
    max_concurrency: u32,
) -> String {
    let response = world
        .client
        .post(format!("{}/internal/v1/keys", world.service_url))
        .bearer_auth("test-service-token")
        .json(&json!({
            "principal_external_id": principal,
            "alias": principal,
            "currency": "USD",
            "initial_balance": initial_balance,
            "policy": {
                "requests_per_minute": requests_per_minute,
                "tokens_per_minute": tokens_per_minute,
                "max_concurrency": max_concurrency
            }
        }))
        .send()
        .await
        .expect("create generation admission key");
    assert_eq!(response.status(), StatusCode::CREATED);
    let issued = response
        .json::<Value>()
        .await
        .expect("generation admission key JSON");
    let existing_route = world
        .state
        .as_ref()
        .expect("state")
        .db
        .list_model_routes(Some("default"))
        .await
        .expect("list generation admission routes")
        .into_iter()
        .find(|route| route.public_model == allowed_model && route.protocol == "generation");
    if let Some(route) = existing_route {
        grant_fixture_routes(
            world,
            "default",
            Uuid::parse_str(
                issued["key_id"]
                    .as_str()
                    .expect("generation admission key id"),
            )
            .expect("generation admission key UUID"),
            &[route.id],
        )
        .await;
    }
    issued["key"]
        .as_str()
        .expect("issued generation admission key")
        .to_owned()
}

async fn call_async_generation_admission(
    world: &TokenCenterWorld,
    key: &str,
    endpoint: &str,
    model: &str,
    input: &Value,
) -> (StatusCode, Value) {
    let response = world
        .client
        .post(format!("{}{endpoint}", world.service_url))
        .bearer_auth(key)
        .header("idempotency-key", Uuid::now_v7().to_string())
        .json(&json!({"model": model, "input": input}))
        .send()
        .await
        .expect("call asynchronous generation admission");
    let status = response.status();
    let body = response
        .json::<Value>()
        .await
        .expect("generation admission response JSON");
    (status, body)
}

async fn assert_generation_admission_matrix(
    world: &mut TokenCenterWorld,
    driver: &str,
    model: &str,
    billing_unit: &str,
    input: Value,
) {
    stop_test_worker(world).await;
    let mock_url = world.mock.as_ref().expect("mock server").uri();
    let endpoint = if driver == "comfyui" {
        "/v1/images/generations"
    } else {
        "/v1/videos/generations"
    };
    let config = if driver == "comfyui" {
        json!({
            "base_url": mock_url,
            "api_prefix": "",
            "workflow_id": "admission-workflow",
            "workflow_template": {
                "1": {"inputs": {
                    "width": {"$mtc_param": "width"},
                    "height": {"$mtc_param": "height"},
                    "batch_size": {"$mtc_param": "batch_size"}
                }}
            }
        })
    } else {
        json!({"base_url": mock_url})
    };
    let upstream = world
        .client
        .post(format!("{}/internal/v1/upstreams", world.service_url))
        .bearer_auth("test-service-token")
        .json(&json!({
            "name": format!("{model}-upstream"),
            "driver": driver,
            "config": config,
            "credential": {"type": "none"}
        }))
        .send()
        .await
        .expect("create admission upstream");
    assert_eq!(upstream.status(), StatusCode::CREATED);
    let upstream = upstream
        .json::<Value>()
        .await
        .expect("admission upstream JSON");
    let route = world
        .client
        .post(format!("{}/internal/v1/model-routes", world.service_url))
        .bearer_auth("test-service-token")
        .json(&json!({
            "public_model": model,
            "upstream_account_ids": [upstream["id"]],
            "upstream_model": if driver == "comfyui" { "admission-workflow" } else { "seedance-admission" },
            "protocol": "generation",
            "custom_model_confirmed": true
        }))
        .send()
        .await
        .expect("create admission route");
    assert_eq!(route.status(), StatusCode::CREATED);
    let price = world
        .client
        .post(format!(
            "{}/internal/v1/generation-prices/USD/{model}",
            world.service_url
        ))
        .bearer_auth("test-service-token")
        .json(&json!({"billing_unit": billing_unit, "price_per_unit": "0.1"}))
        .send()
        .await
        .expect("create admission price");
    assert_eq!(price.status(), StatusCode::OK);

    let forbidden = create_generation_admission_key(
        world,
        &format!("{model}-forbidden"),
        "another-model",
        "10",
        60,
        10_000_000,
        8,
    )
    .await;
    let (status, body) =
        call_async_generation_admission(world, &forbidden, endpoint, model, &input).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    assert_eq!(body["error"]["code"], "forbidden");

    let quota = create_generation_admission_key(
        world,
        &format!("{model}-quota"),
        model,
        "0",
        60,
        10_000_000,
        8,
    )
    .await;
    let (status, body) =
        call_async_generation_admission(world, &quota, endpoint, model, &input).await;
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS, "{body}");
    assert_eq!(body["error"]["code"], "insufficient_quota");
    assert_eq!(body["error"]["reason"], "balance_exhausted");

    let rpm = create_generation_admission_key(
        world,
        &format!("{model}-rpm"),
        model,
        "10",
        1,
        10_000_000,
        8,
    )
    .await;
    let (first_status, first_body) =
        call_async_generation_admission(world, &rpm, endpoint, model, &input).await;
    assert_eq!(first_status, StatusCode::ACCEPTED, "{first_body}");
    let (mut status, mut body) =
        call_async_generation_admission(world, &rpm, endpoint, model, &input).await;
    if status == StatusCode::ACCEPTED {
        (status, body) =
            call_async_generation_admission(world, &rpm, endpoint, model, &input).await;
    }
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS, "{body}");
    assert_eq!(body["error"]["reason"], "rpm_exhausted");

    let tpm =
        create_generation_admission_key(world, &format!("{model}-tpm"), model, "10", 60, 1, 8)
            .await;
    let (status, body) =
        call_async_generation_admission(world, &tpm, endpoint, model, &input).await;
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS, "{body}");
    assert_eq!(body["error"]["reason"], "tpm_exhausted");

    let concurrency = create_generation_admission_key(
        world,
        &format!("{model}-concurrency"),
        model,
        "10",
        60,
        10_000_000,
        1,
    )
    .await;
    let (first_status, first_body) =
        call_async_generation_admission(world, &concurrency, endpoint, model, &input).await;
    assert_eq!(first_status, StatusCode::ACCEPTED, "{first_body}");
    let (status, body) =
        call_async_generation_admission(world, &concurrency, endpoint, model, &input).await;
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS, "{body}");
    assert_eq!(body["error"]["reason"], "concurrency_exhausted");

    let received = world
        .mock
        .as_ref()
        .expect("mock server")
        .received_requests()
        .await
        .expect("mock request journal");
    assert!(received.is_empty(), "admission must precede upstream work");
}

#[then(
    "the asynchronous ComfyUI image endpoint rejects permission quota RPM TPM and concurrency violations"
)]
async fn comfyui_image_admission_matrix(world: &mut TokenCenterWorld) {
    assert_generation_admission_matrix(
        world,
        "comfyui",
        "comfy-admission-image",
        "megapixel",
        json!({"parameters": {"width": 512, "height": 512, "batch_size": 1}}),
    )
    .await;
}

#[then(
    "the asynchronous Seedance video endpoint rejects permission quota RPM TPM and concurrency violations"
)]
async fn seedance_video_admission_matrix(world: &mut TokenCenterWorld) {
    assert_generation_admission_matrix(
        world,
        "volcengine-seedance",
        "seedance-admission-video",
        "second",
        json!({"duration": 5, "content": [{"text": "mock video"}]}),
    )
    .await;
}

#[when("the generation worker is stopped before it can submit upstream")]
async fn stop_generation_worker(world: &mut TokenCenterWorld) {
    stop_test_worker(world).await;
}

#[when("a durable ComfyUI manifest is persisted before terminal settlement")]
async fn persist_comfyui_manifest_before_terminal_settlement(world: &mut TokenCenterWorld) {
    let state = world.state.as_ref().expect("test state");
    let job_id = world.generation_job_id.expect("ComfyUI generation job id");
    let submitting_worker = "manifest-submitting-worker";
    let claimed = state
        .db
        .claim_generation_job(submitting_worker)
        .await
        .expect("claim queued manifest job")
        .expect("queued manifest job");
    assert_eq!(claimed.job_id, job_id);
    let submission_nonce = Uuid::now_v7();
    state
        .db
        .mark_generation_submitting(job_id, submitting_worker, submission_nonce)
        .await
        .expect("mark manifest job submitting");
    state
        .db
        .mark_generation_submitted(
            job_id,
            submitting_worker,
            submission_nonce,
            "manifest-recovery-upstream-job",
        )
        .await
        .expect("mark manifest job submitted");

    // Advance this isolated fixture to its persisted retry deadline instead of
    // relying on a wall-clock sleep with a narrow scheduling margin.
    let inspection = AnyPool::connect(&state.config.database_url)
        .await
        .expect("connect generation retry clock inspector");
    let advanced = sqlx::query(
        "UPDATE generation_jobs SET next_attempt_at = 0 WHERE id = $1 AND status = 'running' AND lease_owner IS NULL",
    )
    .bind(job_id.to_string())
    .execute(&inspection)
    .await
    .expect("advance durable manifest retry clock");
    assert_eq!(advanced.rows_affected(), 1);
    inspection.close().await;
    let settlement_worker = "manifest-settlement-worker";
    let running = state
        .db
        .claim_generation_job(settlement_worker)
        .await
        .expect("claim running manifest job")
        .expect("running manifest job");
    assert_eq!(running.job_id, job_id);
    let attempt_nonce = Uuid::now_v7();
    let staging_lease = match state
        .db
        .begin_archive_staging_attempt(BeginArchiveStagingInput {
            key: ArchiveStagingKey::new(
                ArchiveStagingOwner::GenerationJob(job_id),
                ArchiveStagingPurpose::Assets,
                attempt_nonce,
            )
            .expect("valid generation staging key"),
            intent_digest: ArchiveStagingIntentDigest::new("b".repeat(64))
                .expect("fixed non-secret typed test intent"),
            lease_token: Uuid::now_v7(),
            lease_owner: ArchiveStagingLeaseOwner::new("manifest-settlement-worker")
                .expect("safe test lease owner"),
        })
        .await
        .expect("begin durable generation staging intent")
    {
        BeginArchiveStagingResult::Created(lease) => lease,
        other => panic!("unexpected generation staging begin result: {other:?}"),
    };
    let object_locator = format!("{}/asset-0", staging_lease.key.canonical_prefix());
    let body = bytes::Bytes::from_static(b"durable-manifest-image");
    state
        .archive
        .put(&object_locator, body.clone())
        .await
        .expect("persist durable manifest object");
    let manifest = GenerationStagedAssets {
        attempt_nonce,
        billed_units: 1,
        assets: vec![ArchivedGenerationAsset {
            asset_id: Uuid::now_v7(),
            index: 0,
            object_locator,
            mime_type: "image/png".to_owned(),
            size_bytes: i64::try_from(body.len()).expect("manifest body size"),
            filename: "recovered.png".to_owned(),
        }],
    };
    assert!(
        state
            .db
            .save_generation_staged_assets_staged(
                job_id,
                settlement_worker,
                &manifest,
                &staging_lease,
            )
            .await
            .expect("persist exact generation manifest and binding")
    );
    state
        .db
        .reschedule_generation_job(job_id, settlement_worker, 0, None)
        .await
        .expect("simulate crash before terminal settlement");
}

#[then("the restarted worker settles the durable manifest without contacting ComfyUI")]
async fn restarted_worker_recovers_comfyui_manifest(world: &mut TokenCenterWorld) {
    let state = world.state.clone().expect("test state");
    let (worker_shutdown, worker_task) = spawn_test_worker(state);
    world.worker_shutdown = Some(worker_shutdown);
    world.worker_task = Some(worker_task);
    let job_id = world.generation_job_id.expect("ComfyUI generation job id");
    for _ in 0..30 {
        let detail = world
            .client
            .get(format!(
                "{}/self/v1/generations/{job_id}",
                world.service_url
            ))
            .bearer_auth(&world.current_key)
            .send()
            .await
            .expect("recovered generation status")
            .json::<Value>()
            .await
            .expect("recovered generation status JSON");
        if detail["status"] == "succeeded" {
            assert_eq!(detail["cost"], "0.2");
            assert_eq!(detail["billed_units"], 1);
            assert_eq!(detail["assets"].as_array().map(Vec::len), Some(1));
            let asset_id = detail["assets"][0]["asset_id"]
                .as_str()
                .expect("recovered asset id");
            let downloaded = world
                .client
                .get(format!(
                    "{}/self/v1/generations/{job_id}/assets/{asset_id}",
                    world.service_url
                ))
                .bearer_auth(&world.current_key)
                .send()
                .await
                .expect("download recovered manifest asset");
            assert_eq!(downloaded.status(), StatusCode::OK);
            assert_eq!(
                downloaded.bytes().await.expect("recovered manifest bytes"),
                bytes::Bytes::from_static(b"durable-manifest-image")
            );
            let upstream_requests = world
                .mock
                .as_ref()
                .expect("mock server")
                .received_requests()
                .await
                .expect("request recording enabled")
                .into_iter()
                .filter(|request| {
                    matches!(
                        request.url.path(),
                        "/prompt" | "/history/manifest-recovery-upstream-job" | "/view"
                    )
                })
                .count();
            assert_eq!(upstream_requests, 0);
            world.response = detail;
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    }
    panic!("durable manifest was not recovered: {}", world.response);
}

#[then("the ComfyUI generation succeeds with a proxied image costing 0.2")]
async fn comfyui_generation_succeeds(world: &mut TokenCenterWorld) {
    let job_id = world.generation_job_id.expect("ComfyUI generation job id");
    for _ in 0..30 {
        let value = world
            .client
            .get(format!(
                "{}/self/v1/generations/{job_id}",
                world.service_url
            ))
            .bearer_auth(&world.current_key)
            .send()
            .await
            .expect("ComfyUI generation status")
            .json::<Value>()
            .await
            .expect("ComfyUI generation status JSON");
        if value["status"] == "succeeded" {
            assert_eq!(value["billed_units"], 1);
            assert_eq!(value["cost"], "0.2");
            assert_eq!(value["assets"].as_array().map(Vec::len), Some(1));
            assert_eq!(value["assets"][0]["mime_type"], "image/png");
            assert_eq!(value["assets"][0]["filename"], "result.png");
            assert_eq!(value["result"]["assets"], value["assets"]);
            assert!(!value.to_string().contains("objects/blake3/"));
            assert!(
                !value
                    .to_string()
                    .contains("successful-comfy-sensitive-token")
            );
            assert!(!value.to_string().contains("provider/private"));
            let stored = world
                .state
                .as_ref()
                .expect("test state")
                .db
                .generation_job(world.stable_key_id.expect("ComfyUI key id"), job_id)
                .await
                .expect("stored successful ComfyUI generation");
            let stored_result = stored.result.expect("safe ComfyUI result").to_string();
            assert!(!stored_result.contains("successful-comfy-sensitive-token"));
            assert!(!stored_result.contains("provider/private"));
            let asset_id = value["assets"][0]["asset_id"]
                .as_str()
                .expect("ComfyUI image asset id");
            let downloaded = world
                .client
                .get(format!(
                    "{}/self/v1/generations/{job_id}/assets/{asset_id}",
                    world.service_url
                ))
                .bearer_auth(&world.current_key)
                .send()
                .await
                .expect("download ComfyUI PNG");
            assert_eq!(downloaded.status(), StatusCode::OK);
            assert_eq!(
                downloaded.bytes().await.expect("downloaded PNG bytes"),
                bytes::Bytes::from_static(b"mock-png-content")
            );
            assert_generation_stats(world, "comfy-public", "0.2").await;
            world.response = value;
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    }
    panic!("ComfyUI generation did not complete: {}", world.response);
}

#[then("the assetless ComfyUI success fails safely and refunds its entire reservation")]
async fn assetless_comfyui_success_is_refunded(world: &mut TokenCenterWorld) {
    assert_generation_failure_is_sanitized_and_refunded(
        world,
        "comfyui_missing_assets",
        &["provider-sensitive-comfy-token", "provider/private"],
    )
    .await;
}

#[then("the oversized ComfyUI manifest fails before downloads and refunds its reservation")]
async fn oversized_comfyui_manifest_is_refunded(world: &mut TokenCenterWorld) {
    assert_generation_failure_is_sanitized_and_refunded(world, "comfyui_asset_limit_exceeded", &[])
        .await;
}

async fn assert_generation_failure_is_sanitized_and_refunded(
    world: &mut TokenCenterWorld,
    expected_error_code: &str,
    forbidden: &[&str],
) {
    let job_id = world.generation_job_id.expect("generation job id");
    for _ in 0..30 {
        let value = world
            .client
            .get(format!(
                "{}/self/v1/generations/{job_id}",
                world.service_url
            ))
            .bearer_auth(&world.current_key)
            .send()
            .await
            .expect("assetless generation status")
            .json::<Value>()
            .await
            .expect("assetless generation status JSON");
        if value["status"] == "failed" {
            assert_eq!(value["billed_units"], 0);
            assert_eq!(value["cost"], "0");
            assert_eq!(value["error_code"], expected_error_code);
            assert_eq!(value["result"], Value::Null);
            assert_eq!(value["assets"], json!([]));
            let serialized = value.to_string();
            for secret in forbidden {
                assert!(!serialized.contains(secret));
            }
            let stored = world
                .state
                .as_ref()
                .expect("test state")
                .db
                .generation_job(world.stable_key_id.expect("generation key id"), job_id)
                .await
                .expect("stored assetless generation");
            assert_eq!(stored.result, None);
            let key = world
                .client
                .get(format!("{}/self/v1/key", world.service_url))
                .bearer_auth(&world.current_key)
                .send()
                .await
                .expect("key after assetless generation")
                .json::<Value>()
                .await
                .expect("key after assetless generation JSON");
            assert_eq!(key["available_balance"], "10");
            world.response = value;
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    }
    panic!("assetless generation did not fail: {}", world.response);
}

#[given("the mock ComfyUI upstream completes an MP4 video workflow")]
async fn mock_comfyui_video_generation(world: &mut TokenCenterWorld) {
    let server = world.mock.as_ref().expect("mock server");
    Mock::given(method("POST"))
        .and(path("/prompt"))
        .and(header_exists("idempotency-key"))
        .and(body_partial_json(json!({
            "prompt": {
                "12": {
                    "class_type": "VHS_VideoCombine",
                    "inputs": {"frame_rate": 24}
                }
            }
        })))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"prompt_id": "comfy-video"})))
        .expect(1)
        .mount(server)
        .await;
    Mock::given(method("GET"))
        .and(path("/history/comfy-video"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "comfy-video": {
                "status": {"status_str": "success", "completed": true},
                "outputs": {
                    "12": {
                        "videos": [{
                            "filename": "result.mp4",
                            "subfolder": "videos",
                            "type": "output"
                        }]
                    }
                }
            }
        })))
        .expect(1)
        .mount(server)
        .await;
    Mock::given(method("GET"))
        .and(path("/view"))
        .and(query_param("filename", "result.mp4"))
        .and(query_param("subfolder", "videos"))
        .and(query_param("type", "output"))
        .and(header("range", "bytes=0-0"))
        .respond_with(
            ResponseTemplate::new(206)
                .insert_header("content-type", "video/mp4")
                .insert_header("content-range", "bytes 0-0/24")
                .set_body_bytes(b"m"),
        )
        .with_priority(1)
        .expect(1)
        .mount(server)
        .await;
    Mock::given(method("GET"))
        .and(path("/view"))
        .and(query_param("filename", "result.mp4"))
        .and(query_param("subfolder", "videos"))
        .and(query_param("type", "output"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("content-type", "video/mp4")
                .set_body_bytes(b"mock-comfy-video-content"),
        )
        .with_priority(10)
        .mount(server)
        .await;
}

#[when("the service creates a metered ComfyUI video route and key")]
async fn create_comfyui_video_route_and_key(world: &mut TokenCenterWorld) {
    create_metered_comfyui_route_and_key(
        world,
        "comfy-video-public",
        "video-workflow-v1",
        json!({
            "12": {
                "class_type": "VHS_VideoCombine",
                "inputs": {"frame_rate": {"$mtc_param": "frame_rate"}}
            }
        }),
        "video-user",
        "video",
    )
    .await;
}

#[when("the client creates a ComfyUI video generation")]
async fn create_comfyui_video_generation(world: &mut TokenCenterWorld) {
    let response = world
        .client
        .post(format!("{}/v1/videos/generations", world.service_url))
        .bearer_auth(&world.current_key)
        .json(&json!({
            "model": "comfy-video-public",
            "input": {
                "parameters": {"frame_rate": 24}
            }
        }))
        .send()
        .await
        .expect("create ComfyUI video generation");
    world.status = Some(response.status());
    world.response = response
        .json()
        .await
        .expect("ComfyUI video generation JSON");
    world.generation_job_id = world.response["job_id"]
        .as_str()
        .and_then(|value| Uuid::parse_str(value).ok());
}

#[then("the ComfyUI video is available through self service with proxied content and cost 0.2")]
async fn comfyui_video_generation_succeeds(world: &mut TokenCenterWorld) {
    let job_id = world
        .generation_job_id
        .expect("ComfyUI video generation job id");
    for _ in 0..30 {
        let detail = world
            .client
            .get(format!(
                "{}/self/v1/generations/{job_id}",
                world.service_url
            ))
            .bearer_auth(&world.current_key)
            .send()
            .await
            .expect("ComfyUI video self-service detail");
        assert_eq!(detail.status(), StatusCode::OK);
        let detail: Value = detail
            .json()
            .await
            .expect("ComfyUI video self-service detail JSON");
        if detail["status"] == "succeeded" {
            assert_eq!(detail["billed_units"], 1);
            assert_eq!(detail["cost"], "0.2");
            assert_eq!(detail["result"]["provider"]["status"], "success");
            let asset = &detail["assets"][0];
            assert_eq!(asset["index"], 0);
            assert_eq!(asset["mime_type"], "video/mp4");
            assert_eq!(asset["size_bytes"], 0);
            assert_eq!(asset["filename"], "result.mp4");
            assert_eq!(detail["result"]["assets"][0], *asset);
            assert!(
                !detail.to_string().contains("objects/blake3/"),
                "self-service metadata must not expose an internal archive locator"
            );
            let asset_id = asset["asset_id"]
                .as_str()
                .and_then(|value| Uuid::parse_str(value).ok())
                .expect("ComfyUI video asset id");

            let downloaded = world
                .client
                .get(format!(
                    "{}/self/v1/generations/{job_id}/assets/{asset_id}",
                    world.service_url
                ))
                .bearer_auth(&world.current_key)
                .send()
                .await
                .expect("download ComfyUI video asset");
            assert_eq!(downloaded.status(), StatusCode::OK);
            assert_eq!(
                downloaded
                    .headers()
                    .get(reqwest::header::CONTENT_TYPE)
                    .and_then(|value| value.to_str().ok()),
                Some("video/mp4")
            );
            assert_eq!(
                downloaded
                    .bytes()
                    .await
                    .expect("downloaded ComfyUI video bytes"),
                bytes::Bytes::from_static(b"mock-comfy-video-content")
            );

            let other_key = world
                .client
                .post(format!("{}/internal/v1/keys", world.service_url))
                .bearer_auth("test-service-token")
                .json(&json!({
                    "principal_external_id": "other-asset-user",
                    "alias": "other-asset-user"
                }))
                .send()
                .await
                .expect("create unrelated asset key");
            assert_eq!(other_key.status(), StatusCode::CREATED);
            let other_key: Value = other_key.json().await.expect("unrelated key JSON");
            let wrong_owner = world
                .client
                .get(format!(
                    "{}/self/v1/generations/{job_id}/assets/{asset_id}",
                    world.service_url
                ))
                .bearer_auth(other_key["key"].as_str().expect("unrelated key"))
                .send()
                .await
                .expect("cross-key asset request");
            assert_eq!(wrong_owner.status(), StatusCode::NOT_FOUND);

            let operator = world
                .client
                .get(format!(
                    "{}/internal/v1/generations/{job_id}/assets/{asset_id}?tenant_external_id=default",
                    world.service_url
                ))
                .bearer_auth("test-service-token")
                .send()
                .await
                .expect("operator asset request");
            assert_eq!(operator.status(), StatusCode::OK);
            assert_eq!(
                operator.bytes().await.expect("operator asset bytes"),
                bytes::Bytes::from_static(b"mock-comfy-video-content")
            );
            let wrong_tenant = world
                .client
                .get(format!(
                    "{}/internal/v1/generations/{job_id}/assets/{asset_id}?tenant_external_id=other-tenant",
                    world.service_url
                ))
                .bearer_auth("test-service-token")
                .send()
                .await
                .expect("cross-tenant operator asset request");
            assert_eq!(wrong_tenant.status(), StatusCode::NOT_FOUND);

            let state = world.state.clone().expect("test application state");
            let key = state
                .db
                .authenticate_key(&world.current_key, state.config.key_pepper.as_bytes())
                .await
                .expect("authenticate ComfyUI video key");
            let stored = state
                .db
                .generation_asset_for_key(
                    key.key_id,
                    job_id,
                    asset_id,
                    state.config.key_pepper.as_bytes(),
                )
                .await
                .expect("stored ComfyUI video asset");
            assert_eq!(stored.view.mime_type, "video/mp4");
            assert_eq!(stored.view.filename, "result.mp4");
            assert!(matches!(
                stored.source,
                memeloop_token_center::model::GenerationAssetSource::Provider { .. }
            ));

            let list = world
                .client
                .get(format!("{}/self/v1/generations", world.service_url))
                .bearer_auth(&world.current_key)
                .send()
                .await
                .expect("ComfyUI video self-service list");
            assert_eq!(list.status(), StatusCode::OK);
            let list: Value = list
                .json()
                .await
                .expect("ComfyUI video self-service list JSON");
            assert_eq!(list.as_array().map(Vec::len), Some(1));
            assert_eq!(list[0]["job_id"], job_id.to_string());
            assert_eq!(list[0]["assets"][0], *asset);
            assert!(!list.to_string().contains("objects/blake3/"));

            let key = world
                .client
                .get(format!("{}/self/v1/key", world.service_url))
                .bearer_auth(&world.current_key)
                .send()
                .await
                .expect("key after ComfyUI video generation");
            assert_eq!(key.status(), StatusCode::OK);
            let key: Value = key
                .json()
                .await
                .expect("key after ComfyUI video generation JSON");
            assert_eq!(key["available_balance"], "9.8");
            assert_generation_stats(world, "comfy-video-public", "0.2").await;
            world.response = detail;
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    }
    panic!(
        "ComfyUI video generation did not complete: {}",
        world.response
    );
}

#[given("the mock OpenAI Images upstream returns a generated icon")]
async fn mock_openai_image_generation(world: &mut TokenCenterWorld) {
    Mock::given(method("POST"))
        .and(path("/v1/images/generations"))
        .and(header("authorization", "Bearer image-secret"))
        .and(header_exists("idempotency-key"))
        .and(body_partial_json(json!({
            "model": "gpt-image-upstream",
            "prompt": "a compact token loop icon"
        })))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "created": 1,
            "data": [{"b64_json": "bW9jay1wbmc="}]
        })))
        .expect(2)
        .mount(world.mock.as_ref().expect("mock server"))
        .await;
}

#[given("the mock OpenAI Images upstream returns a generated icon without requiring idempotency")]
async fn mock_non_idempotent_openai_image_generation(world: &mut TokenCenterWorld) {
    Mock::given(method("POST"))
        .and(path("/v1/images/generations"))
        .and(header("authorization", "Bearer image-secret"))
        .and(body_partial_json(json!({
            "model": "gpt-image-upstream",
            "prompt": "a compact token loop icon"
        })))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "created": 1,
            "data": [{"b64_json": "bW9jay1wbmc="}]
        })))
        .expect(1)
        .mount(world.mock.as_ref().expect("mock server"))
        .await;
}

#[given("the mock OpenAI Images upstream returns an exact-origin signed URL")]
async fn mock_openai_image_url_generation(world: &mut TokenCenterWorld) {
    let mock_url = world.mock.as_ref().expect("mock server").uri();
    Mock::given(method("POST"))
        .and(path("/v1/images/generations"))
        .and(header("authorization", "Bearer image-secret"))
        .and(header_exists("idempotency-key"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "created": 1,
            "id": "provider-secret-response-id",
            "debug_url": "https://provider.invalid/debug?token=must-not-leak",
            "data": [{
                "url": format!("{mock_url}/generated/SECRET_TOKEN.png?token=must-not-leak"),
                "provider_trace": "must-not-leak"
            }],
            "usage": {"total_tokens": 7, "provider_debug": "must-not-leak"}
        })))
        .expect(1)
        .mount(world.mock.as_ref().expect("mock server"))
        .await;
    Mock::given(method("GET"))
        .and(path("/generated/SECRET_TOKEN.png"))
        .and(query_param("token", "must-not-leak"))
        .and(header("authorization", "Bearer image-secret"))
        .and(header("range", "bytes=0-0"))
        .respond_with(
            ResponseTemplate::new(206)
                .insert_header("content-type", "image/png")
                .insert_header("content-range", "bytes 0-0/13")
                .insert_header("accept-ranges", "bytes")
                .set_body_bytes(b"e"),
        )
        .with_priority(1)
        .expect(1)
        .mount(world.mock.as_ref().expect("mock server"))
        .await;
    Mock::given(method("GET"))
        .and(path("/generated/SECRET_TOKEN.png"))
        .and(query_param("token", "must-not-leak"))
        .and(header("authorization", "Bearer image-secret"))
        .and(header("range", "bytes=999-1000"))
        .respond_with(
            ResponseTemplate::new(416)
                .insert_header("content-range", "bytes */13")
                .insert_header("accept-ranges", "bytes"),
        )
        .with_priority(1)
        .expect(1)
        .mount(world.mock.as_ref().expect("mock server"))
        .await;
    Mock::given(method("GET"))
        .and(path("/generated/SECRET_TOKEN.png"))
        .and(query_param("token", "must-not-leak"))
        .and(header("authorization", "Bearer image-secret"))
        .and(header("range", "bytes=2-5"))
        .respond_with(
            ResponseTemplate::new(206)
                .insert_header("content-type", "image/png")
                .insert_header("content-range", "bytes 2-5/13")
                .insert_header("accept-ranges", "bytes")
                .set_body_bytes(b"act-"),
        )
        .with_priority(1)
        .expect(1)
        .mount(world.mock.as_ref().expect("mock server"))
        .await;
    Mock::given(method("GET"))
        .and(path("/generated/SECRET_TOKEN.png"))
        .and(query_param("token", "must-not-leak"))
        .and(header("authorization", "Bearer image-secret"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("content-type", "image/png")
                .insert_header("accept-ranges", "bytes")
                .set_body_bytes(b"exact-url-png"),
        )
        .with_priority(10)
        .expect(2)
        .mount(world.mock.as_ref().expect("mock server"))
        .await;
}

#[given("the mock OpenAI Images asset returns malformed range contracts")]
async fn mock_malformed_openai_image_ranges(world: &mut TokenCenterWorld) {
    let mock_url = world.mock.as_ref().expect("mock server").uri();
    Mock::given(method("POST"))
        .and(path("/v1/images/generations"))
        .and(header("authorization", "Bearer image-secret"))
        .and(header_exists("idempotency-key"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "created": 1,
            "data": [{"url": format!("{mock_url}/generated/malformed-range.png?token=must-not-leak")}]
        })))
        .expect(1)
        .mount(world.mock.as_ref().expect("mock server"))
        .await;
    Mock::given(method("GET"))
        .and(path("/generated/malformed-range.png"))
        .and(header("range", "bytes=0-0"))
        .respond_with(
            ResponseTemplate::new(206)
                .insert_header("content-range", "bytes 0-0/13")
                .set_body_bytes(b"e"),
        )
        .with_priority(1)
        .expect(1)
        .mount(world.mock.as_ref().expect("mock server"))
        .await;
    Mock::given(method("GET"))
        .and(path("/generated/malformed-range.png"))
        .and(header("range", "bytes=1-1"))
        .respond_with(ResponseTemplate::new(206).set_body_bytes(b"x"))
        .with_priority(1)
        .expect(1)
        .mount(world.mock.as_ref().expect("mock server"))
        .await;
    Mock::given(method("GET"))
        .and(path("/generated/malformed-range.png"))
        .and(header("range", "bytes=2-2"))
        .respond_with(
            ResponseTemplate::new(206)
                .insert_header("content-range", "bytes 3-3/13")
                .set_body_bytes(b"x"),
        )
        .with_priority(1)
        .expect(1)
        .mount(world.mock.as_ref().expect("mock server"))
        .await;
    Mock::given(method("GET"))
        .and(path("/generated/malformed-range.png"))
        .and(header("range", "bytes=4-6"))
        .respond_with(
            ResponseTemplate::new(206)
                .insert_header("content-range", "bytes 4-6/13")
                .insert_header("content-length", "3")
                .set_body_bytes(b"xy"),
        )
        .with_priority(1)
        .expect(1)
        .mount(world.mock.as_ref().expect("mock server"))
        .await;
    Mock::given(method("GET"))
        .and(path("/generated/malformed-range.png"))
        .and(header("range", "bytes=7-7"))
        .respond_with(
            ResponseTemplate::new(206)
                .insert_header("content-range", "bytes 7-7/13")
                .insert_header("content-length", "1")
                .set_body_bytes(b"xy"),
        )
        .with_priority(1)
        .expect(1)
        .mount(world.mock.as_ref().expect("mock server"))
        .await;
    Mock::given(method("GET"))
        .and(path("/generated/malformed-range.png"))
        .and(header("range", "bytes=999-1000"))
        .respond_with(
            ResponseTemplate::new(416)
                .insert_header("content-range", "bytes */1001")
                .set_body_bytes(Vec::<u8>::new()),
        )
        .with_priority(1)
        .expect(1)
        .mount(world.mock.as_ref().expect("mock server"))
        .await;
    Mock::given(method("GET"))
        .and(path("/generated/malformed-range.png"))
        .respond_with(
            ResponseTemplate::new(206)
                .insert_header("content-range", "bytes 0-12/13")
                .set_body_bytes(b"exact-url-png"),
        )
        .with_priority(10)
        .expect(1)
        .mount(world.mock.as_ref().expect("mock server"))
        .await;
}

#[given("the mock OpenAI Images upstream returns an empty signed URL asset")]
async fn mock_empty_openai_image_url_generation(world: &mut TokenCenterWorld) {
    let mock_url = world.mock.as_ref().expect("mock server").uri();
    Mock::given(method("POST"))
        .and(path("/v1/images/generations"))
        .and(header("authorization", "Bearer image-secret"))
        .and(header_exists("idempotency-key"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "created": 1,
            "data": [{"url": format!("{mock_url}/generated/empty.png?token=must-not-leak")}]
        })))
        .expect(1)
        .mount(world.mock.as_ref().expect("mock server"))
        .await;
    Mock::given(method("GET"))
        .and(path("/generated/empty.png"))
        .and(query_param("token", "must-not-leak"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("content-type", "image/png")
                .set_body_bytes(Vec::<u8>::new()),
        )
        .expect(1)
        .mount(world.mock.as_ref().expect("mock server"))
        .await;
}

#[given("the mock OpenAI Images upstream returns a missing signed URL asset")]
async fn mock_missing_openai_image_url_generation(world: &mut TokenCenterWorld) {
    let mock_url = world.mock.as_ref().expect("mock server").uri();
    Mock::given(method("POST"))
        .and(path("/v1/images/generations"))
        .and(header("authorization", "Bearer image-secret"))
        .and(header_exists("idempotency-key"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "created": 1,
            "data": [{"url": format!("{mock_url}/generated/missing.png?token=must-not-leak")}]
        })))
        .expect(1)
        .mount(world.mock.as_ref().expect("mock server"))
        .await;
    Mock::given(method("GET"))
        .and(path("/generated/missing.png"))
        .and(query_param("token", "must-not-leak"))
        .and(header("authorization", "Bearer image-secret"))
        .and(header("range", "bytes=0-0"))
        .respond_with(ResponseTemplate::new(404))
        .expect(1)
        .mount(world.mock.as_ref().expect("mock server"))
        .await;
}

#[given("the mock OpenAI Images upstream returns an expired signed URL asset")]
async fn mock_expired_openai_image_url_generation(world: &mut TokenCenterWorld) {
    let mock_url = world.mock.as_ref().expect("mock server").uri();
    Mock::given(method("POST"))
        .and(path("/v1/images/generations"))
        .and(header("authorization", "Bearer image-secret"))
        .and(header_exists("idempotency-key"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "created": 1,
            "data": [{"url": format!("{mock_url}/generated/expired.png?expires=1&token=must-not-leak")}]
        })))
        .expect(1)
        .mount(world.mock.as_ref().expect("mock server"))
        .await;
}

#[given("the mock OpenAI Images upstream returns a one-use signed URL asset")]
async fn mock_one_use_openai_image_url_generation(world: &mut TokenCenterWorld) {
    world.provider_asset_reads_repeatable = false;
    let mock_url = world.mock.as_ref().expect("mock server").uri();
    Mock::given(method("POST"))
        .and(path("/v1/images/generations"))
        .and(header("authorization", "Bearer image-secret"))
        .and(header_exists("idempotency-key"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "created": 1,
            "data": [{"url": format!("{mock_url}/generated/one-use.png?token=must-not-leak")}]
        })))
        .expect(1)
        .mount(world.mock.as_ref().expect("mock server"))
        .await;
    Mock::given(method("GET"))
        .and(path("/generated/one-use.png"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("content-type", "image/png")
                .set_body_bytes(b"one-use-image"),
        )
        .expect(0)
        .mount(world.mock.as_ref().expect("mock server"))
        .await;
}

#[given("the mock OpenAI Images asset is deleted after successful validation")]
async fn mock_deleted_after_validation_image(world: &mut TokenCenterWorld) {
    let mock_url = world.mock.as_ref().expect("mock server").uri();
    Mock::given(method("POST"))
        .and(path("/v1/images/generations"))
        .and(header("authorization", "Bearer image-secret"))
        .and(header_exists("idempotency-key"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "created": 1,
            "data": [{"url": format!("{mock_url}/generated/deleted-later.png?token=must-not-leak")}]
        })))
        .expect(1)
        .mount(world.mock.as_ref().expect("mock server"))
        .await;
    Mock::given(method("GET"))
        .and(path("/generated/deleted-later.png"))
        .and(header("authorization", "Bearer image-secret"))
        .and(header("range", "bytes=0-0"))
        .respond_with(
            ResponseTemplate::new(206)
                .insert_header("content-type", "image/png")
                .insert_header("content-range", "bytes 0-0/1")
                .set_body_bytes(b"x"),
        )
        .with_priority(1)
        .expect(1)
        .mount(world.mock.as_ref().expect("mock server"))
        .await;
    Mock::given(method("GET"))
        .and(path("/generated/deleted-later.png"))
        .and(header("authorization", "Bearer image-secret"))
        .respond_with(ResponseTemplate::new(404))
        .with_priority(10)
        .expect(1)
        .mount(world.mock.as_ref().expect("mock server"))
        .await;
}

#[given("the mock OpenAI Images asset becomes empty after successful validation")]
async fn mock_empty_after_validation_image(world: &mut TokenCenterWorld) {
    let mock_url = world.mock.as_ref().expect("mock server").uri();
    Mock::given(method("POST"))
        .and(path("/v1/images/generations"))
        .and(header("authorization", "Bearer image-secret"))
        .and(header_exists("idempotency-key"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "created": 1,
            "data": [{"url": format!("{mock_url}/generated/empty-later.png?token=must-not-leak")}]
        })))
        .expect(1)
        .mount(world.mock.as_ref().expect("mock server"))
        .await;
    Mock::given(method("GET"))
        .and(path("/generated/empty-later.png"))
        .and(header("authorization", "Bearer image-secret"))
        .and(header("range", "bytes=0-0"))
        .respond_with(
            ResponseTemplate::new(206)
                .insert_header("content-type", "image/png")
                .insert_header("content-range", "bytes 0-0/1")
                .set_body_bytes(b"x"),
        )
        .with_priority(1)
        .expect(1)
        .mount(world.mock.as_ref().expect("mock server"))
        .await;
    Mock::given(method("GET"))
        .and(path("/generated/empty-later.png"))
        .and(header("authorization", "Bearer image-secret"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("content-type", "image/png")
                .set_body_bytes(Vec::<u8>::new()),
        )
        .with_priority(10)
        .expect(1)
        .mount(world.mock.as_ref().expect("mock server"))
        .await;
}

#[given("the mock OpenAI Images asset expires shortly after successful validation")]
async fn mock_expires_after_validation_image(world: &mut TokenCenterWorld) {
    let mock_url = world.mock.as_ref().expect("mock server").uri();
    let expiry = world.provider_asset_expires_at.clone();
    Mock::given(method("POST"))
        .and(path("/v1/images/generations"))
        .and(header("authorization", "Bearer image-secret"))
        .and(header_exists("idempotency-key"))
        .respond_with(move |_: &wiremock::Request| {
            // The provider issues the URL at generation, after route and key setup.
            let expires_at = memeloop_token_center::db::unix_millis().saturating_add(5_000);
            expiry.set(expires_at).expect("single image generation");
            ResponseTemplate::new(200).set_body_json(json!({
                "created": 1,
                "data": [{"url": format!("{mock_url}/generated/expires-later.png?expires={expires_at}&token=must-not-leak")}]
            }))
        })
        .expect(1)
        .mount(world.mock.as_ref().expect("mock server"))
        .await;
    Mock::given(method("GET"))
        .and(path("/generated/expires-later.png"))
        .and(header("authorization", "Bearer image-secret"))
        .and(header("range", "bytes=0-0"))
        .respond_with(
            ResponseTemplate::new(206)
                .insert_header("content-type", "image/png")
                .insert_header("content-range", "bytes 0-0/1")
                .set_body_bytes(b"x"),
        )
        .expect(1)
        .mount(world.mock.as_ref().expect("mock server"))
        .await;
}

#[given("the mock OpenAI Images upstream returns ten assets over the aggregate budget")]
async fn mock_openai_image_aggregate_limit(world: &mut TokenCenterWorld) {
    // This scenario inspects the durable pre-reaper boundary. The worker's
    // interval deliberately ticks immediately, so under a loaded test runner it
    // may first be scheduled only after cleanup_pending has been published and
    // race the object assertions below. Reaper deletion/fencing has dedicated
    // coverage; stop it before the request instead of weakening those asserts.
    stop_test_worker(world).await;
    let mock_url = world.mock.as_ref().expect("mock server").uri();
    let data = (0..10)
        .map(|index| json!({"url": format!("{mock_url}/generated/aggregate-{index}.png")}))
        .collect::<Vec<_>>();
    Mock::given(method("POST"))
        .and(path("/v1/images/generations"))
        .and(header("authorization", "Bearer image-secret"))
        .and(header_exists("idempotency-key"))
        .and(body_partial_json(json!({"n": 10})))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "created": 1,
            "data": data
        })))
        .expect(1)
        .mount(world.mock.as_ref().expect("mock server"))
        .await;
    for index in 0..10 {
        Mock::given(method("GET"))
            .and(path(format!("/generated/aggregate-{index}.png")))
            .and(header("authorization", "Bearer image-secret"))
            .and(header("range", "bytes=0-0"))
            .respond_with(
                ResponseTemplate::new(206)
                    .insert_header("content-type", "image/png")
                    .insert_header("content-range", "bytes 0-0/1")
                    .set_body_bytes(b"x"),
            )
            .expect(1)
            .mount(world.mock.as_ref().expect("mock server"))
            .await;
    }
}

#[given("the mock OpenAI Images upstream exceeds the response limit by one byte")]
async fn mock_oversized_openai_image_generation(world: &mut TokenCenterWorld) {
    Mock::given(method("POST"))
        .and(path("/v1/images/generations"))
        .and(header("authorization", "Bearer image-secret"))
        .and(header_exists("idempotency-key"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("content-type", "application/json")
                .set_body_bytes(vec![b'x'; 16 * 1024 * 1024 + 1]),
        )
        .expect(1)
        .mount(world.mock.as_ref().expect("mock server"))
        .await;
}

const IMAGE_REJECTION_BODY: &str = r#"{ "error": {"message":"image provider rejected this prompt", "code":"fixture_image_rejection"} }"#;

#[given("the mock OpenAI Images upstream returns a fixed rejection")]
async fn mock_openai_image_rejection(world: &mut TokenCenterWorld) {
    Mock::given(method("POST"))
        .and(path("/v1/images/generations"))
        .and(header("authorization", "Bearer image-secret"))
        .and(header_exists("idempotency-key"))
        .respond_with(
            ResponseTemplate::new(400)
                .insert_header("content-type", "application/json")
                .set_body_bytes(IMAGE_REJECTION_BODY.as_bytes().to_vec()),
        )
        .expect(1)
        .mount(world.mock.as_ref().expect("mock server"))
        .await;
}

#[when("the service creates a metered OpenAI Images route and key")]
async fn create_openai_image_route_and_key(world: &mut TokenCenterWorld) {
    let mock_url = world.mock.as_ref().expect("mock server").uri();
    let response = world
        .client
        .post(format!("{}/internal/v1/upstreams", world.service_url))
        .bearer_auth("test-service-token")
        .json(&json!({
            "name": "openai-images",
            "driver": "http-json",
            "config": {
                "base_url": mock_url,
                "network_scope": "private",
                "provider_asset_reads_repeatable": world.provider_asset_reads_repeatable
            },
            "credential": {"type": "api_key", "value": "image-secret"}
        }))
        .send()
        .await
        .expect("create Images upstream");
    assert_eq!(response.status(), StatusCode::CREATED);
    let account: Value = response.json().await.expect("Images account JSON");
    let response = world
        .client
        .post(format!("{}/internal/v1/model-routes", world.service_url))
        .bearer_auth("test-service-token")
        .json(&json!({
            "public_model": "gpt-image-public",
            "upstream_account_ids": [account["id"]],
            "upstream_model": "gpt-image-upstream",
            "protocol": "generation",
            "custom_model_confirmed": true
        }))
        .send()
        .await
        .expect("create Images route");
    assert_eq!(response.status(), StatusCode::CREATED);
    let route: Value = response.json().await.expect("Images route JSON");
    world.image_route_id = route["id"].as_str().and_then(|id| Uuid::parse_str(id).ok());
    world.image_route_updated_at = route["updated_at"]
        .as_i64()
        .expect("Images route updated_at");
    let response = world
        .client
        .post(format!(
            "{}/internal/v1/generation-prices/USD/gpt-image-public",
            world.service_url
        ))
        .bearer_auth("test-service-token")
        .json(&json!({"billing_unit": "image", "price_per_unit": "0.3"}))
        .send()
        .await
        .expect("create Images price");
    assert_eq!(response.status(), StatusCode::OK);
    let response = world
        .client
        .post(format!("{}/internal/v1/keys", world.service_url))
        .bearer_auth("test-service-token")
        .json(&json!({
            "principal_external_id": "image-api-user",
            "alias": "image-api",
            "currency": "USD",
            "initial_balance": "0.3",
            "policy": {}
        }))
        .send()
        .await
        .expect("create Images key");
    assert_eq!(response.status(), StatusCode::CREATED);
    let key: Value = response.json().await.expect("Images key JSON");
    world.current_key = key["key"].as_str().expect("Images key").to_owned();
    world.stable_key_id = key["key_id"]
        .as_str()
        .and_then(|id| Uuid::parse_str(id).ok());
    world.stable_account_id = key["account_id"]
        .as_str()
        .and_then(|id| Uuid::parse_str(id).ok());
    grant_fixture_model(world, "default", &key, "gpt-image-public", "generation").await;
}

#[when("the client creates an OpenAI-compatible image")]
async fn create_openai_compatible_image(world: &mut TokenCenterWorld) {
    let response = world
        .client
        .post(format!("{}/v1/images/generations", world.service_url))
        .bearer_auth(&world.current_key)
        .header("idempotency-key", "openai-image-stable-1")
        .json(&json!({
            "model": "gpt-image-public",
            "prompt": "a compact token loop icon",
            "n": 1,
            "size": "1024x1024"
        }))
        .send()
        .await
        .expect("create OpenAI-compatible image");
    world.status = Some(response.status());
    world.synchronous_request_id = response
        .headers()
        .get("x-mtc-request-id")
        .and_then(|value| value.to_str().ok())
        .and_then(|value| Uuid::parse_str(value).ok());
    world.synchronous_response_content_length = response
        .content_length()
        .map(|value| usize::try_from(value).expect("Images Content-Length fits the platform"));
    world.synchronous_response_body = response
        .bytes()
        .await
        .expect("Images response body")
        .to_vec();
    world.response =
        serde_json::from_slice(&world.synchronous_response_body).expect("Images response JSON");
}

#[when("the client creates an OpenAI-compatible image without an idempotency key")]
async fn create_non_idempotent_openai_compatible_image(world: &mut TokenCenterWorld) {
    let response = world
        .client
        .post(format!("{}/v1/images/generations", world.service_url))
        .bearer_auth(&world.current_key)
        .json(&json!({
            "model": "gpt-image-public",
            "prompt": "a compact token loop icon",
            "n": 1,
            "size": "1024x1024"
        }))
        .send()
        .await
        .expect("create non-idempotent OpenAI-compatible image");
    world.status = Some(response.status());
    world.synchronous_request_id = response
        .headers()
        .get("x-mtc-request-id")
        .and_then(|value| value.to_str().ok())
        .and_then(|value| Uuid::parse_str(value).ok());
    world.response = response
        .json()
        .await
        .expect("non-idempotent Images response JSON");
}

#[when("the client creates ten OpenAI-compatible images in one request")]
async fn create_ten_openai_compatible_images(world: &mut TokenCenterWorld) {
    let grant = world
        .client
        .post(format!(
            "{}/internal/v1/accounts/{}/grants",
            world.service_url,
            world.stable_account_id.expect("Images account id")
        ))
        .bearer_auth("test-service-token")
        .header("idempotency-key", "image-aggregate-budget-credit")
        .json(&json!({"amount": "2.7", "source": "aggregate-budget-test"}))
        .send()
        .await
        .expect("grant aggregate image test credit");
    assert_eq!(grant.status(), StatusCode::CREATED);
    let response = world
        .client
        .post(format!("{}/v1/images/generations", world.service_url))
        .bearer_auth(&world.current_key)
        .header("idempotency-key", "openai-image-aggregate-budget")
        .json(&json!({
            "model": "gpt-image-public",
            "prompt": "ten bounded icons",
            "n": 10,
            "size": "1024x1024"
        }))
        .send()
        .await
        .expect("create ten OpenAI-compatible images");
    world.status = Some(response.status());
    world.synchronous_request_id = response
        .headers()
        .get("x-mtc-request-id")
        .and_then(|value| value.to_str().ok())
        .and_then(|value| Uuid::parse_str(value).ok());
    world.response = response
        .json()
        .await
        .expect("aggregate Images response JSON");
}

async fn replay_openai_compatible_image(world: &TokenCenterWorld) -> reqwest::Response {
    world
        .client
        .post(format!("{}/v1/images/generations", world.service_url))
        .bearer_auth(&world.current_key)
        .header("idempotency-key", "openai-image-stable-1")
        .json(&json!({
            "model": "gpt-image-public",
            "prompt": "a compact token loop icon",
            "n": 1,
            "size": "1024x1024"
        }))
        .send()
        .await
        .expect("replay OpenAI-compatible image")
}

#[then("the OpenAI image response is delivered without retention and costs 0.3")]
async fn openai_image_is_archived_and_metered(world: &mut TokenCenterWorld) {
    assert_eq!(world.response["data"][0]["b64_json"], "bW9jay1wbmc=");
    let replay = replay_openai_compatible_image(world).await;
    assert_eq!(replay.status(), StatusCode::CONFLICT);
    assert_eq!(
        world.synchronous_response_content_length,
        Some(world.synchronous_response_body.len())
    );
    let expected_request_id = world
        .synchronous_request_id
        .expect("synchronous image request id")
        .to_string();
    assert_eq!(
        replay
            .headers()
            .get("x-mtc-request-id")
            .and_then(|value| value.to_str().ok()),
        Some(expected_request_id.as_str())
    );
    let replay: Value = replay.json().await.expect("unretained replay JSON");
    assert_eq!(replay["error"]["code"], "image_result_not_retained");
    let state = world.state.clone().expect("test application state");
    let archived_response = state
        .db
        .request_archive_refs(
            world.stable_key_id.expect("stable image key id"),
            world
                .synchronous_request_id
                .expect("synchronous image request id"),
        )
        .await
        .expect("OpenAI image archive references")
        .response_object
        .expect("OpenAI image response object");
    assert!(archived_response.starts_with("metadata-only-json:"));
    let mismatch = world
        .client
        .post(format!("{}/v1/images/generations", world.service_url))
        .bearer_auth(&world.current_key)
        .header("idempotency-key", "openai-image-stable-1")
        .json(&json!({
            "model": "gpt-image-public",
            "prompt": "a different image must not reuse the claim",
            "n": 1,
            "size": "1024x1024"
        }))
        .send()
        .await
        .expect("mismatched OpenAI image replay");
    assert_eq!(mismatch.status(), StatusCode::BAD_REQUEST);
    let key: Value = world
        .client
        .get(format!("{}/self/v1/key", world.service_url))
        .bearer_auth(&world.current_key)
        .send()
        .await
        .expect("image key after exact replay")
        .json()
        .await
        .expect("image key JSON after exact replay");
    assert_eq!(key["available_balance"], "0");
    let upstream_requests = world
        .mock
        .as_ref()
        .expect("mock server")
        .received_requests()
        .await
        .expect("received image upstream requests")
        .into_iter()
        .filter(|request| request.url.path() == "/v1/images/generations")
        .collect::<Vec<_>>();
    assert_eq!(upstream_requests.len(), 1);
    let upstream_idempotency = upstream_requests[0]
        .headers
        .get("idempotency-key")
        .and_then(|value| value.to_str().ok())
        .expect("derived upstream image idempotency header");
    assert!(upstream_idempotency.starts_with("mtc-img-"));
    assert_ne!(upstream_idempotency, "openai-image-stable-1");
    for _ in 0..30 {
        let stats: Value = world
            .client
            .get(format!("{}/self/v1/stats", world.service_url))
            .bearer_auth(&world.current_key)
            .send()
            .await
            .expect("image stats")
            .json()
            .await
            .expect("image stats JSON");
        // The deliberately mismatched replay is a separate non-billable
        // admission failure; it does not replace the paid image operation.
        if stats["summary"]["total_requests"] == 2 {
            assert_eq!(stats["summary"]["successful_requests"], 1);
            assert_eq!(stats["summary"]["failed_requests"], 1);
            assert_eq!(stats["summary"]["total_cost"], "0.3");
            let requests: Value = world
                .client
                .get(format!("{}/self/v1/requests?limit=10", world.service_url))
                .bearer_auth(&world.current_key)
                .send()
                .await
                .expect("image request history")
                .json()
                .await
                .expect("image request history JSON");
            let records = requests.as_array().expect("image history records");
            assert_eq!(records.len(), 2);
            let paid = records
                .iter()
                .find(|record| record["request_id"] == expected_request_id)
                .expect("original paid image operation remains visible");
            assert_eq!(paid["protocol"], "openai-image");
            assert_eq!(paid["status_code"], 200);
            assert_eq!(paid["cost"], "0.3");
            let rejected = records
                .iter()
                .find(|record| record["request_id"] != expected_request_id)
                .expect("mismatched replay has its own diagnostic identity");
            assert_eq!(rejected["status_code"], 400);
            assert_eq!(rejected["terminal_cause_code"], "gateway_pre_admission");
            assert_eq!(rejected["billing"]["billable"], false);
            let other = world
                .client
                .post(format!("{}/internal/v1/keys", world.service_url))
                .bearer_auth("test-service-token")
                .json(&json!({
                    "principal_external_id": "image-api-second-identity",
                    "alias": "image-api-second-identity",
                    "currency": "USD",
                    "initial_balance": "0.3",
                    "policy": {}
                }))
                .send()
                .await
                .expect("create second image identity")
                .json::<Value>()
                .await
                .expect("second image identity JSON");
            grant_fixture_model(world, "default", &other, "gpt-image-public", "generation").await;
            let second = world
                .client
                .post(format!("{}/v1/images/generations", world.service_url))
                .bearer_auth(other["key"].as_str().expect("second image identity secret"))
                .header("idempotency-key", "openai-image-stable-1")
                .json(&json!({
                    "model": "gpt-image-public",
                    "prompt": "a compact token loop icon",
                    "n": 1,
                    "size": "1024x1024"
                }))
                .send()
                .await
                .expect("same image idempotency key under another identity");
            assert_eq!(second.status(), StatusCode::OK);
            let upstream_idempotencies = world
                .mock
                .as_ref()
                .expect("mock server")
                .received_requests()
                .await
                .expect("cross-identity upstream image requests")
                .into_iter()
                .filter(|request| request.url.path() == "/v1/images/generations")
                .map(|request| {
                    request
                        .headers
                        .get("idempotency-key")
                        .and_then(|value| value.to_str().ok())
                        .expect("derived cross-identity idempotency header")
                        .to_owned()
                })
                .collect::<Vec<_>>();
            assert_eq!(upstream_idempotencies.len(), 2);
            assert_ne!(upstream_idempotencies[0], upstream_idempotencies[1]);
            assert!(
                upstream_idempotencies
                    .iter()
                    .all(|value| value.starts_with("mtc-img-") && value != "openai-image-stable-1")
            );
            let route_id = world.image_route_id.expect("OpenAI image route id");
            let disabled = world
                .client
                .patch(format!(
                    "{}/internal/v1/model-routes/{route_id}",
                    world.service_url
                ))
                .bearer_auth("test-service-token")
                .json(&json!({
                    "tenant_external_id": "default",
                    "enabled": false,
                    "expected_updated_at": world.image_route_updated_at
                }))
                .send()
                .await
                .expect("disable OpenAI image route after completion");
            assert_eq!(disabled.status(), StatusCode::OK);
            let route_independent_replay = replay_openai_compatible_image(world).await;
            assert_eq!(route_independent_replay.status(), StatusCode::CONFLICT);
            let key_id = world.stable_key_id.expect("OpenAI image key id");
            let suspended = world
                .client
                .patch(format!(
                    "{}/internal/v1/keys/{key_id}/status",
                    world.service_url
                ))
                .bearer_auth("test-service-token")
                .json(&json!({"status": "suspended"}))
                .send()
                .await
                .expect("suspend OpenAI image key after completion");
            assert_eq!(suspended.status(), StatusCode::OK);
            let rejected_replay = replay_openai_compatible_image(world).await;
            assert_eq!(rejected_replay.status(), StatusCode::UNAUTHORIZED);
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    panic!("OpenAI image request was not metered");
}

#[then("the non-idempotent OpenAI image is delivered and costs 0.3")]
async fn non_idempotent_openai_image_is_atomic(world: &mut TokenCenterWorld) {
    assert_eq!(world.response["data"][0]["b64_json"], "bW9jay1wbmc=");
    let request_id = world
        .synchronous_request_id
        .expect("non-idempotent synchronous image request id");
    let detail = world
        .client
        .get(format!(
            "{}/self/v1/requests/{request_id}",
            world.service_url
        ))
        .bearer_auth(&world.current_key)
        .send()
        .await
        .expect("non-idempotent image detail")
        .json::<Value>()
        .await
        .expect("non-idempotent image detail JSON");
    assert_eq!(detail["status_code"], 200);
    assert_eq!(detail["cost"], "0.3");
    assert_eq!(detail["archive_complete"], true);
    let key = world
        .client
        .get(format!("{}/self/v1/key", world.service_url))
        .bearer_auth(&world.current_key)
        .send()
        .await
        .expect("non-idempotent image key")
        .json::<Value>()
        .await
        .expect("non-idempotent image key JSON");
    assert_eq!(key["available_balance"], "0");
    let upstream_requests = world
        .mock
        .as_ref()
        .expect("mock server")
        .received_requests()
        .await
        .expect("non-idempotent upstream image requests")
        .into_iter()
        .filter(|request| request.url.path() == "/v1/images/generations")
        .collect::<Vec<_>>();
    assert_eq!(upstream_requests.len(), 1);
    assert!(!upstream_requests[0].headers.contains_key("idempotency-key"));
}

#[then("the signed URL image is proxied without exposing its secret URL")]
async fn openai_url_image_is_archived(world: &mut TokenCenterWorld) {
    assert!(!world.response.to_string().contains("must-not-leak"));
    assert!(!world.response.to_string().contains("SECRET_TOKEN"));
    let public_url = world.response["data"][0]["url"]
        .as_str()
        .expect("normalized MTC asset URL");
    assert!(public_url.starts_with("/self/v1/requests/"));
    assert!(!public_url.contains("must-not-leak"));
    let request_id = world
        .synchronous_request_id
        .expect("synchronous image request id");
    let replay = replay_openai_compatible_image(world).await;
    assert_eq!(replay.status(), StatusCode::CONFLICT);
    let expected_request_id = request_id.to_string();
    assert_eq!(
        replay
            .headers()
            .get("x-mtc-request-id")
            .and_then(|value| value.to_str().ok()),
        Some(expected_request_id.as_str())
    );
    let state = world.state.clone().expect("test application state");
    let assets = state
        .db
        .synchronous_generation_assets(request_id, state.config.key_pepper.as_bytes())
        .await
        .expect("synchronous image assets");
    assert_eq!(assets.len(), 1);
    assert_eq!(assets[0].view.mime_type, "image/png");
    assert_eq!(assets[0].view.filename, "asset-0.png");
    assert_eq!(
        public_url,
        format!(
            "/self/v1/requests/{request_id}/assets/{}",
            assets[0].view.asset_id
        )
    );
    let response_refs = state
        .db
        .request_archive_refs(
            world.stable_key_id.expect("stable image key id"),
            request_id,
        )
        .await
        .expect("URL-backed image archive references");
    assert!(
        response_refs
            .response_object
            .as_deref()
            .is_some_and(|value| value.starts_with("provider-reference-json:"))
    );
    let stored_reference = response_refs
        .response_object
        .as_deref()
        .expect("plaintext provider reference");
    let stored_reference: Value = serde_json::from_str(
        stored_reference
            .strip_prefix("provider-reference-json:")
            .expect("provider reference prefix"),
    )
    .expect("plaintext provider reference JSON");
    assert_eq!(stored_reference["assets"].as_array().map(Vec::len), Some(1));
    assert_eq!(
        stored_reference["assets"][0]["url"],
        format!(
            "{}/generated/SECRET_TOKEN.png?token=must-not-leak",
            world.mock.as_ref().expect("mock server").uri()
        )
    );
    assert_eq!(
        stored_reference["assets"][0]["asset_id"],
        assets[0].view.asset_id.to_string()
    );
    let detail = world
        .client
        .get(format!(
            "{}/self/v1/requests/{request_id}",
            world.service_url
        ))
        .bearer_auth(&world.current_key)
        .send()
        .await
        .expect("URL-backed image request detail");
    assert_eq!(detail.status(), StatusCode::OK);
    let detail: Value = detail.json().await.expect("URL-backed image detail JSON");
    let rendered = detail["response_body"].to_string();
    assert!(!rendered.contains("must-not-leak"));
    assert!(!rendered.contains("objects/blake3/"));
    assert_eq!(detail["response_body"]["media_archived"], false);
    let asset_url = format!(
        "{}/self/v1/requests/{request_id}/assets/{}",
        world.service_url, assets[0].view.asset_id
    );
    let ranged = world
        .client
        .get(&asset_url)
        .bearer_auth(&world.current_key)
        .header("range", "bytes=2-5")
        .send()
        .await
        .expect("ranged synchronous image asset download");
    assert_eq!(ranged.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(ranged.headers()["content-range"], "bytes 2-5/13");
    assert_eq!(ranged.headers()["accept-ranges"], "bytes");
    assert_eq!(
        ranged.bytes().await.expect("ranged image bytes"),
        bytes::Bytes::from_static(b"act-")
    );
    let invalid_range = world
        .client
        .get(&asset_url)
        .bearer_auth(&world.current_key)
        .header("range", "bytes=5-2")
        .send()
        .await
        .expect("invalid synchronous image asset range");
    assert_eq!(invalid_range.status(), StatusCode::RANGE_NOT_SATISFIABLE);
    assert_eq!(invalid_range.headers()["content-range"], "bytes */0");
    assert_eq!(
        invalid_range.headers()["cache-control"],
        "private, no-store"
    );
    let unsatisfiable_range = world
        .client
        .get(&asset_url)
        .bearer_auth(&world.current_key)
        .header("range", "bytes=999-1000")
        .send()
        .await
        .expect("provider-unsatisfiable synchronous image asset range");
    assert_eq!(
        unsatisfiable_range.status(),
        StatusCode::RANGE_NOT_SATISFIABLE
    );
    assert_eq!(unsatisfiable_range.headers()["content-range"], "bytes */13");
    assert_eq!(
        unsatisfiable_range.headers()["cache-control"],
        "private, no-store"
    );
    let download = world
        .client
        .get(&asset_url)
        .bearer_auth(&world.current_key)
        .send()
        .await
        .expect("download synchronous image asset");
    assert_eq!(download.status(), StatusCode::OK);
    assert_eq!(download.headers()["content-length"], "13");
    assert_eq!(
        download.bytes().await.expect("synchronous image bytes"),
        bytes::Bytes::from_static(b"exact-url-png")
    );
    let other = world
        .client
        .post(format!("{}/internal/v1/keys", world.service_url))
        .bearer_auth("test-service-token")
        .json(&json!({
            "principal_external_id": "other-image-api-user",
            "alias": "other-image-api",
            "currency": "USD",
            "initial_balance": "0",
            "policy": {}
        }))
        .send()
        .await
        .expect("create other image key")
        .json::<Value>()
        .await
        .expect("other image key JSON");
    let hidden = world
        .client
        .get(&asset_url)
        .bearer_auth(other["key"].as_str().expect("other image secret"))
        .send()
        .await
        .expect("cross-key synchronous image download");
    assert_eq!(hidden.status(), StatusCode::NOT_FOUND);
    let operator = world
        .client
        .get(format!(
            "{}/internal/v1/requests/{request_id}/assets/{}?tenant_external_id=default",
            world.service_url, assets[0].view.asset_id
        ))
        .bearer_auth("test-service-token")
        .send()
        .await
        .expect("operator synchronous image download");
    assert_eq!(operator.status(), StatusCode::OK);
    assert_eq!(
        operator.bytes().await.expect("operator image bytes"),
        bytes::Bytes::from_static(b"exact-url-png")
    );
    let hidden_tenant = world
        .client
        .get(format!(
            "{}/internal/v1/requests/{request_id}/assets/{}?tenant_external_id=other-tenant",
            world.service_url, assets[0].view.asset_id
        ))
        .bearer_auth("test-service-token")
        .send()
        .await
        .expect("cross-tenant synchronous image download");
    assert_eq!(hidden_tenant.status(), StatusCode::NOT_FOUND);
    let stats: Value = world
        .client
        .get(format!("{}/self/v1/stats", world.service_url))
        .bearer_auth(&world.current_key)
        .send()
        .await
        .expect("URL-backed image stats")
        .json()
        .await
        .expect("URL-backed image stats JSON");
    assert_eq!(stats["summary"]["total_requests"], 1);
    assert_eq!(stats["summary"]["total_cost"], "0.3");
    let upstream_requests = world
        .mock
        .as_ref()
        .expect("mock server")
        .received_requests()
        .await
        .expect("URL-backed image upstream requests");
    assert_eq!(
        upstream_requests
            .iter()
            .filter(|request| request.url.path() == "/v1/images/generations")
            .count(),
        1,
        "replay and asset reads must not dispatch another generation"
    );
}

#[then("malformed provider range responses are rejected")]
async fn malformed_provider_ranges_are_rejected(world: &mut TokenCenterWorld) {
    let request_id = world
        .synchronous_request_id
        .expect("malformed range request id");
    let state = world.state.clone().expect("test application state");
    let assets = state
        .db
        .synchronous_generation_assets(request_id, state.config.key_pepper.as_bytes())
        .await
        .expect("malformed range provider asset");
    let asset_url = format!(
        "{}/self/v1/requests/{request_id}/assets/{}",
        world.service_url, assets[0].view.asset_id
    );
    for range in [None, Some("bytes=1-1"), Some("bytes=2-2")] {
        let mut request = world.client.get(&asset_url).bearer_auth(&world.current_key);
        if let Some(range) = range {
            request = request.header("range", range);
        }
        let response = request.send().await.expect("malformed range response");
        assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
    }
    let short = world
        .client
        .get(&asset_url)
        .bearer_auth(&world.current_key)
        .header("range", "bytes=4-6")
        .send()
        .await
        .expect("short provider range response");
    if short.status() == StatusCode::PARTIAL_CONTENT {
        assert!(
            short.bytes().await.is_err(),
            "short provider body must fail closed"
        );
    } else {
        assert_eq!(short.status(), StatusCode::BAD_GATEWAY);
    }
    let oversized = world
        .client
        .get(&asset_url)
        .bearer_auth(&world.current_key)
        .header("range", "bytes=7-7")
        .send()
        .await
        .expect("oversized provider range response");
    if oversized.status() == StatusCode::PARTIAL_CONTENT {
        assert!(
            oversized.bytes().await.is_err(),
            "oversized provider body must fail closed"
        );
    } else {
        assert_eq!(oversized.status(), StatusCode::BAD_GATEWAY);
    }
    let invalid_416 = world
        .client
        .get(&asset_url)
        .bearer_auth(&world.current_key)
        .header("range", "bytes=999-1000")
        .send()
        .await
        .expect("invalid provider 416 response");
    assert_eq!(invalid_416.status(), StatusCode::BAD_GATEWAY);
}

/// A malformed successful POST cannot prove that the provider did not charge.
/// Exercise the operator API, durable receipt, and same-key non-replay before
/// retaining the scenario-specific privacy/archive assertions below.
async fn confirm_unknown_image_not_delivered(world: &TokenCenterWorld, kind: &str) {
    assert_eq!(world.status, Some(StatusCode::CONFLICT));
    assert_eq!(
        world.response["error"]["code"],
        "image_submission_uncertain"
    );
    assert_eq!(world.response["error"]["retryable"], false);
    assert_eq!(world.response["error"]["reconciliation_available"], true);
    assert!(!world.response.to_string().contains("must-not-leak"));
    let request_id = world
        .synchronous_request_id
        .expect("unknown image request id");
    let (idempotency, payload, reserved) = match kind {
        "aggregate" => (
            "openai-image-aggregate-budget",
            json!({"model":"gpt-image-public","prompt":"ten bounded icons","n":10,"size":"1024x1024"}),
            3_000_000_i64,
        ),
        "codex" => (
            "codex-image-stable-1",
            json!({"model":"codex-image-public","prompt":"a compact token loop icon","n":1,"size":"1024x1024","quality":"medium","output_format":"png"}),
            400_000,
        ),
        _ => (
            "openai-image-stable-1",
            json!({"model":"gpt-image-public","prompt":"a compact token loop icon","n":1,"size":"1024x1024"}),
            300_000,
        ),
    };
    let replay_request = || {
        world
            .client
            .post(format!("{}/v1/images/generations", world.service_url))
            .bearer_auth(&world.current_key)
            .header("idempotency-key", idempotency)
            .json(&payload)
    };
    let post_count = || async {
        world
            .mock
            .as_ref()
            .expect("mock server")
            .received_requests()
            .await
            .unwrap()
            .into_iter()
            .filter(|request| request.method == "POST")
            .count()
    };
    assert_eq!(post_count().await, 1);
    let state = world.state.as_ref().expect("test application state");
    let pool = AnyPool::connect(&state.config.database_url).await.unwrap();
    let pending = sqlx::query("SELECT r.status, r.reserved_micros, q.completed_at, q.submission_started_at, q.submission_uncertain_at, q.response_object FROM usage_reservations r JOIN request_records q ON q.reservation_id = r.id WHERE q.id = $1")
        .bind(request_id.to_string()).fetch_one(&pool).await.unwrap();
    assert_eq!(pending.get::<String, _>("status"), "reserved");
    assert_eq!(pending.get::<i64, _>("reserved_micros"), reserved);
    assert!(
        pending
            .get::<Option<String>, _>("response_object")
            .is_none(),
        "invalid provider bytes must not be archived before manual resolution"
    );
    assert!(
        state
            .db
            .synchronous_generation_assets(request_id, state.config.key_pepper.as_bytes())
            .await
            .unwrap()
            .is_empty(),
        "partial or invalid assets must not be published"
    );
    assert!(pending.get::<Option<i64>, _>("completed_at").is_none());
    assert!(
        pending
            .get::<Option<i64>, _>("submission_started_at")
            .is_some()
    );
    assert!(
        pending
            .get::<Option<i64>, _>("submission_uncertain_at")
            .is_some()
    );
    let key: Value = world
        .client
        .get(format!("{}/self/v1/key", world.service_url))
        .bearer_auth(&world.current_key)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        key["available_balance"],
        if kind == "codex" { "9.6" } else { "0" },
        "unknown POST must not refund automatically"
    );
    let replay = replay_request().send().await.unwrap();
    assert_eq!(replay.status(), StatusCode::CONFLICT);
    assert_eq!(
        replay
            .headers()
            .get("x-mtc-request-id")
            .unwrap()
            .to_str()
            .unwrap(),
        request_id.to_string()
    );
    let replay: Value = replay.json().await.unwrap();
    assert_eq!(replay["error"]["code"], "image_submission_uncertain");
    assert_eq!(replay["error"]["retryable"], false);
    assert!(replay["error"]["reconciliation_available"].is_null());
    assert_eq!(post_count().await, 1);
    let token = create_matrix_service_token(
        world,
        "image-evidence-reviewer",
        &["generations:quarantine:read", "generations:reconcile"],
        Some("default"),
    )
    .await;
    let base = format!(
        "{}/internal/v1/image-generation-quarantine",
        world.service_url
    );
    let listed = world
        .client
        .get(&base)
        .query(&[("tenant_external_id", "default")])
        .bearer_auth(&token)
        .send()
        .await
        .unwrap();
    assert_eq!(listed.status(), StatusCode::OK);
    let listed: Value = listed.json().await.unwrap();
    assert_eq!(listed.as_array().unwrap().len(), 1);
    assert_eq!(listed[0]["request_id"], request_id.to_string());
    assert_eq!(listed[0]["reserved_micros"], reserved);
    let decision = json!({"tenant_external_id":"default", "expected_revision":listed[0]["revision"], "action":"not_delivered", "confirmed_cost_micros":0, "currency":"USD", "evidence_digest":blake3::hash(b"mock provider confirms no delivery and no charge").to_hex().to_string()});
    let resolve = || {
        world
            .client
            .post(format!("{base}/{request_id}/resolve"))
            .bearer_auth(&token)
            .header("idempotency-key", "confirmed-image-no-delivery")
            .json(&decision)
    };
    let response = resolve().send().await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let receipt: Value = response.json().await.unwrap();
    assert_eq!(receipt["action"], "not_delivered");
    assert_eq!(receipt["confirmed_cost_micros"], 0);
    assert_eq!(receipt["evidence_digest"], decision["evidence_digest"]);
    assert!(receipt["resolved_by_service_id"].as_str().is_some());
    let repeated = resolve().send().await.unwrap();
    assert_eq!(repeated.status(), StatusCode::OK);
    assert_eq!(repeated.json::<Value>().await.unwrap(), receipt);
    let detail = world
        .client
        .get(format!("{base}/{request_id}"))
        .query(&[("tenant_external_id", "default")])
        .bearer_auth(&token)
        .send()
        .await
        .unwrap();
    assert_eq!(detail.status(), StatusCode::OK);
    assert_eq!(detail.json::<Value>().await.unwrap()["resolution"], receipt);
    let settled = sqlx::query("SELECT r.status, r.actual_micros, q.completed_at FROM usage_reservations r JOIN request_records q ON q.reservation_id = r.id WHERE q.id = $1")
        .bind(request_id.to_string()).fetch_one(&pool).await.unwrap();
    assert_eq!(settled.get::<String, _>("status"), "settled");
    assert_eq!(settled.get::<i64, _>("actual_micros"), 0);
    assert!(settled.get::<Option<i64>, _>("completed_at").is_some());
    let receipts: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM image_generation_quarantine_resolutions WHERE request_id = $1",
    )
    .bind(request_id.to_string())
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(
        receipts, 1,
        "repeated confirmation must not duplicate audit or settlement"
    );
    let replay = replay_request().send().await.unwrap();
    assert_eq!(replay.status(), StatusCode::BAD_GATEWAY);
    assert_eq!(
        post_count().await,
        1,
        "manual resolution must never resubmit the POST"
    );
    let key: Value = world
        .client
        .get(format!("{}/self/v1/key", world.service_url))
        .bearer_auth(&world.current_key)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        key["available_balance"],
        match kind {
            "aggregate" => "3",
            "codex" => "10",
            _ => "0.3",
        }
    );
    pool.close().await;
}

#[then("the empty URL image is quarantined without exposing or charging the signed URL")]
async fn empty_openai_url_image_is_rejected(world: &mut TokenCenterWorld) {
    assert_unavailable_openai_url_image(world, "/generated/empty.png", 1).await;
}

#[then("the missing URL image is quarantined without exposing or charging the signed URL")]
async fn missing_openai_url_image_is_rejected(world: &mut TokenCenterWorld) {
    assert_unavailable_openai_url_image(world, "/generated/missing.png", 1).await;
}

#[then("the expired URL image is quarantined without exposing or charging the signed URL")]
async fn expired_openai_url_image_is_rejected(world: &mut TokenCenterWorld) {
    assert_unavailable_openai_url_image(world, "/generated/expired.png", 0).await;
}

#[then("the one-use URL image is rejected without consuming or charging the signed URL")]
async fn one_use_openai_url_image_is_rejected(world: &mut TokenCenterWorld) {
    assert_unavailable_openai_url_image(world, "/generated/one-use.png", 0).await;
}

async fn assert_unavailable_openai_url_image(
    world: &mut TokenCenterWorld,
    path: &str,
    expected_asset_requests: usize,
) {
    assert!(!world.response.to_string().contains("must-not-leak"));
    confirm_unknown_image_not_delivered(world, "openai").await;
    let asset_requests = world
        .mock
        .as_ref()
        .expect("mock server")
        .received_requests()
        .await
        .expect("empty asset validation requests")
        .into_iter()
        .filter(|request| request.url.path() == path)
        .collect::<Vec<_>>();
    assert_eq!(asset_requests.len(), expected_asset_requests);
    if expected_asset_requests == 0 {
        return;
    }
    assert_eq!(
        asset_requests[0]
            .headers
            .get("authorization")
            .and_then(|values| values.to_str().ok()),
        Some("Bearer image-secret")
    );
    assert_eq!(
        asset_requests[0]
            .headers
            .get("range")
            .and_then(|values| values.to_str().ok()),
        Some("bytes=0-0")
    );
}

#[then("the deleted provider image downloads as unavailable")]
async fn deleted_provider_image_is_unavailable(world: &mut TokenCenterWorld) {
    assert_provider_image_download_unavailable(world, false).await;
}

#[then("the emptied provider image downloads as unavailable")]
async fn emptied_provider_image_is_unavailable(world: &mut TokenCenterWorld) {
    assert_provider_image_download_unavailable(world, false).await;
}

#[then("the expired provider image downloads as unavailable")]
async fn expired_provider_image_is_unavailable(world: &mut TokenCenterWorld) {
    assert_provider_image_download_unavailable(world, true).await;
}

async fn assert_provider_image_download_unavailable(
    world: &TokenCenterWorld,
    wait_for_expiry: bool,
) {
    if wait_for_expiry {
        let expires_at = world
            .provider_asset_expires_at
            .get()
            .expect("provider asset expiry fixture");
        let wait = expires_at
            .saturating_sub(memeloop_token_center::db::unix_millis())
            .saturating_add(50);
        if wait > 0 {
            tokio::time::sleep(std::time::Duration::from_millis(wait as u64)).await;
        }
    }
    let public_url = world.response["data"][0]["url"]
        .as_str()
        .expect("protected provider asset URL");
    let response = world
        .client
        .get(format!("{}{public_url}", world.service_url))
        .bearer_auth(&world.current_key)
        .send()
        .await
        .expect("unavailable provider asset response");
    assert_eq!(response.status(), StatusCode::GONE);
    assert_eq!(response.headers()["cache-control"], "private, no-store");
    let body: Value = response
        .json()
        .await
        .expect("unavailable provider asset JSON");
    assert_eq!(body["error"]["code"], "generation_asset_unavailable");
    assert!(!body.to_string().contains("must-not-leak"));
}

#[then("the ten image request publishes protected references after bounded validation")]
async fn aggregate_openai_images_are_refunded_and_cleaned(world: &mut TokenCenterWorld) {
    let request_id = world
        .synchronous_request_id
        .expect("aggregate image request id");
    let state = world.state.clone().expect("test application state");
    let assets = state
        .db
        .synchronous_generation_assets(request_id, state.config.key_pepper.as_bytes())
        .await
        .expect("aggregate image DB assets");
    assert_eq!(assets.len(), 10);
    assert_eq!(world.response["data"].as_array().map(Vec::len), Some(10));
    assert!(
        world.response["data"]
            .as_array()
            .unwrap()
            .iter()
            .all(|item| {
                item["url"]
                    .as_str()
                    .is_some_and(|url| url.starts_with("/self/v1/requests/"))
            })
    );
    let detail = world
        .client
        .get(format!(
            "{}/self/v1/requests/{request_id}",
            world.service_url
        ))
        .bearer_auth(&world.current_key)
        .send()
        .await
        .expect("aggregate image request detail")
        .json::<Value>()
        .await
        .expect("aggregate image detail JSON");
    assert_eq!(detail["status_code"], 200);
    assert_eq!(detail["cost"], "3");
    assert_eq!(detail["response_body"]["media_archived"], false);
    let key = world
        .client
        .get(format!("{}/self/v1/key", world.service_url))
        .bearer_auth(&world.current_key)
        .send()
        .await
        .expect("key after aggregate image failure")
        .json::<Value>()
        .await
        .expect("key after aggregate image failure JSON");
    assert_eq!(key["available_balance"], "0");
    let validations = world
        .mock
        .as_ref()
        .expect("mock server")
        .received_requests()
        .await
        .expect("aggregate image upstream requests")
        .into_iter()
        .filter(|request| request.url.path().starts_with("/generated/aggregate-"))
        .collect::<Vec<_>>();
    assert_eq!(validations.len(), 10);
    assert!(validations.iter().all(|request| {
        request
            .headers
            .get("authorization")
            .and_then(|values| values.to_str().ok())
            == Some("Bearer image-secret")
            && request
                .headers
                .get("range")
                .and_then(|values| values.to_str().ok())
                == Some("bytes=0-0")
    }));
}

#[then("the oversized image is quarantined and reconciled with no partial response archive")]
async fn oversized_openai_image_is_unbilled(world: &mut TokenCenterWorld) {
    confirm_unknown_image_not_delivered(world, "openai").await;
    let request_id = world
        .synchronous_request_id
        .expect("oversized synchronous image request id");
    let replay = replay_openai_compatible_image(world).await;
    assert_eq!(replay.status(), StatusCode::BAD_GATEWAY);
    let expected_request_id = request_id.to_string();
    assert_eq!(
        replay
            .headers()
            .get("x-mtc-request-id")
            .and_then(|value| value.to_str().ok()),
        Some(expected_request_id.as_str())
    );
    let detail = world
        .client
        .get(format!(
            "{}/self/v1/requests/{request_id}",
            world.service_url
        ))
        .bearer_auth(&world.current_key)
        .send()
        .await
        .expect("oversized image detail");
    assert_eq!(detail.status(), StatusCode::OK);
    let detail: Value = detail.json().await.expect("oversized image detail JSON");
    assert_eq!(detail["status_code"], 502);
    assert_eq!(detail["cost"], "0");
    assert_eq!(detail["error_code"], "image_not_delivered_confirmed");
    assert!(detail["response_body"].is_null());
    assert_eq!(detail["archive_complete"], false);
    let key: Value = world
        .client
        .get(format!("{}/self/v1/key", world.service_url))
        .bearer_auth(&world.current_key)
        .send()
        .await
        .expect("key after oversized image")
        .json()
        .await
        .expect("key after oversized image JSON");
    assert_eq!(key["available_balance"], "0.3");
}

#[then(
    "the client receives the original image error and repeat submission returns only recorded failure"
)]
async fn openai_image_rejection_is_forwarded_without_retention(world: &mut TokenCenterWorld) {
    assert_eq!(world.status, Some(StatusCode::BAD_REQUEST));
    assert_eq!(
        world.synchronous_response_body,
        IMAGE_REJECTION_BODY.as_bytes()
    );
    let request_id = world
        .synchronous_request_id
        .expect("rejected synchronous image request id");
    let replay = replay_openai_compatible_image(world).await;
    assert_eq!(replay.status(), StatusCode::BAD_REQUEST);
    let expected_request_id = request_id.to_string();
    assert_eq!(
        replay
            .headers()
            .get("x-mtc-request-id")
            .and_then(|value| value.to_str().ok()),
        Some(expected_request_id.as_str())
    );
    let recorded: Value = replay.json().await.expect("recorded image failure");
    assert_eq!(recorded["error"]["code"], "upstream_http_400");
    assert!(!recorded.to_string().contains("fixture_image_rejection"));
    let state = world.state.clone().expect("test application state");
    let refs = state
        .db
        .request_archive_refs(
            world.stable_key_id.expect("rejected image key id"),
            request_id,
        )
        .await
        .expect("rejected image archive references");
    let expected_gap = format!("gap://{request_id}/response");
    assert_eq!(refs.response_object.as_deref(), Some(expected_gap.as_str()));
    let detail = world
        .client
        .get(format!(
            "{}/self/v1/requests/{request_id}",
            world.service_url
        ))
        .bearer_auth(&world.current_key)
        .send()
        .await
        .expect("rejected image detail")
        .json::<Value>()
        .await
        .expect("rejected image detail JSON");
    assert_eq!(detail["status_code"], 400);
    assert_eq!(detail["error_code"], "upstream_http_400");
    assert_eq!(detail["cost"], "0");
    assert!(detail["response_body"].is_null());
    assert_eq!(detail["archive_complete"], false);
    assert!(!detail.to_string().contains("fixture_image_rejection"));
}

#[given("the mock Codex Responses upstream returns a generated icon")]
async fn mock_codex_responses_image_generation(world: &mut TokenCenterWorld) {
    Mock::given(method("POST"))
        .and(path("/v1/responses"))
        .and(header("authorization", "Bearer codex-image-secret"))
        .and(body_partial_json(json!({
            "model": "gpt-5.6-sol",
            "tools": [{"type": "image_generation", "model": "gpt-image-2"}],
            "tool_choice": {"type": "image_generation"},
            "stream": false
        })))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "id": "resp_image_test",
            "output": [{
                "type": "image_generation_call",
                "id": "ig_test",
                "result": "Y29kZXgtbW9jay1wbmc="
            }],
            "usage": {"input_tokens": 12, "output_tokens": 34, "total_tokens": 46}
        })))
        .mount(world.mock.as_ref().expect("mock server"))
        .await;
}

#[given("the mock Codex Responses upstream returns a sensitive invalid image payload")]
async fn mock_sensitive_invalid_codex_image(world: &mut TokenCenterWorld) {
    Mock::given(method("POST"))
        .and(path("/v1/responses"))
        .and(header("authorization", "Bearer codex-image-secret"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "id": "resp_invalid_image_test",
            "output": [{
                "type": "image_generation_call",
                "id": "ig_invalid",
                "result": "",
                "debug_url": "https://images.example.invalid/result.png?token=must-not-leak"
            }]
        })))
        .expect(1)
        .mount(world.mock.as_ref().expect("mock server"))
        .await;
}

#[when("the service creates a metered Codex Responses image route and key")]
async fn create_codex_responses_image_route_and_key(world: &mut TokenCenterWorld) {
    let mock_url = world.mock.as_ref().expect("mock server").uri();
    let response = world
        .client
        .post(format!("{}/internal/v1/upstreams", world.service_url))
        .bearer_auth("test-service-token")
        .json(&json!({
            "name": "codex-responses-images",
            "driver": "http-json",
            "config": {
                "base_url": mock_url,
                "image_api_mode": "responses-tool",
                "image_main_model": "gpt-5.6-sol"
            },
            "credential": {"type": "api_key", "value": "codex-image-secret"}
        }))
        .send()
        .await
        .expect("create Codex Responses Images upstream");
    assert_eq!(response.status(), StatusCode::CREATED);
    let account: Value = response.json().await.expect("Codex Images account JSON");
    let response = world
        .client
        .post(format!("{}/internal/v1/model-routes", world.service_url))
        .bearer_auth("test-service-token")
        .json(&json!({
            "public_model": "codex-image-public",
            "upstream_account_ids": [account["id"]],
            "upstream_model": "gpt-image-2",
            "protocol": "generation",
            "custom_model_confirmed": true
        }))
        .send()
        .await
        .expect("create Codex Responses Images route");
    assert_eq!(response.status(), StatusCode::CREATED);
    let response = world
        .client
        .post(format!(
            "{}/internal/v1/generation-prices/USD/codex-image-public",
            world.service_url
        ))
        .bearer_auth("test-service-token")
        .json(&json!({"billing_unit": "image", "price_per_unit": "0.4"}))
        .send()
        .await
        .expect("create Codex Responses Images price");
    assert_eq!(response.status(), StatusCode::OK);
    let response = world
        .client
        .post(format!("{}/internal/v1/keys", world.service_url))
        .bearer_auth("test-service-token")
        .json(&json!({
            "principal_external_id": "codex-image-api-user",
            "alias": "codex-image-api",
            "currency": "USD",
            "initial_balance": "10",
            "policy": {}
        }))
        .send()
        .await
        .expect("create Codex Responses Images key");
    assert_eq!(response.status(), StatusCode::CREATED);
    let key: Value = response.json().await.expect("Codex Images key JSON");
    world.current_key = key["key"].as_str().expect("Codex Images key").to_owned();
    world.stable_key_id = key["key_id"]
        .as_str()
        .and_then(|id| Uuid::parse_str(id).ok());
    grant_fixture_model(world, "default", &key, "codex-image-public", "generation").await;
}

#[when("the client creates a Codex-backed OpenAI-compatible image")]
async fn create_codex_backed_openai_image(world: &mut TokenCenterWorld) {
    let response = world
        .client
        .post(format!("{}/v1/images/generations", world.service_url))
        .bearer_auth(&world.current_key)
        .header("idempotency-key", "codex-image-stable-1")
        .json(&json!({
            "model": "codex-image-public",
            "prompt": "a compact token loop icon",
            "n": 1,
            "size": "1024x1024",
            "quality": "medium",
            "output_format": "png"
        }))
        .send()
        .await
        .expect("create Codex-backed OpenAI-compatible image");
    world.status = Some(response.status());
    world.synchronous_request_id = response
        .headers()
        .get("x-mtc-request-id")
        .and_then(|value| value.to_str().ok())
        .and_then(|value| Uuid::parse_str(value).ok());
    world.synchronous_response_content_length = response.content_length().map(|value| {
        usize::try_from(value).expect("Codex Images Content-Length fits the platform")
    });
    world.synchronous_response_body = response
        .bytes()
        .await
        .expect("Codex Images response body")
        .to_vec();
    world.response = serde_json::from_slice(&world.synchronous_response_body)
        .expect("Codex Images response JSON");
}

#[then("the Codex-backed image response is delivered without retention and costs 0.4")]
async fn codex_image_is_archived_and_metered(world: &mut TokenCenterWorld) {
    assert_eq!(
        world.response["data"][0]["b64_json"],
        "Y29kZXgtbW9jay1wbmc="
    );
    assert_eq!(
        world.synchronous_response_content_length,
        Some(world.synchronous_response_body.len())
    );
    let replay = world
        .client
        .post(format!("{}/v1/images/generations", world.service_url))
        .bearer_auth(&world.current_key)
        .header("idempotency-key", "codex-image-stable-1")
        .json(&json!({
            "model": "codex-image-public",
            "prompt": "a compact token loop icon",
            "n": 1,
            "size": "1024x1024",
            "quality": "medium",
            "output_format": "png"
        }))
        .send()
        .await
        .expect("replay Codex-backed image");
    assert_eq!(replay.status(), StatusCode::CONFLICT);
    assert_eq!(
        replay
            .json::<Value>()
            .await
            .expect("unretained Codex image replay")["error"]["code"],
        "image_result_not_retained"
    );
    let state = world.state.clone().expect("test application state");
    let archived_response = state
        .db
        .request_archive_refs(
            world.stable_key_id.expect("stable Codex image key id"),
            world
                .synchronous_request_id
                .expect("synchronous Codex image request id"),
        )
        .await
        .expect("Codex image archive references")
        .response_object
        .expect("Codex image response object");
    assert!(archived_response.starts_with("metadata-only-json:"));
    let stats: Value = world
        .client
        .get(format!("{}/self/v1/stats", world.service_url))
        .bearer_auth(&world.current_key)
        .send()
        .await
        .expect("Codex image stats")
        .json()
        .await
        .expect("Codex image stats JSON");
    assert_eq!(stats["summary"]["total_requests"], 1);
    assert_eq!(stats["summary"]["successful_requests"], 1);
    assert_eq!(stats["summary"]["total_cost"], "0.4");
}

#[then(
    "the invalid Codex image payload is quarantined and reconciled without archiving provider details"
)]
async fn invalid_codex_image_is_sanitized(world: &mut TokenCenterWorld) {
    confirm_unknown_image_not_delivered(world, "codex").await;
    assert!(!world.response.to_string().contains("must-not-leak"));
    let request_id = world
        .synchronous_request_id
        .expect("invalid Codex image request id");
    let replay = world
        .client
        .post(format!("{}/v1/images/generations", world.service_url))
        .bearer_auth(&world.current_key)
        .header("idempotency-key", "codex-image-stable-1")
        .json(&json!({
            "model": "codex-image-public",
            "prompt": "a compact token loop icon",
            "n": 1,
            "size": "1024x1024",
            "quality": "medium",
            "output_format": "png"
        }))
        .send()
        .await
        .expect("replay invalid Codex image");
    assert_eq!(replay.status(), StatusCode::BAD_GATEWAY);
    assert!(
        !replay
            .json::<Value>()
            .await
            .unwrap()
            .to_string()
            .contains("must-not-leak")
    );
    let detail = world
        .client
        .get(format!(
            "{}/self/v1/requests/{request_id}",
            world.service_url
        ))
        .bearer_auth(&world.current_key)
        .send()
        .await
        .expect("invalid Codex image detail")
        .json::<Value>()
        .await
        .expect("invalid Codex image detail JSON");
    assert_eq!(detail["status_code"], 502);
    assert_eq!(detail["error_code"], "image_not_delivered_confirmed");
    assert_eq!(detail["cost"], "0");
    assert!(detail["response_body"].is_null());
    assert_eq!(detail["archive_complete"], false);
    assert!(!detail.to_string().contains("must-not-leak"));
    let state = world.state.clone().expect("test application state");
    let refs = state
        .db
        .request_archive_refs(
            world.stable_key_id.expect("invalid Codex image key id"),
            request_id,
        )
        .await
        .expect("invalid Codex image archive references");
    let expected_gap = format!("gap://{request_id}/response");
    assert_eq!(refs.response_object.as_deref(), Some(expected_gap.as_str()));
}

async fn assert_generation_stats(world: &TokenCenterWorld, model: &str, cost: &str) {
    let stats = world
        .client
        .get(format!("{}/self/v1/stats", world.service_url))
        .bearer_auth(&world.current_key)
        .send()
        .await
        .expect("generation statistics")
        .json::<Value>()
        .await
        .expect("generation statistics JSON");
    assert_eq!(stats["summary"]["total_requests"], 1);
    assert_eq!(stats["summary"]["successful_requests"], 1);
    assert_eq!(stats["summary"]["total_cost"], cost);
    assert!(stats["by_model"].as_array().is_some_and(|rows| {
        rows.iter()
            .any(|row| row["name"] == model && row["requests"] == 1 && row["cost"] == cost)
    }));
    let operator_requests = world
        .client
        .get(format!(
            "{}/internal/v1/requests?limit=10",
            world.service_url
        ))
        .bearer_auth("test-service-token")
        .send()
        .await
        .expect("operator generation requests")
        .json::<Value>()
        .await
        .expect("operator generation requests JSON");
    assert!(operator_requests.as_array().is_some_and(|rows| {
        rows.iter().any(|row| {
            row["protocol"] == "generation" && row["model"] == model && row["cost"] == cost
        })
    }));
    let job_id = world.generation_job_id.expect("generation job id");
    for (path, token) in [
        (
            format!("/self/v1/requests/{job_id}"),
            world.current_key.as_str(),
        ),
        (
            format!("/internal/v1/requests/{job_id}"),
            "test-service-token",
        ),
    ] {
        let detail = world
            .client
            .get(format!("{}{path}", world.service_url))
            .bearer_auth(token)
            .send()
            .await
            .expect("generation request detail");
        assert_eq!(detail.status(), StatusCode::OK);
        let detail: Value = detail.json().await.expect("generation request detail JSON");
        assert_eq!(detail["protocol"], "generation");
        assert_eq!(detail["model"], model);
        assert_eq!(detail["cost"], cost);
        assert_eq!(detail["archive_complete"], true);
        assert!(detail["request_body"].is_object());
        assert!(
            detail["response_body"]["assets"]
                .as_array()
                .is_some_and(|assets| !assets.is_empty())
        );
        assert!(!detail.to_string().contains("objects/blake3/"));
    }

    let response = world
        .client
        .get(format!(
            "{}/internal/v1/request-events?after_event_at=0",
            world.service_url
        ))
        .bearer_auth("test-service-token")
        .send()
        .await
        .expect("generation event stream");
    let mut stream = response.bytes_stream();
    let lifecycle = tokio::time::timeout(std::time::Duration::from_secs(3), async {
        let mut body = String::new();
        while let Some(chunk) = stream.next().await {
            body.push_str(&String::from_utf8_lossy(
                &chunk.expect("generation SSE chunk"),
            ));
            if body.contains("\"protocol\":\"generation\"")
                && body.contains("\"event_kind\":\"started\"")
                && body.contains("\"event_kind\":\"finished\"")
            {
                return body;
            }
        }
        body
    })
    .await
    .expect("generation lifecycle events before timeout");
    assert!(lifecycle.contains("\"protocol\":\"generation\""));
}

#[given("the mock OpenAI upstream returns a successful completion")]
async fn mock_successful_openai(world: &mut TokenCenterWorld) {
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "id": "chatcmpl-test",
            "choices": [{"message": {"role": "assistant", "content": "hello"}}],
            "usage": {"prompt_tokens": 7, "completion_tokens": 3, "total_tokens": 10}
        })))
        .mount(world.mock.as_ref().expect("mock server"))
        .await;
}

const CHAT_REJECTION_BYTES: &[u8] = b"provider rejected this input\r\nsecond line\n";

#[given("the mock OpenAI upstream returns a non-JSON chat rejection")]
async fn mock_openai_chat_http_rejection(world: &mut TokenCenterWorld) {
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(
            ResponseTemplate::new(418)
                .set_body_raw(CHAT_REJECTION_BYTES.to_vec(), "text/plain")
                .insert_header("content-language", "en")
                .insert_header("set-cookie", "private-provider-cookie=fixture"),
        )
        .expect(1)
        .mount(world.mock.as_ref().expect("mock server"))
        .await;
}

#[then(expr = "calling chat for model {string} returns the original upstream rejection")]
async fn original_openai_chat_http_rejection(world: &mut TokenCenterWorld, model: String) {
    let response = world
        .client
        .post(format!("{}/v1/chat/completions", world.service_url))
        .bearer_auth(&world.current_key)
        .json(&json!({"model": model, "messages": [{"role": "user", "content": "hi"}]}))
        .send()
        .await
        .expect("chat request");
    assert_eq!(response.status(), StatusCode::IM_A_TEAPOT);
    assert_eq!(
        response.headers()[reqwest::header::CONTENT_TYPE],
        "text/plain"
    );
    assert_eq!(response.headers()[reqwest::header::CONTENT_LANGUAGE], "en");
    assert!(!response.headers().contains_key(reqwest::header::SET_COOKIE));
    assert_eq!(
        response.bytes().await.unwrap().as_ref(),
        CHAT_REJECTION_BYTES
    );
    world.mock.as_ref().unwrap().verify().await;
}

#[given("the mock OpenAI Responses upstream returns cached priority usage")]
async fn mock_cached_priority_openai(world: &mut TokenCenterWorld) {
    Mock::given(method("POST"))
        .and(path("/v1/responses"))
        .and(body_partial_json(json!({"service_tier": "priority"})))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "id": "resp-cache-tier",
            "object": "response",
            "status": "completed",
            "service_tier": "priority",
            "output": [{
                "type": "message",
                "role": "assistant",
                "content": [{"type": "output_text", "text": "cached"}]
            }],
            "usage": {
                "input_tokens": 100,
                "output_tokens": 20,
                "input_tokens_details": {"cached_tokens": 40}
            }
        })))
        .mount(world.mock.as_ref().expect("mock server"))
        .await;
}

#[given("the mock Anthropic upstream returns cache write usage")]
async fn mock_cache_write_anthropic(world: &mut TokenCenterWorld) {
    Mock::given(method("POST"))
        .and(path("/v1/messages"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "id": "msg-cache-write",
            "type": "message",
            "role": "assistant",
            "content": [{"type": "text", "text": "cache populated"}],
            "usage": {
                "input_tokens": 60,
                "cache_read_input_tokens": 30,
                "cache_creation": {
                    "ephemeral_5m_input_tokens": 7,
                    "ephemeral_1h_input_tokens": 3
                },
                "output_tokens": 2
            }
        })))
        .mount(world.mock.as_ref().expect("mock server"))
        .await;
}

#[when(expr = "the operator configures cache-aware default and priority prices for model {string}")]
async fn configure_cache_tier_prices(world: &mut TokenCenterWorld, model: String) {
    for (service_tier, input, cached, cache_write, output) in [
        ("default", "1", "0.1", "2", "3"),
        ("priority", "5", "0.5", "6", "7"),
    ] {
        let response = world
            .client
            .post(format!(
                "{}/internal/v1/prices/USD/{model}",
                world.service_url
            ))
            .bearer_auth("test-service-token")
            .json(&json!({
                "service_tier": service_tier,
                "input_per_million": input,
                "cached_input_per_million": cached,
                "cache_write_per_million": cache_write,
                "output_per_million": output
            }))
            .send()
            .await
            .expect("configure cache-aware tier price");
        assert_eq!(response.status(), StatusCode::OK);
    }
}

#[when(expr = "the client calls priority Responses model {string}")]
async fn call_priority_model(world: &mut TokenCenterWorld, model: String) {
    let response = world
        .client
        .post(format!("{}/v1/responses", world.service_url))
        .bearer_auth(&world.current_key)
        .json(&json!({
            "model": model,
            "service_tier": "priority",
            "input": "cached Responses usage fixture with enough admitted input capacity for exact upstream accounting"
        }))
        .send()
        .await
        .expect("priority model request");
    world.status = Some(response.status());
    world.response = response.json().await.unwrap_or(Value::Null);
}

#[then(expr = "the cache-aware priority request costs {float} for {int} tokens")]
async fn cache_tier_request_cost(world: &mut TokenCenterWorld, cost: f64, tokens: i64) {
    assert_eq!(world.response["usage"]["input_tokens"], 100);
    assert_eq!(
        world.response["usage"]["input_tokens_details"]["cached_tokens"],
        40
    );
    let record = settled_cache_record(world, cost, tokens).await;
    assert_eq!(record.get::<i64, _>("cached_input_tokens"), 40);
    assert_eq!(record.get::<i64, _>("cache_write_tokens"), 0);
    assert_eq!(record.get::<i64, _>("output_tokens"), 20);
    assert_eq!(record.get::<String, _>("service_tier"), "priority");
    assert_eq!(record.get::<i64, _>("cost_micros"), 460);
}

async fn settled_cache_record(
    world: &TokenCenterWorld,
    cost: f64,
    tokens: i64,
) -> sqlx::any::AnyRow {
    let stats = wait_for_settled_request_stats(world, 1).await;
    assert_eq!(stats["summary"]["total_requests"], 1);
    assert_eq!(
        stats["summary"]["input_tokens"]
            .as_i64()
            .unwrap_or_default()
            + stats["summary"]["output_tokens"]
                .as_i64()
                .unwrap_or_default(),
        tokens
    );
    assert_eq!(
        stats["summary"]["total_cost"],
        Value::String(format!("{cost:.6}").trim_end_matches('0').to_owned())
    );
    let state = world.state.as_ref().expect("state");
    let inspection = AnyPool::connect(&state.config.database_url)
        .await
        .expect("connect cache-aware request inspection pool");
    let record = sqlx::query(
                "SELECT input_tokens, cached_input_tokens, cache_write_tokens, output_tokens, service_tier, cost_micros FROM request_records WHERE key_id = $1 ORDER BY created_at DESC LIMIT 1",
            )
            .bind(world.stable_key_id.expect("stable key id").to_string())
            .fetch_one(&inspection)
            .await
            .expect("cache-aware request record");
    assert_eq!(record.get::<i64, _>("input_tokens"), 100);
    record
}

#[then(expr = "the cache-writing request costs {float} for {int} tokens")]
async fn cache_write_request_cost(world: &mut TokenCenterWorld, cost: f64, tokens: i64) {
    assert_eq!(world.response["usage"]["cache_read_input_tokens"], 30);
    assert_eq!(
        world.response["usage"]["cache_creation"]["ephemeral_5m_input_tokens"],
        7
    );
    assert_eq!(
        world.response["usage"]["cache_creation"]["ephemeral_1h_input_tokens"],
        3
    );
    let record = settled_cache_record(world, cost, tokens).await;
    assert_eq!(record.get::<i64, _>("cached_input_tokens"), 30);
    assert_eq!(record.get::<i64, _>("cache_write_tokens"), 10);
    assert_eq!(record.get::<i64, _>("output_tokens"), 2);
    assert_eq!(record.get::<String, _>("service_tier"), "default");
    assert_eq!(record.get::<i64, _>("cost_micros"), 89);
}

#[when(expr = "the service records requests for tenants {string} and {string}")]
async fn record_requests_for_two_tenants(
    world: &mut TokenCenterWorld,
    first_tenant: String,
    second_tenant: String,
) {
    let service = world
        .client
        .post(format!("{}/internal/v1/service-tokens", world.service_url))
        .bearer_auth("test-service-token")
        .json(&json!({
            "name": "review-operator",
            "scopes": ["requests:read"]
        }))
        .send()
        .await
        .expect("create issued global operator credential");
    assert_eq!(service.status(), StatusCode::CREATED);
    let service: Value = service
        .json()
        .await
        .expect("global operator credential JSON");
    world.current_service_token = service["token"]
        .as_str()
        .expect("issued global service credential")
        .to_owned();
    let price = world
        .client
        .post(format!(
            "{}/internal/v1/prices/USD/global-stats-model",
            world.service_url
        ))
        .bearer_auth("test-service-token")
        .json(&json!({"input_per_million": "1", "output_per_million": "1"}))
        .send()
        .await
        .expect("create global stats price");
    assert_eq!(price.status(), StatusCode::OK);
    for tenant in [first_tenant, second_tenant] {
        let response = world
            .client
            .post(format!("{}/internal/v1/keys", world.service_url))
            .bearer_auth("test-service-token")
            .json(&json!({
                "tenant_external_id": tenant,
                "principal_external_id": format!("{tenant}-user"),
                "alias": "imported",
                "currency": "USD",
                "initial_balance": "10",
                "policy": {}
            }))
            .send()
            .await
            .expect("create tenant credential");
        assert_eq!(response.status(), StatusCode::CREATED);
        let body: Value = response.json().await.expect("tenant credential JSON");
        grant_fixture_model(world, &tenant, &body, "global-stats-model", "openai").await;
        let credential = body["key"].as_str().expect("tenant credential");
        let response = world
            .client
            .post(format!("{}/v1/chat/completions", world.service_url))
            .bearer_auth(credential)
            .json(&json!({
                "model": "global-stats-model",
                "messages": [{"role": "user", "content": "hello"}]
            }))
            .send()
            .await
            .expect("call tenant model");
        assert_eq!(response.status(), StatusCode::OK);
    }
}

#[then("global operator statistics contain both tenant requests")]
async fn global_operator_stats_contain_both(world: &mut TokenCenterWorld) {
    let mut observed = 0;
    for _ in 0..20 {
        let response = world
            .client
            .get(format!("{}/internal/v1/stats", world.service_url))
            .bearer_auth(&world.current_service_token)
            .send()
            .await
            .expect("global operator stats");
        assert_eq!(response.status(), StatusCode::OK);
        let body: Value = response.json().await.expect("global operator stats JSON");
        observed = body["summary"]["total_requests"].as_i64().unwrap_or(0);
        if observed == 2 {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    assert_eq!(observed, 2);
}

#[then(expr = "tenant filtered operator statistics contain only {string}")]
async fn tenant_filtered_operator_stats(world: &mut TokenCenterWorld, tenant: String) {
    let response = world
        .client
        .get(format!(
            "{}/internal/v1/stats?tenant_external_id={tenant}",
            world.service_url
        ))
        .bearer_auth(&world.current_service_token)
        .send()
        .await
        .expect("tenant operator stats");
    assert_eq!(response.status(), StatusCode::OK);
    let body: Value = response.json().await.expect("tenant operator stats JSON");
    assert_eq!(body["summary"]["total_requests"], 1);
}

async fn create_matrix_service_token(
    world: &TokenCenterWorld,
    name: &str,
    scopes: &[&str],
    tenant: Option<&str>,
) -> String {
    let response = world
        .client
        .post(format!("{}/internal/v1/service-tokens", world.service_url))
        .bearer_auth("test-service-token")
        .json(&json!({
            "name": name,
            "scopes": scopes,
            "tenant_external_id": tenant
        }))
        .send()
        .await
        .expect("create authorization-matrix service credential");
    assert_eq!(response.status(), StatusCode::CREATED);
    response
        .json::<Value>()
        .await
        .expect("authorization-matrix service credential JSON")["token"]
        .as_str()
        .expect("issued authorization-matrix token")
        .to_owned()
}

async fn create_matrix_key(world: &TokenCenterWorld, tenant: &str, principal: &str) -> String {
    let response = world
        .client
        .post(format!("{}/internal/v1/keys", world.service_url))
        .bearer_auth("test-service-token")
        .json(&json!({
            "tenant_external_id": tenant,
            "principal_external_id": principal,
            "alias": format!("{tenant}-credential"),
            "currency": "USD",
            "initial_balance": "10",
            "policy": {}
        }))
        .send()
        .await
        .expect("create authorization-matrix downstream credential");
    assert_eq!(response.status(), StatusCode::CREATED);
    let issued = response
        .json::<Value>()
        .await
        .expect("authorization-matrix downstream credential JSON");
    grant_fixture_model(world, tenant, &issued, "matrix-model", "openai").await;
    issued["key"]
        .as_str()
        .expect("issued authorization-matrix key")
        .to_owned()
}

async fn matrix_request_id(world: &TokenCenterWorld, tenant: &str) -> Uuid {
    let response = world
        .client
        .get(format!(
            "{}/internal/v1/requests?tenant_external_id={tenant}&limit=10",
            world.service_url
        ))
        .bearer_auth("test-service-token")
        .send()
        .await
        .expect("list authorization-matrix tenant requests");
    assert_eq!(
        response.status(),
        StatusCode::OK,
        "matrix request list: {tenant}"
    );
    let requests: Value = response
        .json()
        .await
        .expect("authorization-matrix request list JSON");
    assert_eq!(requests.as_array().map(Vec::len), Some(1));
    Uuid::parse_str(
        requests[0]["request_id"]
            .as_str()
            .expect("matrix request id"),
    )
    .expect("matrix request UUID")
}

#[when("the service prepares two tenants and credentials for the authorization matrix")]
async fn prepare_authorization_matrix(world: &mut TokenCenterWorld) {
    let state = world.state.as_ref().expect("test application state");
    for tenant in ["matrix-first", "matrix-second"] {
        state
            .db
            .create_tenant(tenant, None)
            .await
            .expect("create active authorization-matrix tenant");
    }
    let price = world
        .client
        .post(format!(
            "{}/internal/v1/prices/USD/matrix-model",
            world.service_url
        ))
        .bearer_auth("test-service-token")
        .json(&json!({"input_per_million": "1", "output_per_million": "1"}))
        .send()
        .await
        .expect("create authorization-matrix model price");
    assert_eq!(price.status(), StatusCode::OK, "matrix model price");

    world.matrix_global_service_token = create_matrix_service_token(
        world,
        "matrix-global-reader",
        &["keys:read", "requests:read"],
        None,
    )
    .await;
    world.matrix_scoped_service_token = create_matrix_service_token(
        world,
        "matrix-first-tenant",
        &["keys:read", "requests:read", "prices:write"],
        Some("matrix-first"),
    )
    .await;
    world.matrix_first_key = create_matrix_key(world, "matrix-first", "first-user").await;
    world.matrix_second_key = create_matrix_key(world, "matrix-second", "second-user").await;

    for (tenant, key) in [
        ("matrix-first", &world.matrix_first_key),
        ("matrix-second", &world.matrix_second_key),
    ] {
        let response = world
            .client
            .post(format!("{}/v1/chat/completions", world.service_url))
            .bearer_auth(key)
            .json(&json!({
                "model": "matrix-model",
                "messages": [{"role": "user", "content": "matrix probe"}]
            }))
            .send()
            .await
            .expect("send authorization-matrix model request");
        let status = response.status();
        let _ = response
            .bytes()
            .await
            .expect("consume authorization-matrix model response");
        assert_eq!(status, StatusCode::OK, "matrix chat completion: {tenant}");
    }
    world.matrix_first_request_id = Some(matrix_request_id(world, "matrix-first").await);
    world.matrix_second_request_id = Some(matrix_request_id(world, "matrix-second").await);
}

#[then("the global service credential lists both tenants and reads both request details")]
async fn global_service_reads_both_tenants(world: &mut TokenCenterWorld) {
    wait_for_bound_proxy_archives(
        world,
        &[
            world.matrix_first_request_id.expect("first request id"),
            world.matrix_second_request_id.expect("second request id"),
        ],
    )
    .await;
    let keys = world
        .client
        .get(format!("{}/internal/v1/keys", world.service_url))
        .bearer_auth(&world.matrix_global_service_token)
        .send()
        .await
        .expect("global key list");
    assert_eq!(keys.status(), StatusCode::OK);
    let keys: Value = keys.json().await.expect("global key list JSON");
    assert_eq!(keys.as_array().map(Vec::len), Some(2));
    assert!(keys.as_array().is_some_and(|rows| {
        ["matrix-first", "matrix-second"]
            .iter()
            .all(|tenant| rows.iter().any(|key| key["tenant_external_id"] == **tenant))
    }));

    for request_id in [
        world.matrix_first_request_id.expect("first request id"),
        world.matrix_second_request_id.expect("second request id"),
    ] {
        let detail = world
            .client
            .get(format!(
                "{}/internal/v1/requests/{request_id}",
                world.service_url
            ))
            .bearer_auth(&world.matrix_global_service_token)
            .send()
            .await
            .expect("global request detail");
        assert_eq!(detail.status(), StatusCode::OK);
        let detail: Value = detail.json().await.expect("global request detail JSON");
        assert_eq!(detail["request_id"], request_id.to_string());
        assert_eq!(
            detail["request_body"]["messages"][0]["content"],
            "matrix probe"
        );
    }
}

#[then("the tenant scoped service credential lists and reads only its own tenant")]
async fn scoped_service_reads_own_tenant(world: &mut TokenCenterWorld) {
    let keys = world
        .client
        .get(format!("{}/internal/v1/keys", world.service_url))
        .bearer_auth(&world.matrix_scoped_service_token)
        .send()
        .await
        .expect("scoped key list");
    assert_eq!(keys.status(), StatusCode::OK);
    let keys: Value = keys.json().await.expect("scoped key list JSON");
    assert_eq!(keys.as_array().map(Vec::len), Some(1));
    assert_eq!(keys[0]["tenant_external_id"], "matrix-first");

    let requests = world
        .client
        .get(format!(
            "{}/internal/v1/requests?limit=10",
            world.service_url
        ))
        .bearer_auth(&world.matrix_scoped_service_token)
        .send()
        .await
        .expect("scoped request list");
    assert_eq!(requests.status(), StatusCode::OK);
    let requests: Value = requests.json().await.expect("scoped request list JSON");
    assert_eq!(requests.as_array().map(Vec::len), Some(1));
    assert_eq!(
        requests[0]["request_id"],
        world
            .matrix_first_request_id
            .expect("first request id")
            .to_string()
    );

    let detail = world
        .client
        .get(format!(
            "{}/internal/v1/requests/{}",
            world.service_url,
            world.matrix_first_request_id.expect("first request id")
        ))
        .bearer_auth(&world.matrix_scoped_service_token)
        .send()
        .await
        .expect("scoped own request detail");
    assert_eq!(detail.status(), StatusCode::OK);
}

#[then(
    "the tenant scoped service credential cannot read another tenant or synchronize global prices"
)]
async fn scoped_service_cannot_cross_tenants_or_sync_prices(world: &mut TokenCenterWorld) {
    for path in [
        "/internal/v1/keys?tenant_external_id=matrix-second".to_owned(),
        "/internal/v1/requests?tenant_external_id=matrix-second".to_owned(),
        "/internal/v1/stats?tenant_external_id=matrix-second".to_owned(),
    ] {
        let response = world
            .client
            .get(format!("{}{path}", world.service_url))
            .bearer_auth(&world.matrix_scoped_service_token)
            .send()
            .await
            .expect("reject cross-tenant service query");
        assert_eq!(response.status(), StatusCode::FORBIDDEN, "{path}");
    }
    let other_detail = world
        .client
        .get(format!(
            "{}/internal/v1/requests/{}",
            world.service_url,
            world.matrix_second_request_id.expect("second request id")
        ))
        .bearer_auth(&world.matrix_scoped_service_token)
        .send()
        .await
        .expect("reject scoped access to another tenant detail");
    assert_eq!(other_detail.status(), StatusCode::NOT_FOUND);

    let sync = world
        .client
        .post(format!(
            "{}/internal/v1/model-prices/sync",
            world.service_url
        ))
        .bearer_auth(&world.matrix_scoped_service_token)
        .json(&json!({
            "models": ["matrix-model"],
            "currency": "USD",
            "tenant_external_id": "matrix-first"
        }))
        .send()
        .await
        .expect("reject scoped global price synchronization");
    assert_eq!(sync.status(), StatusCode::FORBIDDEN);
}

#[then(
    "the downstream credential cannot administer the service or read another credential history"
)]
async fn downstream_cannot_cross_authority_boundaries(world: &mut TokenCenterWorld) {
    let management = world
        .client
        .get(format!("{}/internal/v1/keys", world.service_url))
        .bearer_auth(&world.matrix_first_key)
        .send()
        .await
        .expect("reject downstream management access");
    assert_eq!(management.status(), StatusCode::UNAUTHORIZED);

    let other_detail = world
        .client
        .get(format!(
            "{}/self/v1/requests/{}",
            world.service_url,
            world.matrix_second_request_id.expect("second request id")
        ))
        .bearer_auth(&world.matrix_first_key)
        .send()
        .await
        .expect("reject downstream cross-key request detail");
    assert_eq!(other_detail.status(), StatusCode::NOT_FOUND);

    let own_requests = world
        .client
        .get(format!("{}/self/v1/requests", world.service_url))
        .bearer_auth(&world.matrix_first_key)
        .send()
        .await
        .expect("read own downstream request list");
    assert_eq!(own_requests.status(), StatusCode::OK);
    let own_requests: Value = own_requests.json().await.expect("own request list JSON");
    assert_eq!(own_requests.as_array().map(Vec::len), Some(1));
    assert_eq!(
        own_requests[0]["request_id"],
        world
            .matrix_first_request_id
            .expect("first request id")
            .to_string()
    );
}

#[given("the mock Anthropic upstream returns a successful message")]
async fn mock_successful_anthropic(world: &mut TokenCenterWorld) {
    Mock::given(method("POST"))
        .and(path("/v1/messages"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "id": "msg-test",
            "type": "message",
            "role": "assistant",
            "content": [{"type": "text", "text": "hello from Claude"}],
            "usage": {"input_tokens": 8, "output_tokens": 4}
        })))
        .mount(world.mock.as_ref().expect("mock server"))
        .await;
}

#[given("the mock routed upstream accepts API key and OAuth credentials")]
async fn mock_routed_upstream(world: &mut TokenCenterWorld) {
    for (authorization, model) in [
        ("ApiKey direct-secret", "api-upstream"),
        ("Bearer oauth-access-1", "oauth-upstream"),
    ] {
        Mock::given(method("POST"))
            .and(path("/v1/chat/completions"))
            .and(header("authorization", authorization))
            .and(body_partial_json(json!({"model": model})))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "id": format!("chatcmpl-{model}"),
                "choices": [{"message": {"role": "assistant", "content": "routed"}}],
                "usage": {"prompt_tokens": 4, "completion_tokens": 2}
            })))
            .mount(world.mock.as_ref().expect("mock server"))
            .await;
    }
}

#[when("the service creates API and OAuth routes")]
async fn create_upstream_routes(world: &mut TokenCenterWorld) {
    let mock_url = world.mock.as_ref().expect("mock server").uri();
    let api_account = create_upstream_account(
        world,
        "direct-api",
        json!({
            "type": "api_key",
            "value": "direct-secret",
            "header": "authorization",
            "prefix": "ApiKey "
        }),
        &mock_url,
    )
    .await;
    assert!(api_account.get("credential").is_none());
    let oauth_account = create_upstream_account(
        world,
        "oauth-account",
        json!({
            "type": "oauth",
            "access_token": "oauth-access-1",
            "refresh_token": "oauth-refresh-1",
            "expires_at": 4102444800000_i64
        }),
        &mock_url,
    )
    .await;
    assert!(oauth_account.get("credential").is_none());
    let api_id = api_account["id"].as_str().expect("API account id");
    let oauth_id = oauth_account["id"].as_str().expect("OAuth account id");
    world.oauth_upstream_id = Some(Uuid::from_str(oauth_id).expect("OAuth UUID"));
    world.oauth_generation = oauth_account["credential_generation"]
        .as_i64()
        .expect("credential generation");
    create_route(world, "api-public", api_id, "api-upstream").await;
    create_route(world, "oauth-public", oauth_id, "oauth-upstream").await;
}

async fn create_upstream_account(
    world: &TokenCenterWorld,
    name: &str,
    credential: Value,
    base_url: &str,
) -> Value {
    let response = world
        .client
        .post(format!("{}/internal/v1/upstreams", world.service_url))
        .bearer_auth("test-service-token")
        .json(&json!({
            "name": name,
            "driver": "http-json",
            "config": {"base_url": base_url},
            "credential": credential
        }))
        .send()
        .await
        .expect("create upstream account");
    let status = response.status();
    let body = response.text().await.expect("upstream account response");
    assert_eq!(status, StatusCode::CREATED, "{body}");
    serde_json::from_str(&body).expect("upstream account JSON")
}

async fn create_route(
    world: &TokenCenterWorld,
    public_model: &str,
    upstream_account_id: &str,
    upstream_model: &str,
) -> Uuid {
    let response = world
        .client
        .post(format!("{}/internal/v1/model-routes", world.service_url))
        .bearer_auth("test-service-token")
        .json(&json!({
            "public_model": public_model,
            "upstream_account_ids": [upstream_account_id],
            "upstream_model": upstream_model,
            "protocol": "openai",
            "custom_model_confirmed": true
        }))
        .send()
        .await
        .expect("create model route");
    let status = response.status();
    let body: Value = response.json().await.expect("model route JSON");
    assert_eq!(status, StatusCode::CREATED, "{body}");
    Uuid::parse_str(body["id"].as_str().expect("model route id")).expect("model route UUID")
}

async fn ensure_fixture_route(
    world: &TokenCenterWorld,
    tenant_external_id: &str,
    public_model: &str,
    protocol: &str,
) -> Uuid {
    let state = world.state.as_ref().expect("state");
    if let Some(route) = state
        .db
        .list_model_routes(Some(tenant_external_id))
        .await
        .expect("list fixture routes")
        .into_iter()
        .find(|route| route.public_model == public_model && route.protocol == protocol)
    {
        return route.id;
    }

    let mock_url = world.mock.as_ref().expect("mock server").uri();
    let account = world
        .client
        .post(format!("{}/internal/v1/upstreams", world.service_url))
        .bearer_auth("test-service-token")
        .json(&json!({
            "tenant_external_id": tenant_external_id,
            "name": format!("fixture-{public_model}-{}", Uuid::now_v7()),
            "driver": "http-json",
            "config": {"base_url": mock_url},
            "credential": {"type": "none"}
        }))
        .send()
        .await
        .expect("create fixture upstream account");
    let status = account.status();
    let account: Value = account.json().await.expect("fixture upstream account JSON");
    assert_eq!(status, StatusCode::CREATED, "{account}");

    let route = world
        .client
        .post(format!("{}/internal/v1/model-routes", world.service_url))
        .bearer_auth("test-service-token")
        .json(&json!({
            "tenant_external_id": tenant_external_id,
            "public_model": public_model,
            "upstream_account_ids": [account["id"]],
            "upstream_model": public_model,
            "protocol": protocol,
            "custom_model_confirmed": true
        }))
        .send()
        .await
        .expect("create fixture model route");
    let status = route.status();
    let route: Value = route.json().await.expect("fixture model route JSON");
    assert_eq!(status, StatusCode::CREATED, "{route}");
    Uuid::parse_str(route["id"].as_str().expect("fixture route id")).expect("fixture route UUID")
}

async fn grant_fixture_routes(
    world: &TokenCenterWorld,
    tenant_external_id: &str,
    key_id: Uuid,
    route_ids: &[Uuid],
) {
    let current = world
        .client
        .get(format!(
            "{}/internal/v1/keys/{key_id}/routing?tenant_external_id={tenant_external_id}",
            world.service_url
        ))
        .bearer_auth("test-service-token")
        .send()
        .await
        .expect("read fixture routing revision");
    let current_status = current.status();
    let current: Value = current.json().await.expect("fixture routing view JSON");
    assert_eq!(current_status, StatusCode::OK, "{current}");
    let expected_grant_revision = current["grant_revision"]
        .as_i64()
        .expect("fixture routing grant revision");
    let mut merged_route_ids = current["route_ids"]
        .as_array()
        .expect("fixture routing route ids")
        .iter()
        .map(|value| {
            Uuid::parse_str(value.as_str().expect("fixture routing route id"))
                .expect("fixture routing route UUID")
        })
        .chain(route_ids.iter().copied())
        .collect::<Vec<_>>();
    merged_route_ids.sort_unstable();
    merged_route_ids.dedup();
    let route_group_ids = current["route_group_ids"]
        .as_array()
        .expect("fixture routing route group ids");
    let response = world
        .client
        .put(format!(
            "{}/internal/v1/keys/{key_id}/routing",
            world.service_url
        ))
        .bearer_auth("test-service-token")
        .json(&json!({
            "tenant_external_id": tenant_external_id,
            "route_ids": merged_route_ids,
            "route_group_ids": route_group_ids,
            "expected_grant_revision": expected_grant_revision
        }))
        .send()
        .await
        .expect("grant fixture routes");
    let status = response.status();
    let body: Value = response
        .json()
        .await
        .expect("fixture routing response JSON");
    assert_eq!(status, StatusCode::OK, "{body}");
}

async fn grant_fixture_model(
    world: &TokenCenterWorld,
    tenant_external_id: &str,
    issued_key: &Value,
    public_model: &str,
    protocol: &str,
) {
    let key_id = Uuid::parse_str(
        issued_key["key_id"]
            .as_str()
            .expect("fixture issued key id"),
    )
    .expect("fixture issued key UUID");
    let route_id = ensure_fixture_route(world, tenant_external_id, public_model, protocol).await;
    grant_fixture_routes(world, tenant_external_id, key_id, &[route_id]).await;
}

async fn add_fixture_standby_account(
    world: &TokenCenterWorld,
    tenant_external_id: &str,
    public_model: &str,
    protocol: &str,
) {
    let route = world
        .state
        .as_ref()
        .expect("state")
        .db
        .list_model_routes(Some(tenant_external_id))
        .await
        .expect("list fixture routes")
        .into_iter()
        .find(|route| route.public_model == public_model && route.protocol == protocol)
        .expect("fixture route");
    let mock_url = world.mock.as_ref().expect("mock server").uri();
    let (status, account) = control_json(
        world,
        Method::POST,
        "/internal/v1/upstreams",
        json!({
            "tenant_external_id": tenant_external_id,
            "name": format!("fixture-standby-{public_model}-{}", Uuid::now_v7()),
            "driver": "http-json",
            "config": {"base_url": mock_url},
            "credential": {"type": "none"}
        }),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{account}");

    let routing_path = format!(
        "/internal/v1/model-routes/{}/routing?tenant_external_id={tenant_external_id}",
        route.id
    );
    let (status, routing) = control_json(world, Method::GET, &routing_path, Value::Null).await;
    assert_eq!(status, StatusCode::OK, "{routing}");
    let mut upstream_account_ids = routing["upstream_account_ids"]
        .as_array()
        .expect("fixture upstream account ids")
        .clone();
    upstream_account_ids.push(account["id"].clone());
    let (status, updated) = control_json(
        world,
        Method::PUT,
        &format!("/internal/v1/model-routes/{}/routing", route.id),
        json!({
            "tenant_external_id": tenant_external_id,
            "upstream_account_ids": upstream_account_ids,
            "included_provider_group_ids": routing["included_provider_group_ids"],
            "excluded_provider_group_ids": routing["excluded_provider_group_ids"],
            "route_group_ids": routing["route_group_ids"],
            "granted_credential_ids": routing["granted_credential_ids"],
            "expected_updated_at": routing["updated_at"],
            "expected_grant_revision": routing["grant_revision"],
            "custom_model_confirmed": routing["custom_model_confirmed"]
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{updated}");
    assert_eq!(
        updated["candidate_upstream_account_ids"]
            .as_array()
            .map(Vec::len),
        Some(2),
        "{updated}"
    );
}

#[when("the service creates a key allowing both routed models")]
async fn create_key_for_routed_models(world: &mut TokenCenterWorld) {
    for model in ["api-public", "oauth-public"] {
        let response = world
            .client
            .post(format!(
                "{}/internal/v1/prices/USD/{model}",
                world.service_url
            ))
            .bearer_auth("test-service-token")
            .json(&json!({"input_per_million": "1", "output_per_million": "1"}))
            .send()
            .await
            .expect("create routed model price");
        assert_eq!(response.status(), StatusCode::OK);
    }
    for model in ["api-upstream", "oauth-upstream"] {
        let response = world
            .client
            .post(format!(
                "{}/internal/v1/prices/USD/{model}",
                world.service_url
            ))
            .bearer_auth("test-service-token")
            .json(&json!({"input_per_million": "1", "output_per_million": "1"}))
            .send()
            .await
            .expect("create routed upstream model price");
        assert_eq!(response.status(), StatusCode::OK);
    }
    let response = world
        .client
        .post(format!("{}/internal/v1/keys", world.service_url))
        .bearer_auth("test-service-token")
        .json(&json!({
            "principal_external_id": "routed-user",
            "alias": "routed",
            "currency": "USD",
            "initial_balance": "10",
            "policy": {}
        }))
        .send()
        .await
        .expect("create routed key");
    assert_eq!(response.status(), StatusCode::CREATED);
    let value: Value = response.json().await.expect("routed key JSON");
    world.current_key = value["key"].as_str().expect("issued key").to_owned();
    let api_route = ensure_fixture_route(world, "default", "api-public", "openai").await;
    let oauth_route = ensure_fixture_route(world, "default", "oauth-public", "openai").await;
    grant_fixture_routes(
        world,
        "default",
        Uuid::parse_str(value["key_id"].as_str().expect("routed key id")).expect("routed key UUID"),
        &[api_route, oauth_route],
    )
    .await;
}

#[when("the client calls both routed models")]
async fn call_both_routed_models(world: &mut TokenCenterWorld) {
    call_model(world, "api-public".to_owned()).await;
    assert_eq!(world.status, Some(StatusCode::OK));
    call_model(world, "oauth-public".to_owned()).await;
}

#[then("both upstream authentication types used the same routing pipeline")]
async fn both_auth_types_were_routed(world: &mut TokenCenterWorld) {
    let requests = world
        .mock
        .as_ref()
        .expect("mock server")
        .received_requests()
        .await
        .expect("received requests");
    let authorizations = requests
        .iter()
        .filter_map(|request| request.headers.get("authorization"))
        .filter_map(|value| value.to_str().ok())
        .collect::<Vec<_>>();
    assert!(authorizations.contains(&"ApiKey direct-secret"));
    assert!(authorizations.contains(&"Bearer oauth-access-1"));
}

#[when("the service rotates the OAuth upstream credential")]
async fn rotate_oauth_upstream(world: &mut TokenCenterWorld) {
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .and(header("authorization", "Bearer oauth-access-2"))
        .and(body_partial_json(json!({"model": "oauth-upstream"})))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "id": "chatcmpl-oauth-rotated",
            "choices": [{"message": {"role": "assistant", "content": "rotated"}}],
            "usage": {"prompt_tokens": 4, "completion_tokens": 2}
        })))
        .mount(world.mock.as_ref().expect("mock server"))
        .await;
    let account_id = world.oauth_upstream_id.expect("OAuth upstream id");
    let response = world
        .client
        .put(format!(
            "{}/internal/v1/upstreams/{account_id}/credential",
            world.service_url
        ))
        .bearer_auth("test-service-token")
        .header(
            "Idempotency-Key",
            format!("cucumber-oauth-rotate-{account_id}"),
        )
        .json(&json!({
            "credential": {
                "type": "oauth",
                "access_token": "oauth-access-2",
                "refresh_token": "oauth-refresh-2",
                "expires_at": 4102444800000_i64
            }
        }))
        .send()
        .await
        .expect("rotate OAuth upstream credential");
    assert_eq!(response.status(), StatusCode::OK);
    let value: Value = response.json().await.expect("rotated upstream JSON");
    assert_eq!(value["id"], account_id.to_string());
    world.oauth_generation = value["credential_generation"]
        .as_i64()
        .expect("rotated generation");
}

#[then("the OAuth upstream account retains its stable id and uses generation 2")]
async fn oauth_upstream_retains_id(world: &mut TokenCenterWorld) {
    assert!(world.oauth_upstream_id.is_some());
    assert_eq!(world.oauth_generation, 2);
    let requests = world
        .mock
        .as_ref()
        .expect("mock server")
        .received_requests()
        .await
        .expect("received requests");
    assert!(requests.iter().any(|request| {
        request
            .headers
            .get("authorization")
            .and_then(|value| value.to_str().ok())
            == Some("Bearer oauth-access-2")
    }));
}

#[given("the mock Cursor OAuth server and compatible upstream are ready")]
async fn mock_cursor_oauth(world: &mut TokenCenterWorld) {
    Mock::given(method("GET"))
        .and(path("/cursor/auth/poll"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "accessToken": "cursor-access-1",
            "refreshToken": "cursor-refresh-1",
            "accountId": "cursor-stable-account-1"
        })))
        .mount(world.mock.as_ref().expect("mock server"))
        .await;
    Mock::given(method("POST"))
        .and(path("/cursor/auth/refresh"))
        .and(header("authorization", "Bearer cursor-refresh-1"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "accessToken": "cursor-access-2",
            "accountId": "cursor-stable-account-1"
        })))
        .mount(world.mock.as_ref().expect("mock server"))
        .await;
    for access_token in ["cursor-access-1", "cursor-access-2"] {
        Mock::given(method("POST"))
            .and(path("/v1/chat/completions"))
            .and(header(
                "authorization",
                format!("Bearer {access_token}").as_str(),
            ))
            .and(body_partial_json(json!({"model": "cursor-upstream"})))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "id": format!("chatcmpl-{access_token}"),
                "choices": [{"message": {"role": "assistant", "content": "cursor"}}],
                "usage": {"prompt_tokens": 5, "completion_tokens": 2}
            })))
            .mount(world.mock.as_ref().expect("mock server"))
            .await;
    }
}

#[when("the service starts a Cursor OAuth login")]
async fn start_cursor_oauth(world: &mut TokenCenterWorld) {
    let mock_url = world.cursor_mock_origin.clone();
    let response = world
        .client
        .post(format!(
            "{}/internal/v1/oauth/provider-adapter/start",
            world.service_url
        ))
        .bearer_auth("test-service-token")
        .json(&json!({
            "account_name": "cursor-oauth",
            "provider_driver": "fixture-polling",
            "provider_config": {"base_url": mock_url},
            "proxy_url": world.cursor_proxy_url.clone()
        }))
        .send()
        .await
        .expect("start Cursor OAuth");
    assert_eq!(response.status(), StatusCode::OK);
    let value: Value = response.json().await.expect("Cursor OAuth start JSON");
    world.cursor_login_url = value["login_url"]
        .as_str()
        .expect("Cursor login URL")
        .to_owned();
    world.cursor_session_token = value["session_token"]
        .as_str()
        .expect("Cursor session token")
        .to_owned();
}

#[then("the Cursor login URL contains a PKCE challenge without exposing the verifier")]
async fn cursor_login_contains_pkce(world: &mut TokenCenterWorld) {
    let login_url = url::Url::parse(&world.cursor_login_url).expect("valid Cursor login URL");
    let query = login_url
        .query_pairs()
        .collect::<std::collections::HashMap<_, _>>();
    assert!(query.contains_key("challenge"));
    assert!(query.contains_key("uuid"));
    assert!(!query.contains_key("verifier"));
    assert!(!world.cursor_session_token.contains("cursor-oauth"));
}

#[when("the service polls the completed Cursor OAuth login")]
async fn poll_cursor_oauth(world: &mut TokenCenterWorld) {
    let poll = || {
        world
            .client
            .post(format!(
                "{}/internal/v1/oauth/provider-adapter/poll",
                world.service_url
            ))
            .bearer_auth("test-service-token")
            .json(&json!({"session_token": world.cursor_session_token}))
            .send()
    };
    let response = poll().await.expect("poll Cursor OAuth");
    assert_eq!(response.status(), StatusCode::CREATED);
    let value: Value = response.json().await.expect("Cursor account JSON");
    assert_eq!(value["auth_kind"], "oauth");
    assert_eq!(value["has_proxy"], true);
    assert_eq!(value["proxy_scheme"], "socks5h");
    assert_eq!(value["proxy_remote_dns"], true);
    assert!(value.get("credential").is_none());
    assert!(value["config"].get("oauth").is_none());
    assert_eq!(value["can_refresh"], true);
    assert!(!value.to_string().contains("cursor-access-1"));
    assert!(!value.to_string().contains("cursor-refresh-1"));
    world.cursor_account_id = Some(
        Uuid::from_str(value["id"].as_str().expect("Cursor account id"))
            .expect("Cursor account UUID"),
    );
    world.cursor_generation = value["credential_generation"]
        .as_i64()
        .expect("Cursor generation");
    world.cursor_updated_at = value["updated_at"].as_i64().expect("Cursor updated_at");
    let retry = poll().await.expect("retry completed Cursor OAuth poll");
    assert_eq!(retry.status(), StatusCode::OK);
    let retry_value: Value = retry.json().await.expect("retried Cursor account JSON");
    assert_eq!(
        retry_value["id"],
        world
            .cursor_account_id
            .expect("Cursor account id")
            .to_string()
    );
}

#[when(expr = "the service routes model {string} through the Cursor OAuth account")]
async fn route_cursor_model(world: &mut TokenCenterWorld, model: String) {
    create_route(
        world,
        &model,
        &world
            .cursor_account_id
            .expect("Cursor account id")
            .to_string(),
        "cursor-upstream",
    )
    .await;
}

#[when("the service refreshes the Cursor OAuth account")]
async fn refresh_cursor_oauth(world: &mut TokenCenterWorld) {
    let account_id = world.cursor_account_id.expect("Cursor account id");
    let response = world
        .client
        .post(format!(
            "{}/internal/v1/upstreams/{account_id}/oauth/refresh",
            world.service_url
        ))
        .bearer_auth("test-service-token")
        .header(
            "Idempotency-Key",
            format!("cucumber-oauth-refresh-{account_id}"),
        )
        .send()
        .await
        .expect("refresh Cursor OAuth");
    assert_eq!(response.status(), StatusCode::OK);
    let value: Value = response.json().await.expect("refreshed Cursor account");
    assert_eq!(value["id"], account_id.to_string());
    assert_eq!(value["has_proxy"], true);
    assert_eq!(value["proxy_scheme"], "socks5h");
    assert_eq!(value["proxy_remote_dns"], true);
    assert!(value.get("credential").is_none());
    assert!(!value.to_string().contains("cursor-access-2"));
    assert!(!value.to_string().contains("cursor-refresh-1"));
    world.cursor_generation = value["credential_generation"]
        .as_i64()
        .expect("refreshed generation");
    world.cursor_updated_at = value["updated_at"].as_i64().expect("refreshed updated_at");
}

#[then("the refreshed Cursor account keeps its id and uses generation 2")]
async fn refreshed_cursor_account_is_stable(world: &mut TokenCenterWorld) {
    assert!(world.cursor_account_id.is_some());
    assert_eq!(world.cursor_generation, 2);
    let requests = world
        .mock
        .as_ref()
        .expect("mock server")
        .received_requests()
        .await
        .expect("received requests");
    assert!(requests.iter().any(|request| {
        request
            .headers
            .get("authorization")
            .and_then(|value| value.to_str().ok())
            == Some("Bearer cursor-access-2")
    }));
}

#[when("the service disconnects the Cursor OAuth account before reauthorization")]
async fn disconnect_cursor_oauth_before_reauthorization(world: &mut TokenCenterWorld) {
    let account_id = world.cursor_account_id.expect("Cursor account id");
    let response = world
        .client
        .post(format!(
            "{}/internal/v1/upstreams/{account_id}/oauth/disconnect",
            world.service_url
        ))
        .bearer_auth("test-service-token")
        .json(&json!({"expected_updated_at": world.cursor_updated_at}))
        .send()
        .await
        .expect("disconnect Cursor OAuth before reauthorization");
    let status = response.status();
    let value: Value = response.json().await.expect("disconnected Cursor account");
    // Do not print the response/account or credential-bearing database errors.
    let safe_error_code = match value.pointer("/error/code").and_then(Value::as_str) {
        Some("internal_error") => "internal_error",
        Some("conflict") => "conflict",
        Some("forbidden") => "forbidden",
        Some("bad_request") => "bad_request",
        _ => "other_or_absent",
    };
    assert_eq!(
        status,
        StatusCode::OK,
        "Cursor disconnect: {safe_error_code}"
    );
    let account = &value["account"];
    assert_eq!(account["id"], account_id.to_string());
    assert_eq!(account["status"], "disabled");
    assert_eq!(account["credential_generation"], world.cursor_generation);
    assert_eq!(account["has_proxy"], true);
    world.cursor_updated_at = account["updated_at"]
        .as_i64()
        .expect("disconnected updated_at");
}

#[when("the service starts reauthorization for the Cursor OAuth account")]
async fn start_cursor_oauth_reauthorization(world: &mut TokenCenterWorld) {
    let mock_url = world.cursor_mock_origin.clone();
    let account_id = world.cursor_account_id.expect("Cursor account id");
    let response = world
        .client
        .post(format!(
            "{}/internal/v1/oauth/provider-adapter/start",
            world.service_url
        ))
        .bearer_auth("test-service-token")
        .json(&json!({
            "account_name": "cursor-oauth",
            "provider_driver": "fixture-polling",
            "provider_config": {"base_url": mock_url},
            "upstream_account_id": account_id
        }))
        .send()
        .await
        .expect("start Cursor OAuth reauthorization");
    assert_eq!(response.status(), StatusCode::OK);
    let value: Value = response
        .json()
        .await
        .expect("Cursor OAuth reauthorization start JSON");
    world.cursor_session_token = value["session_token"]
        .as_str()
        .expect("Cursor reauthorization session token")
        .to_owned();
    assert!(
        !world
            .cursor_session_token
            .contains(account_id.to_string().as_str())
    );
}

#[when("the service polls the completed Cursor OAuth reauthorization")]
async fn poll_cursor_oauth_reauthorization(world: &mut TokenCenterWorld) {
    let poll = || {
        world
            .client
            .post(format!(
                "{}/internal/v1/oauth/provider-adapter/poll",
                world.service_url
            ))
            .bearer_auth("test-service-token")
            .json(&json!({"session_token": world.cursor_session_token}))
            .send()
    };
    let response = poll().await.expect("poll Cursor OAuth reauthorization");
    assert_eq!(response.status(), StatusCode::OK);
    let value: Value = response
        .json()
        .await
        .expect("reauthorized Cursor account JSON");
    assert_eq!(
        value["id"],
        world
            .cursor_account_id
            .expect("Cursor account id")
            .to_string()
    );
    assert_eq!(value["credential_generation"], 3);
    assert_eq!(value["status"], "active");
    assert_eq!(value["route_count"], 1);
    assert_eq!(value["can_reauthorize"], true);
    assert!(value.get("credential").is_none());
    world.cursor_generation = 3;

    let replay = poll()
        .await
        .expect("replay Cursor OAuth reauthorization poll");
    assert_eq!(replay.status(), StatusCode::OK);
    let replay: Value = replay.json().await.expect("reauthorization replay JSON");
    assert_eq!(replay["credential_generation"], 3);
}

#[then("the reauthorized Cursor account keeps its id and route and uses generation 3")]
async fn reauthorized_cursor_account_is_stable(world: &mut TokenCenterWorld) {
    assert!(world.cursor_account_id.is_some());
    assert_eq!(world.cursor_generation, 3);
    let state = world.state.as_ref().expect("state");
    let routes = state
        .db
        .list_model_routes(Some("default"))
        .await
        .expect("routes");
    let cursor_routes = routes
        .iter()
        .filter(|route| route.upstream_account_id == world.cursor_account_id.unwrap())
        .count();
    assert_eq!(cursor_routes, 1);
    let proxy_hosts = world.cursor_proxy_hosts.lock().await;
    assert!(
        !proxy_hosts.is_empty(),
        "Cursor operations must reach the proxy; pooled connections may serve multiple requests"
    );
    assert!(
        proxy_hosts.iter().all(|host| host == "localhost"),
        "SOCKS5H must receive the original target hostname: {proxy_hosts:?}"
    );
}

#[when(expr = "the service creates a key for principal {string} allowing model {string}")]
async fn create_key(world: &mut TokenCenterWorld, principal: String, model: String) {
    let price_response = world
        .client
        .post(format!(
            "{}/internal/v1/prices/USD/{model}",
            world.service_url
        ))
        .bearer_auth("test-service-token")
        .json(&json!({
            "input_per_million": "1.00",
            "output_per_million": "1.00"
        }))
        .send()
        .await
        .expect("create model price");
    assert_eq!(price_response.status(), StatusCode::OK);
    if model == "cursor-public" {
        let upstream_price = world
            .client
            .post(format!(
                "{}/internal/v1/prices/USD/cursor-upstream",
                world.service_url
            ))
            .bearer_auth("test-service-token")
            .json(&json!({
                "input_per_million": "1.00",
                "output_per_million": "1.00"
            }))
            .send()
            .await
            .expect("create Cursor upstream model price");
        assert_eq!(upstream_price.status(), StatusCode::OK);
    }
    let response = world
        .client
        .post(format!("{}/internal/v1/keys", world.service_url))
        .bearer_auth("test-service-token")
        .json(&json!({
            "principal_external_id": principal,
            "alias": "primary",
            "currency": "USD",
            "initial_balance": "10.00",
            "policy": {}
        }))
        .send()
        .await
        .expect("create key request");
    world.status = Some(response.status());
    world.response = response.json().await.expect("create key JSON");
    world.current_key = world.response["key"]
        .as_str()
        .expect("issued key")
        .to_owned();
    world.stable_key_id = Some(
        Uuid::from_str(world.response["key_id"].as_str().expect("key id")).expect("UUID key id"),
    );
    world.stable_account_id = Some(
        Uuid::from_str(world.response["account_id"].as_str().expect("account id"))
            .expect("UUID account id"),
    );
    let protocol = if model.starts_with("claude") {
        "anthropic"
    } else {
        "openai"
    };
    let route_id = ensure_fixture_route(world, "default", &model, protocol).await;
    grant_fixture_routes(
        world,
        "default",
        world.stable_key_id.expect("stable key id"),
        &[route_id],
    )
    .await;
}

#[when(expr = "the service renames the key alias to {string}")]
async fn rename_key_alias(world: &mut TokenCenterWorld, alias: String) {
    let key_id = world.stable_key_id.expect("stable key id");
    let response = world
        .client
        .patch(format!(
            "{}/internal/v1/keys/{key_id}/alias",
            world.service_url
        ))
        .bearer_auth("test-service-token")
        .json(&json!({"alias": alias}))
        .send()
        .await
        .expect("rename key alias");
    world.status = Some(response.status());
    world.response = response.json().await.expect("renamed key alias JSON");
}

#[then("the renamed alias retains the stable key identity")]
async fn renamed_alias_retains_identity(world: &mut TokenCenterWorld) {
    let key_id = world.stable_key_id.expect("stable key id");
    assert_eq!(world.status, Some(StatusCode::OK));
    assert_eq!(world.response["key_id"], key_id.to_string());
    assert_eq!(world.response["alias"], "renamed credential");
    let response = world
        .client
        .get(format!("{}/self/v1/key", world.service_url))
        .bearer_auth(&world.current_key)
        .send()
        .await
        .expect("read renamed key with unchanged credential");
    assert_eq!(response.status(), StatusCode::OK);
    let key: Value = response.json().await.expect("renamed key JSON");
    assert_eq!(key["key_id"], key_id.to_string());
    assert_eq!(key["alias"], "renamed credential");
    assert_eq!(key["credential_generation"], 1);
}

#[when("the client views its own limit snapshot")]
async fn view_own_limit_snapshot(world: &mut TokenCenterWorld) {
    let response = world
        .client
        .get(format!("{}/self/v1/key/limits", world.service_url))
        .bearer_auth(&world.current_key)
        .send()
        .await
        .expect("read own key limit snapshot");
    world.status = Some(response.status());
    world.response = response.json().await.expect("own key limit snapshot JSON");
}

#[then("the own limit snapshot belongs to the stable key")]
async fn own_limit_snapshot_is_stably_bound(world: &mut TokenCenterWorld) {
    assert_eq!(world.status, Some(StatusCode::OK));
    assert_eq!(
        world.response["key_id"],
        world.stable_key_id.expect("stable key id").to_string()
    );
    assert_eq!(world.response["currency"], "USD");
    assert_eq!(world.response["rpm"]["used"], 0);
    assert_eq!(world.response["tpm"]["used"], 0);
    assert_eq!(world.response["concurrency"]["active"], 0);
    assert_eq!(world.response["daily_budget"]["settled"], "0");
    assert_eq!(world.response["weekly_budget"]["settled"], "0");
    assert_eq!(world.response["lifetime_budget"]["settled"], "0");
}

#[when("the service creates and uses a credential with an explicit policy and budget")]
async fn create_and_use_policy_credential(world: &mut TokenCenterWorld) {
    let price = world
        .client
        .post(format!(
            "{}/internal/v1/prices/USD/gpt-test",
            world.service_url
        ))
        .bearer_auth("test-service-token")
        .json(&json!({"input_per_million": "1", "output_per_million": "1"}))
        .send()
        .await
        .expect("create continuity-test model price");
    assert_eq!(price.status(), StatusCode::OK);

    world.expected_policy = json!({
        "requests_per_minute": 7,
        "tokens_per_minute": 7000,
        "max_concurrency": 2,
        "enforcement_mode": "prepaid",
        "daily_budget": "5",
        "weekly_budget": "20",
        "lifetime_budget": "50"
    });
    let response = world
        .client
        .post(format!("{}/internal/v1/keys", world.service_url))
        .bearer_auth("test-service-token")
        .json(&json!({
            "tenant_external_id": "continuity-tenant",
            "principal_external_id": "continuity-user",
            "alias": "continuity-credential",
            "currency": "USD",
            "initial_balance": "10",
            "policy": world.expected_policy
        }))
        .send()
        .await
        .expect("create continuity-test credential");
    assert_eq!(response.status(), StatusCode::CREATED);
    let issued: Value = response.json().await.expect("continuity credential JSON");
    world.current_key = issued["key"]
        .as_str()
        .expect("continuity credential")
        .to_owned();
    world.stable_key_id = Some(
        Uuid::parse_str(issued["key_id"].as_str().expect("continuity key id"))
            .expect("continuity key UUID"),
    );
    world.stable_account_id = Some(
        Uuid::parse_str(
            issued["account_id"]
                .as_str()
                .expect("continuity account id"),
        )
        .expect("continuity account UUID"),
    );
    grant_fixture_model(world, "continuity-tenant", &issued, "gpt-test", "openai").await;

    call_model(world, "gpt-test".to_owned()).await;
    assert_eq!(world.status, Some(StatusCode::OK));
    wait_for_settled_request_stats(world, 1).await;
    let key_view = world
        .client
        .get(format!("{}/self/v1/key", world.service_url))
        .bearer_auth(&world.current_key)
        .send()
        .await
        .expect("read continuity key before rotation");
    assert_eq!(key_view.status(), StatusCode::OK);
    let key_view: Value = key_view.json().await.expect("continuity key view JSON");
    assert_eq!(key_view["policy"], world.expected_policy);
    world.expected_balance = key_view["available_balance"]
        .as_str()
        .expect("continuity available balance")
        .to_owned();
    assert_eq!(world.expected_balance, "9.99999");
}

#[when("the service suspends and reactivates that credential")]
async fn suspend_and_reactivate_credential(world: &mut TokenCenterWorld) {
    let key_id = world.stable_key_id.expect("continuity key id");
    let suspended = world
        .client
        .patch(format!(
            "{}/internal/v1/keys/{key_id}/status",
            world.service_url
        ))
        .bearer_auth("test-service-token")
        .json(&json!({"status": "suspended"}))
        .send()
        .await
        .expect("suspend continuity credential");
    assert_eq!(suspended.status(), StatusCode::OK);
    let suspended: Value = suspended.json().await.expect("suspended status JSON");
    assert_eq!(suspended["key_id"], key_id.to_string());
    assert_eq!(suspended["status"], "suspended");

    let rejected = world
        .client
        .get(format!("{}/self/v1/key", world.service_url))
        .bearer_auth(&world.current_key)
        .send()
        .await
        .expect("suspended credential authentication check");
    assert_eq!(rejected.status(), StatusCode::UNAUTHORIZED);

    let active = world
        .client
        .patch(format!(
            "{}/internal/v1/keys/{key_id}/status",
            world.service_url
        ))
        .bearer_auth("test-service-token")
        .json(&json!({"status": "active"}))
        .send()
        .await
        .expect("reactivate continuity credential");
    assert_eq!(active.status(), StatusCode::OK);
    let active: Value = active.json().await.expect("active status JSON");
    assert_eq!(active["status"], "active");

    let restored = world
        .client
        .get(format!("{}/self/v1/key", world.service_url))
        .bearer_auth(&world.current_key)
        .send()
        .await
        .expect("reactivated credential authentication check");
    assert_eq!(restored.status(), StatusCode::OK);
}

#[then("the rotated credential retains stable identity policy balance and history")]
async fn rotated_credential_retains_all_state(world: &mut TokenCenterWorld) {
    let key_id = world.stable_key_id.expect("continuity key id");
    assert_eq!(world.response["key_id"], key_id.to_string());
    assert_eq!(
        world.response["account_id"],
        world.stable_account_id.expect("account id").to_string()
    );
    assert_eq!(world.response["credential_generation"], 2);

    let key_view = world
        .client
        .get(format!("{}/self/v1/key", world.service_url))
        .bearer_auth(&world.current_key)
        .send()
        .await
        .expect("read rotated continuity credential");
    assert_eq!(key_view.status(), StatusCode::OK);
    let key_view: Value = key_view.json().await.expect("rotated key view JSON");
    assert_eq!(key_view["key_id"], key_id.to_string());
    assert_eq!(key_view["alias"], "continuity-credential");
    assert_eq!(key_view["credential_generation"], 2);
    assert_eq!(key_view["policy"], world.expected_policy);
    assert_eq!(key_view["available_balance"], world.expected_balance);

    let managed = world
        .client
        .get(format!(
            "{}/internal/v1/keys?tenant_external_id=continuity-tenant",
            world.service_url
        ))
        .bearer_auth("test-service-token")
        .send()
        .await
        .expect("list rotated continuity credential");
    assert_eq!(managed.status(), StatusCode::OK);
    let managed: Value = managed.json().await.expect("managed key list JSON");
    assert_eq!(managed.as_array().map(Vec::len), Some(1));
    assert_eq!(managed[0]["key_id"], key_id.to_string());
    assert_eq!(
        managed[0]["account_id"],
        world.stable_account_id.expect("account id").to_string()
    );
    assert_eq!(managed[0]["status"], "active");
    assert_eq!(managed[0]["credential_generation"], 2);
    assert_eq!(managed[0]["policy"], world.expected_policy);
    assert_eq!(managed[0]["available_balance"], world.expected_balance);

    let stats = wait_for_settled_request_stats(world, 1).await;
    assert_eq!(stats["summary"]["total_requests"], 1);
    assert_eq!(stats["summary"]["input_tokens"], 7);
    assert_eq!(stats["summary"]["output_tokens"], 3);

    let requests = world
        .client
        .get(format!("{}/self/v1/requests", world.service_url))
        .bearer_auth(&world.current_key)
        .send()
        .await
        .expect("rotated continuity history");
    assert_eq!(requests.status(), StatusCode::OK);
    let requests: Value = requests.json().await.expect("continuity history JSON");
    assert_eq!(requests.as_array().map(Vec::len), Some(1));
    let request_id = requests[0]["request_id"]
        .as_str()
        .expect("continuity request id");
    wait_for_bound_proxy_archives(
        world,
        &[Uuid::parse_str(request_id).expect("continuity request UUID")],
    )
    .await;
    let detail = world
        .client
        .get(format!(
            "{}/self/v1/requests/{request_id}",
            world.service_url
        ))
        .bearer_auth(&world.current_key)
        .send()
        .await
        .expect("rotated continuity request detail");
    assert_eq!(detail.status(), StatusCode::OK);
    let detail: Value = detail.json().await.expect("continuity detail JSON");
    assert_eq!(detail["archive_complete"], true);
    assert_eq!(detail["request_body"]["messages"][0]["content"], "hi");
    assert_eq!(
        detail["response_body"]["choices"][0]["message"]["content"],
        "hello"
    );
}

#[when("the service installs an imported opaque CPA key")]
async fn install_imported_opaque_cpa_key(world: &mut TokenCenterWorld) {
    let opaque = "sk-cpa-linux-codex-unchanged-credential-1234567890";
    let key_id = world.stable_key_id.expect("stable key id");
    let state = world.state.as_ref().expect("token center state");
    let (secret_hash, fingerprint) =
        crypto::hash_credential(opaque, state.config.key_pepper.as_bytes());
    let pool = AnyPool::connect(&state.config.database_url)
        .await
        .expect("connect imported credential fixture");
    let updated = sqlx::query(
        "UPDATE key_credentials SET secret_hash=$1,fingerprint=$2 WHERE key_id=$3 AND generation=1 AND revoked_at IS NULL",
    )
    .bind(secret_hash)
    .bind(fingerprint)
    .bind(key_id.to_string())
    .execute(&pool)
    .await
    .expect("install imported opaque credential");
    assert_eq!(updated.rows_affected(), 1);
    world.current_key = opaque.to_owned();
}

#[when("the client views statistics with the imported opaque CPA key")]
async fn view_stats_with_imported_opaque_cpa_key(world: &mut TokenCenterWorld) {
    view_stats(world).await;
}

#[when("the service creates and grants an unspent subscription key")]
async fn create_subscription_grant(world: &mut TokenCenterWorld) {
    let response = world
        .client
        .post(format!("{}/internal/v1/keys", world.service_url))
        .bearer_auth("test-service-token")
        .header("idempotency-key", "registration:refund-user")
        .json(&json!({
            "principal_external_id": "refund-user",
            "alias": "refund",
            "currency": "USD",
            "initial_balance": "0"
        }))
        .send()
        .await
        .expect("create refund key");
    assert_eq!(response.status(), StatusCode::CREATED);
    let issued: Value = response.json().await.expect("refund key JSON");
    world.current_key = issued["key"].as_str().expect("refund key").to_owned();
    world.stable_account_id = Some(
        Uuid::from_str(issued["account_id"].as_str().expect("refund account id"))
            .expect("UUID refund account id"),
    );
    let response = world
        .client
        .post(format!(
            "{}/internal/v1/accounts/{}/grants",
            world.service_url,
            world.stable_account_id.expect("refund account id")
        ))
        .bearer_auth("test-service-token")
        .header("idempotency-key", "subscription:refund-subscription:grant")
        .json(&json!({"amount": "7.5", "source": "subscription:pro"}))
        .send()
        .await
        .expect("grant subscription credit");
    assert_eq!(response.status(), StatusCode::CREATED);
}

#[when("the service reverses that subscription grant twice")]
async fn reverse_subscription_grant_twice(world: &mut TokenCenterWorld) {
    for _ in 0..2 {
        let response = world
            .client
            .post(format!(
                "{}/internal/v1/accounts/{}/grant-reversals",
                world.service_url,
                world.stable_account_id.expect("refund account id")
            ))
            .bearer_auth("test-service-token")
            .header(
                "idempotency-key",
                "subscription:refund-subscription:reversal",
            )
            .json(&json!({
                "grant_idempotency_key": "subscription:refund-subscription:grant",
                "source": "subscription_cancelled"
            }))
            .send()
            .await
            .expect("reverse subscription credit");
        world.status = Some(response.status());
        world.response = response.json().await.expect("grant reversal JSON");
        assert_eq!(world.response["reversed"], "7.5");
    }
}

#[then("the subscription balance is zero after one logical reversal")]
async fn subscription_balance_is_zero(world: &mut TokenCenterWorld) {
    assert_eq!(world.status, Some(StatusCode::CREATED));
    let key = world
        .client
        .get(format!("{}/self/v1/key", world.service_url))
        .bearer_auth(&world.current_key)
        .send()
        .await
        .expect("read refund key")
        .json::<Value>()
        .await
        .expect("refund key JSON");
    assert_eq!(key["available_balance"], "0");
}

#[when(expr = "the service creates an exhausted key allowing model {string}")]
async fn create_exhausted_key(world: &mut TokenCenterWorld, model: String) {
    let price_response = world
        .client
        .post(format!(
            "{}/internal/v1/prices/USD/{model}",
            world.service_url
        ))
        .bearer_auth("test-service-token")
        .json(&json!({
            "input_per_million": "1.00",
            "output_per_million": "1.00"
        }))
        .send()
        .await
        .expect("create model price");
    assert_eq!(price_response.status(), StatusCode::OK);
    let response = world
        .client
        .post(format!("{}/internal/v1/keys", world.service_url))
        .bearer_auth("test-service-token")
        .json(&json!({
            "principal_external_id": "exhausted",
            "alias": "empty",
            "currency": "USD",
            "initial_balance": "0",
            "policy": {}
        }))
        .send()
        .await
        .expect("create exhausted key");
    world.response = response.json().await.expect("create key JSON");
    world.current_key = world.response["key"]
        .as_str()
        .expect("issued key")
        .to_owned();
    grant_fixture_model(world, "default", &world.response, &model, "openai").await;
}

#[when(expr = "the service creates a key with RPM 1 allowing model {string}")]
async fn create_rate_limited_key(world: &mut TokenCenterWorld, model: String) {
    let price_response = world
        .client
        .post(format!(
            "{}/internal/v1/prices/USD/{model}",
            world.service_url
        ))
        .bearer_auth("test-service-token")
        .json(&json!({"input_per_million": "1", "output_per_million": "1"}))
        .send()
        .await
        .expect("create model price");
    assert_eq!(price_response.status(), StatusCode::OK);
    let response = world
        .client
        .post(format!("{}/internal/v1/keys", world.service_url))
        .bearer_auth("test-service-token")
        .json(&json!({
            "principal_external_id": "rate-limited",
            "alias": "rpm-one",
            "currency": "USD",
            "initial_balance": "10",
            "policy": {
                "requests_per_minute": 1,
                "tokens_per_minute": 100000,
                "max_concurrency": 4
            }
        }))
        .send()
        .await
        .expect("create rate-limited key");
    world.response = response.json().await.expect("create key JSON");
    world.current_key = world.response["key"]
        .as_str()
        .expect("issued key")
        .to_owned();
    grant_fixture_model(world, "default", &world.response, &model, "openai").await;
}

#[when(expr = "the client calls model {string}")]
async fn call_model(world: &mut TokenCenterWorld, model: String) {
    let response = world
        .client
        .post(format!("{}/v1/chat/completions", world.service_url))
        .bearer_auth(&world.current_key)
        .json(&json!({"model": model, "messages": [{"role": "user", "content": "hi"}]}))
        .send()
        .await
        .expect("model request");
    world.status = Some(response.status());
    world.response_retry_after = response
        .headers()
        .get(reqwest::header::RETRY_AFTER)
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned);
    world.response = response.json().await.unwrap_or(Value::Null);
}

#[when(expr = "the client calls model {string} twice")]
async fn call_model_twice(world: &mut TokenCenterWorld, model: String) {
    call_model(world, model.clone()).await;
    assert_eq!(world.status, Some(StatusCode::OK));
    call_model(world, model.clone()).await;
    // A fixed minute window may roll over between the first two calls. A third immediate
    // request is guaranteed to share the second request's window and must be rejected.
    if world.status == Some(StatusCode::OK) {
        call_model(world, model).await;
    }
}

#[when(expr = "the Claude client calls model {string}")]
async fn call_anthropic_model(world: &mut TokenCenterWorld, model: String) {
    let response = world
        .client
        .post(format!("{}/v1/messages", world.service_url))
        .bearer_auth(&world.current_key)
        .header("anthropic-version", "2023-06-01")
        .header("x-claude-code-session-id", "claude-code-session")
        .json(&json!({
            "model": model,
            "max_tokens": 128,
            "messages": [{
                "role": "user",
                "content": "cache-aware Anthropic acceptance request with sufficient admitted input capacity"
            }]
        }))
        .send()
        .await
        .expect("Anthropic model request");
    world.status = Some(response.status());
    world.response = response.json().await.unwrap_or(Value::Null);
}

#[when(expr = "the client sends two full-context requests for model {string} in one session")]
async fn send_full_context_session(world: &mut TokenCenterWorld, model: String) {
    world.full_context_scenario = true;
    world.full_context_request_ids.clear();
    // This generic Chat fixture has no verified client plugin installed.
    let session = "full-context-session-a";
    let first = world
        .client
        .post(format!("{}/v1/chat/completions", world.service_url))
        .bearer_auth(&world.current_key)
        .header("x-session-id", session)
        .json(&json!({
            "model": model,
            "messages": [{"role": "user", "content": "one"}]
        }))
        .send()
        .await
        .expect("first full-context request");
    if let Some(request_id) = first
        .headers()
        .get("x-mtc-request-id")
        .and_then(|value| value.to_str().ok())
        .and_then(|value| Uuid::parse_str(value).ok())
    {
        world.full_context_request_ids.push(request_id);
    }
    assert_eq!(first.status(), StatusCode::OK);
    let _ = first
        .bytes()
        .await
        .expect("first full-context response body");
    let second = world
        .client
        .post(format!("{}/v1/chat/completions", world.service_url))
        .bearer_auth(&world.current_key)
        .header("x-session-id", session)
        .json(&json!({
            "model": model,
            "messages": [
                {"role": "user", "content": "one"},
                {"role": "assistant", "content": "hello"},
                {"role": "user", "content": "three"}
            ]
        }))
        .send()
        .await
        .expect("second full-context request");
    if let Some(request_id) = second
        .headers()
        .get("x-mtc-request-id")
        .and_then(|value| value.to_str().ok())
        .and_then(|value| Uuid::parse_str(value).ok())
    {
        world.full_context_request_ids.push(request_id);
    }
    world.status = Some(second.status());
    let _ = second
        .bytes()
        .await
        .expect("second full-context response body");
}

#[when(expr = "the client sends a parent-linked compacted turn for model {string}")]
async fn send_parent_linked_compaction(world: &mut TokenCenterWorld, model: String) {
    let first = world
        .client
        .post(format!("{}/v1/chat/completions", world.service_url))
        .bearer_auth(&world.current_key)
        .header("x-mtc-conversation-id", "structured-session-a")
        .header("x-mtc-turn-id", "turn-a")
        .header("x-mtc-branch-id", "main")
        .json(&json!({
            "model": model,
            "messages": [
                {"role": "user", "content": "first question"},
                {"role": "assistant", "content": "a long answer"},
                {"role": "user", "content": "follow-up"}
            ]
        }))
        .send()
        .await
        .expect("explicit parent request");
    assert_eq!(first.status(), StatusCode::OK);
    let _ = first.bytes().await.expect("explicit parent response body");

    let second = world
        .client
        .post(format!("{}/v1/chat/completions", world.service_url))
        .bearer_auth(&world.current_key)
        .header("x-mtc-conversation-id", "structured-session-a")
        .header("x-mtc-turn-id", "turn-b")
        .header("x-mtc-parent-turn-id", "turn-a")
        .header("x-mtc-branch-id", "main")
        .header("x-mtc-compaction", "true")
        .json(&json!({
            "model": model,
            "messages": [{"role": "user", "content": "compacted summary"}]
        }))
        .send()
        .await
        .expect("compacted child request");
    world.status = Some(second.status());
    let _ = second.bytes().await.expect("compacted child response body");
}

#[then(expr = "the response status is {int}")]
async fn response_status(world: &mut TokenCenterWorld, expected: u16) {
    assert_eq!(
        world.status,
        Some(StatusCode::from_u16(expected).expect("valid HTTP status"))
    );
}

#[then(expr = "the rejection reason is {string} and is not retryable")]
async fn rejection_is_permanent(world: &mut TokenCenterWorld, reason: String) {
    assert_eq!(world.response["error"]["reason"], reason);
    assert_eq!(world.response["error"]["retryable"], false);
    assert!(world.response_retry_after.is_none());
}

#[then(expr = "the rejection reason is {string} and is retryable with Retry-After")]
async fn rejection_is_retryable(world: &mut TokenCenterWorld, reason: String) {
    assert_eq!(world.response["error"]["reason"], reason);
    assert_eq!(world.response["error"]["retryable"], true);
    let retry_after = world
        .response_retry_after
        .as_deref()
        .expect("Retry-After header");
    assert!(retry_after.parse::<u64>().is_ok_and(|seconds| seconds >= 1));
}

#[then("the operator realtime stream contains started and finished events")]
async fn realtime_stream_contains_request_lifecycle(world: &mut TokenCenterWorld) {
    let response = world
        .client
        .get(format!(
            "{}/internal/v1/request-events?after_event_at=0",
            world.service_url
        ))
        .bearer_auth("test-service-token")
        .send()
        .await
        .expect("request event stream");
    assert_eq!(response.status(), StatusCode::OK);
    let mut stream = response.bytes_stream();
    let lifecycle = tokio::time::timeout(std::time::Duration::from_secs(3), async {
        let mut body = String::new();
        while let Some(chunk) = stream.next().await {
            body.push_str(&String::from_utf8_lossy(&chunk.expect("SSE chunk")));
            if body.contains("\"event_kind\":\"started\"")
                && body.contains("\"event_kind\":\"finished\"")
            {
                return body;
            }
        }
        body
    })
    .await
    .expect("request lifecycle events before timeout");
    assert!(lifecycle.contains("\"event_kind\":\"started\""));
    assert!(lifecycle.contains("\"event_kind\":\"finished\""));

    let stats = world
        .client
        .get(format!("{}/internal/v1/stats", world.service_url))
        .bearer_auth("test-service-token")
        .send()
        .await
        .expect("operator aggregate statistics");
    assert_eq!(stats.status(), StatusCode::OK);
    let stats: Value = stats.json().await.expect("operator statistics JSON");
    assert_eq!(stats["summary"]["total_requests"], 1);
    assert_eq!(stats["summary"]["successful_requests"], 1);

    let requests = world
        .client
        .get(format!(
            "{}/internal/v1/requests?limit=5",
            world.service_url
        ))
        .bearer_auth("test-service-token")
        .send()
        .await
        .expect("operator requests")
        .json::<Value>()
        .await
        .expect("operator requests JSON");
    let request_id = requests[0]["request_id"].as_str().expect("request id");
    let request_uuid = Uuid::parse_str(request_id).expect("request UUID");
    wait_for_bound_proxy_archives(world, &[request_uuid]).await;
    let detail = world
        .client
        .get(format!(
            "{}/internal/v1/requests/{request_id}",
            world.service_url
        ))
        .bearer_auth("test-service-token")
        .send()
        .await
        .expect("operator request detail");
    assert_eq!(detail.status(), StatusCode::OK);
    let detail: Value = detail.json().await.expect("operator request detail JSON");
    assert_eq!(detail["archive_complete"], true);
    assert_eq!(detail["request_body"]["messages"][0]["content"], "hi");
    assert_eq!(
        detail["response_body"]["choices"][0]["message"]["content"],
        "hello"
    );
    let state = world.state.as_ref().expect("test application state");
    let refs = state
        .db
        .request_archive_refs(world.stable_key_id.expect("key id"), request_uuid)
        .await
        .expect("proxy archive references");
    let key = state
        .db
        .authenticate_key(&world.current_key, state.config.key_pepper.as_bytes())
        .await
        .expect("authenticate test key");
    let cas_prefix = format!("tenants/{}/cas/v1/blake3/", key.tenant_id);
    assert!(refs.request_object.starts_with(&cas_prefix));
    let original_request = state
        .archive
        .get(&refs.request_object)
        .await
        .expect("original request source object");
    let upstream_requests = world
        .mock
        .as_ref()
        .expect("mock server")
        .received_requests()
        .await
        .expect("original upstream requests");
    let original_body = serde_json::to_vec(&json!({
        "model": "gpt-test",
        "messages": [{"role": "user", "content": "hi"}]
    }))
    .expect("original request JSON bytes");
    assert!(
        refs.request_object
            .ends_with(&blake3::hash(&original_body).to_hex().to_string())
    );
    assert_eq!(original_request.as_ref(), original_body.as_slice());
    assert_eq!(
        upstream_requests
            .iter()
            .filter(|request| request.url.path() == "/v1/chat/completions")
            .count(),
        1
    );
    let response_object = refs.response_object.expect("response object");
    assert!(response_object.starts_with(&cas_prefix));
}

#[when("the bootstrap service creates a tenant scoped service token")]
async fn create_scoped_service_token(world: &mut TokenCenterWorld) {
    world
        .state
        .as_ref()
        .expect("test application state")
        .db
        .create_tenant("scoped-tenant", None)
        .await
        .expect("create active scoped tenant");
    let response = world
        .client
        .post(format!("{}/internal/v1/service-tokens", world.service_url))
        .bearer_auth("test-service-token")
        .json(&json!({
            "name": "memeloop-web-test",
            "scopes": ["keys:write", "prices:write"],
            "tenant_external_id": "scoped-tenant"
        }))
        .send()
        .await
        .expect("create scoped service token");
    assert_eq!(response.status(), StatusCode::CREATED);
    let value: Value = response.json().await.expect("service token JSON");
    world.current_service_token = value["token"]
        .as_str()
        .expect("issued service token")
        .to_owned();
    world.stable_service_id = Some(
        Uuid::from_str(value["service_id"].as_str().expect("service id")).expect("service UUID"),
    );
}

#[then("the scoped service token can create a key in its tenant")]
async fn scoped_service_creates_tenant_key(world: &mut TokenCenterWorld) {
    let response = world
        .client
        .post(format!("{}/internal/v1/keys", world.service_url))
        .bearer_auth(&world.current_service_token)
        .json(&json!({
            "tenant_external_id": "scoped-tenant",
            "principal_external_id": "member-1",
            "alias": "member-key",
            "currency": "USD",
            "initial_balance": "1"
        }))
        .send()
        .await
        .expect("create tenant key with scoped token");
    assert_eq!(response.status(), StatusCode::CREATED);
}

#[then("the scoped service token cannot update global prices")]
async fn scoped_service_cannot_update_prices(world: &mut TokenCenterWorld) {
    let response = world
        .client
        .post(format!(
            "{}/internal/v1/prices/USD/global-model",
            world.service_url
        ))
        .bearer_auth(&world.current_service_token)
        .json(&json!({"input_per_million": "1", "output_per_million": "1"}))
        .send()
        .await
        .expect("reject global price update");
    assert_eq!(response.status(), StatusCode::FORBIDDEN);

    let response = world
        .client
        .post(format!(
            "{}/internal/v1/model-prices/sync",
            world.service_url
        ))
        .bearer_auth(&world.current_service_token)
        .json(&json!({
            "tenant_external_id": "scoped-tenant",
            "models": ["global-model"],
            "currency": "USD"
        }))
        .send()
        .await
        .expect("reject global model price synchronization");
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
}

#[when("the bootstrap service rotates the scoped service token")]
async fn rotate_scoped_service_token(world: &mut TokenCenterWorld) {
    world.old_service_token = world.current_service_token.clone();
    let service_id = world.stable_service_id.expect("stable service id");
    let response = world
        .client
        .post(format!(
            "{}/internal/v1/service-tokens/{service_id}/rotate",
            world.service_url
        ))
        .bearer_auth("test-service-token")
        .header("idempotency-key", "cucumber:rotate-scoped-service-token")
        .send()
        .await
        .expect("rotate scoped service token");
    assert_eq!(response.status(), StatusCode::OK);
    let value: Value = response.json().await.expect("rotated service token JSON");
    assert_eq!(value["service_id"], service_id.to_string());
    assert_eq!(value["credential_generation"], 2);
    let replay = world
        .client
        .post(format!(
            "{}/internal/v1/service-tokens/{service_id}/rotate",
            world.service_url
        ))
        .bearer_auth("test-service-token")
        .header("idempotency-key", "cucumber:rotate-scoped-service-token")
        .send()
        .await
        .expect("replay scoped service token rotation");
    assert_eq!(replay.status(), StatusCode::OK);
    assert_eq!(
        replay.json::<Value>().await.expect("rotation replay JSON"),
        value
    );
    world.current_service_token = value["token"]
        .as_str()
        .expect("rotated service token")
        .to_owned();
}

#[then("the old service token is rejected")]
async fn old_service_token_is_rejected(world: &mut TokenCenterWorld) {
    let response = world
        .client
        .post(format!("{}/internal/v1/keys", world.service_url))
        .bearer_auth(&world.old_service_token)
        .json(&json!({
            "tenant_external_id": "scoped-tenant",
            "principal_external_id": "member-old",
            "alias": "old-token",
            "currency": "USD"
        }))
        .send()
        .await
        .expect("old service token check");
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
}

#[then("the rotated service token retains its stable service id")]
async fn rotated_service_token_retains_identity(world: &mut TokenCenterWorld) {
    let response = world
        .client
        .post(format!("{}/internal/v1/keys", world.service_url))
        .bearer_auth(&world.current_service_token)
        .json(&json!({
            "tenant_external_id": "scoped-tenant",
            "principal_external_id": "member-new",
            "alias": "new-token",
            "currency": "USD"
        }))
        .send()
        .await
        .expect("rotated service token check");
    assert_eq!(response.status(), StatusCode::CREATED);
    assert!(world.stable_service_id.is_some());
}

#[when("the service rotates the key")]
async fn rotate_key(world: &mut TokenCenterWorld) {
    world.old_key = world.current_key.clone();
    let key_id = world.stable_key_id.expect("stable key id");
    let response = world
        .client
        .post(format!(
            "{}/internal/v1/keys/{key_id}/rotate",
            world.service_url
        ))
        .bearer_auth("test-service-token")
        .header("idempotency-key", "cucumber:rotate-key")
        .send()
        .await
        .expect("rotate key request");
    world.status = Some(response.status());
    world.response = response.json().await.expect("rotate key JSON");
    let replay = world
        .client
        .post(format!(
            "{}/internal/v1/keys/{key_id}/rotate",
            world.service_url
        ))
        .bearer_auth("test-service-token")
        .header("idempotency-key", "cucumber:rotate-key")
        .send()
        .await
        .expect("replay key rotation request");
    assert_eq!(replay.status(), StatusCode::OK);
    assert_eq!(
        replay
            .json::<Value>()
            .await
            .expect("key rotation replay JSON"),
        world.response
    );
    world.current_key = world.response["key"]
        .as_str()
        .expect("rotated key")
        .to_owned();
}

#[then("the rotated credential retains the stable key id")]
async fn rotated_key_retains_id(world: &mut TokenCenterWorld) {
    assert_eq!(
        world.response["key_id"],
        world.stable_key_id.expect("stable id").to_string()
    );
    assert_eq!(world.response["credential_generation"], 2);
}

#[then("the old credential is rejected")]
async fn old_key_rejected(world: &mut TokenCenterWorld) {
    let response = world
        .client
        .get(format!("{}/self/v1/stats", world.service_url))
        .bearer_auth(&world.old_key)
        .send()
        .await
        .expect("old key check");
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
}

#[when("the client views its statistics with the rotated credential")]
async fn view_stats(world: &mut TokenCenterWorld) {
    let response = world
        .client
        .get(format!("{}/self/v1/stats", world.service_url))
        .bearer_auth(&world.current_key)
        .send()
        .await
        .expect("self statistics request");
    world.status = Some(response.status());
    world.response = response.json().await.expect("statistics JSON");
}

#[then(expr = "the statistics contain {int} request and {int} tokens")]
async fn stats_contain_request(world: &mut TokenCenterWorld, requests: i64, tokens: i64) {
    world.response =
        wait_for_settled_request_stats(world, requests.try_into().expect("request count")).await;
    assert_eq!(
        world.response["key_id"],
        world.stable_key_id.expect("key id").to_string()
    );
    assert_eq!(world.response["summary"]["total_requests"], requests);
    assert_eq!(
        world.response["summary"]["input_tokens"]
            .as_i64()
            .unwrap_or_default()
            + world.response["summary"]["output_tokens"]
                .as_i64()
                .unwrap_or_default(),
        tokens
    );
}

async fn wait_for_settled_request_stats(world: &TokenCenterWorld, expected: usize) -> Value {
    let mut progress = None;
    let mut history_reads = 0;
    tokio::time::timeout(Duration::from_secs(5), async {
        let state = world.state.as_ref().expect("state");
        // A single observer never needs a pool checkout or a health query on
        // each poll. Do not compete with the service for a writer connection.
        let mut inspection = AnyConnection::connect(&state.config.database_url)
            .await
            .expect("connect settled request observer");
        let key = world.stable_key_id.expect("settled key id").to_string();
        let mut delay = Duration::from_millis(10);
        loop {
            // Don't repeatedly authenticate and hydrate request history while
            // the terminal writer is still committing this credential's usage.
            let snapshot: (i64, i64, i64, i64, i64, i64, i64, i64, i64) = sqlx::query_as(
                "SELECT (SELECT COUNT(completed_at) FROM request_records WHERE key_id=$1),
                        COUNT(*), COUNT(CASE WHEN t.attempts > 0 THEN 1 END),
                        COUNT(t.lease_owner), COUNT(t.account_projected_at), COUNT(t.statistics_outcome),
                        COUNT(CASE WHEN t.lease_expires_at > $2 THEN t.lease_owner END),
                        COUNT(CASE WHEN o.finished_event_pending=1 THEN 1 END),
                        COUNT(CASE WHEN l.finished_event_envelope_json IS NOT NULL
                                     OR l.archive_event_envelope_json IS NOT NULL THEN 1 END)
                 FROM terminal_projection_outbox t
                 LEFT JOIN proxy_operational_terminals o ON o.request_id=t.request_id
                     AND o.request_created_at=t.created_at AND o.tenant_id=t.tenant_id AND o.key_id=t.key_id
                 LEFT JOIN request_record_locators l ON l.id=t.request_id
                 WHERE t.key_id=$1 AND t.projected_at IS NULL",
            )
            .bind(&key)
            .bind(memeloop_token_center::db::unix_millis())
            .fetch_one(&mut inspection)
            .await
            .expect("pending account and statistics buckets");
            let (finished, pending, ..) = snapshot;
            progress = Some(snapshot);
            if finished < expected as i64 || pending != 0 {
                pause_archive_poll(&mut delay).await;
                continue;
            }
            history_reads += 1;
            let requests = world
                .client
                .get(format!("{}/self/v1/requests", world.service_url))
                .bearer_auth(&world.current_key)
                .send()
                .await
                .expect("settled request history")
                .json::<Value>()
                .await
                .expect("settled request history JSON");
            let completed = requests.as_array().is_some_and(|rows| {
                rows.len() >= expected
                    && rows
                        .iter()
                        .all(|request| request["completed_at"].as_i64().is_some())
            });
            if completed {
                break;
            }
            pause_archive_poll(&mut delay).await;
        }
        inspection.close().await.expect("close settled request observer");
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "authoritative usage must settle before statistics are asserted: expected={expected}, (finished,pending,attempted,leased,accounted,stats_decided,live_lease,finished_waiting,locator_waiting)={progress:?}, history_reads={history_reads}"
        )
    });
    let response = world
        .client
        .get(format!("{}/self/v1/stats", world.service_url))
        .bearer_auth(&world.current_key)
        .send()
        .await
        .expect("settled statistics");
    assert_eq!(response.status(), StatusCode::OK);
    response.json().await.expect("settled statistics JSON")
}

#[then("the request detail contains the archived prompt and response")]
async fn request_detail_contains_archive(world: &mut TokenCenterWorld) {
    let requests = world
        .client
        .get(format!("{}/self/v1/requests", world.service_url))
        .bearer_auth(&world.current_key)
        .send()
        .await
        .expect("request list")
        .json::<Value>()
        .await
        .expect("request list JSON");
    let request_id = requests[0]["request_id"].as_str().expect("request id");
    wait_for_bound_proxy_archives(world, &[Uuid::parse_str(request_id).expect("request UUID")])
        .await;
    let response = world
        .client
        .get(format!(
            "{}/self/v1/requests/{request_id}",
            world.service_url
        ))
        .bearer_auth(&world.current_key)
        .send()
        .await
        .expect("request detail");
    assert_eq!(response.status(), StatusCode::OK);
    let detail = response.json::<Value>().await.expect("request detail JSON");
    assert_eq!(detail["archive_complete"], true);
    assert_eq!(detail["request_body"]["messages"][0]["content"], "hi");
    assert_eq!(
        detail["response_body"]["choices"][0]["message"]["content"],
        "hello"
    );
}

#[then("the requests form one logical conversation with a continuation edge")]
async fn logical_conversation_continues(world: &mut TokenCenterWorld) {
    wait_for_projected_conversation_requests(world, 2).await;
    let clusters = world
        .client
        .get(format!("{}/self/v1/conversations", world.service_url))
        .bearer_auth(&world.current_key)
        .send()
        .await
        .expect("conversation clusters")
        .json::<Value>()
        .await
        .expect("conversation clusters JSON");
    assert_eq!(clusters.as_array().map(Vec::len), Some(1));
    assert_eq!(clusters[0]["request_count"], 2);
    let cluster_id = clusters[0]["cluster_id"].as_str().expect("cluster id");
    let detail = world
        .client
        .get(format!(
            "{}/self/v1/conversations/{cluster_id}",
            world.service_url
        ))
        .bearer_auth(&world.current_key)
        .send()
        .await
        .expect("conversation detail")
        .json::<Value>()
        .await
        .expect("conversation detail JSON");
    assert_eq!(detail["edges"][0]["relation"], "continues");
    assert!(
        detail["edges"][0]["confidence"]
            .as_f64()
            .unwrap_or_default()
            >= 0.95
    );
}

#[then("the compacted request is linked to its explicit parent turn")]
async fn compacted_request_links_to_parent(world: &mut TokenCenterWorld) {
    wait_for_projected_conversation_requests(world, 2).await;
    let clusters = world
        .client
        .get(format!("{}/self/v1/conversations", world.service_url))
        .bearer_auth(&world.current_key)
        .send()
        .await
        .expect("structured conversation clusters")
        .json::<Value>()
        .await
        .expect("structured conversation clusters JSON");
    assert_eq!(clusters.as_array().map(Vec::len), Some(1));
    assert_eq!(clusters[0]["request_count"], 2);
    let cluster_id = clusters[0]["cluster_id"].as_str().expect("cluster id");
    let detail = world
        .client
        .get(format!(
            "{}/self/v1/conversations/{cluster_id}",
            world.service_url
        ))
        .bearer_auth(&world.current_key)
        .send()
        .await
        .expect("structured conversation detail")
        .json::<Value>()
        .await
        .expect("structured conversation detail JSON");
    assert_eq!(detail["edges"][0]["relation"], "compacts");
    assert_eq!(detail["edges"][0]["evidence"]["explicit_parent"], true);
    assert_eq!(detail["edges"][0]["evidence"]["inference_version"], 2);
}

#[then("the downstream key cannot create another key")]
async fn downstream_cannot_administer(world: &mut TokenCenterWorld) {
    let response = world
        .client
        .post(format!("{}/internal/v1/keys", world.service_url))
        .bearer_auth(&world.current_key)
        .json(&json!({
            "principal_external_id": "intruder",
            "alias": "forbidden",
            "currency": "USD"
        }))
        .send()
        .await
        .expect("forbidden management request");
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
}

#[given("the mock buffered Responses upstream returns parent and child responses")]
async fn mock_buffered_responses_parent_and_child(world: &mut TokenCenterWorld) {
    let parent: Value = serde_json::from_str(include_str!(
        "fixtures/protocols/responses-buffered-parent.json"
    ))
    .expect("buffered Responses fixture JSON");
    Mock::given(method("POST"))
        .and(path("/v1/responses"))
        .and(body_partial_json(json!({"input": "buffered parent"})))
        .respond_with(ResponseTemplate::new(200).set_body_json(parent))
        .expect(1)
        .mount(world.mock.as_ref().expect("mock server"))
        .await;
    Mock::given(method("POST"))
        .and(path("/v1/responses"))
        .and(body_partial_json(json!({
            "input": "buffered child",
            "previous_response_id": "resp-buffered-parent"
        })))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "id": "resp-buffered-child",
            "object": "response",
            "output": [],
            "usage": {"input_tokens": 3, "output_tokens": 1, "total_tokens": 4}
        })))
        .expect(1)
        .mount(world.mock.as_ref().expect("mock server"))
        .await;
}

#[given("the mock streaming Responses upstream returns parent and child events")]
async fn mock_streaming_responses_parent_and_child(world: &mut TokenCenterWorld) {
    let mut parent_stream = String::with_capacity(2 * 1024 * 1024 + 128 * 1024);
    parent_stream.push_str(concat!(
        "event: response.created\r\n",
        "data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp-streaming-parent\",\"object\":\"response\"}}\r\n",
        "\r\n"
    ));
    let delta = "x".repeat(4 * 1024);
    for _ in 0..520 {
        parent_stream.push_str("event: response.output_text.delta\n");
        parent_stream.push_str("data: {\"type\":\"response.output_text.delta\",\"delta\":\"");
        parent_stream.push_str(&delta);
        parent_stream.push_str("\"}\n\n");
    }
    parent_stream.push_str(concat!(
        "event: response.completed\n",
        "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp-streaming-parent\",\"usage\":{\"input_tokens\":4,\"output_tokens\":2,\"total_tokens\":6}}}\n\n",
        "data: [DONE]\n\n"
    ));
    assert!(
        parent_stream.len() > 2 * 1024 * 1024,
        "the streaming fixture must exceed the legacy usage-tail capture"
    );
    Mock::given(method("POST"))
        .and(path("/v1/responses"))
        .and(body_partial_json(
            json!({"input": "streaming parent", "stream": true}),
        ))
        .respond_with(ResponseTemplate::new(200).set_body_raw(parent_stream, "text/event-stream"))
        .expect(1)
        .mount(world.mock.as_ref().expect("mock server"))
        .await;
    Mock::given(method("POST"))
        .and(path("/v1/responses"))
        .and(body_partial_json(json!({
            "input": "streaming child",
            "previous_response_id": "resp-streaming-parent",
            "stream": true
        })))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_raw(
                    concat!(
                    "data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp-streaming-child\"}}\n\n",
                    "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp-streaming-child\",\"usage\":{\"input_tokens\":3,\"output_tokens\":1}}}\n\n",
                    "data: [DONE]\n\n"
                    ),
                    "text/event-stream",
                ),
        )
        .expect(1)
        .mount(world.mock.as_ref().expect("mock server"))
        .await;
}

#[given("the mock failed streaming Responses upstream returns parent and child events")]
async fn mock_failed_streaming_responses_parent_and_child(world: &mut TokenCenterWorld) {
    Mock::given(method("POST"))
        .and(path("/v1/responses"))
        .and(body_partial_json(
            json!({"input": "failed streaming parent", "stream": true}),
        ))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_raw(
                    concat!(
                    "data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp-failed-parent\"}}\n\n",
                    "data: {\"type\":\"response.failed\",\"response\":{\"id\":\"resp-failed-parent\"}}\n\n",
                    "data: [DONE]\n\n"
                    ),
                    "text/event-stream",
                ),
        )
        .expect(1)
        .mount(world.mock.as_ref().expect("mock server"))
        .await;
    Mock::given(method("POST"))
        .and(path("/v1/responses"))
        .and(body_partial_json(json!({
            "input": "failed streaming child",
            "previous_response_id": "resp-failed-parent",
            "stream": true
        })))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_raw(
                    concat!(
                    "data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp-after-failure\"}}\n\n",
                    "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp-after-failure\",\"usage\":{\"input_tokens\":3,\"output_tokens\":1}}}\n\n"
                    ),
                    "text/event-stream",
                ),
        )
        .expect(1)
        .mount(world.mock.as_ref().expect("mock server"))
        .await;
}

#[given("the mock streaming Responses upstream exceeds the admitted usage")]
async fn mock_streaming_responses_invalid_usage(world: &mut TokenCenterWorld) {
    Mock::given(method("POST"))
        .and(path("/v1/responses"))
        .and(body_partial_json(json!({
            "input": "invalid usage stream",
            "stream": true,
            "max_output_tokens": 2
        })))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_raw(
                    concat!(
                    "data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp-invalid-usage\"}}\n\n",
                    "data: {\"type\":\"response.output_text.delta\",\"delta\":\"delivered output\"}\n\n",
                    "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp-invalid-usage\",\"usage\":{\"input_tokens\":1,\"output_tokens\":-1}}}\n\n",
                    "data: [DONE]\n\n"
                    ),
                    "text/event-stream",
                ),
        )
        .expect(1)
        .mount(world.mock.as_ref().expect("mock server"))
        .await;
}

async fn send_responses_turn(
    world: &TokenCenterWorld,
    model: &str,
    input: &str,
    previous_response_id: Option<&str>,
    stream: bool,
) -> StatusCode {
    let mut body = json!({"model": model, "input": input, "stream": stream});
    if let Some(previous_response_id) = previous_response_id {
        body["previous_response_id"] = Value::String(previous_response_id.to_owned());
    }
    let response = world
        .client
        .post(format!("{}/v1/responses", world.service_url))
        .bearer_auth(&world.current_key)
        .json(&body)
        .send()
        .await
        .expect("Responses request");
    let status = response.status();
    let _ = response.bytes().await.expect("Responses body");
    status
}

#[when(expr = "the Responses client sends a buffered parent and child for model {string}")]
async fn send_buffered_responses_parent_and_child(world: &mut TokenCenterWorld, model: String) {
    assert_eq!(
        send_responses_turn(world, &model, "buffered parent", None, false).await,
        StatusCode::OK
    );
    wait_for_projected_conversation_requests(world, 1).await;
    world.status = Some(
        send_responses_turn(
            world,
            &model,
            "buffered child",
            Some("resp-buffered-parent"),
            false,
        )
        .await,
    );
}

#[when(expr = "the Responses client sends a streaming parent and child for model {string}")]
async fn send_streaming_responses_parent_and_child(world: &mut TokenCenterWorld, model: String) {
    assert_eq!(
        send_responses_turn(world, &model, "streaming parent", None, true).await,
        StatusCode::OK
    );
    world.status = Some(
        send_responses_turn(
            world,
            &model,
            "streaming child",
            Some("resp-streaming-parent"),
            true,
        )
        .await,
    );
}

#[when(expr = "the Responses client sends a failed streaming parent and child for model {string}")]
async fn send_failed_streaming_responses_parent_and_child(
    world: &mut TokenCenterWorld,
    model: String,
) {
    add_fixture_standby_account(world, "default", &model, "openai").await;
    assert_eq!(
        send_responses_turn(world, &model, "failed streaming parent", None, true).await,
        StatusCode::OK
    );
    world.status = Some(
        send_responses_turn(
            world,
            &model,
            "failed streaming child",
            Some("resp-failed-parent"),
            true,
        )
        .await,
    );
}

#[when(expr = "the Responses client consumes the invalid usage stream for model {string}")]
async fn consume_streaming_responses_invalid_usage(world: &mut TokenCenterWorld, model: String) {
    let response = world
        .client
        .post(format!("{}/v1/responses", world.service_url))
        .bearer_auth(&world.current_key)
        .json(&json!({
            "model": model,
            "input": "invalid usage stream",
            "stream": true,
            "max_output_tokens": 2
        }))
        .send()
        .await
        .expect("invalid usage Responses request");
    world.status = Some(response.status());
    let body = response.text().await.expect("invalid usage Responses body");
    assert!(body.contains("delivered output"), "{body}");
}

async fn own_conversation_clusters(world: &TokenCenterWorld) -> Value {
    world
        .client
        .get(format!("{}/self/v1/conversations", world.service_url))
        .bearer_auth(&world.current_key)
        .send()
        .await
        .expect("conversation clusters")
        .json::<Value>()
        .await
        .expect("conversation clusters JSON")
}

async fn own_conversation_detail(world: &TokenCenterWorld) -> Value {
    let clusters = own_conversation_clusters(world).await;
    assert_eq!(clusters.as_array().map(Vec::len), Some(1), "{clusters}");
    let cluster_id = clusters[0]["cluster_id"]
        .as_str()
        .expect("conversation cluster id");
    world
        .client
        .get(format!(
            "{}/self/v1/conversations/{cluster_id}",
            world.service_url
        ))
        .bearer_auth(&world.current_key)
        .send()
        .await
        .expect("conversation detail")
        .json::<Value>()
        .await
        .expect("conversation detail JSON")
}

async fn report_full_context_timeout(world: &TokenCenterWorld) {
    if std::env::var("CI").as_deref() != Ok("true") || !world.full_context_scenario {
        return;
    }
    let expected = 2;
    let request_ids = &world.full_context_request_ids;
    let duplicate_slot = request_ids
        .iter()
        .enumerate()
        .any(|(slot, id)| request_ids[..slot].contains(id));
    let key_id = match world.stable_key_id {
        Some(key_id) if request_ids.len() == expected && !duplicate_slot => key_id,
        _ => {
            eprintln!(
                "archive_timeout_diagnostics {}",
                json!({
                    "scope_missing":true,
                    "expected_slots":expected,"available_slots":request_ids.len(),
                    "duplicate_slot":duplicate_slot
                })
            );
            return;
        }
    };
    let sampled_at = memeloop_token_center::db::unix_millis();
    let state = world.state.as_ref().expect("write diagnostic state");
    // One bounded read after failure, scoped to this scenario's response IDs.
    // Only slot numbers and write progress leave this temporary diagnostic.
    let diagnostic = tokio::time::timeout(Duration::from_secs(3), async {
        let inspection = AnyPool::connect(&state.config.database_url).await?;
        let rows = sqlx::query(
            "SELECT CASE r.id WHEN $1 THEN 0 ELSE 1 END AS slot,
             o.attempts, o.statistics_outcome,
             CAST(CASE WHEN r.request_object <> '' THEN 1 ELSE 0 END AS BIGINT) AS request_source_present,
             CAST(CASE WHEN r.response_object IS NOT NULL AND r.response_object <> '' THEN 1 ELSE 0 END AS BIGINT) AS response_source_present,
             CAST(CASE WHEN o.semantic_snapshot_json IS NOT NULL THEN 1 ELSE 0 END AS BIGINT) AS snapshot_present,
             CAST(CASE WHEN o.semantic_payload_snapshot_json IS NOT NULL THEN 1 ELSE 0 END AS BIGINT) AS payload_present,
             request_spool.state AS request_archive_state, response_spool.state AS response_archive_state,
             CAST(CASE WHEN o.lease_owner IS NOT NULL THEN 1 ELSE 0 END AS BIGINT) AS primary_held,
             CAST(CASE WHEN o.terminal_lease_owner IS NOT NULL THEN 1 ELSE 0 END AS BIGINT) AS terminal_held,
             o.lease_expires_at-$4 AS primary_expiry_delta_ms,
             o.terminal_lease_expires_at-$4 AS terminal_expiry_delta_ms,
             CAST(CASE WHEN o.projected_at IS NOT NULL THEN 1 ELSE 0 END AS BIGINT) AS conversation_committed,
             CAST(CASE WHEN t.projected_at IS NOT NULL THEN 1 ELSE 0 END AS BIGINT) AS terminal_committed,
             CAST(CASE WHEN t.account_projected_at IS NOT NULL THEN 1 ELSE 0 END AS BIGINT) AS account_committed,
             CAST(CASE WHEN t.lease_owner IS NOT NULL THEN 1 ELSE 0 END AS BIGINT) AS terminal_stats_write_held,
             t.lease_expires_at-$4 AS terminal_stats_write_expiry_delta_ms
             FROM request_records r
             LEFT JOIN conversation_projection_outbox o ON o.request_id=r.id AND o.tenant_id=r.tenant_id AND o.key_id=r.key_id
             LEFT JOIN terminal_projection_outbox t ON t.request_id=r.id AND t.tenant_id=r.tenant_id AND t.key_id=r.key_id AND t.reservation_id=r.reservation_id
             LEFT JOIN request_archive_spools request_spool ON request_spool.request_id=r.id
             LEFT JOIN response_archive_spools response_spool ON response_spool.request_id=r.id
             WHERE r.id IN ($1,$2) AND r.key_id=$3 ORDER BY slot LIMIT 2"
        )
        .bind(request_ids[0].to_string())
        .bind(request_ids.get(1).map(ToString::to_string).unwrap_or_default())
        .bind(key_id.to_string()).bind(sampled_at)
        .fetch_all(&inspection).await;
        inspection.close().await;
        rows?.iter().map(|row| -> Result<Value, sqlx::Error> {
            let mut value = json!({"slot": row.try_get::<i64,_>("slot")?});
            for field in ["attempts","primary_expiry_delta_ms","terminal_expiry_delta_ms",
                "terminal_stats_write_expiry_delta_ms"] {
                value[field] = json!(row.try_get::<Option<i64>,_>(field)?);
            }
            for field in ["statistics_outcome", "request_archive_state", "response_archive_state"] {
                value[field] = json!(row.try_get::<Option<String>,_>(field)?);
            }
            for field in ["request_source_present", "response_source_present", "snapshot_present", "payload_present", "primary_held","terminal_held","terminal_stats_write_held",
                "conversation_committed","terminal_committed","account_committed"] {
                value[field] = json!(row.try_get::<i64,_>(field)? != 0);
            }
            Ok(value)
        }).collect::<Result<Vec<_>,_>>()
    }).await;
    let progress = match diagnostic {
        Ok(Ok(rows)) => json!({"slots": rows}),
        Ok(Err(_)) => json!({"query_failed": true}),
        Err(_) => json!({"diagnostic_deadline_exceeded": true}),
    };
    eprintln!(
        "archive_timeout_diagnostics {}",
        json!({
            "sampled_at": sampled_at,"sample_after_timeout": true,"scope": "full_context",
            "worker_finished": world.worker_task.as_ref().map(JoinHandle::is_finished),
            "progress": progress
        })
    );
}

async fn wait_for_projected_conversation_requests(world: &TokenCenterWorld, expected: usize) {
    let key_id = world.stable_key_id.expect("conversation key id");
    wait_for_key_conversation_archive(world, &key_id.to_string(), expected).await;
}

async fn wait_for_key_conversation_archive(
    world: &TokenCenterWorld,
    key_id: &str,
    expected: usize,
) {
    let state = world.state.as_ref().expect("conversation state");
    let inspection = AnyPool::connect(&state.config.database_url)
        .await
        .expect("connect conversation archive inspection pool");
    let expected_rows = i64::try_from(expected).expect("bounded conversation fixture size");
    let mut last_counts = None;
    // The worker cannot claim a body while its terminal outbox is pending.
    // Bound that prerequisite separately so it cannot consume the archive
    // observation window (the first body retry alone can take five seconds).
    let terminal = "SELECT COUNT(*), COUNT(CASE WHEN NOT EXISTS (
                    SELECT 1 FROM terminal_projection_outbox t
                    WHERE t.request_id = o.request_id AND t.projected_at IS NULL
                 ) THEN 1 END)
                 FROM conversation_projection_outbox o WHERE o.key_id = $1";
    let archive = "SELECT COUNT(*), COUNT(CASE WHEN o.projected_at IS NOT NULL
                    AND o.statistics_outcome = 'session_body'
                    AND EXISTS (
                        SELECT 1 FROM conversation_observations observation
                        WHERE observation.request_id = o.request_id AND observation.key_id = o.key_id
                    ) AND EXISTS (
                        SELECT 1 FROM request_events event
                        WHERE event.request_id = o.request_id AND event.key_id = o.key_id
                            AND event.event_kind = 'projected'
                    ) THEN 1 END)
                 FROM conversation_projection_outbox o
                 WHERE o.key_id = $1";
    let mut timed_out = None;
    for (phase, sql) in [("terminal", terminal), ("session_body", archive)] {
        last_counts = None;
        let result = tokio::time::timeout(Duration::from_secs(10), async {
            let mut delay = Duration::from_millis(10);
            loop {
                let counts = sqlx::query_as::<_, (i64, i64)>(sql)
                    .bind(key_id)
                    .fetch_one(&inspection)
                    .await
                    .expect("conversation archive readiness");
                last_counts = Some(counts);
                if counts == (expected_rows, expected_rows) {
                    return;
                }
                pause_archive_poll(&mut delay).await;
            }
        })
        .await;
        if result.is_err() {
            timed_out = Some(phase);
            break;
        }
    }
    if timed_out.is_some() {
        let sampled_at = memeloop_token_center::db::unix_millis();
        // One post-timeout statement/snapshot; no locks, body or locator values.
        // This sample may be later than the final readiness poll above.
        let diagnostic = sqlx::query(
            "SELECT o.request_id, o.attempts, o.projected_at, o.statistics_outcome,
             o.lease_owner, o.terminal_lease_owner,
             o.lease_expires_at - $2 AS primary_expiry_delta_ms,
             o.terminal_lease_expires_at - $2 AS terminal_expiry_delta_ms,
             CAST(CASE WHEN o.semantic_snapshot_json IS NOT NULL THEN 1 ELSE 0 END AS BIGINT) AS snapshot_present,
             CAST(CASE WHEN o.semantic_payload_snapshot_json IS NOT NULL THEN 1 ELSE 0 END AS BIGINT) AS payload_present,
             CAST(CASE WHEN t.request_id IS NOT NULL THEN 1 ELSE 0 END AS BIGINT) AS terminal_present,
             t.projected_at AS terminal_projected_at,
             t.account_projected_at AS terminal_account_projected_at,
             request_spool.state AS request_archive_state,
             response_spool.state AS response_archive_state,
             CAST(CASE WHEN EXISTS (SELECT 1 FROM conversation_observations v WHERE v.request_id=o.request_id AND v.key_id=o.key_id) THEN 1 ELSE 0 END AS BIGINT) AS observed,
             CAST(CASE WHEN EXISTS (SELECT 1 FROM request_events e WHERE e.request_id=o.request_id AND e.key_id=o.key_id AND e.event_kind='projected') THEN 1 ELSE 0 END AS BIGINT) AS emitted
             FROM conversation_projection_outbox o
             LEFT JOIN terminal_projection_outbox t ON t.request_id=o.request_id
             LEFT JOIN request_archive_spools request_spool ON request_spool.request_id=o.request_id
             LEFT JOIN response_archive_spools response_spool ON response_spool.request_id=o.request_id
             WHERE o.key_id=$1 ORDER BY o.request_id LIMIT $3"
        )
        .bind(key_id)
        .bind(sampled_at)
        .bind(expected_rows)
        .fetch_all(&inspection);
        match tokio::time::timeout(Duration::from_secs(3), diagnostic).await {
            Ok(Ok(rows)) => {
                let rows: Vec<Value> = rows.iter().map(|row| {
                    let primary = row.get::<Option<String>, _>("lease_owner");
                    let terminal = row.get::<Option<String>, _>("terminal_lease_owner");
                    json!({
                        "request_id": row.get::<String, _>("request_id"),
                        "attempts": row.get::<i64, _>("attempts"),
                        "primary_owner_present": primary.is_some(),
                        "terminal_owner_present": terminal.is_some(),
                        "owners_equal": primary.as_ref().zip(terminal.as_ref()).map(|(a,b)| a == b),
                        "primary_expiry_delta_ms": row.get::<Option<i64>, _>("primary_expiry_delta_ms"),
                        "terminal_expiry_delta_ms": row.get::<Option<i64>, _>("terminal_expiry_delta_ms"),
                        "terminal_present": row.get::<i64, _>("terminal_present"),
                        "terminal_projected_at": row.get::<Option<i64>, _>("terminal_projected_at"),
                        "terminal_account_projected_at": row.get::<Option<i64>, _>("terminal_account_projected_at"),
                        "conversation_projected_at": row.get::<Option<i64>, _>("projected_at"),
                        "outcome": row.get::<Option<String>, _>("statistics_outcome"),
                        "observed": row.get::<i64, _>("observed"),
                        "emitted": row.get::<i64, _>("emitted"),
                        "request_archive_state": row.get::<Option<String>, _>("request_archive_state"),
                        "response_archive_state": row.get::<Option<String>, _>("response_archive_state"),
                        "snapshot_present": row.get::<i64, _>("snapshot_present"),
                        "payload_present": row.get::<i64, _>("payload_present")
                    })
                }).collect();
                eprintln!(
                    "archive_timeout_diagnostics {}",
                    json!({
                        "sampled_at": sampled_at, "sample_after_timeout": true,
                        "phase": timed_out, "last_counts": last_counts, "rows": rows
                    })
                );
            }
            Ok(Err(error)) => eprintln!("archive_timeout_diagnostics query_failed: {error}"),
            Err(_) => eprintln!("archive_timeout_diagnostics query timed out"),
        }
        report_full_context_timeout(world).await;
    }
    inspection.close().await;
    assert!(
        timed_out.is_none(),
        "expected {expected} committed conversation archives for key {key_id}, timeout={timed_out:?}, last (total, ready): {last_counts:?}"
    );
}

#[then("the two Responses requests have a direct continuation edge")]
async fn responses_requests_have_direct_parent_edge(world: &mut TokenCenterWorld) {
    wait_for_projected_conversation_requests(world, 2).await;
    let detail = own_conversation_detail(world).await;
    assert_eq!(detail["cluster"]["request_count"], 2, "{detail}");
    assert_eq!(
        detail["edges"].as_array().map(Vec::len),
        Some(1),
        "{detail}"
    );
    let edge = &detail["edges"][0];
    assert_eq!(edge["relation"], "continues", "{detail}");
    assert_eq!(edge["evidence"]["explicit_parent"], true, "{detail}");
    assert_eq!(edge["from_request_id"], detail["requests"][0]["request_id"]);
    assert_eq!(edge["to_request_id"], detail["requests"][1]["request_id"]);
}

#[then("the failed Responses id does not form a continuation edge")]
async fn failed_responses_id_is_not_a_parent(world: &mut TokenCenterWorld) {
    // EOF precedes asynchronous terminal/write work. Wait for both
    // requests to be represented, not for the desired number of clusters:
    // an incorrect merged cluster must still fail the lineage assertion.
    wait_for_projected_conversation_requests(world, 2).await;
    let clusters = own_conversation_clusters(world).await;
    let clusters = clusters.as_array().expect("conversation cluster array");
    assert_eq!(clusters.len(), 2, "{clusters:?}");
    assert!(
        clusters.iter().all(|cluster| cluster["request_count"] == 1),
        "{clusters:?}"
    );
    let requests = world
        .client
        .get(format!("{}/self/v1/requests", world.service_url))
        .bearer_auth(&world.current_key)
        .send()
        .await
        .expect("failed Responses request history")
        .json::<Value>()
        .await
        .expect("failed Responses request history JSON");
    let failed = requests
        .as_array()
        .expect("request history array")
        .iter()
        .find(|request| request["error_code"] == "upstream_failed_response")
        .expect("HTTP 200 response.failed terminal record");
    assert_eq!(failed["status_code"], 502, "{failed}");
    assert!(failed["usage_basis"].is_null(), "{failed}");
    assert!(failed["completed_at"].is_null(), "{failed}");
    assert!(failed["cost"].is_null(), "{failed}");
    assert!(failed["usage"]["tokens"].is_null(), "{failed}");
    assert!(failed["output_tokens"].is_null(), "{failed}");
    assert_eq!(
        failed["operational_terminal"]["financial_state"], "unknown",
        "{failed}"
    );

    let stats = world
        .client
        .get(format!("{}/self/v1/stats", world.service_url))
        .bearer_auth(&world.current_key)
        .send()
        .await
        .expect("failed Responses statistics")
        .json::<Value>()
        .await
        .expect("failed Responses statistics JSON");
    assert_eq!(stats["summary"]["failed_requests"], 1, "{stats}");
    assert!(stats["summary"]["total_cost"].is_null(), "{stats}");
    assert!(
        stats["errors"]
            .as_array()
            .is_some_and(|errors| errors.iter().any(|bucket| {
                bucket["name"] == "upstream_failed_response" && bucket["requests"] == 1
            })),
        "{stats}"
    );
}

#[then("the delivered invalid stream is an unobserved failure without response lineage")]
async fn invalid_stream_is_unobserved_failure(world: &mut TokenCenterWorld) {
    assert_eq!(world.status, Some(StatusCode::OK));
    // The gateway owns the terminal deadline. The worker can retry after EOF.
    let started = tokio::time::Instant::now();
    let mut phase = "connect";
    let mut polls = 0;
    let mut snapshot = None;
    tokio::time::timeout(Duration::from_secs(2), async {
        let state = world.state.as_ref().expect("invalid stream state");
        let key_id = world.stable_key_id.expect("invalid stream key").to_string();
        let mut inspection = AnyConnection::connect(&state.config.database_url)
            .await
            .expect("connect invalid stream observer");
        let mut delay = Duration::from_millis(10);
        loop {
            phase = "read";
            // Keep readiness correlated: separate counts could match different requests.
            let (requests, terminals, settlements, unknowns, ready) =
                sqlx::query_as::<_, (i64, i64, i64, i64, i64)>(
                    "SELECT COUNT(*), COUNT(op.request_id), COUNT(f.request_id),
                            COUNT(f.unknown_reason),
                            COUNT(CASE WHEN f.unknown_reason IS NOT NULL THEN op.request_id END)
                     FROM request_records r
                     LEFT JOIN proxy_operational_terminals op ON op.request_id=r.id AND op.key_id=r.key_id
                     LEFT JOIN pending_proxy_settlements f ON f.request_id=r.id AND f.key_id=r.key_id
                     WHERE r.key_id=$1",
                )
                .bind(&key_id)
                .fetch_one(&mut inspection)
                .await
                .expect("invalid stream readiness");
            if ready > 0 {
                break;
            }
            polls += 1;
            snapshot = Some((started.elapsed(), requests, terminals, settlements, unknowns));
            phase = "backoff";
            pause_archive_poll(&mut delay).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "invalid stream terminal exceeded 2s: phase={phase} polls={polls} \
             last(elapsed,requests,terminals,settlements,unknowns)={snapshot:?}"
        )
    });
    wait_for_projected_conversation_requests(world, 1).await;
    let (requests, clusters) = tokio::time::timeout(Duration::from_secs(2), async {
        tokio::join!(
            invalid_stream_terminal_request(world),
            own_conversation_clusters(world)
        )
    })
    .await
    .expect("invalid stream history reads exceeded 2s");
    assert_eq!(clusters.as_array().map(Vec::len), Some(1), "{clusters}");
    assert_eq!(clusters[0]["request_count"], 1, "{clusters}");
    assert_eq!(requests.as_array().map(Vec::len), Some(1), "{requests}");
    assert_eq!(requests[0]["status_code"], 502, "{requests}");
    assert_eq!(
        requests[0]["error_code"], "upstream_invalid_usage",
        "{requests}"
    );
    assert!(requests[0]["usage_basis"].is_null(), "{requests}");
    assert!(requests[0]["completed_at"].is_null(), "{requests}");
    assert!(requests[0]["usage"]["tokens"].is_null(), "{requests}");
    assert!(requests[0]["output_tokens"].is_null(), "{requests}");
    assert!(requests[0]["cost"].is_null(), "{requests}");
    assert_eq!(
        requests[0]["operational_terminal"]["financial_state"], "unknown",
        "{requests}"
    );

    let detail = own_conversation_detail(world).await;
    assert_eq!(detail["cluster"]["request_count"], 1, "{detail}");
    assert_eq!(
        detail["edges"].as_array().map(Vec::len),
        Some(0),
        "{detail}"
    );
    let stats = world
        .client
        .get(format!("{}/self/v1/stats", world.service_url))
        .bearer_auth(&world.current_key)
        .send()
        .await
        .expect("invalid stream stats")
        .json::<Value>()
        .await
        .expect("invalid stream stats JSON");
    assert_eq!(stats["summary"]["failed_requests"], 1, "{stats}");
    assert_eq!(stats["summary"]["output_tokens"], 0, "{stats}");
    assert!(stats["summary"]["total_cost"].is_null(), "{stats}");
}

async fn invalid_stream_terminal_request(world: &TokenCenterWorld) -> Value {
    world
        .client
        .get(format!("{}/self/v1/requests", world.service_url))
        .bearer_auth(&world.current_key)
        .send()
        .await
        .expect("invalid stream request history")
        .json::<Value>()
        .await
        .expect("invalid stream request history JSON")
}

#[when(
    expr = "the client sends two consecutive compactions followed by a branch for model {string}"
)]
async fn send_compaction_chain_and_branch(world: &mut TokenCenterWorld, model: String) {
    let turns = [
        ("root", None, "main", false, "full initial context"),
        ("compact-a", Some("root"), "main", true, "summary one"),
        ("compact-b", Some("compact-a"), "main", true, "summary two"),
        (
            "branch-c",
            Some("compact-b"),
            "alternative",
            false,
            "branched request",
        ),
    ];
    for (turn, parent, branch, compaction, content) in turns {
        let mut request = world
            .client
            .post(format!("{}/v1/chat/completions", world.service_url))
            .bearer_auth(&world.current_key)
            .header("x-mtc-conversation-id", "compaction-session")
            .header("x-mtc-turn-id", turn)
            .header("x-mtc-branch-id", branch);
        if let Some(parent) = parent {
            request = request.header("x-mtc-parent-turn-id", parent);
        }
        if compaction {
            request = request.header("x-mtc-compaction", "true");
        }
        let response = request
            .json(&json!({
                "model": model,
                "messages": [{"role": "user", "content": content}]
            }))
            .send()
            .await
            .expect("compaction-chain request");
        world.status = Some(response.status());
        let _ = response.bytes().await.expect("compaction-chain response");
        assert_eq!(world.status, Some(StatusCode::OK));
    }
}

#[then("the conversation contains two compaction edges followed by a branch edge")]
async fn conversation_has_compactions_then_branch(world: &mut TokenCenterWorld) {
    wait_for_projected_conversation_requests(world, 4).await;
    let detail = own_conversation_detail(world).await;
    assert_eq!(detail["cluster"]["request_count"], 4, "{detail}");
    let edges = detail["edges"].as_array().expect("conversation edges");
    assert_eq!(edges.len(), 3, "{detail}");
    for (request_index, expected_relation) in [(1, "compacts"), (2, "compacts"), (3, "branch")] {
        let request_id = &detail["requests"][request_index]["request_id"];
        let edge = edges
            .iter()
            .find(|edge| edge["to_request_id"] == *request_id)
            .expect("edge for each child request");
        assert_eq!(edge["relation"], expected_relation, "{detail}");
        assert_eq!(edge["evidence"]["explicit_parent"], true, "{detail}");
    }
}

async fn send_subagent_chat(
    world: &TokenCenterWorld,
    model: &str,
    content: &str,
    headers: &[(&str, &str)],
    metadata: Option<Value>,
) -> StatusCode {
    let mut request = world
        .client
        .post(format!("{}/v1/chat/completions", world.service_url))
        .bearer_auth(&world.current_key);
    for (name, value) in headers {
        request = request.header(*name, *value);
    }
    let mut body = json!({
        "model": model,
        "messages": [{"role": "user", "content": content}]
    });
    if let Some(metadata) = metadata {
        body["metadata"] = metadata;
    }
    let response = request
        .json(&body)
        .send()
        .await
        .expect("subagent gateway request");
    let status = response.status();
    let _ = response.bytes().await.expect("subagent gateway response");
    status
}

#[when(
    expr = "the client sends a parent with header-marked and body-marked subagents for model {string}"
)]
async fn client_sends_explicit_subagent_turns(world: &mut TokenCenterWorld, model: String) {
    assert_eq!(
        send_subagent_chat(
            world,
            &model,
            "gateway parent",
            &[
                ("x-mtc-conversation-id", "gateway-subagent-session"),
                ("x-mtc-turn-id", "gateway-parent")
            ],
            None,
        )
        .await,
        StatusCode::OK
    );
    wait_for_projected_conversation_requests(world, 1).await;
    assert_eq!(
        send_subagent_chat(
            world,
            &model,
            "header child",
            &[
                ("x-mtc-conversation-id", "gateway-subagent-session"),
                ("x-mtc-parent-turn-id", "gateway-parent"),
                ("x-mtc-subagent", "true"),
                // A branch hint must not override the explicit subagent relation.
                ("x-mtc-branch-id", "worker-header")
            ],
            None,
        )
        .await,
        StatusCode::OK
    );
    wait_for_projected_conversation_requests(world, 2).await;
    world.status = Some(
        send_subagent_chat(
            world,
            &model,
            "body child",
            &[],
            Some(json!({
                "conversation_id": "gateway-subagent-session",
                "parent_turn_id": "gateway-parent",
                "subagent": true
            })),
        )
        .await,
    );
}

#[then("the paginated conversation exposes two explicit subagent edges")]
async fn paginated_conversation_exposes_subagent_edges(world: &mut TokenCenterWorld) {
    wait_for_projected_conversation_requests(world, 3).await;
    let clusters = world
        .client
        .get(format!(
            "{}/self/v1/conversations?limit=1",
            world.service_url
        ))
        .bearer_auth(&world.current_key)
        .send()
        .await
        .expect("subagent conversation list")
        .json::<Value>()
        .await
        .expect("subagent conversation list JSON");
    assert_eq!(clusters.as_array().map(Vec::len), Some(1), "{clusters}");
    assert_eq!(clusters[0]["request_count"], 3, "{clusters}");
    let cluster_id = clusters[0]["cluster_id"]
        .as_str()
        .expect("subagent cluster id");

    let mut cursor: Option<(i64, String)> = None;
    let mut request_ids = std::collections::HashSet::new();
    let mut subagent_targets = std::collections::HashSet::new();
    loop {
        let mut url = format!(
            "{}/self/v1/conversations/{cluster_id}?limit=1",
            world.service_url
        );
        if let Some((created_at, request_id)) = &cursor {
            url.push_str(&format!(
                "&before_created_at={created_at}&before_request_id={request_id}"
            ));
        }
        let page = world
            .client
            .get(url)
            .bearer_auth(&world.current_key)
            .send()
            .await
            .expect("paginated subagent detail")
            .json::<Value>()
            .await
            .expect("paginated subagent detail JSON");
        assert_eq!(page["requests"].as_array().map(Vec::len), Some(1), "{page}");
        request_ids.insert(
            page["requests"][0]["request_id"]
                .as_str()
                .expect("page request id")
                .to_owned(),
        );
        for edge in page["edges"].as_array().expect("page edges") {
            if edge["relation"] == "subagent" {
                assert_eq!(edge["evidence"]["explicit_parent"], true, "{edge}");
                assert_eq!(edge["evidence"]["subagent"], true, "{edge}");
                subagent_targets.insert(
                    edge["to_request_id"]
                        .as_str()
                        .expect("subagent target id")
                        .to_owned(),
                );
            }
        }
        cursor = page["next_cursor"].as_object().map(|next| {
            (
                next["before_created_at"]
                    .as_i64()
                    .expect("cursor timestamp"),
                next["before_request_id"]
                    .as_str()
                    .expect("cursor request id")
                    .to_owned(),
            )
        });
        if cursor.is_none() {
            break;
        }
    }
    assert_eq!(request_ids.len(), 3);
    assert_eq!(subagent_targets.len(), 2);
}

#[when(expr = "the client sends UA branch and orphan subagent hints for model {string}")]
async fn client_sends_implicit_subagent_hints(world: &mut TokenCenterWorld, model: String) {
    assert_eq!(
        send_subagent_chat(
            world,
            &model,
            "implicit root",
            &[("x-mtc-turn-id", "implicit-root")],
            None,
        )
        .await,
        StatusCode::OK
    );
    assert_eq!(
        send_subagent_chat(
            world,
            &model,
            "UA branch vocabulary",
            &[
                ("user-agent", "codex-subagent/1.0"),
                ("x-mtc-client-name", "subagent-originator"),
                ("x-mtc-branch-id", "subagent-worker")
            ],
            None,
        )
        .await,
        StatusCode::OK
    );
    world.status = Some(
        send_subagent_chat(
            world,
            &model,
            "orphan explicit marker",
            &[("x-mtc-subagent", "true")],
            None,
        )
        .await,
    );
}

#[then("no logical conversation contains a subagent edge")]
async fn no_conversation_contains_subagent_edge(world: &mut TokenCenterWorld) {
    wait_for_projected_conversation_requests(world, 3).await;
    let clusters = world
        .client
        .get(format!(
            "{}/self/v1/conversations?limit=100",
            world.service_url
        ))
        .bearer_auth(&world.current_key)
        .send()
        .await
        .expect("implicit subagent conversation list")
        .json::<Value>()
        .await
        .expect("implicit subagent conversation list JSON");
    assert_eq!(clusters.as_array().map(Vec::len), Some(3), "{clusters}");
    for cluster in clusters.as_array().expect("conversation array") {
        let cluster_id = cluster["cluster_id"].as_str().expect("cluster id");
        let detail = world
            .client
            .get(format!(
                "{}/self/v1/conversations/{cluster_id}?limit=200",
                world.service_url
            ))
            .bearer_auth(&world.current_key)
            .send()
            .await
            .expect("implicit subagent detail")
            .json::<Value>()
            .await
            .expect("implicit subagent detail JSON");
        assert!(
            detail["edges"]
                .as_array()
                .expect("conversation edges")
                .iter()
                .all(|edge| edge["relation"] != "subagent"),
            "{detail}"
        );
    }
}

#[given("the mock Anthropic upstream requires metadata and a beta header")]
async fn mock_anthropic_metadata_and_beta(world: &mut TokenCenterWorld) {
    Mock::given(method("POST"))
        .and(path("/v1/messages"))
        .and(header("anthropic-version", "2023-06-01"))
        .and(header("anthropic-beta", "prompt-caching-2024-07-31"))
        .and(body_partial_json(json!({
            "model": "claude-test",
            "metadata": {"session_id": "anthropic-metadata-session"}
        })))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "id": "msg-metadata",
            "type": "message",
            "role": "assistant",
            "content": [{"type": "text", "text": "metadata accepted"}],
            "usage": {"input_tokens": 5, "output_tokens": 2}
        })))
        .expect(2)
        .mount(world.mock.as_ref().expect("mock server"))
        .await;
}

#[when(expr = "the Claude client sends metadata-linked turns for model {string}")]
async fn claude_sends_metadata_linked_turns(world: &mut TokenCenterWorld, model: String) {
    let turns = [
        json!({
            "session_id": "anthropic-metadata-session",
            "turn_id": "anthropic-root",
            "branch_id": "main"
        }),
        json!({
            "session_id": "anthropic-metadata-session",
            "turn_id": "anthropic-compact",
            "parent_turn_id": "anthropic-root",
            "branch_id": "main",
            "compaction": true
        }),
    ];
    for metadata in turns {
        let response = world
            .client
            .post(format!("{}/v1/messages", world.service_url))
            .bearer_auth(&world.current_key)
            .header("anthropic-version", "2023-06-01")
            .header("anthropic-beta", "prompt-caching-2024-07-31")
            .header("user-agent", "claude-code/2.0")
            .json(&json!({
                "model": model,
                "max_tokens": 128,
                "metadata": metadata,
                "messages": [{"role": "user", "content": "summarize context"}]
            }))
            .send()
            .await
            .expect("Anthropic metadata request");
        world.status = Some(response.status());
        let _ = response.bytes().await.expect("Anthropic response body");
        assert_eq!(world.status, Some(StatusCode::OK));
    }
}

#[then("the Anthropic turns have a direct compaction edge")]
async fn anthropic_turns_have_compaction_edge(world: &mut TokenCenterWorld) {
    wait_for_projected_conversation_requests(world, 2).await;
    let detail = own_conversation_detail(world).await;
    assert_eq!(detail["cluster"]["request_count"], 2, "{detail}");
    assert_eq!(detail["edges"][0]["relation"], "compacts", "{detail}");
    assert_eq!(
        detail["edges"][0]["evidence"]["explicit_parent"], true,
        "{detail}"
    );
}

#[given("the mock utility and OpenAI upstreams return successful responses")]
async fn mock_utility_protocols(world: &mut TokenCenterWorld) {
    mock_successful_openai(world).await;
    Mock::given(method("POST"))
        .and(path("/v1/embeddings"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "object": "list",
            "data": [{"object": "embedding", "embedding": [0.1], "index": 0}],
            "usage": {"prompt_tokens": 3, "total_tokens": 3}
        })))
        .expect(1)
        .mount(world.mock.as_ref().expect("mock server"))
        .await;
    Mock::given(method("POST"))
        .and(path("/v1/messages/count_tokens"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"input_tokens": 5})))
        .expect(1)
        .mount(world.mock.as_ref().expect("mock server"))
        .await;
}

#[when(expr = "the client sends chat, embedding, and token counting requests for model {string}")]
async fn send_chat_and_utility_requests(world: &mut TokenCenterWorld, model: String) {
    let anthropic_route = ensure_fixture_route(world, "default", &model, "anthropic").await;
    grant_fixture_routes(
        world,
        "default",
        world.stable_key_id.expect("stable key id"),
        &[anthropic_route],
    )
    .await;
    let requests = [
        (
            "/v1/chat/completions",
            json!({"model": model, "messages": [{"role": "user", "content": "chat"}]}),
        ),
        (
            "/v1/embeddings",
            json!({"model": model, "input": "embedding input"}),
        ),
        (
            "/v1/messages/count_tokens",
            json!({"model": model, "messages": [{"role": "user", "content": "count"}]}),
        ),
    ];
    for (path, body) in requests {
        let response = world
            .client
            .post(format!("{}{path}", world.service_url))
            .bearer_auth(&world.current_key)
            .header("anthropic-version", "2023-06-01")
            .json(&body)
            .send()
            .await
            .expect("chat or utility request");
        world.status = Some(response.status());
        let _ = response.bytes().await.expect("chat or utility response");
        assert_eq!(world.status, Some(StatusCode::OK));
    }
}

#[then("only the chat request appears in logical conversations")]
async fn utility_requests_do_not_pollute_conversations(world: &mut TokenCenterWorld) {
    wait_for_projected_conversation_requests(world, 1).await;
    let detail = own_conversation_detail(world).await;
    assert_eq!(detail["cluster"]["request_count"], 1, "{detail}");
    assert_eq!(detail["requests"].as_array().map(Vec::len), Some(1));
    assert_eq!(detail["requests"][0]["protocol"], "openai");
    assert_eq!(detail["edges"].as_array().map(Vec::len), Some(0));
}

async fn control_json(
    world: &TokenCenterWorld,
    method: Method,
    path: &str,
    body: Value,
) -> (StatusCode, Value) {
    let response = world
        .client
        .request(method, format!("{}{}", world.service_url, path))
        .bearer_auth("test-service-token")
        .json(&body)
        .send()
        .await
        .expect("group routing control request");
    let status = response.status();
    let value = response
        .json::<Value>()
        .await
        .expect("group routing control response JSON");
    (status, value)
}

#[when("the operator configures overlapping provider groups and two route groups")]
async fn configure_overlapping_routing_groups(world: &mut TokenCenterWorld) {
    let tenant = "cucumber-routing-groups";
    let (status, issued) = control_json(
        world,
        Method::POST,
        "/internal/v1/keys",
        json!({
            "tenant_external_id": tenant,
            "principal_external_id": "group-routed-user",
            "alias": "group-routed-credential",
            "currency": "USD",
            "initial_balance": "10",
            "policy": {}
        }),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{issued}");
    let key_id = issued["key_id"]
        .as_str()
        .expect("group-routed key id")
        .to_owned();
    let old_key = issued["key"]
        .as_str()
        .expect("group-routed secret")
        .to_owned();

    let mut accounts = Vec::new();
    for name in ["excluded-upstream", "selected-upstream"] {
        let (status, account) = control_json(
            world,
            Method::POST,
            "/internal/v1/upstreams",
            json!({
                "tenant_external_id": tenant,
                "name": name,
                "driver": "http-json",
                "config": {"base_url": world.mock.as_ref().expect("mock upstream").uri()},
                "credential": {"type": "none"}
            }),
        )
        .await;
        assert_eq!(status, StatusCode::CREATED, "{account}");
        accounts.push(
            account["id"]
                .as_str()
                .expect("group-routed account id")
                .to_owned(),
        );
    }

    let mut provider_groups = Vec::new();
    for (name, members) in [
        (
            "all-providers",
            vec![accounts[0].clone(), accounts[1].clone()],
        ),
        ("temporarily-excluded", vec![accounts[0].clone()]),
    ] {
        let (status, group) = control_json(
            world,
            Method::POST,
            "/internal/v1/provider-groups",
            json!({"tenant_external_id": tenant, "name": name}),
        )
        .await;
        assert_eq!(status, StatusCode::CREATED, "{group}");
        let group_id = group["id"].as_str().expect("provider group id").to_owned();
        let (status, updated) = control_json(
            world,
            Method::PUT,
            &format!("/internal/v1/provider-groups/{group_id}/members"),
            json!({
                "tenant_external_id": tenant,
                "member_ids": members,
                "expected_updated_at": group["updated_at"]
            }),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{updated}");
        provider_groups.push(group_id);
    }

    let (status, route) = control_json(
        world,
        Method::POST,
        "/internal/v1/model-routes",
        json!({
            "tenant_external_id": tenant,
            "public_model": "group-routed-model",
            "upstream_model": "group-routed-upstream-model",
            "protocol": "openai",
            "priority": 0,
            "upstream_account_ids": accounts,
            "included_provider_group_ids": [provider_groups[0]],
            "excluded_provider_group_ids": [provider_groups[1]],
            "route_group_names": ["primary-routes", "codex-routes"],
            "granted_credential_ids": [key_id],
            "custom_model_confirmed": true
        }),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{route}");
    let route_id = route["id"]
        .as_str()
        .expect("group-routed route id")
        .to_owned();
    let route_group_ids = route["route_group_ids"]
        .as_array()
        .expect("two route group ids")
        .clone();
    assert_eq!(route_group_ids.len(), 2, "{route}");

    let (status, current) = control_json(
        world,
        Method::GET,
        &format!("/internal/v1/keys/{key_id}/routing?tenant_external_id={tenant}"),
        Value::Null,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{current}");
    let (status, routing) = control_json(
        world,
        Method::PUT,
        &format!("/internal/v1/keys/{key_id}/routing"),
        json!({
            "tenant_external_id": tenant,
            "route_ids": [route_id],
            "route_group_ids": route_group_ids,
            "expected_grant_revision": current["grant_revision"]
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{routing}");

    world.response = json!({
        "tenant": tenant,
        "key_id": key_id,
        "old_key": old_key,
        "selected_account_id": accounts[1],
        "route_id": route_id,
        "route_group_ids": route_group_ids,
        "routing_before_rotation": routing,
        "route": route
    });
}

#[then("provider exclusions win and overlapping route group grants are deduplicated")]
async fn group_exclusions_and_intersections_are_exact(world: &mut TokenCenterWorld) {
    let route = &world.response["route"];
    assert_eq!(
        route["candidate_upstream_account_ids"],
        json!([world.response["selected_account_id"]]),
        "an excluded provider must be removed even when explicit and included: {route}"
    );
    assert_eq!(
        route["route_group_ids"].as_array().map(Vec::len),
        Some(2),
        "one route must be allowed to belong to multiple route groups"
    );
    let routing = &world.response["routing_before_rotation"];
    assert_eq!(routing["route_ids"], json!([world.response["route_id"]]));
    assert_eq!(
        routing["route_group_ids"],
        world.response["route_group_ids"]
    );
    assert_eq!(
        routing["effective_route_ids"],
        json!([world.response["route_id"]]),
        "direct and overlapping group grants must deduplicate the effective route"
    );

    let response = world
        .client
        .get(format!("{}/v1/models", world.service_url))
        .bearer_auth(world.response["old_key"].as_str().expect("old routed key"))
        .send()
        .await
        .expect("list models for group-routed credential");
    assert_eq!(response.status(), StatusCode::OK);
    let models: Value = response.json().await.expect("group-routed models JSON");
    assert_eq!(models["data"][0]["id"], "group-routed-model");
    world.response["models_before_rotation"] = models;
}

#[when("the operator rotates the group-routed credential")]
async fn rotate_group_routed_credential(world: &mut TokenCenterWorld) {
    let key_id = world.response["key_id"]
        .as_str()
        .expect("group-routed key id");
    let response = world
        .client
        .post(format!(
            "{}/internal/v1/keys/{key_id}/rotate",
            world.service_url
        ))
        .bearer_auth("test-service-token")
        .header("idempotency-key", "cucumber-group-routing-rotation")
        .send()
        .await
        .expect("rotate group-routed credential");
    assert_eq!(response.status(), StatusCode::OK);
    let rotated: Value = response
        .json()
        .await
        .expect("rotated group-routed key JSON");
    assert_eq!(rotated["key_id"], world.response["key_id"]);
    world.response["rotated_key"] = rotated["key"].clone();
}

#[then("the rotated credential preserves its route and route-group authorization")]
async fn rotated_group_routing_is_stable(world: &mut TokenCenterWorld) {
    let old_response = world
        .client
        .get(format!("{}/v1/models", world.service_url))
        .bearer_auth(world.response["old_key"].as_str().expect("old routed key"))
        .send()
        .await
        .expect("old group-routed key authentication");
    assert_eq!(old_response.status(), StatusCode::UNAUTHORIZED);

    let tenant = world.response["tenant"].as_str().expect("routing tenant");
    let key_id = world.response["key_id"].as_str().expect("routing key id");
    let (status, routing) = control_json(
        world,
        Method::GET,
        &format!("/internal/v1/keys/{key_id}/routing?tenant_external_id={tenant}"),
        Value::Null,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{routing}");
    let before = &world.response["routing_before_rotation"];
    for field in [
        "route_ids",
        "route_group_ids",
        "effective_route_ids",
        "grant_revision",
    ] {
        assert_eq!(routing[field], before[field], "rotation changed {field}");
    }

    let response = world
        .client
        .get(format!("{}/v1/models", world.service_url))
        .bearer_auth(
            world.response["rotated_key"]
                .as_str()
                .expect("rotated routed key"),
        )
        .send()
        .await
        .expect("rotated group-routed key model list");
    assert_eq!(response.status(), StatusCode::OK);
    let models: Value = response
        .json()
        .await
        .expect("rotated group-routed models JSON");
    assert_eq!(models, world.response["models_before_rotation"]);
}

#[tokio::main]
async fn main() {
    if std::env::var_os("MTC_CUCUMBER_PROJECTION_DIAGNOSTICS").is_some() {
        tracing_subscriber::fmt()
            .with_env_filter(
                "memeloop_token_center::worker=debug,memeloop_token_center::db::requests::conversations=debug",
            )
            .with_writer(std::io::stderr)
            .json()
            .try_init()
            .expect("install write diagnostics subscriber");
    }
    assert_lifecycle_contract().await;
    let _schema = prepare_sqlite_schema().await;
    let postgres_enabled = std::env::var_os("MTC_TEST_POSTGRES_URL").is_some();
    TokenCenterWorld::cucumber()
        // Every scenario boots an isolated application, database and plugin runtime. Cucumber's
        // default of 64 concurrent scenarios can turn the acceptance harness itself into a
        // multi-gigabyte workload and make CI results depend on host memory pressure.
        .max_concurrent_scenarios(2)
        .after(|_, _, _, _, world| async move { finish_scenario(world).await }.boxed_local())
        .filter_run_and_exit("tests/features", move |_, _, scenario| {
            postgres_enabled || !scenario.tags.iter().any(|tag| tag == "postgres")
        })
        .await;
}
