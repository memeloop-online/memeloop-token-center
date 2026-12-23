use std::{
    io::{self, Write},
    sync::{Arc, Mutex},
};

use axum::{
    body::{Body, to_bytes},
    http::{Request, StatusCode, header},
    response::IntoResponse,
};
use memeloop_token_center::{
    AppState, api,
    archive::ArchiveStagingObjectStore,
    archive_reaper::ArchiveReaper,
    archive_staging::{
        ArchiveStagingIntentDigest, ArchiveStagingKey, ArchiveStagingLeaseOwner,
        ArchiveStagingOwner, ArchiveStagingPurpose, BeginArchiveStagingInput,
        BeginArchiveStagingResult,
    },
    config::{Config, RuntimeRole},
    db::{
        CreateKeyInput, CreateRoutedModelRouteInput, CreateUpstreamAccountInput,
        DiscoveredUpstreamModel, ReplaceModelCatalogResult,
    },
    error::AppError,
    model::KeyPolicy,
    provider::UpstreamCredential,
};
use rust_decimal::Decimal;
use serde_json::{Value, json};
use tower::ServiceExt;
use tracing::instrument::WithSubscriber;
use tracing_subscriber::fmt::format::FmtSpan;
use wiremock::{
    Mock, MockServer, ResponseTemplate,
    matchers::{method, path},
};

const WORKER_CANARY: &str = "MTC_CANARY_WORKER_OBJECT_ERROR_2b7a36";

struct CanaryWorkerStore;

#[async_trait::async_trait]
impl ArchiveStagingObjectStore for CanaryWorkerStore {
    async fn delete_archive_staging_segment(
        &self,
        _key: ArchiveStagingKey,
    ) -> Result<(), AppError> {
        Err(AppError::from(object_store::Error::Generic {
            store: "security-log-worker-store",
            source: Box::new(std::io::Error::other(WORKER_CANARY)),
        }))
    }

    async fn archive_staging_segment_is_empty(
        &self,
        _key: ArchiveStagingKey,
    ) -> Result<bool, AppError> {
        unreachable!("the worker canary store always fails deletion")
    }
}

#[derive(Clone, Default)]
struct LogCapture(Arc<Mutex<Vec<u8>>>);

struct LogWriter(Arc<Mutex<Vec<u8>>>);

impl Write for LogWriter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0
            .lock()
            .expect("log capture lock")
            .extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl<'writer> tracing_subscriber::fmt::MakeWriter<'writer> for LogCapture {
    type Writer = LogWriter;

    fn make_writer(&'writer self) -> Self::Writer {
        LogWriter(self.0.clone())
    }
}

impl LogCapture {
    fn rendered(&self) -> String {
        String::from_utf8(self.0.lock().expect("log capture lock").clone())
            .expect("UTF-8 tracing output")
    }
}

async fn body_text(
    response: axum::response::Response,
    response_headers: &mut Vec<http::HeaderMap>,
) -> String {
    response_headers.push(response.headers().clone());
    let bytes = to_bytes(response.into_body(), 2 * 1024 * 1024)
        .await
        .expect("bounded security response");
    String::from_utf8(bytes.to_vec()).expect("UTF-8 security response")
}

#[tokio::test]
async fn proxy_oauth_database_and_object_store_never_log_or_return_canaries() {
    const QUERY_CANARY: &str = "MTC_CANARY_QUERY_KEY_739c1a";
    const PATH_CANARY: &str = "MTC_CANARY_PATH_SECRET_f1c2e8";
    const PROXY_PUBLIC_BODY: &str = "MTC_CANARY_PROXY_41c3b7";
    const COOKIE_CANARY: &str = "MTC_CANARY_UPSTREAM_COOKIE_08d279";
    const OAUTH_CANARY: &str = "MTC_CANARY_OAUTH_8fca22";
    const DATABASE_CANARY: &str = "MTC_CANARY_DATABASE_65f33c";
    const OBJECT_CANARY: &str = "MTC_CANARY_OBJECT_STORE_d1c29a";

    let capture = LogCapture::default();
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .without_time()
        .with_span_events(FmtSpan::NEW | FmtSpan::CLOSE)
        .with_writer(capture.clone())
        .finish();
    let dispatch = tracing::Dispatch::new(subscriber);

    let (response_bodies, other_bodies, response_headers, issued_key) = async {
        let mut response_headers = Vec::new();
        let mut other_bodies = Vec::new();
        let directory = tempfile::tempdir().expect("security log directory");
        let database_url = format!(
            "sqlite://{}?mode=rwc",
            directory.path().join("security-log.db").display()
        );
        let upstream = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/v1/chat/completions"))
            .respond_with(
                ResponseTemplate::new(500)
                    .insert_header("set-cookie", format!("session={COOKIE_CANARY}"))
                    .set_body_string(PROXY_PUBLIC_BODY),
            )
            .mount(&upstream)
            .await;
        Mock::given(method("GET"))
            .and(path("/oauth/poll"))
            .respond_with(ResponseTemplate::new(401).set_body_string(OAUTH_CANARY))
            .mount(&upstream)
            .await;

        let mut config = Config::for_test(database_url);
        config.upstream_openai_url = Some(upstream.uri());
        let state = AppState::initialize(config)
            .await
            .expect("security log state");
        for uri in [
            format!("/healthz?api_key={QUERY_CANARY}"),
            format!("/ui-assets/{PATH_CANARY}"),
        ] {
            let response = api::router_for_role(state.clone(), RuntimeRole::Gateway)
                .oneshot(Request::get(uri).body(Body::empty()).unwrap())
                .await
                .expect("URI redaction probe response");
            assert!(
                response.status().is_success()
                    || response.status().is_client_error()
                    || response.status().is_server_error()
            );
            other_bodies.push(body_text(response, &mut response_headers).await);
        }
        let staging_key = ArchiveStagingKey::new(
            // A missing proxy request is protected until its conversation
            // archive commits. Use an unreferenced synchronous attempt so the
            // reaper reaches the failing object-store operation.
            ArchiveStagingOwner::SynchronousRequest(uuid::Uuid::now_v7()),
            ArchiveStagingPurpose::Request,
            uuid::Uuid::now_v7(),
        )
        .expect("worker canary staging key");
        let staging_lease = match state
            .db
            .begin_archive_staging_attempt(BeginArchiveStagingInput {
                key: staging_key,
                intent_digest: ArchiveStagingIntentDigest::new("a".repeat(64))
                    .expect("worker canary digest"),
                lease_token: uuid::Uuid::now_v7(),
                lease_owner: ArchiveStagingLeaseOwner::new("security-log-writer")
                    .expect("worker canary writer"),
            })
            .await
            .expect("begin worker canary staging")
        {
            BeginArchiveStagingResult::Created(lease) => lease,
            _ => panic!("worker canary staging attempt was not created"),
        };
        state
            .db
            .abandon_archive_staging_attempt(&staging_lease)
            .await
            .expect("abandon worker canary staging");
        let reaper = ArchiveReaper::with_store(
            state.db.clone(),
            Arc::new(CanaryWorkerStore),
            ArchiveStagingLeaseOwner::new("security-log-reaper").expect("worker canary reaper"),
        );
        let pass = reaper.reap_once().await.expect("worker canary reaper pass");
        assert_eq!(pass.claimed, 1);
        assert_eq!(pass.cleaned, 0);
        state
            .db
            .upsert_model_price("security-log-model", "USD", Decimal::ZERO, Decimal::ZERO)
            .await
            .expect("security log price");
        let issued = state
            .db
            .create_key(
                CreateKeyInput {
                    tenant_external_id: "security-log-tenant".to_owned(),
                    principal_external_id: "security-log-principal".to_owned(),
                    alias: "security-log-key".to_owned(),
                    currency: "USD".to_owned(),
                    policy: KeyPolicy {
                        allowed_models: vec!["security-log-model".to_owned()],
                        ..KeyPolicy::default()
                    },
                    initial_balance: Decimal::TEN,
                    idempotency_key: None,
                },
                state.config.key_pepper.as_bytes(),
            )
            .await
            .expect("security log key");
        let account = state
            .db
            .create_upstream_account(
                CreateUpstreamAccountInput {
                    tenant_external_id: "security-log-tenant".to_owned(),
                    name: "security-log-upstream".to_owned(),
                    driver: "http-json".to_owned(),
                    config: json!({
                        "base_url": upstream.uri(),
                        "network_scope": "private"
                    }),
                    credential: UpstreamCredential::None,
                    oauth_session_id: None,
                    oauth_driver: None,
                    oauth_refresh_url: None,
                },
                state.config.key_pepper.as_bytes(),
            )
            .await
            .expect("security log upstream");
        let catalog_lease = uuid::Uuid::now_v7();
        assert!(
            state
                .db
                .claim_upstream_model_catalog_sync(
                    account.id,
                    "security-log-tenant",
                    account.credential_generation,
                    catalog_lease,
                )
                .await
                .expect("claim security log model catalog")
        );
        assert_eq!(
            state
                .db
                .replace_upstream_model_catalog(
                    account.id,
                    "security-log-tenant",
                    account.credential_generation,
                    catalog_lease,
                    "openai_v1",
                    &[DiscoveredUpstreamModel {
                        model_id: "security-log-model".to_owned(),
                        protocol: "openai".to_owned(),
                        context_window: None,
                        reservation_token_bound: None,
                        reservation_bound_source: None,
                    }],
                )
                .await
                .expect("replace security log model catalog"),
            ReplaceModelCatalogResult::Replaced
        );
        state
            .db
            .create_routed_model_route(CreateRoutedModelRouteInput {
                context_window: None,
                tenant_external_id: "security-log-tenant".to_owned(),
                public_model: "security-log-model".to_owned(),
                upstream_model: "security-log-model".to_owned(),
                protocol: "openai".to_owned(),
                priority: 0,
                enabled: true,
                upstream_account_ids: vec![account.id],
                upstream_models_by_account: Default::default(),
                custom_model_confirmed_accounts: vec![],
                included_provider_group_ids: Vec::new(),
                excluded_provider_group_ids: Vec::new(),
                route_group_ids: Vec::new(),
                route_group_names: Vec::new(),
                granted_credential_ids: vec![issued.key_id],
                custom_model_confirmed: false,
            })
            .await
            .expect("security log authorized route");

        let proxy_response = api::router_for_role(state.clone(), RuntimeRole::Gateway)
            .oneshot(
                Request::post("/v1/chat/completions")
                    .header(header::AUTHORIZATION, format!("Bearer {}", issued.key))
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(
                        serde_json::to_vec(&json!({
                            "model": "security-log-model",
                            "messages": [{"role": "user", "content": "redaction probe"}]
                        }))
                        .unwrap(),
                    ))
                    .unwrap(),
            )
            .await
            .expect("proxy canary response");
        assert_eq!(proxy_response.status(), StatusCode::INTERNAL_SERVER_ERROR);
        assert!(!proxy_response.headers().contains_key(header::SET_COOKIE));
        let proxy_body = body_text(proxy_response, &mut response_headers).await;
        assert_eq!(proxy_body, PROXY_PUBLIC_BODY);

        let start_response = api::router_for_role(state.clone(), RuntimeRole::Control)
            .oneshot(
                Request::post("/internal/v1/oauth/cursor/start")
                    .header(header::AUTHORIZATION, "Bearer test-service-token")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(
                        serde_json::to_vec(&json!({
                            "tenant_external_id": "security-log-tenant",
                            "account_name": "security-log-oauth",
                            "provider_driver": "http-json",
                            "provider_config": {
                                "base_url": upstream.uri(),
                                "network_scope": "private"
                            },
                            "endpoints": {
                                "login_url": format!("{}/oauth/login", upstream.uri()),
                                "poll_url": format!("{}/oauth/poll", upstream.uri()),
                                "refresh_url": format!("{}/oauth/refresh", upstream.uri())
                            }
                        }))
                        .unwrap(),
                    ))
                    .unwrap(),
            )
            .await
            .expect("OAuth start response");
        assert_eq!(start_response.status(), StatusCode::OK);
        let start_body = body_text(start_response, &mut response_headers).await;
        let started: Value = serde_json::from_str(&start_body).expect("OAuth start JSON");
        other_bodies.push(start_body);
        let oauth_response = api::router_for_role(state.clone(), RuntimeRole::Control)
            .oneshot(
                Request::post("/internal/v1/oauth/cursor/poll")
                    .header(header::AUTHORIZATION, "Bearer test-service-token")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(
                        serde_json::to_vec(&json!({
                            "session_token": started["session_token"]
                        }))
                        .unwrap(),
                    ))
                    .unwrap(),
            )
            .await
            .expect("OAuth poll response");
        assert_eq!(oauth_response.status(), StatusCode::BAD_GATEWAY);
        let oauth_body = body_text(oauth_response, &mut response_headers).await;

        let upstream_requests = upstream
            .received_requests()
            .await
            .expect("redaction mock request recording");
        assert_eq!(
            upstream_requests
                .iter()
                .filter(|request| {
                    request.method.as_str() == "POST"
                        && request.url.path() == "/v1/chat/completions"
                })
                .count(),
            1,
            "proxy redaction probe did not reach its mock upstream"
        );
        assert_eq!(
            upstream_requests
                .iter()
                .filter(|request| {
                    request.method.as_str() == "GET" && request.url.path() == "/oauth/poll"
                })
                .count(),
            1,
            "OAuth redaction probe did not reach its mock upstream"
        );

        let database_body = body_text(
            AppError::from(sqlx::Error::Protocol(DATABASE_CANARY.to_owned())).into_response(),
            &mut response_headers,
        )
        .await;
        let object_body = body_text(
            AppError::from(object_store::Error::Generic {
                store: "security-log-store",
                source: Box::new(std::io::Error::other(OBJECT_CANARY)),
            })
            .into_response(),
            &mut response_headers,
        )
        .await;

        (
            vec![proxy_body, oauth_body, database_body, object_body],
            other_bodies,
            response_headers,
            issued.key,
        )
    }
    .with_subscriber(dispatch)
    .await;

    let logs = capture.rendered();
    assert!(
        logs.contains("database operation failed"),
        "database redaction probe did not reach the tracing collector"
    );
    assert!(
        logs.contains("object storage operation failed"),
        "object-store redaction probe did not reach the tracing collector"
    );
    assert!(
        logs.contains("archive staging cleanup will retry"),
        "worker redaction probe did not reach the tracing collector"
    );
    assert!(
        logs.contains("http_request"),
        "URI redaction probe did not reach the request tracing collector"
    );
    assert!(
        !logs.contains(PROXY_PUBLIC_BODY),
        "tracing logged the upstream body"
    );
    for credential in [COOKIE_CANARY, issued_key.as_str()] {
        assert!(
            response_bodies
                .iter()
                .chain(&other_bodies)
                .all(|body| !body.contains(credential)),
            "a response exposed a credential"
        );
        assert!(
            response_headers
                .iter()
                .all(|headers| headers.iter().all(|(_, value)| {
                    !value
                        .as_bytes()
                        .windows(credential.len())
                        .any(|bytes| bytes == credential.as_bytes())
                })),
            "a response header exposed a credential"
        );
        assert!(!logs.contains(credential), "tracing exposed a credential");
    }
    for canary in [
        OAUTH_CANARY,
        QUERY_CANARY,
        PATH_CANARY,
        DATABASE_CANARY,
        OBJECT_CANARY,
        WORKER_CANARY,
    ] {
        assert!(
            response_bodies.iter().all(|body| !body.contains(canary)),
            "a response exposed a secret canary"
        );
        assert!(!logs.contains(canary), "tracing exposed a secret canary");
    }
}
