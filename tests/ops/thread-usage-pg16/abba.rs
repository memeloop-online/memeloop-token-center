use super::*;
use std::time::Duration;

// Identical transport in both binaries. Everything outside the observation
// schema is disposable test configuration; no application background writer
// gets the synthetic observation database.
#[tokio::test]
async fn synthetic_http() {
    assert_eq!(std::env::var("GITHUB_ACTIONS").unwrap(), "true");
    let series = std::env::var("LAB_SERIES").unwrap();
    assert!(matches!(series.as_str(), "settled" | "backlog"));
    let url = std::env::var("MTC_TEST_POSTGRES_URL").unwrap();
    assert_eq!(
        url,
        "postgres://postgres:synthetic-only@127.0.0.1:15432/synthetic_threads"
    );
    let scratch = tempfile::tempdir().unwrap();
    let config = crate::config::Config::for_test(format!(
        "sqlite://{}?mode=rwc",
        scratch.path().join("runtime.db").display()
    ));
    let mut state = crate::AppState::initialize(config).await.unwrap();
    let pg = Database::connect_with_max(&format!(
        "{url}?options=-csearch_path%3Dlab_{series}%2Cpg_catalog%20-cstatement_timeout%3D4500%20-cjit%3Doff"
    ), 2).await.unwrap();
    state.db = pg.observation_reader();
    let settings: (String, String) =
        sqlx::query_as("SELECT current_schema()::text, current_setting('statement_timeout')")
            .fetch_one(&state.db.pool)
            .await
            .unwrap();
    assert_eq!(settings, (format!("lab_{series}"), "4500ms".to_owned()));
    let app = crate::api::router(state.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(crate::server::serve(listener, app, std::future::pending()));
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(15))
        .build()
        .unwrap();
    let id = |c: &str| {
        format!(
            "{}-{}-4{}-8{}-{}",
            c.repeat(8),
            c.repeat(4),
            c.repeat(3),
            c.repeat(3),
            c.repeat(12)
        )
    };
    for (sample, key, thread) in [
        ("first", "3", "a"),
        ("repeat", "3", "a"),
        ("peer", "3", "c"),
        ("missing", "3", "b"),
        ("sibling", "4", "a"),
        ("foreign", "5", "a"),
        ("mismatch", "3", "d"),
    ] {
        let body = json!({"tenant_external_id":"synthetic","key_id":id(key),
            "explicit_session_ids":[id(thread)],"usage_only":true});
        let started = std::time::Instant::now();
        let response = client
            .post(format!("http://{address}/internal/v1/sessions/resolve"))
            .bearer_auth(&state.config.service_token)
            .json(&body)
            .send()
            .await
            .unwrap();
        let status = response.status().as_u16();
        let bytes = response.bytes().await.unwrap();
        let us = started.elapsed().as_micros() as u64;
        let value: Value = serde_json::from_slice(&bytes).unwrap();
        let code = value.pointer("/error/code").and_then(Value::as_str);
        assert_eq!(status, 200, "synthetic {sample} status {status} {code:?}");
        assert_eq!(value["sessions"], json!([]));
        println!(
            "LAB_HTTP {}",
            json!({"sample":sample,"us":us,"usage":value["thread_usage"]})
        );
    }
    server.abort();
    let _ = server.await;
    state.db.close().await;
    pg.close().await;
}
