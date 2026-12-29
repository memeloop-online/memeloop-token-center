use super::*;
use serde_json::json;
use std::sync::{Arc, Mutex};
use uuid::Uuid;

#[tokio::test]
async fn exact_summary_stream_scopes_pairs_before_transfer_and_rejects_mismatches() {
    let tenant = Uuid::new_v4();
    let key = Uuid::new_v4();
    let other = Uuid::new_v4();
    let pairs = BTreeSet::from([(key, "first"), (other, "second")]);
    let row = |owner, credential, session: &str| {
        HistorySnapshot {
            identity: HistoryIdentity {
                tenant_id: owner,
                key_id: credential,
                request_id: Uuid::new_v4(),
                created_at: 1,
                source: "native".into(),
            },
            revision: 2,
            payload: Some(json!({"session_context":{"session_id":session}})),
            filter_cost_micros: None,
            statistics: None,
            read_model: Default::default(),
        }
        .row()
        .unwrap()
    };
    let mut revision = row(tenant, key, "first");
    revision["revision"] = json!("3");
    let mut hash = row(tenant, key, "first");
    hash["snapshot_hash"] = json!("wrong");
    let mut replies = std::collections::VecDeque::new();
    replies.push_back(
        (0..501)
            .map(|_| row(tenant, key, "first").to_string())
            .collect::<Vec<_>>()
            .join("\n"),
    );
    for invalid in [
        row(Uuid::new_v4(), key, "first"),
        row(tenant, key, "second"),
        revision,
        hash,
    ] {
        replies.push_back(invalid.to_string());
    }
    let replies = Arc::new(Mutex::new(replies));
    let served = replies.clone();
    let router = axum::Router::new().route(
        "/",
        axum::routing::post(move |body: String| {
            let served = served.clone();
            async move {
                let (pre, post) = body.split_once("WHERE deleted = 0").unwrap();
                assert!(
                    pre.contains("FINAL PREWHERE tenant_id = ") && pre.contains("AND key_id IN (")
                );
                assert!(post.contains("(key_id, ifNull(session_id,"));
                assert!(!body.contains("first") && !body.contains("second"));
                served.lock().unwrap().pop_front().unwrap()
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let client = ClickHouse::new(
        reqwest::Client::new(),
        &endpoint,
        "default".into(),
        "default".into(),
        String::new(),
    )
    .unwrap();
    let mut count = 0;
    client
        .scan_session_pairs(HistoryScope::Tenant(tenant), &pairs, |_| {
            count += 1;
            Ok(())
        })
        .await
        .unwrap();
    assert_eq!(count, 501);
    assert_eq!(replies.lock().unwrap().len(), 4);
    for _ in 0..4 {
        assert!(matches!(
            client
                .scan_session_pairs(HistoryScope::Tenant(tenant), &pairs, |_| panic!(
                    "unverified row"
                ))
                .await,
            Err(HistoryError::Mismatch)
        ));
    }
    server.abort();
}
