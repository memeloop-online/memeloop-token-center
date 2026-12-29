use super::*;
use crate::request_history::{ClickHouse, HistoryIdentity, HistoryScope, HistorySnapshot};
use serde_json::json;

pub(super) async fn verify(
    state: &AppState,
    pool: &AnyPool,
    key: &AuthenticatedKey,
    ids: &[String],
    tenant: &str,
    base: i64,
) {
    let issue = state
        .db
        .create_key(
            CreateKeyInput {
                tenant_external_id: tenant.into(),
                principal_external_id: "postgres-cap".into(),
                alias: "Second cap".into(),
                currency: "USD".into(),
                policy: KeyPolicy::default(),
                initial_balance: Decimal::TEN,
                idempotency_key: None,
            },
            PEPPER,
        )
        .await
        .unwrap();
    let second = state.db.authenticate_key(&issue.key, PEPPER).await.unwrap();
    assert_ne!(key.key_id, second.key_id);
    assert_eq!(key.tenant_id, second.tenant_id);
    sqlx::query("INSERT INTO conversation_key_clusters (key_id, cluster_id, updated_at, request_count, candidate_edge_count)
        SELECT $1,cluster_id,updated_at,1,0 FROM conversation_key_clusters WHERE key_id=$2")
        .bind(second.key_id.to_string()).bind(key.key_id.to_string()).execute(pool).await.unwrap();
    sqlx::query("WITH added AS (INSERT INTO conversation_clusters (id,tenant_id,principal_id,created_at,updated_at)
       SELECT gen_random_uuid()::text,$1,$2,1,1 FROM generate_series(1,5000) RETURNING id)
       INSERT INTO conversation_key_clusters (key_id, cluster_id, updated_at, request_count, candidate_edge_count)
       SELECT $3,id,1,1,0 FROM added")
       .bind(key.tenant_id.to_string()).bind(key.principal_id.to_string()).bind(second.key_id.to_string())
       .execute(pool).await.unwrap();
    sqlx::query("ANALYZE conversation_key_clusters")
        .execute(pool)
        .await
        .unwrap();
    sqlx::query("ANALYZE conversation_clusters")
        .execute(pool)
        .await
        .unwrap();
    let pairs = [
        (key.key_id, ids[100].clone()),
        (second.key_id, ids[0].clone()),
    ];
    let filter = LogicalSessionListFilter {
        limit: 10000,
        state: "all".into(),
        ..Default::default()
    };
    let all = state
        .db
        .history_session_directory(key.tenant_id, &filter, None)
        .await
        .unwrap();
    let exact = state
        .db
        .history_session_directory(key.tenant_id, &filter, Some(&pairs))
        .await
        .unwrap();
    assert_eq!(all.len(), 5202);
    assert_eq!(exact.len(), 2);
    assert!(
        exact
            .iter()
            .all(|v| pairs.contains(&(v.key_id, v.session_id.clone())))
    );
    assert!(
        state
            .db
            .history_session_directory(Uuid::now_v7(), &filter, Some(&pairs))
            .await
            .unwrap()
            .is_empty()
    );
    eprintln!("SUMMARY_DIRECTORY full=5202 exact=2 foreign=0");
    let request_id = Uuid::now_v7();
    state
        .db
        .record_request_started(NewRequest {
            request_id,
            key_id: key.key_id,
            tenant_id: key.tenant_id,
            protocol: "openai".into(),
            model: "summary".into(),
            request_object: "gap://fixture/request".into(),
            reservation_id: Uuid::now_v7(),
            upstream_account_id: None,
            model_route_id: None,
        })
        .await
        .unwrap();
    let template = state
        .db
        .source_history_list(&RequestListFilter {
            key_id: Some(key.key_id),
            limit: 5,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_iter()
        .find(|row| row.request_id == request_id)
        .unwrap();
    let client = ClickHouse::new(
        state
            .db
            .http_clients
            .handle(crate::http_settings::HttpPurpose::General),
        &std::env::var("MTC_TEST_CLICKHOUSE_URL").unwrap(),
        "default".into(),
        "default".into(),
        String::new(),
    )
    .unwrap();
    client.initialize().await.unwrap();
    let history = sample_rows(
        serde_json::to_value(template).unwrap(),
        key,
        second.key_id,
        ids,
        base,
    );
    let mut moved = history[5].clone();
    moved.revision = 1;
    moved.payload.as_mut().unwrap()["session_context"]["session_id"] = json!(ids[0]);
    client.append(&[moved]).await.unwrap();
    client.append(&history).await.unwrap();
    let scope = HistoryScope::Tenant(key.tenant_id);
    eprintln!("SUMMARY_CH_BEGIN baseline");
    let baseline = client
        .session_summaries(scope.clone(), &filter, None, all)
        .await
        .unwrap();
    eprintln!("SUMMARY_CH_BEGIN scoped");
    let scoped = client
        .session_summaries(scope.clone(), &filter, Some(&pairs), exact)
        .await
        .unwrap();
    assert_eq!(baseline.len(), 5202);
    assert_eq!(scoped.len(), 2);
    for (k, s) in &pairs {
        let expected = baseline
            .iter()
            .find(|row| row.key_id == *k && row.session_id == *s)
            .unwrap();
        let actual = scoped
            .iter()
            .find(|row| row.key_id == *k && row.session_id == *s)
            .unwrap();
        assert_eq!(actual.active_requests, 1);
        assert_eq!(
            serde_json::to_value(expected).unwrap(),
            serde_json::to_value(actual).unwrap()
        );
    }
    eprintln!("SUMMARY_CH_BEGIN single");
    let single = client
        .session_summaries(scope, &filter, Some(&pairs[..1]), vec![])
        .await
        .unwrap();
    assert_eq!(single.len(), 1);
    assert_eq!(single[0].active_requests, 1);
    assert_eq!(single[0].session_id, ids[100]);
    Box::pin(check_route(state, tenant, &pairs)).await;
    eprintln!("SUMMARY_PROBE_PASS multi=2 single=1");
}

fn sample_rows(
    template: Value,
    key: &AuthenticatedKey,
    second: Uuid,
    ids: &[String],
    base: i64,
) -> Vec<HistorySnapshot> {
    let mut rows = Vec::new();
    for n in 0..1005_i64 {
        let (tenant_id, key_id, id) = match n {
            0 => (key.tenant_id, key.key_id, &ids[100]),
            1 => (key.tenant_id, second, &ids[0]),
            2 => (key.tenant_id, key.key_id, &ids[0]),
            3 => (key.tenant_id, second, &ids[100]),
            4 => (Uuid::now_v7(), key.key_id, &ids[100]),
            _ => (key.tenant_id, second, &ids[1]),
        };
        let request_id = Uuid::now_v7();
        let created_at = base + n;
        let mut row = template.clone();
        row["request_id"] = json!(request_id);
        row["created_at"] = json!(created_at);
        row["credential_identity"] = Value::Null;
        row["session_context"] = json!({"session_id":id,"association":"confirmed"});
        rows.push(HistorySnapshot {
            identity: HistoryIdentity {
                tenant_id,
                key_id,
                created_at,
                request_id,
                source: "native".into(),
            },
            revision: n + 1,
            filter_cost_micros: None,
            payload: Some(row),
            statistics: None,
            read_model: Value::Null,
        });
    }
    rows
}

async fn check_route(state: &AppState, tenant: &str, pairs: &[(Uuid, String)]) {
    // A tenant-scoped service authenticates only for an existing active tenant.
    crate::db::requests::conversations::prefix_storage::tests::key(&state.db, "different-tenant")
        .await;
    let body = json!({"tenant_external_id":tenant,"identities":pairs.iter().map(|(key,id)|
        json!({"key_id":key,"session_id":id})).collect::<Vec<_>>()});
    for (scope, owner, status) in [
        ("keys:read", tenant, StatusCode::FORBIDDEN),
        ("requests:read", "different-tenant", StatusCode::FORBIDDEN),
        ("requests:read", tenant, StatusCode::OK),
    ] {
        let service = state
            .db
            .create_service_token(
                CreateServiceTokenInput {
                    name: format!("reader-{}", Uuid::now_v7()),
                    scopes: vec![scope.into()],
                    tenant_external_id: Some(owner.into()),
                },
                PEPPER,
            )
            .await
            .unwrap();
        let resp = api::router(state.clone())
            .oneshot(
                Request::post("/internal/v1/sessions/summaries")
                    .header(header::CONTENT_TYPE, "application/json")
                    .header(header::AUTHORIZATION, format!("Bearer {}", service.token))
                    .body(Body::from(body.to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            resp.status(),
            status,
            "scope={scope} same_tenant={}",
            owner == tenant
        );
        let data: Value =
            serde_json::from_slice(&to_bytes(resp.into_body(), 1 << 20).await.unwrap()).unwrap();
        if status == StatusCode::OK {
            let rows = data["sessions"].as_array().unwrap();
            assert_eq!(rows.len(), 2);
            for (key, id) in pairs {
                assert!(rows.iter().any(
                    |row| row["key_id"] == key.to_string() && row["session_id"] == id.as_str()
                ));
            }
        } else {
            assert!(data.get("sessions").is_none());
        }
    }
    eprintln!(
        "SUMMARY_AUTH missing_scope=403 wrong_tenant=403 authorized=200 exact_pairs=2 page_tail=101"
    );
}
