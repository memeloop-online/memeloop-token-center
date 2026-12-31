use super::*;
use serde_json::json;
use uuid::Uuid;

mod delivery_lease;

fn batchable_snapshot(revision: i64, payload_bytes: usize) -> HistorySnapshot {
    let id = Uuid::from_u128(revision as u128);
    HistorySnapshot {
        identity: HistoryIdentity {
            source: "native".into(),
            tenant_id: Uuid::from_u128(1),
            key_id: Uuid::from_u128(2),
            request_id: id,
            created_at: revision,
        },
        revision,
        filter_cost_micros: None,
        payload: Some(json!({
            "model": "test",
            "billing": {"cost": "0", "currency": "USD"},
            "body": "x".repeat(payload_bytes),
        })),
        statistics: None,
        read_model: json!({"fact": {}, "archive": {"view": null}}),
    }
}

#[test]
fn append_preparation_bounds_requests_and_deduplicates_exact_rows() {
    let snapshots = (1..=8)
        .map(|revision| batchable_snapshot(revision, 250_000))
        .collect::<Vec<_>>();
    let batches = ClickHouse::prepare_append(&snapshots).unwrap();
    assert!(batches.len() > 1);
    assert_eq!(
        batches
            .iter()
            .map(|batch| batch.snapshot_indices.len())
            .sum::<usize>(),
        snapshots.len()
    );
    assert!(
        batches
            .iter()
            .all(|batch| batch.body.len() <= clickhouse::APPEND_BATCH_TARGET_BYTES)
    );
    assert_eq!(
        batches
            .iter()
            .map(|batch| batch.body.lines().count())
            .sum::<usize>(),
        snapshots.len()
    );

    let duplicate =
        ClickHouse::prepare_append(&[snapshots[0].clone(), snapshots[0].clone()]).unwrap();
    assert_eq!(duplicate.len(), 1);
    assert_eq!(duplicate[0].snapshot_indices, vec![0, 1]);
    assert_eq!(duplicate[0].body.lines().count(), 1);

    let mut conflicting = snapshots[0].clone();
    conflicting.payload.as_mut().unwrap()["body"] = json!("different");
    assert!(matches!(
        ClickHouse::prepare_append(&[snapshots[0].clone(), conflicting]),
        Err(HistoryError::Mismatch)
    ));
}

#[tokio::test]
async fn thread_usage_splits_only_at_the_encoded_http_limit() {
    use axum::http::{StatusCode, Uri};
    use std::sync::{Arc, Mutex};

    let calls = Arc::new(Mutex::new(Vec::new()));
    let received = calls.clone();
    let key = Uuid::now_v7();
    let tenant = Uuid::now_v7();
    let router =
        axum::Router::new().route(
            "/",
            axum::routing::post(move |uri: Uri, body: String| {
                let received = received.clone();
                async move {
                    assert!(body.contains("FINAL PREWHERE"));
                    let ids = url::form_urlencoded::parse(uri.query().unwrap().as_bytes())
                        .find_map(|(_, value)| serde_json::from_str::<Vec<Uuid>>(&value).ok())
                        .unwrap();
                    let first = ids[0];
                    let mut log = received.lock().unwrap();
                    log.push((uri.to_string().len(), ids));
                    if log.len() == 6 {
                        return (StatusCode::SERVICE_UNAVAILABLE, String::new());
                    }
                    (StatusCode::OK, json!({
                "explicit_session_id":first,"key_id":key,"clusters":1,"observed_requests":1,
                "requests":1,"failed_unknown_requests":"0","last_activity_at":1,"input_tokens":1,"output_tokens":0,
                "cached_input_tokens":0,"cache_write_tokens":0
            }).to_string())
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
    let ids = (1..=2_000).map(Uuid::from_u128).collect::<Vec<_>>();
    let strings = ids.iter().map(ToString::to_string).collect::<Vec<_>>();
    let threads = strings.iter().collect::<Vec<_>>();
    for (size, expected) in [(1, 1), (1000, 1), (2000, 2)] {
        let rows = client
            .thread_usage(tenant, Some(key), &threads[..size])
            .await
            .unwrap();
        assert_eq!(rows.len(), expected);
    }
    assert!(matches!(
        client.thread_usage(tenant, Some(key), &threads).await,
        Err(HistoryError::Rejected { status: 503, .. })
    ));
    server.abort();
    let log = calls.lock().unwrap();
    assert_eq!(log.len(), 6);
    assert!(
        log.iter()
            .all(|(len, _)| endpoint.len() + len < u16::MAX as usize)
    );
    assert_eq!(log[0].1, ids[..1]);
    assert_eq!(log[1].1, ids[..1000]);
    assert!(log[2].1.iter().chain(&log[3].1).eq(ids.iter()));
}

#[tokio::test]
async fn maintenance_retries_only_the_overloaded_read() {
    use axum::http::StatusCode;
    use std::sync::{Arc, Mutex};

    let calls = Arc::new(Mutex::new(Vec::new()));
    let received = calls.clone();
    let router = axum::Router::new().route(
        "/",
        axum::routing::post(move |body: String| {
            let mut log = received.lock().unwrap();
            log.push(body);
            let nth = log.len();
            async move {
                match nth {
                    2 => (StatusCode::OK, [("X-ClickHouse-Exception-Code", "0")]),
                    3 => (
                        StatusCode::FORBIDDEN,
                        [("X-ClickHouse-Exception-Code", "497")],
                    ),
                    _ => (
                        StatusCode::SERVICE_UNAVAILABLE,
                        [("X-ClickHouse-Exception-Code", "745")],
                    ),
                }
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
    let identity = HistoryIdentity {
        source: "native".into(),
        request_id: Uuid::now_v7(),
        tenant_id: Uuid::now_v7(),
        key_id: Uuid::now_v7(),
        created_at: 42,
    };
    assert!(client.baseline_snapshot(&identity).await.unwrap().is_none());
    assert!(matches!(
        client.target_identity().await,
        Err(HistoryError::Rejected {
            code: Some(497),
            ..
        })
    ));
    assert!(matches!(
        client.target_identity().await,
        Err(HistoryError::Rejected {
            code: Some(745),
            ..
        })
    ));
    assert!(
        client
            .rows::<serde_json::Value>(query::BoundQuery::new("SELECT 1"))
            .await
            .is_err()
    );
    assert!(client.initialize().await.is_err());
    server.abort();
    let log = calls.lock().unwrap();
    assert_eq!(log.len(), 9);
    assert!(log[0].contains("FINAL PREWHERE"));
    assert_eq!(log[0], log[1]);
    assert!(log[2..7].iter().all(|sql| sql.contains("system.tables")));
    assert_eq!(log[7], "SELECT 1");
    assert_eq!(log[8], SCHEMA);
}

#[test]
fn history_integer_decoding_preserves_precision_and_nulls() {
    let mut row = json!({
        "day_bucket": "-9223372036854775808", "outcome": "001",
        "requests": "18446744073709551615", "input_tokens": 9007199254740993_i64,
        "input_known_requests": 1, "output_tokens": null, "output_known_requests": "0",
        "cost_known_requests": 0, "cost_micros": "9223372036854775807"
    });
    let bucket: DailyBucket = serde_json::from_value(row.clone()).unwrap();
    assert_eq!(bucket.day_bucket, i64::MIN);
    assert_eq!(bucket.outcome, "001");
    assert_eq!(bucket.requests, u64::MAX);
    assert_eq!(bucket.input_tokens, Some(9007199254740993));
    assert_eq!(bucket.output_tokens, None);
    assert_eq!(bucket.cost_micros, Some(i64::MAX));
    for invalid in ["9223372036854775808", "1.5", ""] {
        row["cost_micros"] = json!(invalid);
        assert!(serde_json::from_value::<DailyBucket>(row.clone()).is_err());
    }
}

#[tokio::test]
#[ignore = "CI supplies an isolated ClickHouse service"]
async fn request_history_real_services_acceptance_readonly_reader() {
    let endpoint = std::env::var("MTC_TEST_CLICKHOUSE_URL").unwrap();
    let http = reqwest::Client::new();
    let client = |user: String| {
        ClickHouse::new(
            http.clone(),
            &endpoint,
            "default".into(),
            user,
            String::new(),
        )
        .unwrap()
    };
    let writer = client("default".into());
    writer.initialize().await.unwrap();
    let user = format!("history_reader_{}", Uuid::new_v4().simple());
    let admin = |sql: String| async {
        http.post(&endpoint)
            .body(sql)
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap();
    };
    admin(format!(
        "CREATE USER {user} SETTINGS readonly = 1, optimize_move_to_prewhere_if_final = 1"
    ))
    .await;
    admin(format!(
        "GRANT SELECT ON default.request_history_v1 TO {user}"
    ))
    .await;
    let reader = client(user.clone());
    assert_eq!(
        reader.target_identity().await.unwrap(),
        writer.target_identity().await.unwrap()
    );
    let mut snapshot = HistorySnapshot {
        identity: HistoryIdentity {
            source: "native".into(),
            tenant_id: Uuid::new_v4(),
            key_id: Uuid::new_v4(),
            request_id: Uuid::new_v4(),
            created_at: 1,
        },
        revision: 1,
        payload: Some(json!({"input_tokens": 9007199254740993_i64})),
        read_model: serde_json::Value::Null,
        statistics: None,
        filter_cost_micros: None,
    };
    let query = HistoryQuery {
        scope: HistoryScope::Tenant(snapshot.identity.tenant_id),
        from_created_at: None,
        to_created_at: None,
        cursor: None,
        limit: 1,
        predicates: vec![],
    };
    writer
        .append(std::slice::from_ref(&snapshot))
        .await
        .unwrap();
    let daily = reader.daily(&query).await.unwrap();
    assert_eq!(daily.len(), 1);
    assert_eq!(daily[0].input_tokens, Some(9007199254740993));
    assert_eq!(daily[0].output_tokens, None);
    snapshot.revision += 1;
    snapshot.payload = None;
    writer
        .append(std::slice::from_ref(&snapshot))
        .await
        .unwrap();
    assert!(reader.daily(&query).await.unwrap().is_empty());
    assert_eq!(
        reader
            .baseline_snapshot(&snapshot.identity)
            .await
            .unwrap()
            .unwrap()
            .revision,
        2
    );
    // A terminal-only revision already carries a fact. A later receipt can
    // also be visible before its nonzero replacement fact is projected.
    let thread = Uuid::new_v4().to_string();
    let cluster = Uuid::new_v4();
    snapshot.identity.request_id = Uuid::new_v4();
    for (revision, state, completed, input, projected, count, failed_unknown) in [
        (1, "unknown", None, 0, 0, 0, 0), // legacy: no exact reason
        (2, "unknown", None, 0, 0, 0, 1),
        (3, "pending", None, 0, 0, 0, 0),
        (4, "applied", Some(2), 5, 0, 0, 0),
        (5, "applied", Some(2), 5, 5, 1, 0),
        (6, "applied", Some(2), 0, 0, 1, 0),
    ] {
        snapshot.revision = revision;
        snapshot.payload = Some(json!({
            "session_context":{"session_id":cluster}, "input_tokens":input,
            "status_code":429, "completed_at":completed, "operational_terminal":{"financial_state":state},
        }));
        snapshot.read_model = json!({
            "structure":{"session_id":thread},
            "execution":{"source":"declared","labels":{"mtc_session_identity_source":"body:thread_id"}},
            "fact":{"settled_fact":true, "input_tokens":projected, "output_tokens":0, "cost_micros":0}
        });
        if revision > 1 {
            // Even a stale marker must not override the latest settlement.
            snapshot.read_model["failed_unknown"] = json!(true);
        }
        writer
            .append(std::slice::from_ref(&snapshot))
            .await
            .unwrap();
        let rows = reader
            .thread_usage(
                snapshot.identity.tenant_id,
                Some(snapshot.identity.key_id),
                &[&thread],
            )
            .await
            .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].observed_requests, 1);
        assert_eq!(rows[0].failed_unknown_requests, failed_unknown);
        assert_eq!(rows[0].requests, count);
        assert_eq!(rows[0].input_tokens, projected);
        assert_eq!(rows[0].last_activity_at, (count == 1).then_some(1));
    }
    // A later revision can invalidate the original thread provenance. It
    // must win before filtering, even when the explicit ID remains identical.
    snapshot.revision += 1;
    snapshot.read_model["execution"]["labels"]["mtc_session_identity_source"] =
        json!("body:prompt_cache_key");
    writer
        .append(std::slice::from_ref(&snapshot))
        .await
        .unwrap();
    assert!(
        reader
            .thread_usage(
                snapshot.identity.tenant_id,
                Some(snapshot.identity.key_id),
                &[&thread]
            )
            .await
            .unwrap()
            .is_empty()
    );
    admin(format!("DROP USER {user}")).await;
}

#[test]
fn legacy_list_restores_only_the_scoped_declared_thread() {
    let mut snapshot = batchable_snapshot(3, 0);
    let tenant = HistoryScope::Tenant(snapshot.identity.tenant_id);
    let key = HistoryScope::Key {
        tenant_id: snapshot.identity.tenant_id,
        key_id: snapshot.identity.key_id,
    };
    let thread = Uuid::new_v4();
    snapshot.payload = Some(json!({
        "request_id": snapshot.identity.request_id, "created_at": snapshot.identity.created_at,
        "credential_identity": {"key_id": snapshot.identity.key_id},
        "session_context": {"association":"confirmed", "session_id":Uuid::new_v4(), "semantics_source":"declared"}
    }));
    snapshot.read_model = json!({
        "structure":{"source":"client_protocol","session_id":thread},
        "execution":{"source":"declared","labels":{"mtc_session_identity_source":"header:thread-id","mtc_client_session_id":"private"}},
    });
    let row = snapshot.clone().into_list_payload(&tenant).unwrap();
    let own = snapshot.clone().into_list_payload(&key).unwrap();
    assert_eq!(row["session_context"], own["session_context"]);
    assert_eq!(
        row["session_context"]["captured"]["thread_id"],
        thread.to_string()
    );
    assert_eq!(
        row["session_context"]["captured"]["source"],
        "header:thread-id"
    );
    assert!(!row.to_string().contains("private"));
    assert!(row["credential_identity"].is_object());
    assert!(own["credential_identity"].is_null());

    for (path, value) in [
        ("/request_id", json!(Uuid::new_v4())),
        ("/created_at", json!(4)),
        ("/credential_identity/key_id", json!(Uuid::new_v4())),
        ("/session_context/association", json!("unlinked")),
    ] {
        let mut other = snapshot.clone();
        *other.payload.as_mut().unwrap().pointer_mut(path).unwrap() = value;
        assert_eq!(other.clone().into_list_payload(&tenant), other.payload);
    }
    let mut captured = snapshot.clone();
    captured.payload.as_mut().unwrap()["session_context"]["captured"] =
        json!({"source":"compatibility_session_header"});
    assert_eq!(
        captured.clone().into_list_payload(&tenant),
        captured.payload
    );
    snapshot.read_model["execution"]["labels"]["mtc_session_identity_source"] =
        json!("body:prompt_cache_key");
    assert_eq!(
        snapshot.clone().into_list_payload(&tenant),
        snapshot.payload
    );
}

#[test]
fn client_session_filter_reads_request_metadata_and_keeps_tenant_scope() {
    let tenant_id = Uuid::new_v4();
    let query = HistoryQuery {
        scope: HistoryScope::Tenant(tenant_id),
        from_created_at: Some(1),
        to_created_at: Some(100),
        cursor: None,
        limit: 10,
        predicates: vec![HistoryPredicate {
            dimension: Dimension::ClientSessionId,
            comparison: Comparison::Equals,
            value: PredicateValue::Text("client-thread' OR 1=1".into()),
        }],
    };
    let sql = query.list_sql().unwrap();
    assert!(sql.sql.contains("FINAL PREWHERE tenant_id"));
    assert!(
        sql.sql
            .contains("JSONExtractString(snapshot, 'read_model', 'structure', 'session_id')")
    );
    assert!(!sql.sql.contains("OR 1=1"));
    assert!(
        sql.parameters
            .iter()
            .any(|(_, value)| value == "client-thread' OR 1=1")
    );
}

#[test]
fn latest_state_filters_follow_version_replacement_and_bind_values() {
    let query = HistoryQuery {
        scope: HistoryScope::Key {
            tenant_id: Uuid::new_v4(),
            key_id: Uuid::new_v4(),
        },
        from_created_at: Some(1),
        to_created_at: Some(i64::MAX),
        cursor: None,
        limit: 500,
        predicates: vec![HistoryPredicate {
            dimension: Dimension::Model,
            comparison: Comparison::Equals,
            value: PredicateValue::Text("x' OR 1=1".into()),
        }],
    };
    let sql = query.list_sql().unwrap();
    assert!(sql.sql.contains("FINAL PREWHERE tenant_id"));
    assert!(sql.sql.contains("AND source != 'event') WHERE deleted = 0"));
    assert!(!query.latest().unwrap().sql.contains("source != 'event'"));
    assert!(sql.sql.contains(") WHERE deleted = 0 AND (model ="));
    assert!(!sql.sql.contains("OR 1=1"));
    assert!(sql.parameters.iter().any(|(_, value)| value == "x' OR 1=1"));
    assert!(query.daily_sql().is_ok());
}

#[test]
fn financial_unknown_and_operational_failure_remain_independent() {
    let snapshot = HistorySnapshot {
        identity: HistoryIdentity {
            tenant_id: Uuid::new_v4(),
            key_id: Uuid::new_v4(),
            request_id: Uuid::new_v4(),
            created_at: 1,
            source: "native".into(),
        },
        revision: 1,
        filter_cost_micros: None,
        payload: Some(json!({"lifecycle_state": "failed", "status_code": 200,
            "operational_terminal": {"financial_state": "unknown"}})),
        statistics: None,
        read_model: serde_json::Value::Null,
    };
    let row = snapshot.row().unwrap();
    assert_eq!(row["outcome"], "failed");
    assert_eq!(row["settlement_state"], "unknown");
    assert!(row["cost_micros"].is_null());
    assert!(row["input_tokens"].is_null());
}

#[test]
fn session_association_uses_identity_nullness_with_equal_and_not_equal() {
    for (value, comparison, suffix) in [
        ("unlinked", Comparison::Equals, "IS NULL"),
        ("confirmed", Comparison::Equals, "IS NOT NULL"),
        ("unlinked", Comparison::NotEquals, "IS NOT NULL"),
        ("confirmed", Comparison::NotEquals, "IS NULL"),
    ] {
        let query = HistoryQuery {
            scope: HistoryScope::GlobalOperator,
            from_created_at: None,
            to_created_at: None,
            cursor: None,
            limit: 1,
            predicates: vec![HistoryPredicate {
                dimension: Dimension::SessionAssociation,
                comparison,
                value: PredicateValue::Text(value.into()),
            }],
        };
        let sql = query.latest().unwrap();
        assert!(sql.sql.ends_with(&format!("AND session_id {suffix}")));
        assert!(!sql.sql.contains("session_name"));
    }
}

#[tokio::test]
async fn history_scan_uses_lookahead_without_an_empty_tail_request() {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    let row = |revision| {
        let mut snapshot = batchable_snapshot(revision, 0);
        snapshot.statistics = Some(HistoryStatistics {
            status: "success".into(),
            input_tokens: revision,
            output_tokens: 1,
            cache_known_read_tokens: None,
            cache_known_input_tokens: None,
            cost_micros: Some(revision),
            currency: Some("USD".into()),
        });
        json!({
            "snapshot": serde_json::to_string(&snapshot).unwrap(),
            "snapshot_hash": canonical_hash(&snapshot).unwrap(),
        })
        .to_string()
    };
    let pages = [
        [row(3), row(2), row(1)].join("\n"),
        row(1),
        [row(2), row(1)].join("\n"),
        [row(4), row(3), row(2)].join("\n"),
        [row(2), row(1)].join("\n"),
    ];
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = calls.clone();
    let router = axum::Router::new().route(
        "/",
        axum::routing::post(move || {
            let index = counter.fetch_add(1, Ordering::SeqCst);
            let body = pages.get(index).cloned().unwrap_or_default();
            async move { body }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });
    let client = ClickHouse::new(
        reqwest::Client::new(),
        &format!("http://{address}"),
        "fixture".into(),
        "default".into(),
        String::new(),
    )
    .unwrap();
    let query = HistoryQuery {
        scope: HistoryScope::Key {
            tenant_id: Uuid::from_u128(1),
            key_id: Uuid::from_u128(2),
        },
        from_created_at: None,
        to_created_at: None,
        cursor: None,
        limit: 2,
        predicates: vec![],
    };
    for (statistics, expected, requests) in [(false, vec![3, 2, 1], 2), (true, vec![2, 1], 3)] {
        let mut seen = Vec::new();
        client
            .scan_mode(query.clone(), statistics, |snapshot| {
                seen.push(snapshot.revision);
                Ok(())
            })
            .await
            .unwrap();
        assert_eq!(seen, expected);
        assert_eq!(calls.load(Ordering::SeqCst), requests);
    }
    // The lookahead row (2) reappears on the last, exactly full page.
    let stats = client.statistics(&query).await.unwrap().summary;
    assert_eq!(stats.total_requests, 4);
    assert_eq!((stats.input_tokens, stats.output_tokens), (10, 4));
    assert_eq!(stats.total_cost.as_deref(), Some("0.00001"));
    assert_eq!(calls.load(Ordering::SeqCst), 5);
    server.abort();
}

#[tokio::test]
async fn baseline_page_reads_use_two_http_calls_and_validate_identity_hash() {
    use std::sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    };
    fn stored(physical: &HistorySnapshot, payload: &HistorySnapshot) -> serde_json::Value {
        json!({"tenant_id":physical.identity.tenant_id,"key_id":physical.identity.key_id,
            "request_id":physical.identity.request_id,"source":physical.identity.source,
            "physical_created_at":physical.identity.created_at.to_string(),
            "snapshot":serde_json::to_string(payload).unwrap(),"snapshot_hash":canonical_hash(payload).unwrap()})
    }
    let rows = (0..64)
        .map(|_| HistorySnapshot {
            identity: HistoryIdentity {
                source: "event".into(),
                request_id: Uuid::now_v7(),
                tenant_id: Uuid::now_v7(),
                key_id: Uuid::now_v7(),
                created_at: 42,
            },
            revision: 7,
            payload: None,
            read_model: serde_json::Value::Null,
            statistics: None,
            filter_cost_micros: None,
        })
        .collect::<Vec<_>>();
    let encoded = rows
        .iter()
        .map(|row| stored(row, row).to_string())
        .collect::<Vec<_>>()
        .join("\n");
    let reply = Arc::new(Mutex::new(encoded));
    let calls = Arc::new(AtomicUsize::new(0));
    let handler_reply = reply.clone();
    let handler_calls = calls.clone();
    let router = axum::Router::new().route(
        "/",
        axum::routing::post(move || {
            let body = handler_reply.lock().unwrap().clone();
            handler_calls.fetch_add(1, Ordering::SeqCst);
            async move { body }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });
    let client = ClickHouse::new(
        reqwest::Client::new(),
        &format!("http://{address}"),
        "fixture".into(),
        "default".into(),
        String::new(),
    )
    .unwrap();
    let ids = rows
        .iter()
        .map(|row| row.identity.clone())
        .collect::<Vec<_>>();
    for _ in 0..2 {
        let actual = client.baseline_snapshots(&ids).await.unwrap();
        assert_eq!(actual.len(), 64);
        for (expected, actual) in rows.iter().zip(actual) {
            assert_eq!(
                canonical_hash(expected).unwrap(),
                canonical_hash(&actual.unwrap()).unwrap()
            );
        }
    }
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    let one = stored(&rows[0], &rows[0]).to_string();
    *reply.lock().unwrap() = format!("{one}\n{one}");
    assert!(client.baseline_snapshots(&ids).await.is_err());
    *reply.lock().unwrap() = one;
    assert!(client.baseline_snapshots(&ids[1..]).await.is_err());
    assert!(
        client
            .read_retirement_statistics(&ids[0], 7, &canonical_hash(&rows[0]).unwrap())
            .await
            .unwrap()
            .is_none()
    );
    let mut native = rows[0].clone();
    native.identity.source = "native".into();
    native.statistics = Some(HistoryStatistics {
        status: "success".into(),
        input_tokens: 3,
        output_tokens: 2,
        cache_known_read_tokens: None,
        cache_known_input_tokens: None,
        cost_micros: Some(5),
        currency: Some("USD".into()),
    });
    *reply.lock().unwrap() = stored(&native, &native).to_string();
    let hash = canonical_hash(&native).unwrap();
    assert!(
        client
            .read_retirement_statistics(&native.identity, 6, &hash)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        client
            .read_retirement_statistics(&native.identity, 7, &hash)
            .await
            .unwrap()
            .is_some()
    );
    let mut bad = stored(&rows[0], &rows[0]);
    bad["snapshot_hash"] = json!("bad");
    *reply.lock().unwrap() = bad.to_string();
    assert!(client.baseline_snapshots(&ids).await.is_err());
    *reply.lock().unwrap() = format!(
        "{}\n{}",
        stored(&rows[0], &rows[1]),
        stored(&rows[1], &rows[0])
    );
    assert!(client.baseline_snapshots(&ids).await.is_err());
    server.abort();
}
