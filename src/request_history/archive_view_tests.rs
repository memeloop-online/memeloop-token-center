use super::*;
use serde_json::{Value, json};
use uuid::Uuid;

fn native(revision: i64) -> HistorySnapshot {
    let id = Uuid::from_u128(revision as u128);
    let payload = json!({
        "id": id,
        "model": "test",
        "protocol": "openai",
        "status_code": 200,
        "duration_ms": revision,
        "input_tokens": revision,
        "output_tokens": 7,
        "billing": {"cost": "0.000012", "currency": "USD"},
        "session_context": {"session_id": id},
        "future_fields": {"revision": revision, "empty": null},
    });
    HistorySnapshot {
        identity: HistoryIdentity {
            tenant_id: Uuid::from_u128(1),
            key_id: Uuid::from_u128(2),
            request_id: id,
            source: "native".into(),
            created_at: revision,
        },
        revision,
        filter_cost_micros: Some(12),
        read_model: json!({
            "archive": {
                "view": payload,
                "request_object": format!("request/{id}"),
            },
            "native_original": {"unknown": [null, 0, "v1"]},
        }),
        payload: Some(payload),
        statistics: None,
    }
}

#[test]
fn compact_row_preserves_exact_logical_snapshot_and_receipt() {
    let snapshot = native(41);
    let legacy = snapshot.row().unwrap();
    let compact = snapshot.storage_row(true).unwrap();
    let expected = canonical_hash(&snapshot).unwrap();

    assert_eq!(
        legacy["snapshot"],
        serde_json::to_string(&snapshot).unwrap()
    );
    assert!(
        compact["snapshot"].as_str().unwrap().len() < legacy["snapshot"].as_str().unwrap().len()
    );
    for row in [&legacy, &compact] {
        assert_eq!(row["snapshot_hash"], expected);
        let restored =
            HistorySnapshot::from_clickhouse(row["snapshot"].as_str().unwrap(), &expected).unwrap();
        assert_eq!(restored.row().unwrap(), legacy);
    }

    let encoded = compact["snapshot"].as_str().unwrap();
    for path in [
        "/payload/model",
        "/read_model/archive/request_object",
        "/read_model/archive/view",
        "/identity/source",
        "/payload",
    ] {
        let mut corrupt: Value = serde_json::from_str(encoded).unwrap();
        *corrupt.pointer_mut(path).unwrap() = Value::Null;
        assert!(HistorySnapshot::from_clickhouse(&corrupt.to_string(), &expected).is_err());
    }
}

#[test]
fn compact_row_requires_byte_identical_archive_view_and_native_source() {
    let snapshot = native(41);
    let legacy = snapshot.row().unwrap();

    let mut different = snapshot.clone();
    different.read_model["archive"]["view"]["future_fields"]["revision"] = json!(42);
    let mut tombstone = snapshot.clone();
    tombstone.payload = None;
    let mut event = snapshot;
    event.identity.source = "event".into();
    let mut signed_zero = native(42);
    signed_zero.payload.as_mut().unwrap()["metric"] = json!(0.0);
    signed_zero.read_model["archive"]["view"]["metric"] = json!(-0.0);

    for original in [different, tombstone, event, signed_zero] {
        assert_eq!(original.storage_row(true).unwrap(), original.row().unwrap());
    }
    assert_eq!(
        legacy["snapshot"],
        serde_json::to_string(&snapshot).unwrap()
    );
}

#[tokio::test]
async fn append_writes_one_compact_row_for_duplicate_identity_and_hash() {
    use axum::http::StatusCode;
    use std::sync::{Arc, Mutex};

    let received = Arc::new(Mutex::new(Vec::new()));
    let calls = Arc::new(Mutex::new(Vec::new()));
    let handler_received = received.clone();
    let handler_calls = calls.clone();
    let router = axum::Router::new().route(
        "/",
        axum::routing::post(move |body: String| {
            handler_received.lock().unwrap().push(body);
            handler_calls.lock().unwrap().push(());
            async move { (StatusCode::OK, [("X-ClickHouse-Exception-Code", "0")]) }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let client = ClickHouse::new(
        reqwest::Client::new(),
        &endpoint,
        "fixture".into(),
        "default".into(),
        String::new(),
    )
    .unwrap();
    let snapshot = native(51);
    client
        .append(&[snapshot.clone(), snapshot.clone()])
        .await
        .unwrap();
    server.abort();

    assert_eq!(calls.lock().unwrap().len(), 1);
    let body = received.lock().unwrap().pop().unwrap();
    let lines = body.lines().collect::<Vec<_>>();
    assert_eq!(lines.len(), 1);
    let row: Value = serde_json::from_str(lines[0]).unwrap();
    assert_eq!(row["snapshot_hash"], canonical_hash(&snapshot).unwrap());
    assert!(
        row["snapshot"]
            .as_str()
            .unwrap()
            .contains("@mtc:payload:v1")
    );
    let restored = HistorySnapshot::from_clickhouse(
        row["snapshot"].as_str().unwrap(),
        row["snapshot_hash"].as_str().unwrap(),
    )
    .unwrap();
    assert_eq!(restored.row().unwrap(), snapshot.row().unwrap());
}

#[tokio::test]
async fn append_rejects_conflicting_duplicate_identity_before_writing() {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    let calls = Arc::new(AtomicUsize::new(0));
    let handler_calls = calls.clone();
    let router = axum::Router::new().route(
        "/",
        axum::routing::post(move || {
            handler_calls.fetch_add(1, Ordering::SeqCst);
            async { axum::http::StatusCode::OK }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let client = ClickHouse::new(
        reqwest::Client::new(),
        &endpoint,
        "fixture".into(),
        "default".into(),
        String::new(),
    )
    .unwrap();
    let first = native(61);
    let mut second = first.clone();
    second.payload.as_mut().unwrap()["future_fields"]["changed"] = json!(true);
    assert!(matches!(
        client.append(&[first, second]).await,
        Err(HistoryError::Mismatch)
    ));
    server.abort();
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
#[ignore = "Requires the isolated CI ClickHouse service"]
async fn request_history_real_services_acceptance_archive_view_mixed_rows() {
    let endpoint = std::env::var("MTC_TEST_CLICKHOUSE_URL").unwrap();
    let database = format!("mixed_history_{}", Uuid::new_v4().simple());
    let http = reqwest::Client::new();
    let execute = |statement: String| http.post(&endpoint).body(statement).send();
    execute(format!("CREATE DATABASE {database}"))
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    let client = ClickHouse::new(
        http.clone(),
        &endpoint,
        database.clone(),
        "default".into(),
        String::new(),
    )
    .unwrap();
    client.initialize().await.unwrap();
    let legacy = native(1);
    let compact = native(2);
    execute(format!(
        "INSERT INTO {database}.request_history_v1 FORMAT JSONEachRow\n{}\n{}",
        legacy.row().unwrap(),
        compact.storage_row(true).unwrap(),
    ))
    .await
    .unwrap()
    .error_for_status()
    .unwrap();
    let rows = client
        .baseline_snapshots(&[legacy.identity.clone(), compact.identity.clone()])
        .await
        .unwrap();
    execute(format!("DROP DATABASE {database}"))
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    assert_eq!(rows.len(), 2);
    for (actual, expected) in rows.into_iter().zip([legacy, compact]) {
        assert_eq!(actual.unwrap().row().unwrap(), expected.row().unwrap());
    }
}

#[tokio::test]
#[ignore = "Requires the isolated CI ClickHouse service"]
async fn request_history_real_services_acceptance_archive_view_lz4() {
    let endpoint = std::env::var("MTC_TEST_CLICKHOUSE_URL").unwrap();
    let table = format!("history_wire_{}", Uuid::new_v4().simple());
    let http = reqwest::Client::new();
    let execute = |statement: String| http.post(&endpoint).body(statement).send();
    // Small compact parts can share one file and report zero per-column bytes.
    // Force separate streams so both codecs see the same single insert.
    execute(format!("CREATE TABLE {table} (legacy String CODEC(LZ4), compact String CODEC(LZ4)) ENGINE=MergeTree ORDER BY tuple() SETTINGS min_bytes_for_wide_part=0, min_rows_for_wide_part=0"))
        .await.unwrap().error_for_status().unwrap();
    let mut body = format!("INSERT INTO {table} FORMAT JSONEachRow\n");
    for revision in 1..=2048 {
        let snapshot = native(revision);
        let legacy = snapshot.row().unwrap();
        let compact = snapshot.storage_row(true).unwrap();
        body.push_str(
            &json!({"legacy": legacy["snapshot"], "compact": compact["snapshot"]}).to_string(),
        );
        body.push('\n');
    }
    execute(body).await.unwrap().error_for_status().unwrap();
    let sizes = execute(format!("SELECT name, data_uncompressed_bytes, data_compressed_bytes, marks_bytes FROM system.columns WHERE database=currentDatabase() AND table='{table}' ORDER BY name FORMAT TSV"))
        .await.unwrap().error_for_status().unwrap().text().await.unwrap();
    execute(format!("DROP TABLE {table}"))
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    eprintln!("Synthetic snapshot bytes (raw, LZ4, marks):\n{sizes}");
    let bytes: Vec<Vec<u64>> = sizes
        .lines()
        .map(|line| {
            line.split('\t')
                .skip(1)
                .map(|number| number.parse().unwrap())
                .collect()
        })
        .collect();
    assert_eq!(bytes.len(), 2);
    assert!(bytes[0][0] < bytes[1][0]);
    assert!(bytes.iter().all(|row| row[1] > 0));
}
