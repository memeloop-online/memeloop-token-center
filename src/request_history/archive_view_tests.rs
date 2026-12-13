use super::*;
use serde_json::{Value, json};
use uuid::Uuid;

fn native(revision: i64) -> HistorySnapshot {
    let id = Uuid::from_u128(revision as u128);
    let payload = json!({
        "id": id, "model":"test", "protocol":"openai", "status_code":200,
        "duration_ms":revision, "input_tokens":revision, "output_tokens":7,
        "billing":{"cost":"0.000012","currency":"USD"},
        "session_context":{"session_id":id},
        "future_fields":{"revision":revision,"empty":null},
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
        read_model: json!({"archive":{"view":payload,"request_object":format!("request/{id}")},
            "native_original":{"unknown":[null,0,"v1"]}}),
        payload: Some(payload),
        statistics: None,
    }
}

#[test]
fn legacy_and_reference_rows_have_the_same_logical_receipt() {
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
    // A non-identical archive, a tombstone or another source never gets a reference.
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
    let reference = native(2);
    client.append(std::slice::from_ref(&legacy)).await.unwrap();
    execute(format!(
        "INSERT INTO {database}.request_history_v1 FORMAT JSONEachRow\n{}\n",
        reference.storage_row(true).unwrap()
    ))
    .await
    .unwrap()
    .error_for_status()
    .unwrap();
    let rows = client
        .baseline_snapshots(&[legacy.identity.clone(), reference.identity.clone()])
        .await
        .unwrap();
    execute(format!("DROP DATABASE {database}"))
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    assert_eq!(rows.len(), 2);
    for (row, expected) in rows.into_iter().zip([legacy, reference]) {
        assert_eq!(row.unwrap().row().unwrap(), expected.row().unwrap());
    }
}

#[tokio::test]
#[ignore = "Requires the isolated CI ClickHouse service"]
async fn request_history_real_services_acceptance_archive_view_lz4() {
    let endpoint = std::env::var("MTC_TEST_CLICKHOUSE_URL").unwrap();
    let table = format!("history_wire_{}", Uuid::new_v4().simple());
    let http = reqwest::Client::new();
    let execute = |statement: String| http.post(&endpoint).body(statement).send();
    // Small compact parts share one file and report zero per-column bytes.
    // Force separate streams so both codecs see the same single insert.
    execute(format!("CREATE TABLE {table} (legacy String CODEC(LZ4), compact String CODEC(LZ4)) ENGINE=MergeTree ORDER BY tuple() SETTINGS min_bytes_for_wide_part=0, min_rows_for_wide_part=0"))
        .await.unwrap().error_for_status().unwrap();
    let mut body = format!("INSERT INTO {table} FORMAT JSONEachRow\n");
    for revision in 1..=2048 {
        let snapshot = native(revision);
        let legacy = snapshot.row().unwrap();
        let compact = snapshot.storage_row(true).unwrap();
        body.push_str(
            &json!({"legacy":legacy["snapshot"], "compact":compact["snapshot"]}).to_string(),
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
    eprintln!("Synthetic archive view bytes (raw, LZ4, marks):\n{sizes}");
    let bytes: Vec<Vec<u64>> = sizes
        .lines()
        .map(|line| {
            line.split('\t')
                .skip(1)
                .map(|n| n.parse().unwrap())
                .collect()
        })
        .collect();
    assert_eq!(bytes.len(), 2);
    assert!(bytes[0][0] < bytes[1][0]);
    assert!(bytes.iter().all(|row| row[1] > 0));
}
