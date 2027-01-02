use super::*;

const TABLES: [&str; 3] = [
    "session_usage_totals",
    "session_usage_hourly",
    "session_usage_daily",
];

async fn snapshot(tx: &mut Transaction<'_, Any>, physical: bool) -> Vec<String> {
    let mut rows = Vec::new();
    for table in TABLES {
        let query = if physical {
            format!("SELECT ctid::text FROM {table} WHERE currency='EUR' ORDER BY ctid")
        } else {
            format!("SELECT to_jsonb(r)::text FROM {table} r ORDER BY to_jsonb(r)")
        };
        let values: Vec<String> = sqlx::query_scalar(sqlx::AssertSqlSafe(query))
            .fetch_all(&mut **tx)
            .await
            .unwrap();
        assert!(!values.is_empty(), "{table}");
        rows.extend(values);
    }
    rows
}

#[tokio::test]
async fn postgres_linked_merge_matches_rebuild_without_rewriting_unchanged_buckets() {
    let Ok(url) = std::env::var("MTC_TEST_POSTGRES_URL") else {
        return;
    };
    let fixture = crate::db::test_support::PostgresTestDatabase::create(&url).await;
    let db = Database::connect(fixture.url()).await.unwrap();
    db.migrate().await.unwrap();
    let mut tx = db.begin_write_transaction().await.unwrap();
    lock_request_stats_rebuild_in_transaction(&mut tx)
        .await
        .unwrap();
    sqlx::query(
        "INSERT INTO request_stats_facts (
             request_id, tenant_id, key_id, session_id, created_at, model, protocol,
             status_class, error_code, upstream_account_id, model_route_id, currency,
             duration_ms, input_tokens, output_tokens, cached_input_tokens, cache_write_tokens,
             generation_units, cost_micros)
         VALUES
             ('a','t','k','dst',101,'m','anthropic','success','','u','r','USD',5,11,7,2,3,0,4),
             ('b','t','k','src',100,'m','anthropic-x','success','','u','r','USD',6,1,8,2,3,0,5),
             ('c','t','k','src',86400001,'m','audio-transcription','failure','e','u','r','',7,0,0,0,0,9,0),
             ('d','t','k','dst',200,'m','openai-image','success','','u','r','EUR',1,2,3,0,0,1,8),
             ('e','t','k','dst',3600001,'m','openai','success','','u','r','USD',8,10,0,0,0,0,6),
             ('f','t','other','src',9,'m','openai','success','','u','r','EUR',1,2,3,0,0,0,9),
             ('g','other','k','src',8,'m','openai','success','','u','r','EUR',1,2,3,0,0,0,9)",
    )
    .execute(&mut *tx)
    .await
    .unwrap();
    for (tenant, key, session) in [
        ("t", "k", "src"),
        ("t", "k", "dst"),
        ("t", "other", "src"),
        ("other", "k", "src"),
    ] {
        rebuild_request_session_rollup_in_transaction(&mut tx, tenant, key, session)
            .await
            .unwrap();
    }
    // Missing, stale identity and wrong value (even with exact request count).
    for mutation in [
        "DELETE FROM session_usage_daily WHERE currency='USD' AND session_id='dst'",
        "UPDATE session_usage_totals SET currency='stale' WHERE currency='USD' AND session_id='dst'",
        "UPDATE session_usage_hourly SET cost_micros=99 WHERE hour_bucket=1",
        "UPDATE session_usage_totals SET requests=42 WHERE session_id='src' AND currency='USD'",
    ] {
        sqlx::query(mutation).execute(&mut *tx).await.unwrap();
    }
    let unchanged = snapshot(&mut tx, true).await;
    for _ in 0..2 {
        merge_request_session_rollup_in_transaction(&mut tx, "t", "k", "src", "dst")
            .await
            .unwrap();
        assert_eq!(snapshot(&mut tx, true).await, unchanged);
    }
    let moved: String = sqlx::query_scalar(
        "SELECT string_agg(request_id, '' ORDER BY request_id) FROM request_stats_facts WHERE session_id='dst'",
    )
    .fetch_one(&mut *tx)
    .await
    .unwrap();
    assert_eq!(moved, "abcde");
    let incremental = snapshot(&mut tx, false).await;
    for session in ["src", "dst"] {
        rebuild_request_session_rollup_in_transaction(&mut tx, "t", "k", session)
            .await
            .unwrap();
    }
    assert_eq!(incremental, snapshot(&mut tx, false).await);
    tx.rollback().await.unwrap();
    db.close().await;
    fixture.cleanup().await;
}
