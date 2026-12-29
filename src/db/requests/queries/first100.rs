use super::*;
use sha2::{Digest, Sha256};
use std::time::Instant;

async fn pg_summary(db: &Database, tag: &str) {
    let metrics = sqlx::query(
        "WITH s AS (SELECT CASE
           WHEN query LIKE 'SELECT id, created_at, completed_at, operational_completed_at,%' THEN 'page'
           WHEN query LIKE 'SELECT request_id, snapshot_json, observed_at FROM%' THEN 'egress'
           WHEN query LIKE 'SELECT mode, verification_json FROM request_history_state%' THEN 'mode'
           WHEN query LIKE 'SELECT id FROM tenants WHERE external_id%' THEN 'tenant'
           END AS phase, * FROM pg_stat_statements
           WHERE dbid=(SELECT oid FROM pg_database WHERE datname=current_database()) AND toplevel)
         SELECT phase, sum(calls)::bigint c, sum(rows)::bigint r, sum(plans)::bigint p,
         sum(total_plan_time)::float8 planning, sum(total_exec_time)::float8 runtime,
         sum(shared_blks_read)::bigint reads, sum(shared_blks_hit)::bigint hits,
         sum(blk_read_time)::float8 io, sum(temp_blks_written)::bigint tmp
         FROM s WHERE phase IS NOT NULL GROUP BY phase ORDER BY phase",
    ).fetch_all(&db.pool).await.unwrap();
    let mut confirmed = 0;
    for row in metrics {
        let phase: String = row.get("phase");
        let n = |name: &str| row.get::<i64, _>(name);
        let ms = |name: &str| row.get::<f64, _>(name);
        println!(
            "PG {tag} {phase} calls={} rows={} plans={} plan_ms={:.3} exec_ms={:.3} hits={} reads={} io_ms={:.3} temp={}",
            n("c"),
            n("r"),
            n("p"),
            ms("planning"),
            ms("runtime"),
            n("hits"),
            n("reads"),
            ms("io"),
            n("tmp")
        );
        if matches!(phase.as_str(), "page" | "egress") {
            assert_eq!(n("c"), 10);
            assert_eq!(n("r"), 1010);
            confirmed += 1;
        }
    }
    assert_eq!(confirmed, 2);
}

async fn plan(db: &Database, scope: RequestListScope<'_>, tag: &str) {
    let page = build_request_list_query(
        scope,
        &RequestListFilter {
            limit: 100,
            lookahead: true,
            typed_ast: Some(TypedFilterAst::default()),
            ..Default::default()
        },
    );
    if tag.ends_with("-global") {
        let sha = format!("{:x}", Sha256::digest(page.statement.as_bytes()));
        println!("SQL_SHA {tag} {sha}");
        assert_eq!(page.binds.len(), 10);
        for (bind, expected) in page.binds.iter().zip([
            0, i64::MAX, 101, 0, i64::MAX, 101, 0, i64::MAX, 101, 101,
        ]) {
            assert!(matches!(bind, RequestListBind::I64(value) if *value == expected));
        }
    }
    let mut explain = sqlx::query(sqlx::AssertSqlSafe(format!(
        "EXPLAIN (ANALYZE,BUFFERS,TIMING OFF, SUMMARY ON, FORMAT TEXT) {}",
        page.statement
    )));
    for bind in page.binds {
        explain = match bind {
            RequestListBind::I64(v) => explain.bind(v),
            RequestListBind::Text(v) => explain.bind(v),
        };
    }
    let mut tx = db.pool.begin().await.unwrap();
    if tag.contains("2-") {
        sqlx::query("SET LOCAL plan_cache_mode=force_generic_plan")
            .execute(&mut *tx)
            .await
            .unwrap();
    }
    for row in explain.fetch_all(&mut *tx).await.unwrap() {
        let raw: String = row.get(0);
        let line = raw.trim();
        if line.contains("(actual rows=")
            || line.contains("Rows Removed")
            || line.contains("Planning Time:")
            || line.contains("Execution Time:")
            || line.contains("Sort Method:")
            || line.contains("Subplans Removed:")
        {
            println!("PLAN {tag} {line}");
        }
    }
    tx.rollback().await.unwrap();
}

#[tokio::test]
async fn operator_pg16_first100() {
    let arm = env!("LAB_ARM");
    let round = std::env::var("LAB_ROUND").unwrap();
    assert!(round.starts_with(arm));
    let url = std::env::var("MTC_TEST_POSTGRES_URL").unwrap();
    assert!(url.ends_with("@127.0.0.1:15432/operator_sample"));
    let mut config = crate::config::Config::for_test(url);
    config.run_migrations_on_start = round == "A1";
    let state = crate::AppState::initialize_for_role(config, crate::config::RuntimeRole::Control)
        .await
        .unwrap();
    let db = &state.db;
    assert!(db.history_reader().await.unwrap().is_none());
    if round == "A1" {
        let mut conn = db.pool.acquire().await.unwrap();
        sqlx::raw_sql(include_str!("first100.sql"))
            .execute(&mut *conn)
            .await
            .unwrap();
        conn.finish();
    }
    let counts: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM request_records r
         JOIN proxy_operational_terminals op ON op.request_id=r.id AND op.request_created_at=r.created_at
           AND op.tenant_id=r.tenant_id AND op.key_id=r.key_id AND op.reservation_id=r.reservation_id
         JOIN pending_proxy_settlements s ON s.request_id=op.request_id AND s.tenant_id=op.tenant_id
           AND s.key_id=op.key_id AND s.reservation_id=op.reservation_id AND s.account_id=op.account_id
           AND s.owner_token=op.owner_token AND s.fence=op.fence AND s.contract_digest=op.contract_digest
           AND s.receipt_id=op.receipt_id AND s.state='applied'",
    )
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(counts, 40960);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(crate::server::serve(
        listener,
        crate::api::router_for_role(state.clone(), crate::config::RuntimeRole::Control),
        std::future::pending(),
    ));
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(std::time::Duration::from_secs(30))
        .build()
        .unwrap();
    let endpoint = format!("http://{addr}/internal/v1/requests/query");
    for tenant in [false, true] {
        let name = if tenant { "tenant" } else { "global" };
        let tag = format!("{round}-{name}");
        let mut body =
            serde_json::json!({"limit":100,"paged":true,"ast":TypedFilterAst::default()});
        if tenant {
            body["tenant_external_id"] = serde_json::json!("lab-0");
        }
        let mut times = vec![];
        let mut expected = None;
        sqlx::query("SELECT pg_stat_statements_reset()")
            .execute(&db.pool)
            .await
            .unwrap();
        for _ in 0..10 {
            let before = Instant::now();
            let res = client
                .post(&endpoint)
                .bearer_auth(&state.config.service_token)
                .json(&body)
                .send()
                .await
                .unwrap();
            assert_eq!(res.status().as_u16(), 200);
            let raw = res.bytes().await.unwrap();
            times.push(before.elapsed().as_micros());
            let page: Value = serde_json::from_slice(&raw).unwrap();
            let rows = page["requests"].as_array().unwrap();
            assert_eq!(rows.len(), 100);
            assert_eq!(page["next_cursor"]["before_id"], rows[99]["request_id"]);
            assert_eq!(
                page["next_cursor"]["before_created_at"],
                rows[99]["created_at"]
            );
            let mut owners = std::collections::BTreeSet::new();
            let mut previous = None;
            let mut captured = 0;
            for row in rows {
                let key = (
                    row["created_at"].as_i64().unwrap(),
                    row["request_id"].as_str().unwrap(),
                );
                assert!(previous.is_none_or(|last| last > key));
                previous = Some(key);
                assert!(!row["egress"].is_null());
                let context = &row["session_context"];
                assert_eq!(context["association"], "unlinked");
                if context["captured"]["thread_id"].is_string() {
                    captured += 1;
                }
                let owner = row["credential_identity"]["tenant_external_id"]
                    .as_str()
                    .unwrap();
                if tenant {
                    assert_eq!(owner, "lab-0");
                }
                owners.insert(owner);
            }
            assert_eq!(owners.len(), if tenant { 1 } else { 4 });
            assert_eq!(captured, if tenant { 80 } else { 70 });
            let digest = format!("{:x}", Sha256::digest(serde_json::to_vec(&page).unwrap()));
            assert_eq!(expected.get_or_insert_with(|| digest.clone()), &digest);
        }
        println!("DIGEST {name} {}", expected.unwrap());
        println!("SAMPLES {tag} http_us={times:?}");
        times[1..].sort_unstable();
        println!(
            "TIMES {tag} first_us={} warm_p50_us={} warm_max_us={}",
            times[0], times[5], times[9]
        );
        pg_summary(db, &tag).await;
        let scope = if tenant {
            RequestListScope::Tenant("lab-0")
        } else {
            RequestListScope::Global
        };
        plan(db, scope, &tag).await;
    }
    server.abort();
    let _ = server.await;
    db.close().await;
}
