use super::*;
use sha2::{Digest, Sha256};
use std::time::Instant;

async fn pg_summary(
    db: &Database,
    tag: &str,
    http: i64,
    returned: i64,
    recent: i64,
    fallback: (i64, i64),
) {
    let metrics = sqlx::query(
        "WITH s AS (SELECT CASE
           WHEN query LIKE 'SELECT id, created_at, completed_at, operational_completed_at,%' THEN 'page'
           WHEN query LIKE 'SELECT request_id, snapshot_json, observed_at FROM%' THEN 'egress'
           WHEN query LIKE 'SELECT mode, verification_json FROM request_history_state%' THEN 'mode'
           WHEN query LIKE 'SELECT id FROM tenants WHERE external_id%' THEN 'tenant'
           WHEN query LIKE 'SELECT % AS recent_native_request FROM request_records r WHERE %' THEN 'probe'
           END AS phase, * FROM pg_stat_statements
           WHERE dbid=(SELECT oid FROM pg_database WHERE datname=current_database()) AND toplevel)
         SELECT phase, sum(calls)::bigint c, sum(rows)::bigint r, sum(plans)::bigint p,
         sum(total_plan_time)::float8 planning, sum(total_exec_time)::float8 runtime,
         sum(shared_blks_read)::bigint reads, sum(shared_blks_hit)::bigint hits,
         sum(blk_read_time)::float8 io, sum(temp_blks_written)::bigint tmp,
         sum(CASE WHEN query LIKE '% AND r.created_at <= % AND r.created_at >= %'
             THEN calls ELSE 0 END)::bigint bounded
         FROM s WHERE phase IS NOT NULL GROUP BY phase ORDER BY phase",
    ).fetch_all(&db.pool).await.unwrap();
    let mut confirmed = 0;
    let mut probes = 0;
    let firsts = if tag.ends_with("-global") || tag.ends_with("-tenant") {
        10
    } else {
        5
    };
    for row in metrics {
        let phase: String = row.get("phase");
        let n = |name: &str| row.get::<i64, _>(name);
        let ms = |name: &str| row.get::<f64, _>(name);
        println!(
            "PG {tag} {phase} calls={} rows={} plans={} plan_ms={:.3} exec_ms={:.3} hits={} reads={} io_ms={:.3} temp={} bounded={}",
            n("c"),
            n("r"),
            n("p"),
            ms("planning"),
            ms("runtime"),
            n("hits"),
            n("reads"),
            ms("io"),
            n("tmp"),
            n("bounded")
        );
        if phase == "probe" {
            probes += n("c");
            assert_eq!(n("r"), recent);
        }
        if matches!(phase.as_str(), "page" | "egress") {
            let extra = if phase == "page" { fallback } else { (0, 0) };
            if phase == "egress" && tag.ends_with("-masked") {
                // Both the lookahead and the only row on page two are non-native.
                assert_eq!(n("c"), firsts);
                assert_eq!(n("r"), 100 * firsts);
            } else {
                assert_eq!(n("c"), http + extra.0);
                assert_eq!(n("r"), returned + extra.1);
            }
            if phase == "page" {
                assert_eq!(n("bounded"), recent);
            }
            confirmed += 1;
        }
    }
    assert_eq!(confirmed, 2);
    assert_eq!(probes, if env!("LAB_ARM") == "B" { firsts } else { 0 });
}

async fn plan(db: &Database, scope: RequestListScope<'_>, tag: &str) {
    let bounded = true;
    let floor = if bounded {
        (crate::db::unix_millis().div_euclid(86_400_000) - 1) * 86_400_000
    } else {
        0
    };
    let page = build_request_list_query_with_partition(
        scope,
        &RequestListFilter {
            limit: 100,
            lookahead: true,
            from_created_at: bounded.then_some(floor),
            typed_ast: Some(TypedFilterAst::default()),
            ..Default::default()
        },
        None,
        bounded,
    );
    assert_eq!(
        page.statement
            .contains(&format!(" AND r.created_at >= {floor}")),
        bounded
    );
    if tag.ends_with("-global") {
        let sha = format!("{:x}", Sha256::digest(page.statement.as_bytes()));
        println!("SQL_SHA {tag} {sha}");
        assert_eq!(page.binds.len(), 10);
        for (bind, expected) in page.binds.iter().zip([
            floor,
            i64::MAX,
            101,
            floor,
            i64::MAX,
            101,
            floor,
            i64::MAX,
            101,
            101,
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

async fn edge_case(
    state: &crate::AppState,
    client: &reqwest::Client,
    endpoint: &str,
    round: &str,
    case: (&str, i32, usize, usize),
) {
    let (name, tenant_number, recent, total) = case;
    let db = &state.db;
    let tenant = format!("lab-{tenant_number}");
    let tag = format!("{round}-{name}");
    // No retired reservations in this fixture: only records with an owned key
    // are eligible, and the masked tenant additionally owns an older generation.
    let records = sqlx::query(
        "SELECT r.created_at, r.id FROM request_records r JOIN key_records k
           ON k.id=r.key_id AND k.tenant_id=r.tenant_id
         WHERE r.tenant_id=(SELECT id FROM tenants WHERE external_id=$1)
         UNION ALL SELECT created_at,id FROM generation_jobs
         WHERE tenant_id=(SELECT id FROM tenants WHERE external_id=$1)",
    )
    .bind(&tenant)
    .fetch_all(&db.pool)
    .await
    .unwrap();
    let mut expected: Vec<(i64, String)> = records
        .iter()
        .map(|r| (r.get("created_at"), r.get("id")))
        .collect();
    expected.sort_unstable_by(|a, b| b.cmp(a));
    let cutoff = (crate::db::unix_millis().div_euclid(86_400_000) - 1) * 86_400_000;
    assert_eq!(expected.len(), total);
    for (i, (ts, _)) in expected.iter().enumerate() {
        assert_eq!(*ts, if i < recent { cutoff } else { cutoff - 1 });
    }
    const REPS: i64 = 5;
    let mut first = vec![];
    let mut next = vec![];
    let mut digest = None;
    sqlx::query("SELECT pg_stat_statements_reset()")
        .execute(&db.pool)
        .await
        .unwrap();
    for _ in 0..REPS {
        let mut request = serde_json::json!({"limit":100,"paged":true,"ast":TypedFilterAst::default(),"tenant_external_id":tenant});
        let mut hash = Sha256::new();
        for offset in (0..total).step_by(100) {
            let before = Instant::now();
            let res = client
                .post(endpoint)
                .bearer_auth(&state.config.service_token)
                .json(&request)
                .send()
                .await
                .unwrap();
            assert_eq!(res.status().as_u16(), 200);
            let raw = res.bytes().await.unwrap();
            let us = before.elapsed().as_micros();
            if offset == 0 {
                first.push(us);
            } else {
                next.push(us);
            }
            let page: Value = serde_json::from_slice(&raw).unwrap();
            hash.update(serde_json::to_vec(&page).unwrap());
            let rows = page["requests"].as_array().unwrap();
            assert_eq!(rows.len(), (total - offset).min(100));
            for (i, row) in rows.iter().enumerate() {
                let (ts, id) = &expected[offset + i];
                assert_eq!(row["created_at"].as_i64(), Some(*ts));
                assert_eq!(row["request_id"].as_str(), Some(id.as_str()));
                assert_eq!(
                    row["credential_identity"]["tenant_external_id"].as_str(),
                    Some(tenant.as_str())
                );
                if name == "masked" && offset > 0 {
                    assert_eq!(row["protocol"], "generation");
                    assert!(row["egress"].is_null());
                } else {
                    assert!(!row["egress"].is_null());
                }
            }
            let cursor = page.get("next_cursor").unwrap();
            if offset + rows.len() < total {
                let last = rows.last().unwrap();
                assert_eq!(cursor["before_id"], last["request_id"]);
                assert_eq!(cursor["before_created_at"], last["created_at"]);
                request["before_id"] = cursor["before_id"].clone();
                request["before_created_at"] = cursor["before_created_at"].clone();
            } else {
                assert!(cursor.is_null());
            }
        }
        let value = format!("{:x}", hash.finalize());
        assert_eq!(digest.get_or_insert_with(|| value.clone()), &value);
    }
    println!("DIGEST {name} {}", digest.unwrap());
    println!("EDGE {tag} recent={recent} total={total} first_us={first:?} next_us={next:?}");
    let bounded = if env!("LAB_ARM") == "A" || recent > 100 || name == "masked" {
        REPS
    } else {
        0
    };
    let retry = if recent <= 100 { bounded } else { 0 };
    let lookahead = i64::from(total > 100);
    pg_summary(
        db,
        &tag,
        REPS * (1 + lookahead),
        REPS * (total as i64 + lookahead),
        bounded,
        (retry, retry * recent as i64),
    )
    .await;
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
    let (target, obs_target) = match std::env::var("LAB_SCALE").unwrap().as_str() {
        "full" => (2_980_000_i64, 900_000_i64),
        "tenth" => (298_000_i64, 90_000_i64),
        _ => unreachable!(),
    };
    if round == "A1" {
        let started = Instant::now();
        let mut conn = db.pool.acquire().await.unwrap();
        sqlx::raw_sql(include_str!("first100.sql"))
            .execute(&mut *conn)
            .await
            .unwrap();
        let day = 86_400_000_i64;
        let today = crate::db::unix_millis().div_euclid(day) * day;
        let mut requests = 41_384_i64;
        let mut observations = 24_576_i64;
        let fill = target - requests;
        let observe = obs_target - observations;
        for index in 0..124_i64 {
            let begin = index * fill / 124 + 1;
            let end = (index + 1) * fill / 124;
            let row = sqlx::query(include_str!("first100_history.sql"))
                .bind(begin)
                .bind(end)
                .bind(today - (125 - index) * day)
                .bind(observe)
                .fetch_one(&mut *conn)
                .await
                .unwrap();
            let inserted = row.get::<i64, _>("inserted");
            assert_eq!(inserted, end - begin + 1);
            assert_eq!(row.get::<i64, _>("locators"), inserted);
            requests += inserted;
            observations += row.get::<i64, _>("observations");
            if (index + 1) % 31 == 0 {
                println!(
                    "FILL days={} requests={requests} observations={observations} seconds={}",
                    index + 1,
                    started.elapsed().as_secs()
                );
            }
        }
        assert_eq!((requests, observations), (target, obs_target));
        sqlx::raw_sql(
            "ANALYZE tenants; ANALYZE principals; ANALYZE key_records;
             ANALYZE request_record_locators; ANALYZE request_records;
             ANALYZE proxy_operational_terminals; ANALYZE pending_proxy_settlements;
             ANALYZE conversation_observations; ANALYZE conversation_projection_outbox;
             ANALYZE request_egress_attempts; ANALYZE generation_jobs;
             ANALYZE generation_stats_facts; ANALYZE session_archive_unlinked_requests;",
        )
        .execute(&mut *conn)
        .await
        .unwrap();
        conn.finish();
    }
    let counts = sqlx::query(
        "SELECT (SELECT count(*) FROM pg_inherits WHERE inhparent='request_records'::regclass) AS direct,
           (SELECT count(*) FROM generation_jobs) AS generation,
           (SELECT count(*) FROM session_archive_unlinked_requests) AS unlinked,
           pg_database_size(current_database()) AS db_bytes",
    )
    .fetch_one(&db.pool)
    .await
    .unwrap();
    let direct = counts.get::<i64, _>("direct");
    let generation = counts.get::<i64, _>("generation");
    let unlinked = counts.get::<i64, _>("unlinked");
    assert_eq!((direct, generation, unlinked), (135, 2, 0));
    println!(
        "SCALE {round} direct={direct} requests={target} observations={obs_target} generation={generation} unlinked={unlinked} db_bytes={}",
        counts.get::<i64, _>("db_bytes")
    );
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
        pg_summary(db, &tag, 10, 1010, 10, (0, 0)).await;
        let scope = if tenant {
            RequestListScope::Tenant("lab-0")
        } else {
            RequestListScope::Global
        };
        plan(db, scope, &tag).await;
    }
    for case in [
        ("ties", 4, 104, 104),
        ("exact", 5, 100, 101),
        ("sparse", 6, 7, 111),
        ("short", 7, 3, 7),
        ("masked", 8, 100, 101),
    ] {
        edge_case(&state, &client, &endpoint, &round, case).await;
    }
    server.abort();
    let _ = server.await;
    db.close().await;
}
