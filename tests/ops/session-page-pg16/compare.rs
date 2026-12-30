use super::{PortableRequestListQuery, RequestListBind};
use crate::{AppState, api, config::Config, db::{CreateKeyInput, CreateServiceTokenInput}, model::KeyPolicy};
use axum::{body::{Body, to_bytes}, http::{Request, StatusCode, header}};
use rust_decimal::Decimal;
use serde_json::{Value, json};
use sqlx::{PgPool, Row};
use std::{sync::{Mutex, atomic::{AtomicBool, Ordering}}, time::{Duration, Instant}};
use tower::ServiceExt;
use uuid::Uuid;

const TENANT: &str = "synthetic-page";
const THREAD: &str = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa";
const CLUSTER: &str = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb";
const PEPPER: &[u8] = b"disposable page fixture test material";
static PARENT: AtomicBool = AtomicBool::new(false);
static SAMPLE: Mutex<Option<(PortableRequestListQuery, usize)>> = Mutex::new(None);

pub(super) fn baseline() -> bool {
    PARENT.load(Ordering::Relaxed)
}

pub(super) fn record(query: PortableRequestListQuery, rows: usize) {
    assert!(SAMPLE.lock().unwrap().replace((query, rows)).is_none());
}

async fn seed(state: &AppState, pool: &PgPool, base: i64) -> (String, String) {
    let mut keys = vec![];
    for owner in ["target", "sibling"] {
        let issued = state.db.create_key(CreateKeyInput {
            tenant_external_id: TENANT.into(), principal_external_id: owner.into(),
            alias: owner.into(), currency: "USD".into(), policy: KeyPolicy::default(),
            initial_balance: Decimal::ZERO, idempotency_key: None,
        }, PEPPER).await.unwrap();
        keys.push(state.db.authenticate_key(&issued.key, PEPPER).await.unwrap());
    }
    let key = keys[0].key_id.to_string();
    let mut tx = pool.begin().await.unwrap();
    // Five older requests straddle timestamp ties at both cursor boundaries.
    // All noise is newer, on the same key. One sibling shares the exact thread.
    sqlx::query(
        "CREATE TEMP TABLE fixture ON COMMIT DROP AS
         SELECT n, CASE WHEN n<=6 THEN '10000000-0000-4000-8000-'||lpad(n::text,12,'0')
                        ELSE md5('request:'||n::text)::uuid::text END AS rid,
                CASE WHEN n=6 THEN $1::text ELSE $2::text END AS kid,
                CASE WHEN n=6 THEN $3::text ELSE $4::text END AS principal,
                CASE WHEN n<=5 THEN $5::text ELSE md5('cluster:'||n::text)::uuid::text END AS cid,
                CASE WHEN n<=6 THEN $6::text ELSE md5('thread:'||n::text)::uuid::text END AS tid,
                $7::bigint + CASE WHEN n<=5 THEN (n-1)/2 ELSE n*1000 END AS ts
           FROM generate_series(1,100006) n"
    ).bind(keys[1].key_id.to_string()).bind(&key).bind(keys[1].principal_id.to_string())
        .bind(keys[0].principal_id.to_string()).bind(CLUSTER).bind(THREAD).bind(base)
        .execute(&mut *tx).await.unwrap();
    let tenant = keys[0].tenant_id.to_string();
    sqlx::query("INSERT INTO conversation_clusters
        (id,tenant_id,principal_id,explicit_session_id,created_at,updated_at)
        SELECT cid,$1,principal,tid,min(ts),max(ts) FROM fixture GROUP BY cid,principal,tid")
        .bind(&tenant).execute(&mut *tx).await.unwrap();
    sqlx::query("INSERT INTO request_records
        (id,tenant_id,key_id,created_at,completed_at,protocol,model,status_code,duration_ms,
         input_tokens,output_tokens,cost_micros,request_object,response_object,reservation_id,conversation_cluster_id)
        SELECT rid,$1,kid,ts,ts+1,'openai-responses','synthetic',200,1,
          n+10,n,0,'memory://request','memory://response',rid,cid FROM fixture ORDER BY n")
        .bind(&tenant).execute(&mut *tx).await.unwrap();
    sqlx::query(r#"INSERT INTO conversation_observations
        (id,cluster_id,request_id,key_id,explicit_session_id,atom_hashes_json,created_at,inference_version,metadata_source,labels_json)
        SELECT rid,cid,rid,kid,tid,'{"context_prefix_v1":null,"atom_count":0}',ts,2,
          'declared','{"mtc_session_identity_source":"header:thread-id"}' FROM fixture ORDER BY n"#)
        .execute(&mut *tx).await.unwrap();
    tx.commit().await.unwrap();
    sqlx::raw_sql("ANALYZE conversation_observations; ANALYZE request_records; ANALYZE key_records; ANALYZE tenants;")
        .execute(pool).await.unwrap();
    let counts: (i64,i64,i64,i64) = sqlx::query_as("SELECT count(*),
        count(DISTINCT explicit_session_id) FILTER (WHERE key_id=$1 AND explicit_session_id<>$2),
        count(*) FILTER (WHERE key_id=$1 AND explicit_session_id=$2),
        count(*) FILTER (WHERE key_id<>$1 AND explicit_session_id=$2) FROM conversation_observations")
        .bind(&key).bind(THREAD).fetch_one(pool).await.unwrap();
    assert_eq!(counts,(100006,100000,5,1));
    let token = state.db.create_service_token(CreateServiceTokenInput {
        name: "synthetic-page-reader".into(), scopes: vec!["requests:read".into()],
        tenant_external_id: Some(TENANT.into()),
    }, PEPPER).await.unwrap();
    (key, token.token)
}

fn visits(node: &Value, stats: &mut [u64; 3]) {
    let loops = node["Actual Loops"].as_u64().unwrap_or(0);
    let name = node["Index Name"].as_str().unwrap_or("");
    if name == "conversation_observations_explicit_session_idx" {
        stats[0] += loops;
    }
    if node["Relation Name"] == "conversation_observations" {
        stats[1] += loops;
    }
    if node["Relation Name"].as_str().is_some_and(|n| n.starts_with("request_records")) {
        stats[2] += loops * (node["Actual Rows"].as_u64().unwrap_or(0)
            + node["Rows Removed by Filter"].as_u64().unwrap_or(0));
    }
    if let Some(children) = node["Plans"].as_array() {
        for child in children { visits(child, stats); }
    }
}

// Replay the captured SQL and actual binds only after the timed API walks.
async fn plan(pool: &PgPool, query: PortableRequestListQuery, count: usize) -> Value {
    let mut tx = pool.begin().await.unwrap();
    sqlx::raw_sql("SET TRANSACTION READ ONLY; SET LOCAL statement_timeout='15s'; SET LOCAL lock_timeout='2s';")
        .execute(&mut *tx).await.unwrap();
    let mut stmt = sqlx::query(sqlx::AssertSqlSafe(format!(
        "EXPLAIN (ANALYZE, BUFFERS, TIMING OFF, FORMAT JSON) {}",query.statement)));
    for value in query.binds {
        stmt = match value {
            RequestListBind::I64(v) => stmt.bind(v),
            RequestListBind::Text(v) => stmt.bind(v),
        };
    }
    let row = stmt.fetch_one(&mut *tx).await.unwrap();
    let raw = row.try_get_unchecked::<String,_>(0).unwrap();
    tx.rollback().await.unwrap();
    let explain: Value = serde_json::from_str(&raw).unwrap();
    let root = &explain[0]["Plan"];
    assert_eq!(root["Actual Rows"],json!(count));
    let mut stats = [0; 3];
    visits(root,&mut stats);
    json!({"exec_ms":explain[0]["Execution Time"],"plan_ms":explain[0]["Planning Time"],
        "hit":root["Shared Hit Blocks"],"read":root["Shared Read Blocks"],
        "explicit_index_loops":stats[0],"observation_loops":stats[1],"native_scan_estimate":stats[2]})
}

#[tokio::test]
#[ignore = "manual isolated PG16 only"]
async fn compare_pages() {
    assert_eq!(std::env::var("GITHUB_REF").unwrap(), "refs/heads/experiment/session-page-pg16-1230");
    let host: std::net::Ipv4Addr = std::env::var("LAB_PG_HOST").unwrap().parse().unwrap();
    assert!(host.is_private());
    let url = format!("postgres://postgres:synthetic-only@{host}:5432/synthetic_threads");
    let pool = PgPool::connect(&url).await.unwrap();
    let ok:bool = sqlx::query_scalar("SELECT current_database()='synthetic_threads' AND current_setting('server_version_num')::int / 10000=16 AND to_regclass('public.request_records') IS NULL")
        .fetch_one(&pool).await.unwrap();
    assert!(ok);
    let mut config = Config::for_test(url);
    config.key_pepper = String::from_utf8(PEPPER.to_vec()).unwrap();
    let state = AppState::initialize(config).await.unwrap();
    let base = crate::db::unix_millis() - 172_800_000;
    let (key,token) = seed(&state,&pool,base).await;
    let app = api::router(state);
    println!("PAGE_SEED pg=16 noise=100000 target=5 sibling=1");
    let mut captured = vec![];
    let mut reference: [Option<Value>;3] = [None,None,None];
    let mut timed_out = [false;2];
    for (round, parent) in [(1,true),(1,false),(2,false),(2,true)] {
        if timed_out[parent as usize] { continue; }
        PARENT.store(parent,Ordering::Relaxed);
        let arm = if parent {"b55c8058d"} else {"a628d4c11"};
        let mut body = json!({"tenant_external_id":TENANT,"limit":2,"paged":true,
            "ast":{"logical_operator":"and","conditions":[
               {"field":"key_id","operator":"equals","value":{"type":"uuid","value":key}},
               {"field":"client_session_id","operator":"equals","value":{"type":"text","value":THREAD}}
            ]}});
        for (page,visible) in [2usize,2,1].into_iter().enumerate() {
            let req = Request::post("/internal/v1/requests/query")
                .header(header::AUTHORIZATION, format!("Bearer {token}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(body.to_string())).unwrap();
            let start = Instant::now();
            let result = tokio::time::timeout(Duration::from_secs(15),async {
                let response = app.clone().oneshot(req).await.unwrap();
                assert_eq!(response.status(),StatusCode::OK);
                to_bytes(response.into_body(),1024*1024).await.unwrap()
            }).await;
            let ms = start.elapsed().as_secs_f64()*1000.;
            let Some(bytes) = result.ok() else {
                println!("PAGE_TIMEOUT {arm} round={round} page={} ms={ms:.3}",page+1);
                timed_out[parent as usize] = true;
                SAMPLE.lock().unwrap().take();
                break;
            };
            let (query,raw) = SAMPLE.lock().unwrap().take().unwrap();
            assert_eq!(raw,[3,3,1][page]);
            assert_eq!(query.binds.last(),Some(&RequestListBind::I64(3)));
            assert_eq!(query.statement.contains("session_match.explicit_session_id"),!parent);
            assert_eq!(query.statement.contains("session_observation.explicit_session_id"),parent);
            let value: Value = serde_json::from_slice(&bytes).unwrap();
            let rows = value["requests"].as_array().unwrap();
            assert_eq!(rows.len(),visible);
            for (index,row) in rows.iter().enumerate() {
                let n = 5 - (page*2+index) as i64;
                assert_eq!(row["request_id"],format!("10000000-0000-4000-8000-{n:012}"));
                assert_eq!(row["created_at"],base+(n-1)/2);
                assert_eq!(row["credential_identity"]["tenant_external_id"],TENANT);
                assert_eq!(row["credential_identity"]["key_id"],key);
                assert_eq!(row["session_context"]["association"],"confirmed");
                assert_eq!(row["session_context"]["session_id"],CLUSTER);
                assert_eq!(row["session_context"]["captured"]["source"],"header:thread-id");
                assert_eq!(row["session_context"]["captured"]["thread_id"],THREAD);
                assert_eq!(row["status_code"],200);
                assert!(row["error_code"].is_null());
                assert_eq!(row["input_tokens"],n+10);
                assert_eq!(row["output_tokens"],n);
            }
            if page<2 {
                let cursor=&value["next_cursor"];
                assert_eq!(*cursor,json!({"before_created_at":rows[1]["created_at"],"before_id":rows[1]["request_id"]}));
                body["before_created_at"]=cursor["before_created_at"].clone();
                body["before_id"]=cursor["before_id"].clone();
            } else { assert_eq!(value.get("next_cursor"),Some(&Value::Null)); }
            if let Some(old)=&reference[page] { assert!(old==&value,"different response"); }
            else { reference[page]=Some(value); }
            println!("PAGE_READ {arm} round={round} page={} raw={raw} visible={visible} ms={ms:.3}",page+1);
            if round==1 { captured.push((arm,page+1,query,raw)); }
        }
    }
    let count=captured.len();
    for (arm,page,query,raw) in captured {
        println!("PAGE_PLAN {arm} page={page} {}",plan(&pool,query,raw).await);
    }
    assert_eq!(timed_out,[false,false],"incomplete walks");
    assert_eq!(count,6);
    println!("PAGE_ACCEPT exact=12 plans=6");
}
