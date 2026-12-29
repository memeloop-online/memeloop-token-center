use axum::{
    body::{Body, to_bytes},
    http::{Request, StatusCode, header},
};
use rust_decimal::Decimal;
use serde_json::Value;
use sqlx::{AnyPool, PgPool, Row};
use tower::ServiceExt;
use uuid::Uuid;

use super::super::*;
use crate::{AppState, api, config::Config};

const PEPPER: &[u8] = b"session candidate-first test pepper is long enough";

#[tokio::test]
async fn session_activity_and_model_matches_require_a_live_owner() {
    let directory = tempfile::tempdir().unwrap();
    let db = Database::connect(&format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("session-leases.db").display()
    ))
    .await
    .unwrap();
    db.migrate().await.unwrap();
    let tenant = "session-leases";
    let key = crate::db::requests::conversations::prefix_storage::tests::key(&db, tenant).await;
    let identities = [(key.key_id, format!("unlinked:{}", key.key_id))];
    for (model, expiry) in [
        ("expired", Some(1_i64)),
        ("missing", None),
        ("running", Some(i64::MAX)),
    ] {
        sqlx::query(
            "INSERT INTO request_records (id,tenant_id,key_id,created_at,protocol,model,
                 input_tokens,output_tokens,cost_micros,request_object,reservation_id,proxy_owner_expires_at)
             VALUES ($1,$2,$3,1,'openai-responses',$4,0,0,0,'memory://request',$1,$5)",
        )
        .bind(Uuid::now_v7().to_string())
        .bind(key.tenant_id.to_string())
        .bind(key.key_id.to_string())
        .bind(model)
        .bind(expiry)
        .execute(&db.pool)
        .await
        .unwrap();
    }
    for (state, model, expected) in [
        ("all", None, 1),
        ("active", Some("running"), 1),
        ("all", Some("expired"), 0),
        ("all", Some("missing"), 0),
    ] {
        let filter = LogicalSessionListFilter {
            limit: 10,
            state: state.into(),
            model: model.map(String::from),
            ..Default::default()
        };
        for rows in [
            db.self_recent_sessions(key.tenant_id, filter.clone())
                .await
                .unwrap(),
            db.operator_session_summaries(tenant, &identities, filter)
                .await
                .unwrap(),
        ] {
            assert_eq!(rows.len(), expected);
            if let Some(row) = rows.first() {
                assert_eq!(row.active_requests, 1);
            }
        }
    }
}

#[tokio::test]
async fn unlinked_bucket_keeps_identity_and_pages_mixed_sources_without_gaps() {
    let directory = tempfile::tempdir().unwrap();
    let db = Database::connect(&format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("unlinked-page.db").display()
    ))
    .await
    .unwrap();
    db.migrate().await.unwrap();
    let owner =
        crate::db::requests::conversations::prefix_storage::tests::key(&db, "unlinked-pages").await;
    let mut expected = Vec::new();
    for index in 0..8_i64 {
        let request_id = Uuid::from_u128(100 + index as u128);
        let created_at = 1 + index / 3;
        if index % 2 == 0 {
            sqlx::query("INSERT INTO request_records (id,tenant_id,key_id,created_at,completed_at,protocol,model,status_code,duration_ms,input_tokens,output_tokens,cost_micros,request_object,response_object,reservation_id) VALUES ($1,$2,$3,$4,$4,'openai-responses','fixture',200,1,2,3,7,'memory://request','memory://response',$1)")
                .bind(request_id.to_string()).bind(owner.tenant_id.to_string()).bind(owner.key_id.to_string()).bind(created_at)
                .execute(&db.pool).await.unwrap();
        } else {
            sqlx::query("INSERT INTO session_archive_unlinked_requests (tenant_id,source,external_request_id,archive_request_id,key_id,principal_id,source_started_at,protocol,model,input_tokens,output_tokens,imported_at) VALUES ($1,'fixture',$2,$2,$3,$4,$5,'openai-responses','fixture',2,3,$5)")
                .bind(owner.tenant_id.to_string()).bind(request_id.to_string()).bind(owner.key_id.to_string()).bind(owner.principal_id.to_string()).bind(created_at)
                .execute(&db.pool).await.unwrap();
        }
        expected.push((created_at, request_id));
    }
    expected.sort_unstable();
    expected.reverse();
    let bucket = format!("unlinked:{}", owner.key_id);
    let mut filter = ConversationDetailFilter {
        limit: 3,
        before_created_at: None,
        before_request_id: None,
    };
    let mut actual = Vec::new();
    for page in 0..3 {
        let detail = db
            .logical_session_detail(owner.tenant_id, owner.key_id, &bucket, filter.clone())
            .await
            .unwrap();
        assert_eq!(detail.session_id, bucket);
        assert!(detail.unlinked);
        assert_eq!(detail.cluster_id, None);
        assert!(detail.edges.is_empty());
        assert!(detail.requests.iter().all(|request| {
            request.unlinked
                && request
                    .request
                    .session_context
                    .as_ref()
                    .is_some_and(|context| context.session_id.is_none())
        }));
        actual.extend(
            detail
                .requests
                .iter()
                .rev()
                .map(|entry| (entry.request.created_at, entry.request.request_id)),
        );
        assert_eq!(detail.has_more, page < 2);
        if let Some(cursor) = detail.next_cursor {
            filter.before_created_at = Some(cursor.before_created_at);
            filter.before_request_id = Some(cursor.before_request_id);
        }
    }
    assert_eq!(actual, expected);
    for (tenant, session) in [
        (owner.tenant_id, format!("unlinked:{}", Uuid::now_v7())),
        (Uuid::now_v7(), bucket),
    ] {
        assert!(matches!(
            db.logical_session_detail(tenant, owner.key_id, &session, filter.clone())
                .await,
            Err(AppError::NotFound)
        ));
    }
}

#[test]
fn candidate_first_dispatch_is_only_the_unfiltered_first_page() {
    use super::super::session_analytics::should_use_candidate_first_page;

    assert!(should_use_candidate_first_page(true, false, "all", "", ""));
    assert!(!should_use_candidate_first_page(true, true, "all", "", ""));
    assert!(!should_use_candidate_first_page(
        true, false, "active", "", ""
    ));
    assert!(!should_use_candidate_first_page(
        true,
        false,
        "has_errors",
        "",
        ""
    ));
    assert!(!should_use_candidate_first_page(
        true,
        false,
        "all",
        "gpt-5.6-sol",
        ""
    ));
    assert!(!should_use_candidate_first_page(
        true, false, "all", "", "session%"
    ));
    assert!(!should_use_candidate_first_page(
        false, false, "all", "", ""
    ));
}

#[tokio::test]
async fn sqlite_operator_sessions_keep_a_stable_retired_credential_identity() {
    let directory = tempfile::tempdir().expect("temporary SQLite directory");
    let database_url = format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("retired-session-key.db").display()
    );
    let database = Database::connect(&database_url)
        .await
        .expect("connect SQLite database");
    database.migrate().await.expect("migrate SQLite database");
    let issued = database
        .create_key(
            CreateKeyInput {
                tenant_external_id: "retired-session-tenant".into(),
                principal_external_id: "retired-session-principal".into(),
                alias: "legacy API2 alias that must disappear".into(),
                currency: "USD".into(),
                policy: KeyPolicy {
                    allowed_models: vec!["*".into()],
                    ..KeyPolicy::default()
                },
                initial_balance: Decimal::TEN,
                idempotency_key: None,
            },
            PEPPER,
        )
        .await
        .expect("create retired session key");
    let key = database
        .authenticate_key(&issued.key, PEPPER)
        .await
        .expect("authenticate retired session key");
    let cluster_id = Uuid::now_v7();
    sqlx::query(
        "INSERT INTO conversation_clusters (id, tenant_id, principal_id, created_at, updated_at) VALUES ($1, $2, $3, 10, 20)",
    )
    .bind(cluster_id.to_string())
    .bind(key.tenant_id.to_string())
    .bind(key.principal_id.to_string())
    .execute(&database.pool)
    .await
    .expect("insert retained conversation cluster");
    sqlx::query(
        "INSERT INTO conversation_key_clusters (key_id, cluster_id, updated_at, request_count, candidate_edge_count) VALUES ($1, $2, 20, 1, 0)",
    )
    .bind(key.key_id.to_string())
    .bind(cluster_id.to_string())
    .execute(&database.pool)
    .await
    .expect("insert retained conversation archive");
    sqlx::query(
        "INSERT INTO session_usage_totals (tenant_id, key_id, session_id, currency, last_activity_at, requests, errors, input_tokens, output_tokens, cached_input_tokens, cache_write_tokens, generation_units, duration_count, duration_sum_ms, cost_micros) VALUES ($1, $2, $3, 'USD', 20, 1, 0, 3, 4, 0, 0, 0, 1, 5, 7)",
    )
    .bind(key.tenant_id.to_string())
    .bind(key.key_id.to_string())
    .bind(cluster_id.to_string())
    .execute(&database.pool)
    .await
    .expect("insert retained session usage");
    sqlx::query("DELETE FROM key_records WHERE id = $1")
        .bind(key.key_id.to_string())
        .execute(&database.pool)
        .await
        .expect("physically remove retired key");

    let sessions = database
        .operator_recent_sessions(
            "retired-session-tenant",
            LogicalSessionListFilter {
                limit: 10,
                state: "all".into(),
                ..Default::default()
            },
        )
        .await
        .expect("list retained operator sessions");
    assert_eq!(sessions.len(), 1);
    assert_eq!(sessions[0].key_id, key.key_id);
    assert_eq!(sessions[0].key_alias, "__retired_credential__");
    assert!(!sessions[0].key_alias.contains("API2"));

    database
        .request_session_title(key.tenant_id, key.key_id, cluster_id)
        .await
        .unwrap();
    let title_job = database
        .claim_session_title(Uuid::now_v7())
        .await
        .unwrap()
        .unwrap();
    database
        .finish_session_title(&title_job, Some("Session reading diagnosis"), None)
        .await
        .unwrap();
    let title_filter = LogicalSessionListFilter {
        limit: 10,
        state: "all".into(),
        query: Some("session reading".into()),
        ..Default::default()
    };
    let named = database
        .operator_recent_sessions("retired-session-tenant", title_filter.clone())
        .await
        .unwrap();
    assert_eq!(
        named.len(),
        1,
        "generated titles participate in filtered session lists"
    );
    assert_eq!(
        named[0].session_name.as_deref(),
        Some("Session reading diagnosis")
    );
    let named_batch = database
        .operator_session_summaries(
            "retired-session-tenant",
            &[(key.key_id, cluster_id.to_string())],
            title_filter,
        )
        .await
        .unwrap();
    assert_eq!(
        named_batch.len(),
        1,
        "realtime summary filtering uses the same generated-title search"
    );
    assert!(
        database
            .operator_recent_sessions(
                "retired-session-tenant",
                LogicalSessionListFilter {
                    limit: 10,
                    state: "all".into(),
                    query: Some("unrelated title".into()),
                    ..Default::default()
                }
            )
            .await
            .unwrap()
            .is_empty()
    );

    let detail = database
        .operator_logical_session_detail(
            "retired-session-tenant",
            key.key_id,
            &cluster_id.to_string(),
            ConversationDetailFilter {
                limit: 100,
                before_created_at: None,
                before_request_id: None,
            },
        )
        .await
        .expect("read retained operator session detail after credential purge");
    assert_eq!(detail.session_id, cluster_id.to_string());
}

#[tokio::test]
async fn postgres_candidate_first_sessions_match_reference_and_ignore_old_history_growth() {
    let Ok(database_url) = std::env::var("MTC_TEST_POSTGRES_URL") else {
        eprintln!("MTC_TEST_POSTGRES_URL is unset; skipping PostgreSQL session plan contract");
        return;
    };
    // EXPLAIN measures physical work across tenants. Concurrent pagination
    // fixtures must not grow the cluster indexes between the two samples.
    let isolated = crate::db::test_support::PostgresTestDatabase::create(&database_url).await;
    let database_url = isolated.url().to_owned();
    let mut config = Config::for_test(database_url.clone());
    config.key_pepper = String::from_utf8(PEPPER.to_vec()).expect("UTF-8 pepper");
    let state = AppState::initialize(config)
        .await
        .expect("initialize PostgreSQL state");
    let unique = Uuid::now_v7();
    let tenant_external_id = format!("session-candidate-pg-{unique}");
    let issued = state
        .db
        .create_key(
            CreateKeyInput {
                tenant_external_id: tenant_external_id.clone(),
                principal_external_id: "postgres-scale-a".into(),
                alias: "PostgreSQL scale A".into(),
                currency: "USD".into(),
                policy: KeyPolicy {
                    allowed_models: vec!["*".into()],
                    ..KeyPolicy::default()
                },
                initial_balance: Decimal::TEN,
                idempotency_key: None,
            },
            PEPPER,
        )
        .await
        .expect("create PostgreSQL key");
    let key = state
        .db
        .authenticate_key(&issued.key, PEPPER)
        .await
        .expect("authenticate PostgreSQL key");
    let second_issued = state
        .db
        .create_key(
            CreateKeyInput {
                tenant_external_id: tenant_external_id.clone(),
                principal_external_id: "postgres-scale-b".into(),
                alias: "PostgreSQL scale B".into(),
                currency: "USD".into(),
                policy: KeyPolicy {
                    allowed_models: vec!["*".into()],
                    ..KeyPolicy::default()
                },
                initial_balance: Decimal::TEN,
                idempotency_key: None,
            },
            PEPPER,
        )
        .await
        .expect("create second PostgreSQL key");
    let second_key = state
        .db
        .authenticate_key(&second_issued.key, PEPPER)
        .await
        .expect("authenticate second PostgreSQL key");
    sqlx::any::install_default_drivers();
    let pool = AnyPool::connect(&database_url)
        .await
        .expect("connect PostgreSQL pool");
    let plan_pool = PgPool::connect(&database_url)
        .await
        .expect("connect PostgreSQL plan pool");
    let historical_cluster_id = Uuid::now_v7();
    let base = unix_millis();
    let historical_base = base - 3 * 24 * 60 * 60 * 1_000;
    let seed = unique.to_string();

    sqlx::query(
        "INSERT INTO conversation_clusters (id, tenant_id, principal_id, explicit_session_id, created_at, updated_at) VALUES ($1, $2, $3, 'postgres-large-session', $4, $5)",
    )
    .bind(historical_cluster_id.to_string())
    .bind(key.tenant_id.to_string())
    .bind(key.principal_id.to_string())
    .bind(historical_base)
    .bind(historical_base + 10_001)
    .execute(&pool)
    .await
    .expect("PostgreSQL historical cluster");
    insert_history(
        &pool,
        &key,
        historical_cluster_id,
        historical_base,
        &seed,
        1,
        1_001,
    )
    .await;
    sqlx::query(
        "INSERT INTO conversation_key_clusters (key_id, cluster_id, explicit_session_id, updated_at, request_count, candidate_edge_count) VALUES ($1, $2, 'postgres-large-session', $3, 10001, 0)",
    )
    .bind(key.key_id.to_string())
    .bind(historical_cluster_id.to_string())
    .bind(historical_base + 10_001)
    .execute(&pool)
    .await
    .expect("PostgreSQL historical stats_write");

    let completed_session = Uuid::now_v7();
    let active_session = Uuid::now_v7();
    let archive_session = Uuid::now_v7();
    let shared_session = Uuid::now_v7();
    let unlinked_session = format!("unlinked:{}", second_key.key_id);
    let completed_request = Uuid::now_v7();
    let active_request = Uuid::now_v7();
    sqlx::query(
        "INSERT INTO session_usage_totals (tenant_id, key_id, session_id, currency, last_activity_at, requests, errors, input_tokens, output_tokens, duration_count, duration_sum_ms, cost_micros) VALUES ($1,$2,$3,'USD',$4,2,1,20,10,2,40,100), ($1,$2,$3,'EUR',$4 - 1,1,0,3,4,1,5,200)",
    )
    .bind(key.tenant_id.to_string())
    .bind(key.key_id.to_string())
    .bind(completed_session.to_string())
    .bind(base + 300)
    .execute(&pool)
    .await
    .expect("completed multi-currency session totals");
    sqlx::query(
        "INSERT INTO session_usage_totals (tenant_id,key_id,session_id,currency,last_activity_at,requests,errors,input_tokens,output_tokens,duration_count,duration_sum_ms,cost_micros) VALUES ($1,$2,$3,'USD',$4,1,0,5,6,1,9,25)",
    )
    .bind(key.tenant_id.to_string())
    .bind(second_key.key_id.to_string())
    .bind(&unlinked_session)
    // Generation usage can advance the bucket beyond its newest native row.
    .bind(base + 251)
    .execute(&pool)
    .await
    .expect("completed unlinked session totals");
    sqlx::query(
        "INSERT INTO request_records (id, tenant_id, key_id, created_at, completed_at, protocol, model, status_code, duration_ms, input_tokens, output_tokens, cost_micros, request_object, response_object, reservation_id, conversation_cluster_id) VALUES ($1,$2,$3,$4,$5,'openai-responses','gpt-completed',500,12,20,10,100,'memory://request','memory://response',$6,$7), ($8,$2,$9,$10,NULL,'anthropic-messages','claude-active',NULL,NULL,0,0,0,'memory://request',NULL,$11,$12)",
    )
    .bind(completed_request.to_string())
    .bind(key.tenant_id.to_string())
    .bind(key.key_id.to_string())
    .bind(base + 300)
    .bind(base + 312)
    .bind(Uuid::now_v7().to_string())
    .bind(completed_session.to_string())
    .bind(active_request.to_string())
    .bind(second_key.key_id.to_string())
    .bind(base + 200)
    .bind(Uuid::now_v7().to_string())
    .bind(active_session.to_string())
    .execute(&pool)
    .await
    .expect("live completed and active session metadata");
    sqlx::query("UPDATE request_records SET proxy_owner_expires_at = $1 WHERE id = $2")
        .bind(i64::MAX)
        .bind(active_request.to_string())
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query(
        "INSERT INTO request_records (id,tenant_id,key_id,created_at,completed_at,protocol,model,status_code,duration_ms,input_tokens,output_tokens,cost_micros,request_object,response_object,reservation_id) VALUES ($1,$2,$3,$4,$5,'openai-responses','gpt-unlinked',NULL,9,5,6,25,'memory://request','memory://response',$6)",
    )
    .bind(Uuid::now_v7().to_string())
    .bind(key.tenant_id.to_string())
    .bind(second_key.key_id.to_string())
    .bind(base + 250)
    .bind(base + 259)
    .bind(Uuid::now_v7().to_string())
    .execute(&pool)
    .await
    .expect("completed unlinked session metadata");
    sqlx::query(
        "INSERT INTO session_archive_totals (tenant_id,key_id,session_id,last_activity_at,requests,errors,input_tokens,output_tokens,duration_count,duration_sum_ms) VALUES ($1,$2,$3,$4,2,1,7,9,2,30)",
    )
    .bind(key.tenant_id.to_string())
    .bind(key.key_id.to_string())
    .bind(archive_session.to_string())
    .bind(base + 100)
    .execute(&pool)
    .await
    .expect("archive session totals");
    sqlx::query(
        "INSERT INTO session_archive_unlinked_requests (tenant_id,source,external_request_id,archive_request_id,key_id,principal_id,conversation_cluster_id,source_started_at,source_completed_at,protocol,model,status_code,duration_ms,input_tokens,output_tokens,error_code,imported_at) VALUES ($1,'fixture',$2,$3,$4,$5,$6,$7,$7,'openai-responses','gpt-archive',429,15,7,9,'rate_limit',$7)",
    )
    .bind(key.tenant_id.to_string())
    .bind(format!("archive-{unique}"))
    .bind(Uuid::now_v7().to_string())
    .bind(key.key_id.to_string())
    .bind(key.principal_id.to_string())
    .bind(archive_session.to_string())
    .bind(base + 100)
    .execute(&pool)
    .await
    .expect("archive session metadata");
    sqlx::query(
        "INSERT INTO conversation_key_clusters (key_id,cluster_id,updated_at,request_count,candidate_edge_count) VALUES ($1,$3,$4,1,0), ($2,$3,$4,1,0)",
    )
    .bind(key.key_id.to_string())
    .bind(second_key.key_id.to_string())
    .bind(shared_session.to_string())
    .bind(base)
    .execute(&pool)
    .await
    .expect("same-time same-session cross-key buckets");
    analyze_session_sources(&pool).await;

    let before_plan = explain_candidate_first(&plan_pool, key.tenant_id, "", 6).await;
    let before_buffers = shared_buffers(&before_plan);

    insert_history(
        &pool,
        &key,
        historical_cluster_id,
        historical_base,
        &seed,
        1_002,
        10_001,
    )
    .await;
    analyze_session_sources(&pool).await;

    let history_partitions = sqlx::query_scalar::<_, String>(
        "SELECT DISTINCT tableoid::regclass::TEXT FROM request_records WHERE tenant_id = $1 AND key_id = $2 AND conversation_cluster_id = $3",
    )
    .bind(key.tenant_id.to_string())
    .bind(key.key_id.to_string())
    .bind(historical_cluster_id.to_string())
    .fetch_all(&pool)
    .await
    .expect("historical request partitions");
    assert_session_latest_indexes(&plan_pool, &history_partitions).await;
    let after_plan = explain_candidate_first(&plan_pool, key.tenant_id, "", 6).await;
    let after_buffers = shared_buffers(&after_plan);
    assert_relations_returned_no_rows(&after_plan, &history_partitions);
    assert!(
        after_buffers <= before_buffers + 128,
        "growing an excluded session from 1k to 10k requests must not grow first-page buffers proportionally (before={before_buffers}, after={after_buffers}): {after_plan}"
    );

    let filter = LogicalSessionListFilter {
        limit: 5,
        state: "all".into(),
        ..Default::default()
    };
    let candidate_first = state
        .db
        .operator_recent_sessions(&tenant_external_id, filter.clone())
        .await
        .expect("candidate-first PostgreSQL session page");
    let reference = state
        .db
        .recent_sessions_reference_for_test(&key.tenant_id.to_string(), filter)
        .await
        .expect("reference PostgreSQL session page");
    assert_eq!(candidate_first.len(), 6);
    assert_eq!(
        serde_json::to_value(&candidate_first).expect("candidate-first JSON"),
        serde_json::to_value(&reference).expect("reference JSON"),
        "the optimized first page must preserve every returned summary field"
    );
    assert!(
        candidate_first
            .iter()
            .all(|session| session.cluster_id != Some(historical_cluster_id)),
        "the older large-history session must fall outside the first candidate page"
    );

    let exact_summaries = state
        .db
        .operator_session_summaries(
            &tenant_external_id,
            &[
                (key.key_id, completed_session.to_string()),
                (key.key_id, historical_cluster_id.to_string()),
                (second_key.key_id, active_session.to_string()),
                (key.key_id, Uuid::now_v7().to_string()),
            ],
            LogicalSessionListFilter {
                state: "all".into(),
                ..Default::default()
            },
        )
        .await
        .expect("exact session summary batch");
    assert_eq!(exact_summaries.len(), 3, "missing identities are omitted");
    assert!(
        exact_summaries
            .iter()
            .any(|session| session.cluster_id == Some(historical_cluster_id)),
        "identity lookup is independent of first-page membership"
    );
    let exact_completed = exact_summaries
        .iter()
        .find(|session| session.cluster_id == Some(completed_session))
        .expect("exact completed summary");
    let listed_completed = candidate_first
        .iter()
        .find(|session| session.cluster_id == Some(completed_session))
        .expect("listed completed summary");
    assert_eq!(
        serde_json::to_value(exact_completed).expect("exact summary JSON"),
        serde_json::to_value(listed_completed).expect("listed summary JSON"),
        "identity lookup must preserve the list summary contract"
    );
    let active_only = state
        .db
        .operator_session_summaries(
            &tenant_external_id,
            &[
                (key.key_id, completed_session.to_string()),
                (second_key.key_id, active_session.to_string()),
                (second_key.key_id, unlinked_session.clone()),
            ],
            LogicalSessionListFilter {
                state: "active".into(),
                ..Default::default()
            },
        )
        .await
        .expect("filtered exact session summary batch");
    assert_eq!(active_only.len(), 1);
    assert_eq!(active_only[0].cluster_id, Some(active_session));

    let completed = candidate_first
        .iter()
        .find(|session| session.cluster_id == Some(completed_session))
        .expect("completed mixed-source summary");
    assert_eq!(completed.model, "gpt-completed");
    assert_eq!(completed.protocol, "openai-responses");
    assert_eq!(completed.last_status, "error");
    assert_eq!(completed.active_requests, 0);
    assert_eq!(completed.requests, 3);
    assert_eq!(completed.errors, 1);
    assert_eq!(completed.input_tokens, 23);
    assert_eq!(completed.output_tokens, 14);
    assert_eq!(completed.avg_duration_ms, Some(15.0));
    assert_eq!(
        serde_json::to_value(&completed.costs).expect("multi-currency costs"),
        serde_json::json!([
            {"currency": "EUR", "cost": "0.0002"},
            {"currency": "USD", "cost": "0.0001"}
        ])
    );

    let active = candidate_first
        .iter()
        .find(|session| session.cluster_id == Some(active_session))
        .expect("active mixed-source summary");
    assert_eq!(active.model, "claude-active");
    assert_eq!(active.protocol, "anthropic-messages");
    assert_eq!(active.last_status, "active");
    assert_eq!(active.active_requests, 1);
    assert_eq!(active.requests, 0);

    let unlinked = candidate_first
        .iter()
        .find(|session| session.session_id == unlinked_session)
        .expect("completed unlinked summary");
    assert!(unlinked.unlinked);
    assert_eq!(unlinked.cluster_id, None);
    assert_eq!(unlinked.last_activity_at, base + 251);
    assert_eq!(unlinked.model, "gpt-unlinked");
    assert_eq!(unlinked.last_status, "unknown");
    assert_eq!(unlinked.requests, 1);

    let archived = candidate_first
        .iter()
        .find(|session| session.cluster_id == Some(archive_session))
        .expect("archive mixed-source summary");
    assert_eq!(archived.model, "gpt-archive");
    assert_eq!(archived.last_status, "error");
    assert_eq!(archived.archived_only_requests, 2);
    assert_eq!(archived.archived_only_errors, 1);
    assert_eq!(archived.archived_only_input_tokens, 7);
    assert_eq!(archived.archived_only_output_tokens, 9);
    assert_eq!(archived.archived_only_avg_duration_ms, Some(15.0));

    let mut shared_keys = [key.key_id, second_key.key_id];
    shared_keys.sort_by_key(ToString::to_string);
    shared_keys.reverse();
    assert_eq!(candidate_first[4].cluster_id, Some(shared_session));
    assert_eq!(candidate_first[4].last_activity_at, base);
    assert_eq!(candidate_first[4].key_id, shared_keys[0]);
    assert_eq!(candidate_first[5].cluster_id, Some(shared_session));
    assert_eq!(candidate_first[5].last_activity_at, base);
    assert_eq!(candidate_first[5].key_id, shared_keys[1]);

    let page_one = &candidate_first[..5];
    let cursor = page_one.last().expect("visible first-page boundary");
    let page_two = state
        .db
        .operator_recent_sessions(
            &tenant_external_id,
            LogicalSessionListFilter {
                limit: 5,
                cursor: Some((
                    cursor.last_activity_at,
                    cursor.session_id.clone(),
                    cursor.key_id.to_string(),
                )),
                state: "all".into(),
                ..Default::default()
            },
        )
        .await
        .expect("full three-field cursor page");
    assert_eq!(page_two.len(), 2);
    assert_eq!(page_two[0].cluster_id, Some(shared_session));
    assert_eq!(page_two[0].key_id, shared_keys[1]);
    assert_eq!(page_two[1].cluster_id, Some(historical_cluster_id));
    let identities = page_one
        .iter()
        .chain(&page_two)
        .map(|session| (session.session_id.clone(), session.key_id))
        .collect::<std::collections::HashSet<_>>();
    assert_eq!(
        identities.len(),
        7,
        "full cursor must neither lose nor repeat rows"
    );

    let legacy_error = state
        .db
        .operator_recent_sessions(
            &tenant_external_id,
            LogicalSessionListFilter {
                limit: 4,
                cursor: Some((base, shared_session.to_string(), String::new())),
                legacy_cursor: true,
                state: "all".into(),
                ..Default::default()
            },
        )
        .await
        .expect_err("unscoped legacy cursor must fail closed");
    assert!(matches!(
        legacy_error,
        AppError::BadRequest(message)
            if message == "legacy session cursor requires key_id; refresh and use the returned three-field cursor"
    ));

    // A terminal 2xx response can still carry client-side failure evidence. The
    // session detail stats write must apply the same displayed-cost rule as the
    // request list instead of exposing the stored not-observed amount.
    let cancelled_session = Uuid::now_v7();
    let cancelled_request = Uuid::now_v7();
    sqlx::query(
        "INSERT INTO conversation_key_clusters (key_id, cluster_id, explicit_session_id, updated_at, request_count, candidate_edge_count) VALUES ($1, $2, 'postgres-cancelled-session', $3, 1, 0)",
    )
    .bind(key.key_id.to_string())
    .bind(cancelled_session.to_string())
    .bind(base + 400)
    .execute(&pool)
    .await
    .expect("2xx error-code session stats_write");
    sqlx::query(
        "INSERT INTO request_records (id, tenant_id, key_id, created_at, completed_at, protocol, model, status_code, duration_ms, input_tokens, cached_input_tokens, cache_write_tokens, output_tokens, cost_micros, currency, usage_basis, error_code, request_object, response_object, reservation_id, conversation_cluster_id) VALUES ($1, $2, $3, $4, $5, 'openai-responses', 'gpt-cancelled', 200, 12, 7, 0, 0, 3, 35000000, 'USD', 'not_observed', 'client_cancelled', 'memory://request', 'memory://response', $6, $7)",
    )
    .bind(cancelled_request.to_string())
    .bind(key.tenant_id.to_string())
    .bind(key.key_id.to_string())
    .bind(base + 400)
    .bind(base + 412)
    .bind(Uuid::now_v7().to_string())
    .bind(cancelled_session.to_string())
    .execute(&pool)
    .await
    .expect("2xx error-code request record");
    let detail = state
        .db
        .logical_session_detail(
            key.tenant_id,
            key.key_id,
            &cancelled_session.to_string(),
            ConversationDetailFilter {
                limit: 10,
                before_created_at: None,
                before_request_id: None,
            },
        )
        .await
        .expect("2xx error-code session detail");
    let request = detail
        .requests
        .iter()
        .find(|request| request.request.request_id == cancelled_request)
        .expect("2xx error-code session request");
    assert_eq!(request.request.status_code, Some(200));
    assert_eq!(
        request.request.error_code.as_deref(),
        Some("client_cancelled")
    );
    assert_eq!(request.request.cost, "0");
    assert_eq!(request.request.billing.cost.as_deref(), Some("0"));
    plan_pool.close().await;
    pool.close().await;
    state.db.close().await;
    isolated.cleanup().await;
}

#[tokio::test]
async fn postgres_public_session_and_conversation_lists_preserve_page_boundaries() {
    let Ok(database_url) = std::env::var("MTC_TEST_POSTGRES_URL") else {
        eprintln!("MTC_TEST_POSTGRES_URL is unset; skipping PostgreSQL list pagination contract");
        return;
    };
    let mut config = Config::for_test(database_url.clone());
    config.key_pepper = String::from_utf8(PEPPER.to_vec()).expect("UTF-8 pepper");
    let state = AppState::initialize(config)
        .await
        .expect("initialize PostgreSQL state");
    let unique = Uuid::now_v7();
    let issued = state
        .db
        .create_key(
            CreateKeyInput {
                tenant_external_id: format!("session-cap-pg-{unique}"),
                principal_external_id: "postgres-cap".into(),
                alias: "PostgreSQL cap".into(),
                currency: "USD".into(),
                policy: KeyPolicy {
                    allowed_models: vec!["*".into()],
                    ..KeyPolicy::default()
                },
                initial_balance: Decimal::TEN,
                idempotency_key: None,
            },
            PEPPER,
        )
        .await
        .expect("create PostgreSQL cap key");
    let key = state
        .db
        .authenticate_key(&issued.key, PEPPER)
        .await
        .expect("authenticate PostgreSQL cap key");
    sqlx::any::install_default_drivers();
    let pool = AnyPool::connect(&database_url)
        .await
        .expect("connect PostgreSQL cap pool");
    let base = unix_millis();
    let seed = unique.to_string();
    sqlx::query(
        "WITH source AS (SELECT value, md5($4 || value::TEXT) AS hash FROM generate_series(1, 101) value), rows AS (SELECT value, substring(hash FROM 1 FOR 8) || '-' || substring(hash FROM 9 FOR 4) || '-7' || substring(hash FROM 14 FOR 3) || '-8' || substring(hash FROM 18 FOR 3) || '-' || substring(hash FROM 21 FOR 12) AS id FROM source) INSERT INTO conversation_clusters (id, tenant_id, principal_id, created_at, updated_at) SELECT id, $1, $2, $3 + value, $3 + value FROM rows",
    )
    .bind(key.tenant_id.to_string())
    .bind(key.principal_id.to_string())
    .bind(base)
    .bind(&seed)
    .execute(&pool)
    .await
    .expect("PostgreSQL capped-list clusters");
    sqlx::query(
        "WITH source AS (SELECT value, md5($3 || value::TEXT) AS hash FROM generate_series(1, 101) value), rows AS (SELECT value, substring(hash FROM 1 FOR 8) || '-' || substring(hash FROM 9 FOR 4) || '-7' || substring(hash FROM 14 FOR 3) || '-8' || substring(hash FROM 18 FOR 3) || '-' || substring(hash FROM 21 FOR 12) AS id FROM source) INSERT INTO conversation_key_clusters (key_id, cluster_id, updated_at, request_count, candidate_edge_count) SELECT $1, id, $2 + value, 1, 0 FROM rows",
    )
    .bind(key.key_id.to_string())
    .bind(base)
    .bind(&seed)
    .execute(&pool)
    .await
    .expect("PostgreSQL capped-list buckets");

    async fn read_page(state: &AppState, credential: &str, uri: &str) -> Value {
        let response = api::router(state.clone())
            .oneshot(
                Request::builder()
                    .uri(uri)
                    .header(header::AUTHORIZATION, format!("Bearer {credential}"))
                    .body(Body::empty())
                    .expect("PostgreSQL list request"),
            )
            .await
            .expect("PostgreSQL list response");
        assert_eq!(response.status(), StatusCode::OK);
        serde_json::from_slice(
            &to_bytes(response.into_body(), 1024 * 1024)
                .await
                .expect("bounded PostgreSQL list body"),
        )
        .expect("PostgreSQL list JSON")
    }

    let all = read_page(&state, &issued.key, "/self/v1/conversations?limit=999").await;
    let all = all.as_array().expect("conversation array");
    assert_eq!(all.len(), 101);
    let first = read_page(&state, &issued.key, "/self/v1/conversations?limit=100").await;
    let first = first.as_array().expect("first conversation page");
    assert_eq!(first.len(), 100);
    let boundary = first.last().expect("last visible conversation");
    let last = read_page(
        &state,
        &issued.key,
        &format!(
            "/self/v1/conversations?limit=100&before_updated_at={}&before_cluster_id={}",
            boundary["updated_at"].as_i64().expect("conversation time"),
            boundary["cluster_id"].as_str().expect("conversation ID"),
        ),
    )
    .await;
    let last = last.as_array().expect("last conversation page");
    assert_eq!(last.len(), 1);
    let ids = |rows: &[Value], field: &str| {
        rows.iter()
            .map(|row| {
                let id = row[field].as_str().expect("non-null list identity");
                assert!(!id.is_empty());
                id.to_owned()
            })
            .collect::<Vec<_>>()
    };
    let all_ids = ids(all, "cluster_id");
    assert_eq!(
        all_ids
            .iter()
            .collect::<std::collections::HashSet<_>>()
            .len(),
        101
    );
    let mut paged_ids = ids(first, "cluster_id");
    paged_ids.extend(ids(last, "cluster_id"));
    assert_eq!(paged_ids, all_ids);

    let all = read_page(&state, &issued.key, "/self/v1/sessions?limit=999").await;
    let all_rows = all["sessions"].as_array().expect("all sessions");
    assert_eq!(all_rows.len(), 101);
    assert!(all["next_cursor"].is_null());
    let first = read_page(&state, &issued.key, "/self/v1/sessions?limit=100").await;
    let first_rows = first["sessions"].as_array().expect("first session page");
    assert_eq!(first_rows.len(), 100);
    let boundary = first_rows.last().expect("last visible session");
    let cursor = &first["next_cursor"];
    assert_eq!(
        cursor["before_last_activity_at"],
        boundary["last_activity_at"]
    );
    assert_eq!(cursor["before_session_id"], boundary["session_id"]);
    assert_eq!(cursor["before_key_id"], boundary["key_id"]);
    let last = read_page(
        &state,
        &issued.key,
        &format!(
            "/self/v1/sessions?limit=100&before_last_activity_at={}&before_session_id={}&before_key_id={}",
            cursor["before_last_activity_at"].as_i64().expect("session time"),
            cursor["before_session_id"].as_str().expect("session ID"),
            cursor["before_key_id"].as_str().expect("session key"),
        ),
    )
    .await;
    let last_rows = last["sessions"].as_array().expect("last session page");
    assert_eq!(last_rows.len(), 1);
    assert!(last["next_cursor"].is_null());
    let all_ids = ids(all_rows, "session_id");
    assert_eq!(
        all_ids
            .iter()
            .collect::<std::collections::HashSet<_>>()
            .len(),
        101
    );
    let mut paged_ids = ids(first_rows, "session_id");
    paged_ids.extend(ids(last_rows, "session_id"));
    assert_eq!(paged_ids, all_ids);

    // The ClickHouse list reads the PG directory before merging history.
    // A historical name is a search term, not the displayed session title.
    sqlx::query(
        "INSERT INTO conversation_observations
         (id,cluster_id,request_id,key_id,atom_hashes_json,created_at,inference_version,session_name)
         VALUES ($1,$2,$3,$4,'{\"context_prefix_v1\":null,\"atom_count\":0}',$5,2,'previous name')",
    )
    .bind(Uuid::now_v7().to_string())
    .bind(&all_ids[0])
    .bind(Uuid::now_v7().to_string())
    .bind(key.key_id.to_string())
    .bind(base)
    .execute(&pool)
    .await
    .unwrap();
    let mut filter = LogicalSessionListFilter {
        key_id: Some(key.key_id),
        ..Default::default()
    };
    let directory = state
        .db
        .history_session_directory(key.tenant_id, &filter, None)
        .await
        .unwrap();
    assert_eq!(directory.len(), 101);
    assert!(directory.iter().all(|entry| entry.names.is_empty()));
    filter.query = Some("previous".into());
    let named = state
        .db
        .history_session_directory(key.tenant_id, &filter, None)
        .await
        .unwrap();
    let entry = named
        .iter()
        .find(|entry| entry.session_id == all_ids[0])
        .unwrap();
    assert_eq!(entry.names, ["previous name"]);
    let pairs = [
        (key.key_id, all_ids[0].clone()),
        (Uuid::now_v7(), all_ids[1].clone()),
    ];
    let exact = state
        .db
        .history_session_directory(key.tenant_id, &filter, Some(&pairs))
        .await
        .unwrap();
    assert_eq!(exact.len(), 1);
    assert_eq!(exact[0].session_id, all_ids[0]);
    assert_eq!(exact[0].names, ["previous name"]);
    filter.key_id = Some(Uuid::now_v7());
    assert!(
        state
            .db
            .history_session_directory(key.tenant_id, &filter, None)
            .await
            .unwrap()
            .is_empty()
    );
    Box::pin(summary_probe::verify(
        &state,
        &pool,
        &key,
        &all_ids,
        &format!("session-cap-pg-{unique}"),
        base,
    ))
    .await;
}

#[path = "summary_probe.rs"]
mod summary_probe;

async fn insert_history(
    pool: &AnyPool,
    key: &AuthenticatedKey,
    cluster_id: Uuid,
    base: i64,
    seed: &str,
    first: i64,
    last: i64,
) {
    sqlx::query(
        "WITH source AS (SELECT value, md5($7 || value::TEXT) AS hash FROM generate_series($5, $6) value), rows AS (SELECT value, substring(hash FROM 1 FOR 8) || '-' || substring(hash FROM 9 FOR 4) || '-7' || substring(hash FROM 14 FOR 3) || '-8' || substring(hash FROM 18 FOR 3) || '-' || substring(hash FROM 21 FOR 12) AS id FROM source) INSERT INTO request_records (id, tenant_id, key_id, created_at, protocol, model, proxy_owner_expires_at, input_tokens, output_tokens, cost_micros, request_object, reservation_id, conversation_cluster_id) SELECT id, $1, $2, $3 + value, 'openai-responses', 'gpt-scale', $3 + value, 1, 1, 1, 'memory://request', id, $4 FROM rows",
    )
    .bind(key.tenant_id.to_string())
    .bind(key.key_id.to_string())
    .bind(base)
    .bind(cluster_id.to_string())
    .bind(first)
    .bind(last)
    .bind(seed)
    .execute(pool)
    .await
    .expect("PostgreSQL request history range");
}

async fn analyze_session_sources(pool: &AnyPool) {
    for table in [
        "conversation_key_clusters",
        "request_records",
        "session_usage_totals",
        "session_archive_totals",
    ] {
        let statement = format!("ANALYZE {table}");
        sqlx::query(sqlx::AssertSqlSafe(statement))
            .execute(pool)
            .await
            .expect("analyze PostgreSQL session source");
    }
}

async fn explain_candidate_first(
    pool: &PgPool,
    tenant_id: Uuid,
    key_id: &str,
    limit: i64,
) -> Value {
    let statement = format!(
        "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON, TIMING OFF) {}",
        super::super::session_analytics::session_activity_sql(
            DatabaseBackend::PostgreSql,
            super::super::session_analytics::RECENT_SESSIONS_FIRST_PAGE_SQL,
        )
    );
    let row = sqlx::query(sqlx::AssertSqlSafe(statement))
        .bind(tenant_id.to_string())
        .bind(key_id)
        .bind(limit)
        .fetch_one(pool)
        .await
        .expect("explain actual candidate-first session query");
    let raw = row
        .try_get_unchecked::<String, _>(0)
        .expect("PostgreSQL JSON plan text");
    serde_json::from_str(&raw).expect("structured PostgreSQL JSON plan")
}

fn plan_root(plan: &Value) -> &Value {
    plan.as_array()
        .and_then(|entries| entries.first())
        .and_then(|entry| entry.get("Plan"))
        .unwrap_or_else(|| panic!("PostgreSQL JSON plan root missing: {plan}"))
}

fn shared_buffers(plan: &Value) -> u64 {
    let root = plan_root(plan);
    let blocks = ["Shared Hit Blocks", "Shared Read Blocks"]
        .into_iter()
        .map(|field| root.get(field).and_then(Value::as_u64).unwrap_or(0))
        .sum();
    assert!(blocks > 0, "shared buffer count missing from plan: {plan}");
    blocks
}

fn assert_relations_returned_no_rows(plan: &Value, relation_names: &[String]) {
    fn visit(node: &Value, relation_names: &[String]) {
        if node
            .get("Relation Name")
            .and_then(Value::as_str)
            .is_some_and(|name| relation_names.iter().any(|candidate| candidate == name))
        {
            assert_eq!(
                node.get("Actual Rows").and_then(Value::as_u64),
                Some(0),
                "an excluded historical request partition returned rows: {node}"
            );
            assert_eq!(
                node.get("Rows Removed by Filter")
                    .and_then(Value::as_u64)
                    .unwrap_or(0),
                0,
                "an excluded historical request partition scanned filtered rows: {node}"
            );
            assert_eq!(
                node.get("Rows Removed by Index Recheck")
                    .and_then(Value::as_u64)
                    .unwrap_or(0),
                0,
                "an excluded historical request partition scanned index rows: {node}"
            );
        }
        if let Some(children) = node.get("Plans").and_then(Value::as_array) {
            for child in children {
                visit(child, relation_names);
            }
        }
    }

    assert!(!relation_names.is_empty(), "historical partition set");
    visit(plan_root(plan), relation_names);
}

async fn assert_session_latest_indexes(pool: &PgPool, relation_names: &[String]) {
    for relation_name in relation_names {
        let attached = sqlx::query_scalar::<_, i64>(
            "SELECT COUNT(DISTINCT parent_index.relname)
                   FROM pg_inherits attachment
                   JOIN pg_class parent_index
                     ON parent_index.oid = attachment.inhparent
                   JOIN pg_index child_index
                     ON child_index.indexrelid = attachment.inhrelid
                  WHERE child_index.indrelid = to_regclass($1)
                    AND child_index.indisvalid
                    AND child_index.indisready
                    AND parent_index.relname IN (
                        'request_records_session_latest_idx',
                        'request_records_unlinked_latest_idx'
                    )",
        )
        .bind(relation_name)
        .fetch_one(pool)
        .await
        .expect("inspect latest-session partition index");
        assert!(
            attached == 2,
            "historical partition lacks attached latest-session indexes: {relation_name}"
        );
    }
}
