use super::super::*;
use crate::conversation::ConversationHints;
use std::time::Duration;

mod archive_binding;
mod cache_coverage;
mod exact_recovery;
mod fact_read;
mod fair_claim;
mod recovery;
mod semantic_isolation;
mod semantic_retry;

async fn fixture_originals(
    database: &Database,
    tenant: Uuid,
    request_id: Uuid,
    request: &serde_json::Value,
    response: Option<&serde_json::Value>,
) {
    let archive = database.body_archive().unwrap();
    for (side, document) in [("request", Some(request)), ("response", response)] {
        if let Some(document) = document {
            fixture_document(database, tenant, request_id, side, document).await;
        } else {
            archive
                .publish_raw_capture_failure(tenant, request_id, side)
                .await
                .unwrap();
        }
    }
}

async fn fixture_document(
    database: &Database,
    tenant: Uuid,
    request_id: Uuid,
    side: &str,
    document: &serde_json::Value,
) -> crate::archive::CasArchiveObject {
    let archive = database.body_archive().unwrap();
    let object = archive
        .put_tenant_content(
            tenant,
            bytes::Bytes::from(serde_json::to_vec(document).unwrap()),
        )
        .await
        .unwrap();
    archive
        .publish_raw_capture(tenant, request_id, side, &object)
        .await
        .unwrap();
    object
}

async fn prepare_fixture_request(database: &Database, tenant: Uuid, request_id: Uuid, owner: Uuid) {
    let archive = database.body_archive().unwrap();
    let object = archive
        .raw_capture_reference(tenant, request_id, "request")
        .await
        .unwrap()
        .unwrap();
    let bytes = archive
        .get_tenant_content(tenant, &object, object.size_bytes as usize)
        .await
        .unwrap();
    let document: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    let atoms = crate::conversation::extract_atoms(&document);
    let nodes = crate::conversation::build_prefix(&atoms);
    assert!(
        database
            .prepare_session_body_archive(owner, request_id, atoms, &nodes, &[])
            .await
            .unwrap()
    );
}

#[tokio::test]
async fn sqlite_deferred_session_body_retries_after_terminal_completion() {
    let directory = tempfile::tempdir().unwrap();
    let state = crate::AppState::initialize(crate::config::Config::for_test(format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("deferred-session-body.db").display()
    )))
    .await
    .unwrap();
    let database = &state.db;
    let request = serde_json::json!({"messages": [{"role": "user", "content": "retry this turn"}]});
    let (key, reservation, request_id) =
        admitted_with_request(database, false, Some(&request), "").await;
    state
        .archive
        .publish_raw_capture_failure(key.tenant_id, request_id, "response")
        .await
        .unwrap();
    let hints = ConversationHints::default();
    let mut input = finish(&key, &reservation, request_id);
    input.conversation = Some(ProxyConversationInput {
        key: &key,
        request_json: &request,
        hints: &hints,
        client_name: None,
        upstream_response_id: None,
    });
    database.finish_proxy_request_deferred(input).await.unwrap();

    let empty_owner = Uuid::now_v7();
    assert_eq!(
        database
            .claim_conversation_archive_tasks(empty_owner, 1)
            .await
            .unwrap()[0]
            .request_id,
        request_id
    );
    assert!(
        !database
            .archive_claimed_conversation_task(empty_owner, request_id)
            .await
            .unwrap()
    );

    // The empty snapshot must release its lease without waiting five minutes.
    let body_owner = Uuid::now_v7();
    assert_eq!(
        database
            .claim_conversation_archive_tasks(body_owner, 1)
            .await
            .unwrap()[0]
            .request_id,
        request_id
    );
    // The worker stores content before discovering the terminal writer
    // is still pending. Its rolled-back observation must release ownership too.
    assert!(
        !crate::worker::archive_session_body(&state, body_owner, request_id)
            .await
            .unwrap()
    );
    let row = sqlx::query("SELECT lease_owner, lease_expires_at, terminal_lease_owner, terminal_lease_expires_at, projected_at FROM conversation_projection_outbox WHERE request_id = $1")
        .bind(request_id.to_string()).fetch_one(&database.pool).await.unwrap();
    assert_eq!(row.get::<String, _>("lease_owner"), "terminal-v118");
    assert_eq!(row.get::<i64, _>("lease_expires_at"), i64::MAX);
    assert_eq!(row.get::<Option<String>, _>("terminal_lease_owner"), None);
    assert_eq!(row.get::<Option<i64>, _>("terminal_lease_expires_at"), None);
    assert_eq!(row.get::<Option<i64>, _>("projected_at"), None);

    let owner = Uuid::now_v7();
    assert_eq!(
        database
            .claim_conversation_archive_tasks(owner, 1)
            .await
            .unwrap()[0]
            .request_id,
        request_id
    );
    // A stale owner cannot release the replacement worker's lease.
    assert!(
        !database
            .archive_claimed_conversation_task(body_owner, request_id)
            .await
            .unwrap()
    );
    // Statement retries must also recognize an already stored snapshot,
    // whose payload marker has been cleared by the session-body worker.
    assert!(
        database
            .schedule_rolled_back_conversation_retry(request_id, owner)
            .await
            .unwrap()
    );
    let retry_at: i64 = sqlx::query_scalar(
        "SELECT terminal_lease_expires_at FROM conversation_projection_outbox WHERE request_id = $1",
    )
    .bind(request_id.to_string())
    .fetch_one(&database.pool)
    .await
    .unwrap();
    assert!(retry_at <= unix_millis() + 4000);
    let terminal_owner = Uuid::now_v7();
    assert!(
        database
            .claim_terminal_stats_write_tasks(terminal_owner, 1)
            .await
            .unwrap()
            .contains(&request_id)
    );
    assert!(
        database
            .write_claimed_terminal_stats_task(terminal_owner, request_id)
            .await
            .unwrap()
    );
    assert!(
        crate::worker::archive_session_body(&state, owner, request_id)
            .await
            .unwrap()
    );
    assert!(
        !crate::worker::archive_session_body(&state, owner, request_id)
            .await
            .unwrap()
    );
    let count: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM conversation_observations WHERE request_id = $1")
            .bind(request_id.to_string())
            .fetch_one(&database.pool)
            .await
            .unwrap();
    assert_eq!(count, 1);
    assert!(
        database
            .claim_conversation_archive_tasks(Uuid::now_v7(), 1)
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn sqlite_deferred_session_edges_follow_admission_when_settlement_is_reversed() {
    let directory = tempfile::tempdir().unwrap();
    let state = crate::AppState::initialize(crate::config::Config::for_test(format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("deferred-session-order.db").display()
    )))
    .await
    .unwrap();
    let database = &state.db;
    let parent_body = serde_json::json!({"messages": [{"role": "user", "content": "one"}]});
    let child_body = serde_json::json!({"messages": [
        {"role": "user", "content": "one"},
        {"role": "assistant", "content": "hello"},
        {"role": "user", "content": "three"}
    ]});
    let (key, parent_reservation, parent) =
        admitted_with_request(database, false, Some(&parent_body), "").await;
    let price = database
        .upsert_model_price("deferred-order", "USD", Decimal::ONE, Decimal::ONE)
        .await
        .unwrap();
    let child = Uuid::now_v7();
    let child_request =
        fixture_document(database, key.tenant_id, child, "request", &child_body).await;
    let child_reservation = database
        .start_proxy_request(StartProxyRequest {
            request_id: child,
            key: &key,
            price: &price,
            input_token_ceiling: 10,
            output_token_ceiling: 10,
            protocol: "openai",
            model: "deferred-order",
            request_object: &child_request.object_locator,
            upstream_account_id: None,
            model_route_id: None,
        })
        .await
        .unwrap();
    let hints = ConversationHints {
        session_id: Some("deferred-order".into()),
        ..Default::default()
    };
    for (request_id, reservation, body) in [
        (child, &child_reservation, &child_body),
        (parent, &parent_reservation, &parent_body),
    ] {
        let response =
            serde_json::json!({"choices":[{"message":{"role":"assistant","content":"hello"}}]});
        let response_object =
            fixture_document(database, key.tenant_id, request_id, "response", &response).await;
        let mut input = finish(&key, reservation, request_id);
        input.response_object = &response_object.object_locator;
        input.conversation = Some(ProxyConversationInput {
            key: &key,
            request_json: body,
            hints: &hints,
            client_name: None,
            upstream_response_id: None,
        });
        database.finish_proxy_request_deferred(input).await.unwrap();
        let terminal_owner = Uuid::now_v7();
        database
            .claim_terminal_stats_write_tasks(terminal_owner, 2)
            .await
            .unwrap();
        assert!(
            database
                .write_claimed_terminal_stats_task(terminal_owner, request_id)
                .await
                .unwrap()
        );
        let owner = Uuid::now_v7();
        assert_eq!(
            database
                .claim_conversation_archive_tasks(owner, 1)
                .await
                .unwrap()[0]
                .request_id,
            request_id
        );
        assert!(
            crate::worker::archive_session_body(&state, owner, request_id)
                .await
                .unwrap()
        );
    }
    // A completed stats write cannot be claimed/replayed into duplicate edges.
    assert!(
        database
            .claim_conversation_archive_tasks(Uuid::now_v7(), 2)
            .await
            .unwrap()
            .is_empty()
    );
    for (request_id, body) in [(parent, &parent_body), (child, &child_body)] {
        let archive = database.body_archive().unwrap();
        for (side, expected) in [
            ("request", body.clone()),
            (
                "response",
                serde_json::json!({"choices":[{"message":{"role":"assistant","content":"hello"}}]}),
            ),
        ] {
            let object = archive
                .raw_capture_reference(key.tenant_id, request_id, side)
                .await
                .unwrap()
                .unwrap();
            let bytes = archive
                .get_tenant_content(key.tenant_id, &object, object.size_bytes as usize)
                .await
                .unwrap();
            assert_eq!(
                serde_json::from_slice::<serde_json::Value>(&bytes).unwrap(),
                expected
            );
        }
    }
    let edges: Vec<(String, String, String)> = sqlx::query_as(
        "SELECT source.request_id, target.request_id, edge.relation_kind FROM conversation_edges edge JOIN conversation_observations source ON source.id = edge.from_observation_id JOIN conversation_observations target ON target.id = edge.to_observation_id",
    )
    .fetch_all(&database.pool)
    .await
    .unwrap();
    assert_eq!(
        edges,
        vec![(parent.to_string(), child.to_string(), "continues".into())]
    );
}

#[tokio::test]
async fn sqlite_mismatched_synthetic_locator_preserves_published_original() {
    let directory = tempfile::tempdir().unwrap();
    let state = crate::AppState::initialize(crate::config::Config::for_test(format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("mismatched.db").display()
    )))
    .await
    .unwrap();
    let db = &state.db;
    let (key, reservation, request_id) = admitted(db, false).await;
    let request = serde_json::json!({"messages":[{"role":"user","content":"retained original"}]});
    let response =
        serde_json::json!({"choices":[{"message":{"role":"assistant","content":"hello"}}]});
    fixture_originals(db, key.tenant_id, request_id, &request, Some(&response)).await;
    let published = state
        .archive
        .raw_capture_reference(key.tenant_id, request_id, "response")
        .await
        .unwrap()
        .unwrap();
    let old_response =
        r#"inline-json:{"choices":[{"message":{"role":"assistant","content":"hello"}}]}"#;
    let mut input = finish(&key, &reservation, request_id);
    input.response_object = old_response;
    db.finish_proxy_request_deferred(input).await.unwrap();
    // A published root is not permission to overwrite an unrelated legacy locator.
    assert!(
        !db.bind_raw_capture(key.tenant_id, request_id, "response", &published)
            .await
            .unwrap()
    );
    let locator: String =
        sqlx::query_scalar("SELECT response_object FROM request_records WHERE id=$1")
            .bind(request_id.to_string())
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(locator, old_response);
    let bytes = state
        .archive
        .get_tenant_content(key.tenant_id, &published, published.size_bytes as usize)
        .await
        .unwrap();
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&bytes).unwrap(),
        response
    );
}

#[tokio::test]
async fn sqlite_session_body_rebuild_rewrites_only_two_locator_rows() {
    let directory = tempfile::tempdir().unwrap();
    let state = crate::AppState::initialize(crate::config::Config::for_test(format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("session-body-rebuild.db").display()
    )))
    .await
    .unwrap();
    let database = &state.db;
    let request = serde_json::json!({
        "model": "raw-provider-model",
        "private_request_field": "exclude from training",
        "messages": [
            {"role": "system", "content": "rules"},
            {"role": "user", "content": "question"}
        ]
    });
    let response = serde_json::json!({
        "id": "raw-provider-response-id",
        "private_response_field": "exclude from training",
        "choices": [{"message": {"role": "assistant", "content": "answer"}}]
    });
    let request_locator = format!("inline-json:{request}");
    let response_locator = format!("inline-json:{response}");
    let mut selected = None;
    let mut excluded = Vec::new();
    for (request_object, response_object) in [
        ("", None),
        (request_locator.as_str(), None),
        (request_locator.as_str(), Some("")),
        ("", Some(response_locator.as_str())),
        (request_locator.as_str(), Some(response_locator.as_str())),
    ] {
        let (key, reservation, request_id) = admitted(database, false).await;
        let hints = ConversationHints {
            session_id: Some(request_id.to_string()),
            ..ConversationHints::default()
        };
        let mut input = finish(&key, &reservation, request_id);
        input.conversation = Some(ProxyConversationInput {
            key: &key,
            request_json: &request,
            hints: &hints,
            client_name: None,
            upstream_response_id: None,
        });
        database.finish_proxy_request_deferred(input).await.unwrap();
        let terminal_owner = Uuid::now_v7();
        database
            .claim_terminal_stats_write_tasks(terminal_owner, 32)
            .await
            .unwrap();
        assert!(
            database
                .write_claimed_terminal_stats_task(terminal_owner, request_id)
                .await
                .unwrap()
        );
        let cluster = database
            .record_conversation_observation(&key, request_id, &request, &hints, None)
            .await
            .unwrap();
        // A complete rebuild source is published by its real request/side owner.
        // Keep the missing/empty locator cases unchanged and ineligible.
        let rebuildable =
            !request_object.is_empty() && response_object.is_some_and(|value| !value.is_empty());
        let (request_object, response_object) = if rebuildable {
            let request_source =
                fixture_document(database, key.tenant_id, request_id, "request", &request).await;
            let response_source =
                fixture_document(database, key.tenant_id, request_id, "response", &response).await;
            (
                request_source.object_locator,
                Some(response_source.object_locator),
            )
        } else {
            (
                request_object.to_owned(),
                response_object.map(str::to_owned),
            )
        };
        sqlx::query(
            "UPDATE request_records SET request_object = $1, response_object = $2 WHERE id = $3",
        )
        .bind(&request_object)
        .bind(&response_object)
        .bind(request_id.to_string())
        .execute(&database.pool)
        .await
        .unwrap();
        // Both old snapshot columns must be cleared before exposing a rebuild.
        sqlx::query("UPDATE conversation_projection_outbox SET projected_at = 1, statistics_outcome = 'applied', semantic_snapshot_json = '{}', semantic_payload_snapshot_json = '{}', lease_owner = NULL, lease_expires_at = NULL WHERE request_id = $1")
            .bind(request_id.to_string()).execute(&database.pool).await.unwrap();
        if rebuildable {
            selected = Some((request_id, key.tenant_id, cluster));
        } else {
            excluded.push(request_id);
        }
    }
    let (request_id, tenant_id, cluster) = selected.unwrap();
    assert_eq!(database.reopen_session_body_rebuilds(32).await.unwrap(), 1);
    let marker = sqlx::query("SELECT projected_at, semantic_snapshot_json, semantic_payload_snapshot_json, lease_owner, lease_expires_at, terminal_lease_owner, terminal_lease_expires_at FROM conversation_projection_outbox WHERE request_id = $1")
        .bind(request_id.to_string()).fetch_one(&database.pool).await.unwrap();
    assert_eq!(marker.get::<Option<i64>, _>("projected_at"), None);
    for field in [
        "semantic_snapshot_json",
        "semantic_payload_snapshot_json",
        "terminal_lease_owner",
    ] {
        assert_eq!(marker.get::<Option<String>, _>(field), None);
    }
    assert_eq!(
        marker.get::<Option<i64>, _>("terminal_lease_expires_at"),
        None
    );
    assert_eq!(
        marker.get::<String, _>("lease_owner"),
        "session-body-rebuild"
    );
    assert_eq!(marker.get::<i64, _>("lease_expires_at"), i64::MAX);
    let old_claimable: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM conversation_projection_outbox WHERE projected_at IS NULL AND ((lease_expires_at IS NULL OR lease_expires_at <= $1) OR ((semantic_snapshot_json IS NOT NULL OR semantic_payload_snapshot_json IS NOT NULL) AND (terminal_lease_expires_at IS NULL OR terminal_lease_expires_at <= $1)))")
        .bind(unix_millis()).fetch_one(&database.pool).await.unwrap();
    assert_eq!(old_claimable, 0);
    let owner = Uuid::now_v7();
    let tasks = database
        .claim_conversation_archive_tasks(owner, 32)
        .await
        .unwrap();
    assert_eq!(tasks.len(), 1);
    assert_eq!(tasks[0].request_id, request_id);
    assert!(
        crate::worker::archive_session_body(&state, owner, request_id)
            .await
            .unwrap()
    );
    let expected = crate::conversation::session_body_from_documents(&request, &response);
    let (atoms, nodes) = expected.into_prefix();
    assert_eq!(atoms.len(), 3);
    let observation = sqlx::query(
        "SELECT leaf_node_hash, cluster_id FROM conversation_observations WHERE request_id = $1",
    )
    .bind(request_id.to_string())
    .fetch_one(&database.pool)
    .await
    .unwrap();
    assert_eq!(
        observation.get::<String, _>("leaf_node_hash"),
        nodes.last().unwrap().node_hash
    );
    assert_eq!(
        observation.get::<String, _>("cluster_id"),
        cluster.to_string()
    );
    let mut turns = Vec::new();
    for atom in atoms {
        let content: String = sqlx::query_scalar(
            "SELECT content_json FROM semantic_atoms WHERE tenant_id = $1 AND content_hash = $2",
        )
        .bind(tenant_id.to_string())
        .bind(&atom.content_hash)
        .fetch_one(&database.pool)
        .await
        .unwrap();
        assert!(!content.contains("private_request_field"));
        assert!(!content.contains("private_response_field"));
        assert!(!content.contains("raw-provider"));
        let content = database
            .read_body_reference(tenant_id, &content)
            .await
            .unwrap();
        turns.push(serde_json::from_str(&content).unwrap());
    }
    let dialogue = crate::conversation::training_dialogue(&turns);
    assert_eq!(
        dialogue
            .iter()
            .map(|turn| turn.role.as_str())
            .collect::<Vec<_>>(),
        ["system", "user", "assistant"]
    );
    // Shared atom bodies omit provenance; it belongs to the published instances.
    let revision = state
        .archive
        .published_semantic_revision(tenant_id, request_id, &nodes.last().unwrap().node_hash)
        .await
        .unwrap()
        .unwrap();
    let page = state
        .archive
        .read_semantic_view_page(tenant_id, request_id, revision, None)
        .await
        .unwrap();
    assert!(page.previous.is_none());
    assert_eq!(page.instances.len(), nodes.len());
    assert_eq!(
        page.instances
            .iter()
            .map(|instance| instance.origin.as_str())
            .collect::<Vec<_>>(),
        ["request", "request", "return"]
    );
    for (ordinal, (instance, node)) in page.instances.iter().zip(&nodes).enumerate() {
        assert_eq!(instance.request_id, request_id);
        assert_eq!(instance.ordinal, ordinal as u64);
        assert_eq!(instance.node_hash, node.node_hash);
    }
    assert_eq!(dialogue[2].parts[0]["text"], "answer");
    assert_eq!(database.reopen_session_body_rebuilds(32).await.unwrap(), 0);
    for excluded_id in excluded {
        let row = sqlx::query("SELECT projected_at, statistics_outcome, semantic_snapshot_json, semantic_payload_snapshot_json FROM conversation_projection_outbox WHERE request_id = $1")
            .bind(excluded_id.to_string()).fetch_one(&database.pool).await.unwrap();
        assert_eq!(row.get::<i64, _>("projected_at"), 1);
        assert_eq!(row.get::<String, _>("statistics_outcome"), "applied");
        assert_eq!(row.get::<String, _>("semantic_snapshot_json"), "{}");
        assert_eq!(row.get::<String, _>("semantic_payload_snapshot_json"), "{}");
    }
}

async fn admitted(
    database: &Database,
    metered: bool,
) -> (AuthenticatedKey, UsageReservation, Uuid) {
    admitted_with_request(
        database,
        metered,
        None,
        "gap://terminal-stats_write/request",
    )
    .await
}

async fn admitted_with_request(
    database: &Database,
    metered: bool,
    request: Option<&serde_json::Value>,
    fallback_locator: &str,
) -> (AuthenticatedKey, UsageReservation, Uuid) {
    admit_request(database, metered, request, fallback_locator, false).await
}

async fn admit_request(
    database: &Database,
    metered: bool,
    request: Option<&serde_json::Value>,
    fallback_locator: &str,
    forwarding: bool,
) -> (AuthenticatedKey, UsageReservation, Uuid) {
    let unique = Uuid::now_v7().to_string();
    let pepper = b"terminal statistics write acceptance test pepper";
    let issued = database
        .create_key(
            CreateKeyInput {
                tenant_external_id: unique.clone(),
                principal_external_id: "member".into(),
                alias: unique.clone(),
                currency: "USD".into(),
                policy: KeyPolicy {
                    enforcement_mode: if metered {
                        EnforcementMode::MeteredUnlimited
                    } else {
                        EnforcementMode::Prepaid
                    },
                    ..KeyPolicy::default()
                },
                initial_balance: Decimal::TEN,
                idempotency_key: None,
            },
            pepper,
        )
        .await
        .unwrap();
    let key = database
        .authenticate_key(&issued.key, pepper)
        .await
        .unwrap();
    let price = database
        .upsert_model_price(&unique, "USD", Decimal::ONE, Decimal::ONE)
        .await
        .unwrap();
    let request_id = Uuid::now_v7();
    let request_object = if let Some(request) = request {
        Some(fixture_document(database, key.tenant_id, request_id, "request", request).await)
    } else {
        None
    };
    let input = StartProxyRequest {
        request_id,
        key: &key,
        price: &price,
        input_token_ceiling: 10,
        output_token_ceiling: 10,
        protocol: "openai",
        model: &unique,
        request_object: request_object
            .as_ref()
            .map_or(fallback_locator, |object| object.object_locator.as_str()),
        upstream_account_id: None,
        model_route_id: None,
    };
    let reservation = if forwarding {
        database.start_proxy_forwarding_request(input, None).await
    } else {
        database.start_proxy_request(input).await
    }
    .unwrap();
    (key, reservation, request_id)
}

fn finish<'a>(
    key: &'a AuthenticatedKey,
    reservation: &'a UsageReservation,
    request_id: Uuid,
) -> FinishProxyRequest<'a> {
    FinishProxyRequest {
        terminal_cause: None,
        usage_basis: Some(crate::model::RequestUsageBasis::ProviderReported),
        first_output_ms: Some(1),
        generation_duration_ms: None,
        request_id,
        tenant_id: key.tenant_id,
        reservation,
        input_token_ceiling: 10,
        output_token_ceiling: 10,
        requested_service_tier: None,
        status_code: 200,
        duration_ms: 10,
        usage: TokenUsage {
            input_tokens: 7,
            output_tokens: 3,
            ..TokenUsage::default()
        },
        error_code: None,
        response_object: "gap://terminal-stats_write/response",
        routing_session_id: None,
        routing_terminal_observed_at: None,
        conversation: None,
    }
}

async fn assert_counts(database: &Database, request_id: Uuid, reservation_id: Uuid, facts: i64) {
    assert_counts_for_event(database, request_id, reservation_id, facts, "projected").await;
}

async fn assert_counts_for_event(
    database: &Database,
    request_id: Uuid,
    reservation_id: Uuid,
    facts: i64,
    event_kind: &str,
) {
    let row = sqlx::query("SELECT (SELECT COUNT(*) FROM ledger_entries WHERE source = $1 AND kind = 'usage') AS ledger, (SELECT COUNT(*) FROM request_stats_facts WHERE request_id = $2) AS facts, (SELECT COUNT(*) FROM request_events WHERE request_id = $2 AND event_kind = $3) AS events")
        .bind(reservation_id.to_string()).bind(request_id.to_string()).bind(event_kind).fetch_one(&database.pool).await.unwrap();
    assert_eq!(row.get::<i64, _>("ledger"), 1);
    assert_eq!(row.get::<i64, _>("facts"), facts);
    assert_eq!(row.get::<i64, _>("events"), 1);
}

async fn projected_event_ids(database: &Database, request_id: Uuid) -> Vec<String> {
    sqlx::query_scalar("SELECT event_id FROM request_events WHERE request_id = $1 AND event_kind = 'projected' ORDER BY event_id")
        .bind(request_id.to_string()).fetch_all(&database.pool).await.unwrap()
}

async fn assert_semantic_event_increment(
    database: &Database,
    request_id: Uuid,
    before: &[String],
) -> Vec<String> {
    let after = projected_event_ids(database, request_id).await;
    assert!(before.iter().all(|id| after.contains(id)));
    assert_eq!(after.iter().filter(|id| !before.contains(id)).count(), 1);
    after
}

async fn assert_financial_counts(
    database: &Database,
    request_id: Uuid,
    reservation_id: Uuid,
    facts: i64,
) {
    let row = sqlx::query("SELECT (SELECT COUNT(*) FROM ledger_entries WHERE source = $1 AND kind = 'usage') AS ledger, (SELECT COUNT(*) FROM request_stats_facts WHERE request_id = $2) AS facts")
        .bind(reservation_id.to_string()).bind(request_id.to_string()).fetch_one(&database.pool).await.unwrap();
    assert_eq!(row.get::<i64, _>("ledger"), 1);
    assert_eq!(row.get::<i64, _>("facts"), facts);
}

async fn replay_after_source_deletion(database: &Database, metered: bool, account_first: bool) {
    let (key, reservation, request_id) = admitted(database, metered).await;
    let body =
        serde_json::json!({"messages": [{"role": "user", "content": "durable conversation"}]});
    fixture_originals(database, key.tenant_id, request_id, &body, None).await;
    let hints = ConversationHints {
        session_id: Some(request_id.to_string()),
        ..ConversationHints::default()
    };
    let mut input = finish(&key, &reservation, request_id);
    input.conversation = Some(ProxyConversationInput {
        key: &key,
        request_json: &body,
        hints: &hints,
        client_name: None,
        upstream_response_id: None,
    });
    assert!(matches!(
        database
            .finish_proxy_request_deferred(input.clone())
            .await
            .unwrap(),
        FinishProxyRequestResult::Finished { .. }
    ));
    assert!(matches!(
        database.finish_proxy_request_deferred(input).await.unwrap(),
        FinishProxyRequestResult::AlreadyFinished { .. }
    ));
    let account_owner = Uuid::now_v7();
    let account_tasks = database
        .claim_metered_usage_write_tasks(account_owner, 32)
        .await
        .unwrap();
    assert!(
        !account_tasks
            .iter()
            .any(|task| task.reservation_id == reservation.id)
    );
    let envelope = sqlx::query("SELECT request_json, COALESCE(semantic_payload_snapshot_json, semantic_snapshot_json) AS semantic_snapshot_json, lease_owner FROM conversation_projection_outbox WHERE request_id = $1")
        .bind(request_id.to_string()).fetch_one(&database.pool).await.unwrap();
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&envelope.get::<String, _>("request_json"))
            .unwrap(),
        serde_json::json!({}),
        "outbox retains bounded metadata while original dialogue remains in CAS"
    );
    assert!(envelope.get::<String, _>("semantic_snapshot_json").len() < 71_000);
    assert_eq!(envelope.get::<String, _>("lease_owner"), "terminal-v118");
    if account_first {
        for task in &account_tasks {
            assert!(
                database
                    .apply_claimed_metered_usage_task(account_owner, task.reservation_id)
                    .await
                    .unwrap()
            );
        }
    }
    let conversation_owner = Uuid::now_v7();
    let conversations = database
        .claim_conversation_archive_tasks(conversation_owner, 32)
        .await
        .unwrap();
    assert!(
        conversations
            .iter()
            .any(|task| task.request_id == request_id)
    );
    prepare_fixture_request(database, key.tenant_id, request_id, conversation_owner).await;
    assert!(
        !database
            .archive_claimed_conversation_task(conversation_owner, request_id)
            .await
            .unwrap()
    );
    assert!(
        database
            .claim_conversation_archive_tasks(conversation_owner, 32)
            .await
            .unwrap()
            .iter()
            .any(|task| task.request_id == request_id)
    );
    sqlx::query("DELETE FROM request_records WHERE id = $1")
        .bind(request_id.to_string())
        .execute(&database.pool)
        .await
        .unwrap();
    sqlx::query("DELETE FROM request_record_locators WHERE id = $1")
        .bind(request_id.to_string())
        .execute(&database.pool)
        .await
        .unwrap();
    assert!(matches!(
        database
            .finish_proxy_request_deferred(finish(&key, &reservation, request_id))
            .await
            .unwrap(),
        FinishProxyRequestResult::AlreadyFinished {
            cost_micros: 10,
            ..
        }
    ));
    let stale = Uuid::now_v7();
    assert!(
        database
            .claim_terminal_stats_write_tasks(stale, 32)
            .await
            .unwrap()
            .contains(&request_id)
    );
    sqlx::query("UPDATE terminal_projection_outbox SET lease_expires_at = 0 WHERE request_id = $1")
        .bind(request_id.to_string())
        .execute(&database.pool)
        .await
        .unwrap();
    let owner = Uuid::now_v7();
    assert!(
        database
            .claim_terminal_stats_write_tasks(owner, 32)
            .await
            .unwrap()
            .contains(&request_id)
    );
    assert!(
        !database
            .write_claimed_terminal_stats_task(stale, request_id)
            .await
            .unwrap()
    );
    assert!(
        database
            .write_claimed_terminal_stats_task(owner, request_id)
            .await
            .unwrap()
    );
    assert!(
        !database
            .write_claimed_terminal_stats_task(owner, request_id)
            .await
            .unwrap()
    );
    assert_counts(database, request_id, reservation.id, 1).await;
    let terminal_events = projected_event_ids(database, request_id).await;
    // The ACK's RETURNING row must supply the entire event even after the
    // original request was deleted and a previous owner lost its lease.
    let matching: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM request_events e JOIN terminal_projection_outbox t
         ON e.request_id=t.request_id AND e.tenant_id=t.tenant_id AND e.key_id=t.key_id
         WHERE t.request_id=$1 AND t.projected_at IS NOT NULL AND e.event_kind='projected'
           AND e.protocol=t.protocol AND e.model=t.model AND e.status_code=t.status_code
           AND e.duration_ms=t.duration_ms AND e.input_tokens=t.input_tokens
           AND e.output_tokens=t.output_tokens AND e.cost_micros=t.cost_micros
           AND COALESCE(e.error_code,'')=t.error_code",
    )
    .bind(request_id.to_string())
    .fetch_one(&database.pool)
    .await
    .unwrap();
    assert_eq!(matching, 1);
    assert!(
        database
            .archive_claimed_conversation_task(conversation_owner, request_id)
            .await
            .unwrap()
    );
    let semantic_events =
        assert_semantic_event_increment(database, request_id, &terminal_events).await;
    assert!(
        !database
            .archive_claimed_conversation_task(conversation_owner, request_id)
            .await
            .unwrap()
    );
    if !account_first {
        for task in &account_tasks {
            assert!(
                database
                    .apply_claimed_metered_usage_task(account_owner, task.reservation_id)
                    .await
                    .unwrap()
            );
        }
    }
    assert_financial_counts(database, request_id, reservation.id, 1).await;
    assert_eq!(
        projected_event_ids(database, request_id).await,
        semantic_events
    );
    let aggregate: i64 = sqlx::query_scalar(
        "SELECT CAST(SUM(requests) AS BIGINT) FROM request_daily_aggregates WHERE key_id = $1",
    )
    .bind(key.key_id.to_string())
    .fetch_one(&database.pool)
    .await
    .unwrap();
    assert_eq!(aggregate, 1);
    let sessions: i64 = sqlx::query_scalar(
        "SELECT CAST(SUM(requests) AS BIGINT) FROM session_usage_totals WHERE key_id = $1",
    )
    .bind(key.key_id.to_string())
    .fetch_one(&database.pool)
    .await
    .unwrap();
    assert_eq!(sessions, 1);
    let lifetime: i64 = sqlx::query_scalar(
        "SELECT settled_lifetime_micros FROM account_usage_state WHERE account_id = $1",
    )
    .bind(key.account_id.to_string())
    .fetch_one(&database.pool)
    .await
    .unwrap();
    assert_eq!(lifetime, 10);
}

#[tokio::test]
async fn sqlite_terminal_replay_survives_source_deletion_and_consumer_order() {
    let directory = tempfile::tempdir().unwrap();
    let database = Database::connect(&format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("terminal.db").display()
    ))
    .await
    .unwrap();
    database.migrate().await.unwrap();
    for metered in [false, true] {
        for account_first in [false, true] {
            replay_after_source_deletion(&database, metered, account_first).await;
        }
    }
}

#[tokio::test]
async fn sqlite_terminal_ack_failure_recovers_across_pools_without_recharging() {
    let directory = tempfile::tempdir().unwrap();
    terminal_ack_failure_recovers_across_pools(&format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("rollback.db").display()
    ))
    .await;
}

#[tokio::test]
async fn postgres_terminal_ack_failure_recovers_across_pools_without_recharging() {
    let Ok(url) = std::env::var("MTC_TEST_POSTGRES_URL") else {
        return;
    };
    let isolated = crate::db::test_support::PostgresTestDatabase::create(&url).await;
    terminal_ack_failure_recovers_across_pools(isolated.url()).await;
    isolated.cleanup().await;
}

async fn terminal_ack_failure_recovers_across_pools(url: &str) {
    use crate::db::capability::CapabilityRole;

    // SQLite verifies on connect; every replacement PG pool needs its own track.
    let reconnect = |role| async move {
        let db = Database::connect(url).await.unwrap();
        if matches!(db.backend, DatabaseBackend::PostgreSql) {
            db.verify_startup_capabilities(role).await.unwrap();
        }
        db
    };
    let database = Database::connect(url).await.unwrap();
    database.migrate().await.unwrap();
    let (key, reservation, request_id) = admitted(&database, true).await;
    database
        .finish_proxy_request_deferred(finish(&key, &reservation, request_id))
        .await
        .unwrap();
    let owner = Uuid::now_v7();
    assert_eq!(
        database
            .claim_terminal_stats_write_tasks(owner, 32)
            .await
            .unwrap(),
        [request_id]
    );
    let (other_key, other_reservation, other_id) = admitted(&database, true).await;
    database
        .finish_proxy_request_deferred(finish(&other_key, &other_reservation, other_id))
        .await
        .unwrap();
    sqlx::raw_sql(match database.backend {
        DatabaseBackend::Sqlite => {
            "CREATE TRIGGER reject_terminal_lock_write BEFORE UPDATE OF lease_owner ON terminal_projection_outbox
             WHEN NEW.lease_owner IS OLD.lease_owner
             BEGIN SELECT RAISE(ABORT, 'lease lock must not rewrite the row'); END;
             CREATE TRIGGER reject_terminal_ack BEFORE UPDATE OF projected_at ON terminal_projection_outbox
             BEGIN SELECT RAISE(ABORT, 'injected ack failure'); END;"
        }
        // Sequence increments survive rollback. Count only ACKs that actually
        // reached the trigger with the matching fact in the writer transaction.
        DatabaseBackend::PostgreSql => {
            "CREATE SEQUENCE rejected_terminal_acks;
             CREATE FUNCTION reject_terminal_ack() RETURNS trigger LANGUAGE plpgsql AS $$
             BEGIN
               PERFORM nextval('rejected_terminal_acks') FROM request_stats_facts
                 WHERE request_id = NEW.request_id AND key_id = NEW.key_id AND cost_micros = NEW.cost_micros;
               RAISE EXCEPTION 'injected ack failure';
             END $$;
             CREATE TRIGGER reject_terminal_ack BEFORE UPDATE OF projected_at ON terminal_projection_outbox
             FOR EACH ROW WHEN (OLD.projected_at IS NULL AND NEW.projected_at IS NOT NULL)
             EXECUTE FUNCTION reject_terminal_ack()"
        }
    })
    .execute(&database.pool)
    .await
    .unwrap();
    // The first request is still leased. A sibling gets one immediate retry,
    // then must keep its second lease instead of crowding out the first.
    let second = Uuid::now_v7();
    for worker in [Uuid::now_v7(), second] {
        let claims = database
            .claim_terminal_stats_batch(worker, 32)
            .await
            .unwrap();
        assert_eq!(claims.len(), 1);
        assert_eq!(claims[0].request_id, other_id);
        let (result, timings) = database
            .write_claimed_terminal_stats_with_timings(worker, claims[0])
            .await;
        assert!(result.is_err());
        assert_eq!(
            TERMINAL_STATS_STAGE_NAMES[timings.failure_stage.unwrap()],
            "ack_update"
        );
    }
    let retained: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM terminal_projection_outbox
         WHERE request_id=$1 AND lease_owner=$2 AND lease_expires_at>$3 AND attempts=2
           AND projected_at IS NULL AND statistics_outcome IS NULL AND account_projected_at IS NOT NULL",
    )
    .bind(other_id.to_string())
    .bind(second.to_string())
    .bind(unix_millis())
    .fetch_one(&database.pool)
    .await
    .unwrap();
    assert_eq!(retained, 1);
    assert_financial_counts(&database, other_id, other_reservation.id, 0).await;
    assert!(projected_event_ids(&database, other_id).await.is_empty());
    assert!(
        database
            .write_claimed_terminal_stats_task(owner, request_id)
            .await
            .is_err()
    );
    assert_financial_counts(&database, request_id, reservation.id, 0).await;
    assert!(projected_event_ids(&database, request_id).await.is_empty());
    let receipt: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM terminal_projection_outbox
         WHERE request_id=$1 AND projected_at IS NULL AND account_projected_at IS NOT NULL
           AND statistics_outcome IS NULL AND lease_owner IS NULL AND lease_expires_at IS NULL
           AND attempts=1",
    )
    .bind(request_id.to_string())
    .fetch_one(&database.pool)
    .await
    .unwrap();
    assert_eq!(receipt, 1);
    let lifetime: i64 = sqlx::query_scalar(
        "SELECT settled_lifetime_micros FROM account_usage_state WHERE account_id = $1",
    )
    .bind(key.account_id.to_string())
    .fetch_one(&database.pool)
    .await
    .unwrap();
    assert_eq!(lifetime, 10);
    let drop_trigger = match database.backend {
        DatabaseBackend::Sqlite => "DROP TRIGGER reject_terminal_ack",
        DatabaseBackend::PostgreSql => {
            let rejected: i64 =
                sqlx::query_scalar("SELECT last_value FROM rejected_terminal_acks WHERE is_called")
                    .fetch_one(&database.pool)
                    .await
                    .unwrap();
            assert_eq!(rejected, 3, "two sibling ACKs and the original ACK");
            "DROP TRIGGER reject_terminal_ack ON terminal_projection_outbox"
        }
    };
    sqlx::query(drop_trigger)
        .execute(&database.pool)
        .await
        .unwrap();
    database.close().await;
    let database = reconnect(CapabilityRole::Worker).await;
    // Reclaim from another pool without waiting for or simulating lease expiry.
    let recovery_owner = Uuid::now_v7();
    let claims = database
        .claim_terminal_stats_batch(recovery_owner, 32)
        .await
        .unwrap();
    assert_eq!(claims.len(), 1);
    let claim = claims[0];
    assert_eq!(claim.request_id, request_id);
    assert!(
        !database
            .write_claimed_terminal_stats_with_timings(owner, claim)
            .await
            .0
            .unwrap()
    );
    let transfers = || {
        database
            .pool
            .diagnostics()
            .transaction_transfers
            .load(std::sync::atomic::Ordering::Relaxed)
    };
    let before = transfers();
    assert!(
        database
            .write_claimed_terminal_stats_with_timings(recovery_owner, claim)
            .await
            .0
            .unwrap()
    );
    assert_eq!(transfers() - before, 1, "only the statistics transaction");
    database.close().await;
    let database = reconnect(CapabilityRole::Gateway).await;
    assert!(matches!(
        database
            .finish_proxy_request_deferred(finish(&key, &reservation, request_id))
            .await
            .unwrap(),
        FinishProxyRequestResult::AlreadyFinished {
            cost_micros: 10,
            ..
        }
    ));
    assert!(
        !database
            .claim_terminal_stats_write_tasks(Uuid::now_v7(), 32)
            .await
            .unwrap()
            .contains(&request_id)
    );
    assert!(
        !database
            .write_claimed_terminal_stats_task(recovery_owner, request_id)
            .await
            .unwrap()
    );
    let lifetime: i64 = sqlx::query_scalar(
        "SELECT settled_lifetime_micros FROM account_usage_state WHERE account_id = $1",
    )
    .bind(key.account_id.to_string())
    .fetch_one(&database.pool)
    .await
    .unwrap();
    assert_eq!(lifetime, 10);
    assert_counts(&database, request_id, reservation.id, 1).await;
    let totals: (i64, i64) = sqlx::query_as(
        "SELECT (SELECT CAST(SUM(requests) AS BIGINT) FROM request_daily_aggregates WHERE key_id=$1),
                (SELECT CAST(SUM(requests) AS BIGINT) FROM session_usage_totals WHERE key_id=$1)
         FROM terminal_projection_outbox WHERE key_id=$1 AND request_id=$2 AND attempts=2
           AND statistics_outcome='applied' AND projected_at IS NOT NULL AND account_projected_at IS NOT NULL
           AND lease_owner IS NULL AND lease_expires_at IS NULL",
    )
    .bind(key.key_id.to_string())
    .bind(request_id.to_string())
    .fetch_one(&database.pool)
    .await
    .unwrap();
    assert_eq!(totals, (1, 1), "daily and session usage must not replay");
    database.close().await;
}

#[tokio::test]
async fn sqlite_terminal_ack_without_rollback_confirmation_keeps_lease() {
    let directory = tempfile::tempdir().unwrap();
    let url = format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("ack.db").display()
    );
    let db = Database::connect(&url).await.unwrap();
    db.migrate().await.unwrap();
    let (key, reservation, request_id) = admitted(&db, true).await;
    db.finish_proxy_request_deferred(finish(&key, &reservation, request_id))
        .await
        .unwrap();
    let owner = Uuid::now_v7();
    let claims = db.claim_terminal_stats_batch(owner, 1).await.unwrap();
    assert_eq!(claims.len(), 1);
    assert_eq!(claims[0].request_id, request_id);
    // Unlike ABORT, ROLLBACK ends SQLite's transaction inside the statement.
    // The driver's explicit ROLLBACK therefore cannot confirm the handback.
    sqlx::raw_sql(
        "CREATE TRIGGER end_terminal_tx BEFORE UPDATE OF projected_at ON terminal_projection_outbox
         BEGIN SELECT RAISE(ROLLBACK, 'injected transaction end'); END;",
    )
    .execute(&db.pool)
    .await
    .unwrap();
    let (result, timings) = db
        .write_claimed_terminal_stats_with_timings(owner, claims[0])
        .await;
    assert!(result.is_err());
    assert_eq!(
        TERMINAL_STATS_STAGE_NAMES[timings.failure_stage.unwrap()],
        "ack_update"
    );
    db.pool.close().await;

    let observer = Database::connect(&url).await.unwrap();
    let retained: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM terminal_projection_outbox
         WHERE request_id=$1 AND lease_owner=$2 AND lease_expires_at>$3
           AND projected_at IS NULL AND statistics_outcome IS NULL AND account_projected_at IS NOT NULL",
    )
    .bind(request_id.to_string())
    .bind(owner.to_string())
    .bind(unix_millis())
    .fetch_one(&observer.pool)
    .await
    .unwrap();
    assert_eq!(retained, 1);
    assert_financial_counts(&observer, request_id, reservation.id, 0).await;
    assert!(projected_event_ids(&observer, request_id).await.is_empty());
}

#[tokio::test]
async fn sqlite_terminal_snapshot_failure_rolls_back_financial_winner() {
    let directory = tempfile::tempdir().unwrap();
    let database = Database::connect(&format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("enqueue.db").display()
    ))
    .await
    .unwrap();
    database.migrate().await.unwrap();
    let (key, reservation, request_id) = admitted(&database, false).await;
    sqlx::raw_sql("CREATE TRIGGER reject_terminal_enqueue BEFORE INSERT ON terminal_projection_outbox BEGIN SELECT RAISE(ABORT, 'injected enqueue failure'); END;").execute(&database.pool).await.unwrap();
    assert!(
        database
            .finish_proxy_request_deferred(finish(&key, &reservation, request_id))
            .await
            .is_err()
    );
    let state = sqlx::query("SELECT (SELECT COUNT(*) FROM ledger_entries WHERE source = $1 AND kind = 'usage') AS charges, (SELECT status FROM usage_reservations WHERE id = $1) AS status, (SELECT completed_at FROM request_records WHERE id = $2) AS completed_at")
        .bind(reservation.id.to_string()).bind(request_id.to_string()).fetch_one(&database.pool).await.unwrap();
    assert_eq!(state.get::<i64, _>("charges"), 0);
    assert_eq!(state.get::<String, _>("status"), "reserved");
    assert_eq!(state.get::<Option<i64>, _>("completed_at"), None);
    sqlx::query("DROP TRIGGER reject_terminal_enqueue")
        .execute(&database.pool)
        .await
        .unwrap();
    database
        .finish_proxy_request_deferred(finish(&key, &reservation, request_id))
        .await
        .unwrap();
    let owner = Uuid::now_v7();
    database
        .claim_terminal_stats_write_tasks(owner, 32)
        .await
        .unwrap();
    database
        .write_claimed_terminal_stats_task(owner, request_id)
        .await
        .unwrap();
    assert_counts(&database, request_id, reservation.id, 1).await;
}

#[tokio::test]
async fn postgres_terminal_financial_commit_does_not_wait_for_stats_or_cursor_locks() {
    let Ok(database_url) = std::env::var("MTC_TEST_POSTGRES_URL") else {
        return;
    };
    // Stats and cursor advisory locks are database-scoped. A separate schema
    // still lets unrelated fixtures contend with the archive replay below.
    let isolated = crate::db::test_support::PostgresTestDatabase::create(&database_url).await;
    let database = Database::connect_with_max(isolated.url(), 8).await.unwrap();
    database.migrate().await.unwrap();
    for metered in [false, true] {
        for (lock, contend) in [
            (
                "SELECT pg_advisory_xact_lock(hashtextextended('memeloop-token-center:request-stats', 734627102948314))",
                false,
            ),
            ("SELECT pg_advisory_xact_lock(1297367877, 1)", metered),
        ] {
            let (key, reservation, request_id) = admitted(&database, metered).await;
            let mut gate = database.begin_write_transaction().await.unwrap();
            sqlx::query(lock).execute(&mut *gate).await.unwrap();
            tokio::time::timeout(
                Duration::from_secs(5),
                database.finish_proxy_request_deferred(finish(&key, &reservation, request_id)),
            )
            .await
            .expect("financial commit must not wait on derived locks")
            .unwrap();
            let pending: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM terminal_projection_outbox WHERE request_id = $1 AND projected_at IS NULL").bind(request_id.to_string()).fetch_one(&database.pool).await.unwrap();
            assert_eq!(pending, 1);
            gate.commit().await.unwrap();
            let owner = Uuid::now_v7();
            let claims = database
                .claim_terminal_stats_batch(owner, 32)
                .await
                .unwrap();
            let claim = claims
                .into_iter()
                .find(|c| c.request_id == request_id)
                .unwrap();
            // A sequence survives rollback. Fail only the first aggregate
            // write on a metered request and verify the same claim recovers.
            if contend {
                sqlx::raw_sql(
                    "CREATE SEQUENCE daily_attempt;
                     CREATE FUNCTION contend_daily() RETURNS trigger LANGUAGE plpgsql AS $$
                     BEGIN
                       IF nextval('daily_attempt') = 1 THEN
                         RAISE EXCEPTION 'daily row busy' USING ERRCODE = '55P03';
                       END IF;
                       RETURN NEW;
                     END $$;
                     CREATE TRIGGER contend_daily BEFORE INSERT ON usage_daily_aggregates
                     FOR EACH ROW EXECUTE FUNCTION contend_daily()",
                )
                .execute(&database.pool)
                .await
                .unwrap();
            }
            let queries = &crate::db::stats_lock::REQUEST_STATS_WRITER_QUERIES_FOR_TEST;
            queries
                .scope(std::cell::Cell::new(0), async {
                    assert!(
                        database
                            .write_claimed_terminal_stats_with_timings(owner, claim)
                            .await
                            .0
                            .unwrap()
                    );
                    queries.with(|count| {
                        assert_eq!(
                            count.get(),
                            if contend { 2 } else { 1 },
                            "one gate per transaction"
                        )
                    });
                })
                .await;
            assert_counts(&database, request_id, reservation.id, 1).await;
            database
                .publish_proxy_started_event(ArchiveSpoolIdentity {
                    request_id,
                    tenant_id: key.tenant_id,
                    reservation_id: reservation.id,
                })
                .await
                .unwrap();
            let inversion: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM request_events started JOIN request_events finished ON started.request_id = finished.request_id WHERE started.request_id = $1 AND started.event_kind = 'started' AND finished.event_kind = 'finished' AND (started.event_at > finished.event_at OR (started.event_at = finished.event_at AND started.event_id > finished.event_id))")
                .bind(request_id.to_string()).fetch_one(&database.pool).await.unwrap();
            assert_eq!(inversion, 0);
        }
    }
    replay_after_source_deletion(&database, true, false).await;
    database.close().await;
    isolated.cleanup().await;
}

fn prune_sql() -> String {
    let source = include_str!("../../../scripts/maintenance/reconcile-postgres-request-stats.ts");
    let (_, function) = source.split_once("function pruneApply").unwrap();
    let (_, input) = function.split_once("input: `").unwrap();
    let (statement, _) = input.split_once("` });").unwrap();
    statement.replace(":'cutoff'", "'2021-01-01'")
}

#[tokio::test]
async fn postgres_terminal_and_legacy_metered_workers_share_account_first_order() {
    let Ok(database_url) = std::env::var("MTC_TEST_POSTGRES_URL") else {
        return;
    };
    let admin = sqlx::PgPool::connect(&database_url).await.unwrap();
    let schema = format!("terminal_mixed_{}", Uuid::now_v7().simple());
    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE SCHEMA {schema}")))
        .execute(&admin)
        .await
        .unwrap();
    let mut isolated = url::Url::parse(&database_url).unwrap();
    isolated
        .query_pairs_mut()
        .append_pair("options", &format!("-csearch_path={schema}"));
    let database = Database::connect_with_max(isolated.as_str(), 8)
        .await
        .unwrap();
    database.migrate().await.unwrap();
    let (key, legacy_reservation, legacy_id) = admitted(&database, true).await;
    let model: String = sqlx::query_scalar("SELECT model FROM request_records WHERE id = $1")
        .bind(legacy_id.to_string())
        .fetch_one(&database.pool)
        .await
        .unwrap();
    let price = database
        .upsert_model_price(&model, "USD", Decimal::ONE, Decimal::ONE)
        .await
        .unwrap();
    let terminal_id = Uuid::now_v7();
    let terminal_reservation = database
        .start_proxy_request(StartProxyRequest {
            request_id: terminal_id,
            key: &key,
            price: &price,
            input_token_ceiling: 10,
            output_token_ceiling: 10,
            protocol: "openai",
            model: &model,
            request_object: "gap://mixed/request",
            upstream_account_id: None,
            model_route_id: None,
        })
        .await
        .unwrap();
    database
        .finish_proxy_request(finish(&key, &legacy_reservation, legacy_id))
        .await
        .unwrap();
    database
        .finish_proxy_request_deferred(finish(&key, &terminal_reservation, terminal_id))
        .await
        .unwrap();
    let legacy_owner = Uuid::now_v7();
    assert_eq!(
        database
            .claim_metered_usage_write_tasks(legacy_owner, 32)
            .await
            .unwrap()
            .len(),
        1
    );
    let terminal_owner = Uuid::now_v7();
    assert_eq!(
        database
            .claim_terminal_stats_write_tasks(terminal_owner, 32)
            .await
            .unwrap(),
        vec![terminal_id]
    );
    let legacy = Database::connect_with_max(isolated.as_str(), 1)
        .await
        .unwrap();
    let terminal = Database::connect_with_max(isolated.as_str(), 1)
        .await
        .unwrap();
    for worker in [&legacy, &terminal] {
        worker
            .verify_startup_capabilities(crate::db::capability::CapabilityRole::Worker)
            .await
            .unwrap();
    }
    let legacy_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&legacy.pool)
        .await
        .unwrap();
    let terminal_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&terminal.pool)
        .await
        .unwrap();
    // Pause after the legacy worker locks the account but before it locks
    // any usage row, so only the account lock can gate the terminal worker.
    let trigger = format!(
        "CREATE FUNCTION mixed_account_gate() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF pg_backend_pid() = {legacy_pid} THEN PERFORM pg_advisory_xact_lock(hashtextextended('{schema}', 0)); END IF; RETURN NULL; END $$; CREATE TRIGGER mixed_account_gate BEFORE UPDATE ON account_usage_state FOR EACH STATEMENT EXECUTE FUNCTION mixed_account_gate();"
    );
    sqlx::raw_sql(sqlx::AssertSqlSafe(trigger))
        .execute(&database.pool)
        .await
        .unwrap();
    let mut gate = database.begin_write_transaction().await.unwrap();
    let gate_pid: i32 = sqlx::query_scalar(
        "SELECT pg_backend_pid() FROM pg_advisory_xact_lock(hashtextextended($1, 0))",
    )
    .bind(&schema)
    .fetch_one(&mut *gate)
    .await
    .unwrap();
    let legacy_task = tokio::spawn(async move {
        legacy
            .apply_claimed_metered_usage_task(legacy_owner, legacy_reservation.id)
            .await
    });
    wait_for_stats_lock(&mut gate, legacy_pid, gate_pid).await;
    let terminal_task = tokio::spawn(async move {
        terminal
            .write_claimed_terminal_stats_task(terminal_owner, terminal_id)
            .await
    });
    wait_for_stats_lock(&mut gate, terminal_pid, legacy_pid).await;
    gate.commit().await.unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        assert!(legacy_task.await.unwrap().unwrap());
        assert!(terminal_task.await.unwrap().unwrap());
    })
    .await
    .expect("mixed workers must complete without an account/aggregate deadlock");
    let lifetime: i64 = sqlx::query_scalar(
        "SELECT settled_lifetime_micros FROM account_usage_state WHERE account_id = $1",
    )
    .bind(key.account_id.to_string())
    .fetch_one(&database.pool)
    .await
    .unwrap();
    assert_eq!(lifetime, 20);
    let requests: i64 = sqlx::query_scalar(
        "SELECT CAST(SUM(requests) AS BIGINT) FROM request_daily_aggregates WHERE key_id = $1",
    )
    .bind(key.key_id.to_string())
    .fetch_one(&database.pool)
    .await
    .unwrap();
    assert_eq!(requests, 2);
    assert_counts(&database, terminal_id, terminal_reservation.id, 1).await;
    database.pool.close().await;
    sqlx::query(sqlx::AssertSqlSafe(format!("DROP SCHEMA {schema} CASCADE")))
        .execute(&admin)
        .await
        .unwrap();
}

async fn wait_for_stats_lock(gate: &mut sqlx::AnyConnection, pid: i32, blocker: i32) {
    // Observe the specific dependency on the existing gate connection.
    // A wait on an unrelated lock is not evidence of account-first ordering.
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let waiting: i32 = sqlx::query_scalar("SELECT ($2 = ANY(pg_blocking_pids($1)))::int")
                .bind(pid)
                .bind(blocker)
                .fetch_one(&mut *gate)
                .await
                .unwrap();
            if waiting == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("expected worker {pid} to wait on backend {blocker}"));
}

#[tokio::test]
async fn terminal_stats_write_configuration_reaches_real_finalization_and_persistence_pool() {
    for enabled in [false, true] {
        let directory = tempfile::tempdir().unwrap();
        let database_url = format!(
            "sqlite://{}?mode=rwc",
            directory.path().join("configured.db").display()
        );
        let mut config = crate::config::Config::for_test(database_url);
        assert!(!config.terminal_stats_write_enabled);
        config.terminal_stats_write_enabled = enabled;
        let state = crate::AppState::initialize(config).await.unwrap();
        let database = state.db.independent_persistence_pool();
        let (key, reservation, request_id) = admitted(&database, true).await;
        database
            .finish_proxy_request(finish(&key, &reservation, request_id))
            .await
            .unwrap();
        let pending: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM terminal_projection_outbox WHERE request_id = $1 AND projected_at IS NULL")
            .bind(request_id.to_string()).fetch_one(&database.pool).await.unwrap();
        assert_eq!(pending, i64::from(enabled));
        if enabled {
            let owner = Uuid::now_v7();
            database
                .claim_terminal_stats_write_tasks(owner, 32)
                .await
                .unwrap();
            assert!(
                database
                    .write_claimed_terminal_stats_task(owner, request_id)
                    .await
                    .unwrap()
            );
        }
        let event_kind = if enabled { "projected" } else { "finished" };
        // Initial completion and the independently owned account update are
        // separate checkpoints; both retain exactly-once assertions.
        assert_counts_for_event(&database, request_id, reservation.id, 1, event_kind).await;
        let owner = Uuid::now_v7();
        let tasks = database
            .claim_metered_usage_write_tasks(owner, 32)
            .await
            .unwrap();
        if enabled {
            assert!(
                tasks.is_empty(),
                "terminal consumer already owns the account ACK"
            );
        } else {
            assert_eq!(tasks.len(), 1);
            assert_eq!(tasks[0].reservation_id, reservation.id);
            assert!(
                database
                    .apply_claimed_metered_usage_task(owner, reservation.id)
                    .await
                    .unwrap()
            );
        }
        assert!(
            !database
                .apply_claimed_metered_usage_task(owner, reservation.id)
                .await
                .unwrap()
        );
        let receipt = sqlx::query("SELECT r.status, r.actual_micros, m.projected_at, a.settled_lifetime_micros FROM usage_reservations r JOIN metered_usage_projection_outbox m ON m.reservation_id = r.id JOIN account_usage_state a ON a.account_id = r.account_id WHERE r.id = $1")
            .bind(reservation.id.to_string()).fetch_one(&database.pool).await.unwrap();
        assert_eq!(receipt.get::<String, _>("status"), "settled");
        let actual: i64 = receipt.get("actual_micros");
        assert!(actual > 0);
        assert!(receipt.get::<Option<i64>, _>("projected_at").is_some());
        assert_eq!(receipt.get::<i64, _>("settled_lifetime_micros"), actual);
        assert_counts_for_event(&database, request_id, reservation.id, 1, event_kind).await;
    }
}

async fn maintenance(database: &Database, statement: String) -> Result<(), sqlx::Error> {
    let mut connection = database.pool.acquire().await?;
    let result = sqlx::raw_sql(sqlx::AssertSqlSafe(statement))
        .execute(&mut *connection)
        .await;
    if result.is_err() {
        sqlx::query("ROLLBACK").execute(&mut *connection).await?;
    }
    result.map(|_| ())
}

async fn historical(database: &Database) -> (AuthenticatedKey, UsageReservation, Uuid) {
    let (key, reservation, request_id) = admitted(database, true).await;
    for statement in [
        "UPDATE request_records SET created_at = 1577836800000 WHERE id = $1",
        "UPDATE request_record_locators SET created_at = 1577836800000 WHERE id = $1",
    ] {
        sqlx::query(statement)
            .bind(request_id.to_string())
            .execute(&database.pool)
            .await
            .unwrap();
    }
    let body =
        serde_json::json!({"messages": [{"role": "user", "content": "retained semantic content"}]});
    fixture_originals(database, key.tenant_id, request_id, &body, None).await;
    let hints = ConversationHints {
        session_id: Some(request_id.to_string()),
        ..ConversationHints::default()
    };
    let mut input = finish(&key, &reservation, request_id);
    input.conversation = Some(ProxyConversationInput {
        key: &key,
        request_json: &body,
        hints: &hints,
        client_name: None,
        upstream_response_id: None,
    });
    database.finish_proxy_request_deferred(input).await.unwrap();
    sqlx::query("DELETE FROM request_records WHERE id = $1")
        .bind(request_id.to_string())
        .execute(&database.pool)
        .await
        .unwrap();
    (key, reservation, request_id)
}

#[tokio::test]
async fn postgres_terminal_prune_rebuild_and_delayed_commit_share_durable_boundary() {
    let Ok(database_url) = std::env::var("MTC_TEST_POSTGRES_URL") else {
        return;
    };
    // The stats write advisory lock is database-wide, regardless of search_path.
    let isolated = crate::db::test_support::PostgresTestDatabase::create(&database_url).await;
    let database = Database::connect_with_max(isolated.url(), 8).await.unwrap();
    database.migrate().await.unwrap();
    let (key, reservation, request_id) = historical(&database).await;
    assert!(maintenance(&database, prune_sql()).await.is_err());
    let rebuild = include_str!("../../../scripts/maintenance/reconcile-observability-day.sql")
        .replace(":'day'", "'2020-01-01'");
    maintenance(&database, rebuild.clone()).await.unwrap();
    let owner = Uuid::now_v7();
    assert_eq!(
        database
            .claim_terminal_stats_write_tasks(owner, 32)
            .await
            .unwrap(),
        vec![request_id]
    );
    assert!(
        database
            .write_claimed_terminal_stats_task(owner, request_id)
            .await
            .unwrap()
    );
    maintenance(&database, rebuild.clone()).await.unwrap();
    assert_counts(&database, request_id, reservation.id, 1).await;
    sqlx::query("DELETE FROM request_stats_facts WHERE request_id = $1")
        .bind(request_id.to_string())
        .execute(&database.pool)
        .await
        .unwrap();
    assert!(
        !database
            .write_claimed_terminal_stats_task(owner, request_id)
            .await
            .unwrap()
    );
    for _attempt in 0..2 {
        maintenance(&database, rebuild.clone()).await.unwrap();
        assert_counts(&database, request_id, reservation.id, 1).await;
    }
    let requests: i64 = sqlx::query_scalar(
        "SELECT CAST(SUM(requests) AS BIGINT) FROM request_daily_aggregates WHERE key_id = $1",
    )
    .bind(key.key_id.to_string())
    .fetch_one(&database.pool)
    .await
    .unwrap();
    assert_eq!(requests, 1);
    assert!(maintenance(&database, prune_sql()).await.is_err());
    let account_owner = Uuid::now_v7();
    let tasks = database
        .claim_metered_usage_write_tasks(account_owner, 32)
        .await
        .unwrap();
    assert!(tasks.is_empty());
    let conversation_owner = Uuid::now_v7();
    assert_eq!(
        database
            .claim_conversation_archive_tasks(conversation_owner, 32)
            .await
            .unwrap()
            .len(),
        1
    );
    prepare_fixture_request(&database, key.tenant_id, request_id, conversation_owner).await;
    let terminal_events = projected_event_ids(&database, request_id).await;
    assert_eq!(terminal_events.len(), 1);
    assert!(
        database
            .archive_claimed_conversation_task(conversation_owner, request_id)
            .await
            .unwrap()
    );
    let semantic_events =
        assert_semantic_event_increment(&database, request_id, &terminal_events).await;
    maintenance(&database, prune_sql()).await.unwrap();
    assert_financial_counts(&database, request_id, reservation.id, 0).await;
    assert_eq!(
        projected_event_ids(&database, request_id).await,
        semantic_events
    );
    assert!(
        !database
            .write_claimed_terminal_stats_task(owner, request_id)
            .await
            .unwrap()
    );
    assert!(maintenance(&database, rebuild).await.is_err());
    let (late_key, late_reservation, late_id) = historical(&database).await;
    let late_owner = Uuid::now_v7();
    assert_eq!(
        database
            .claim_terminal_stats_write_tasks(late_owner, 32)
            .await
            .unwrap(),
        vec![late_id]
    );
    assert!(
        database
            .write_claimed_terminal_stats_task(late_owner, late_id)
            .await
            .unwrap()
    );
    assert_counts(&database, late_id, late_reservation.id, 0).await;
    let outcome: String = sqlx::query_scalar(
        "SELECT statistics_outcome FROM terminal_projection_outbox WHERE request_id = $1",
    )
    .bind(late_id.to_string())
    .fetch_one(&database.pool)
    .await
    .unwrap();
    assert_eq!(outcome, "pruned");
    let late_account_owner = Uuid::now_v7();
    assert_eq!(
        database
            .claim_metered_usage_write_tasks(late_account_owner, 32)
            .await
            .unwrap()
            .len(),
        0
    );
    let late_conversation_owner = Uuid::now_v7();
    assert_eq!(
        database
            .claim_conversation_archive_tasks(late_conversation_owner, 32)
            .await
            .unwrap()
            .len(),
        1
    );
    prepare_fixture_request(
        &database,
        late_key.tenant_id,
        late_id,
        late_conversation_owner,
    )
    .await;
    assert!(
        database
            .archive_claimed_conversation_task(late_conversation_owner, late_id)
            .await
            .unwrap()
    );
    let conversation_outcome: String = sqlx::query_scalar(
        "SELECT statistics_outcome FROM conversation_projection_outbox WHERE request_id = $1",
    )
    .bind(late_id.to_string())
    .fetch_one(&database.pool)
    .await
    .unwrap();
    assert_eq!(conversation_outcome, "pruned");
    for account in [key.account_id, late_key.account_id] {
        let lifetime: i64 = sqlx::query_scalar(
            "SELECT settled_lifetime_micros FROM account_usage_state WHERE account_id = $1",
        )
        .bind(account.to_string())
        .fetch_one(&database.pool)
        .await
        .unwrap();
        assert_eq!(lifetime, 10);
    }
    database.close().await;
    isolated.cleanup().await;
}

#[tokio::test]
#[ignore = "requires the CI PostgreSQL fixture"]
async fn postgres_terminal_writer_does_not_capture_sibling_events() {
    let database_url = std::env::var("MTC_TEST_POSTGRES_URL").unwrap();
    let admin = sqlx::PgPool::connect(&database_url).await.unwrap();
    let schema = format!("writer_capture_{}", Uuid::now_v7().simple());
    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE SCHEMA {schema}")))
        .execute(&admin)
        .await
        .unwrap();
    let mut isolated = url::Url::parse(&database_url).unwrap();
    isolated
        .query_pairs_mut()
        .append_pair("options", &format!("-csearch_path={schema}"));
    let database = Database::connect_with_max(isolated.as_str(), 8)
        .await
        .unwrap();
    database.migrate().await.unwrap();
    database.history_bootstrap_capture().await.unwrap();
    database.history_activate_capture().await.unwrap();
    let (key, reservation, request_id) = admitted(&database, false).await;
    let sibling: String = sqlx::query_scalar(
        "SELECT event_id FROM request_events WHERE request_id=$1 ORDER BY event_at LIMIT 1",
    )
    .bind(request_id.to_string())
    .fetch_one(&database.pool)
    .await
    .unwrap();
    let original_event: String =
        sqlx::query_scalar("SELECT row_to_json(e)::text FROM request_events e WHERE event_id=$1")
            .bind(&sibling)
            .fetch_one(&database.pool)
            .await
            .unwrap();
    // Gate only attempts to freeze the OLD event. New event capture and all
    // normal source/journal writes remain available to the real terminal writer.
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!("CREATE FUNCTION gate_sibling_capture() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF NEW.source='event' AND NEW.request_id='{sibling}' THEN PERFORM pg_advisory_xact_lock(984,1); END IF; RETURN NEW; END $$; CREATE TRIGGER gate_sibling_capture BEFORE INSERT ON request_history_immutable_outbox FOR EACH ROW EXECUTE FUNCTION gate_sibling_capture();")))
        .execute(&database.pool).await.unwrap();
    let mut gate = database.pool.begin().await.unwrap();
    sqlx::query("SELECT pg_advisory_xact_lock(984,1)")
        .execute(&mut *gate)
        .await
        .unwrap();
    tokio::time::timeout(
        Duration::from_secs(5),
        database.finish_proxy_request_deferred(finish(&key, &reservation, request_id)),
    )
    .await
    .expect("financial terminal must not enumerate old events")
    .unwrap();
    let owner = Uuid::now_v7();
    database
        .claim_terminal_stats_write_tasks(owner, 32)
        .await
        .unwrap();
    tokio::time::timeout(
        Duration::from_secs(5),
        database.write_claimed_terminal_stats_task(owner, request_id),
    )
    .await
    .expect("real terminal statistics write must not capture old siblings")
    .unwrap();
    assert_counts(&database, request_id, reservation.id, 1).await;
    let current: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM request_events e JOIN request_history_immutable_outbox o ON o.source='event' AND o.request_id=e.event_id AND o.created_at=e.event_at WHERE e.request_id=$1 AND e.event_kind='finished'")
        .bind(request_id.to_string()).fetch_one(&database.pool).await.unwrap();
    assert_eq!(
        current, 1,
        "new event must freeze atomically with terminal statistics write"
    );
    let pending: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM request_history_export WHERE source='event' AND request_id=$1 AND snapshot IS NULL")
        .bind(&sibling).fetch_one(&database.pool).await.unwrap();
    assert_eq!(
        pending, 1,
        "parent-derived sibling revision must remain durable"
    );
    gate.rollback().await.unwrap();
    database.history_capture_pending(64).await.unwrap();
    let restored: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM request_history_export x JOIN request_history_immutable_outbox o ON o.revision=x.revision WHERE x.source='event' AND x.request_id=$1")
        .bind(&sibling).fetch_one(&database.pool).await.unwrap();
    assert_eq!(
        restored, 1,
        "background must freeze the pending sibling revision"
    );
    let frozen: String = sqlx::query_scalar("SELECT o.snapshot FROM request_history_export x JOIN request_history_immutable_outbox o ON o.revision=x.revision WHERE x.source='event' AND x.request_id=$1").bind(&sibling).fetch_one(&database.pool).await.unwrap();
    let frozen: serde_json::Value = serde_json::from_str(&frozen).unwrap();
    let original: serde_json::Value = serde_json::from_str(&original_event).unwrap();
    assert_eq!(frozen["originals"]["event"], original);
    assert!(matches!(
        database
            .finish_proxy_request_deferred(finish(&key, &reservation, request_id))
            .await
            .unwrap(),
        FinishProxyRequestResult::AlreadyFinished { .. }
    ));
    database
        .write_claimed_terminal_stats_task(owner, request_id)
        .await
        .unwrap();
    let finished: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM request_events WHERE request_id=$1 AND event_kind='finished'",
    )
    .bind(request_id.to_string())
    .fetch_one(&database.pool)
    .await
    .unwrap();
    assert_eq!(finished, 1);
    assert_counts(&database, request_id, reservation.id, 1).await;
    database.close().await;
    sqlx::query(sqlx::AssertSqlSafe(format!("DROP SCHEMA {schema} CASCADE")))
        .execute(&admin)
        .await
        .unwrap();
}

/// Diagnostic for the ungated compatibility path on the release baseline.
/// When that path is retired, replace the blocked-state assertion with a
/// successful terminal commit while the same PostgreSQL cursor stays held.
#[tokio::test]
#[ignore = "requires CI PostgreSQL"]
async fn postgres_synchronous_finish_waits_on_global_event_cursor() {
    let url = std::env::var("MTC_TEST_POSTGRES_URL").expect("CI PostgreSQL required");
    let isolated = crate::db::test_support::PostgresTestDatabase::create(&url).await;
    let db = Database::connect_with_max(isolated.url(), 6).await.unwrap();
    db.migrate().await.unwrap();
    let (key, reservation, id) = admitted(&db, false).await;
    let reservation_id = reservation.id;
    let mut gate = db.pool.begin().await.unwrap();
    let gate_pid: i64 = sqlx::query_scalar("SELECT pg_backend_pid()::BIGINT")
        .fetch_one(&mut *gate)
        .await
        .unwrap();
    sqlx::query("SELECT pg_advisory_xact_lock($1,$2)")
        .bind(0x4d54_4345_i32)
        .bind(1_i32)
        .execute(&mut *gate)
        .await
        .unwrap();
    let writer_db = db.clone().with_terminal_stats_write_enabled(false);
    let writer = tokio::spawn(async move {
        writer_db
            .finish_proxy_request(finish(&key, &reservation, id))
            .await
    });
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let blocked: i64 = sqlx::query_scalar(
                "SELECT COUNT(*) FROM pg_locks l
                 WHERE l.locktype='advisory' AND NOT l.granted
                   AND l.classid::BIGINT=$1 AND l.objid::BIGINT=$2 AND l.objsubid=2
                   AND CAST($3 AS INTEGER)=ANY(pg_blocking_pids(l.pid))",
            )
            .bind(0x4d54_4345_i64)
            .bind(1_i64)
            .bind(gate_pid)
            .fetch_one(&db.pool)
            .await
            .unwrap();
            if blocked == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the synchronous request must reach the held SSE cursor");
    let visible: (Option<i64>, i64, i64) = sqlx::query_as(
        "SELECT q.completed_at,
                (SELECT COUNT(*) FROM ledger_entries WHERE source=q.reservation_id AND kind='usage'),
                (SELECT COUNT(*) FROM request_events WHERE request_id=q.id AND event_kind='finished')
         FROM request_records q WHERE q.id=$1",
    )
    .bind(id.to_string())
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(visible, (None, 0, 0));
    gate.rollback().await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), writer)
        .await
        .expect("unlocking the SSE cursor releases the synchronous writer")
        .unwrap()
        .unwrap();
    assert_counts_for_event(&db, id, reservation_id, 1, "finished").await;
    db.close().await;
    isolated.cleanup().await;
}

#[tokio::test]
#[ignore = "requires CI PostgreSQL"]
async fn postgres_staged_synchronous_finish_commits_under_sse_cursor_and_recovers_without_source() {
    let url = std::env::var("MTC_TEST_POSTGRES_URL").expect("CI PostgreSQL required");
    let isolated = crate::db::test_support::PostgresTestDatabase::create(&url).await;
    let mut db = Database::connect_with_max(isolated.url(), 6)
        .await
        .unwrap()
        .with_terminal_stats_write_enabled(false);
    db.migrate().await.unwrap();
    db = db
        .with_deferred_request_events(crate::config::DeferredRequestEvents::Terminal)
        .unwrap();
    let (key, reservation, id) = admitted(&db, false).await;
    let mut gate = db.pool.begin().await.unwrap();
    sqlx::query("SELECT pg_advisory_xact_lock($1,$2)")
        .bind(0x4d54_4345_i32)
        .bind(1_i32)
        .execute(&mut *gate)
        .await
        .unwrap();
    tokio::time::timeout(
        Duration::from_secs(5),
        db.finish_proxy_request(finish(&key, &reservation, id)),
    )
    .await
    .expect("the terminal transaction must commit independently of the SSE cursor")
    .unwrap();
    db.publish_pending_proxy_started_events().await.unwrap();
    let visible: (Option<i64>, i64, i64, i64) = sqlx::query_as(
        "SELECT q.completed_at,
                (SELECT COUNT(*) FROM ledger_entries WHERE source=q.reservation_id AND kind='usage'),
                (SELECT COUNT(*) FROM request_stats_facts WHERE request_id=q.id),
                (SELECT COUNT(*) FROM request_events WHERE request_id=q.id AND event_kind='finished')
         FROM request_records q WHERE q.id=$1",
    )
    .bind(id.to_string())
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert!(visible.0.is_some());
    assert_eq!((visible.1, visible.2, visible.3), (1, 1, 0));
    let replay = db
        .finish_proxy_request(finish(&key, &reservation, id))
        .await;
    assert!(matches!(
        replay,
        Ok(FinishProxyRequestResult::AlreadyFinished { .. })
    ));
    assert!(matches!(
        db.history_refresh().await,
        Err(crate::request_history::HistoryError::Changed)
    ));
    assert!(
        sqlx::query("DELETE FROM request_record_locators WHERE id=$1")
            .bind(id.to_string())
            .execute(&db.pool)
            .await
            .is_err()
    );
    // Retire the actual leaf used by the request rather than issuing a
    // row DELETE. The frozen locator must outlive that schema operation.
    let leaf: String = sqlx::query_scalar(
        "SELECT c.relname::TEXT FROM request_records r JOIN pg_class c ON c.oid=r.tableoid WHERE r.id=$1",
    )
    .bind(id.to_string())
    .fetch_one(&db.pool)
    .await
    .unwrap();
    let suffix = leaf
        .strip_prefix("request_records_")
        .expect("request lives in a request-record leaf partition");
    assert!(suffix.len() == 8 && suffix.bytes().all(|byte| byte.is_ascii_digit()));
    let mut retire = db.pool.begin().await.unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "ALTER TABLE request_records DETACH PARTITION {leaf}"
    )))
    .execute(&mut *retire)
    .await
    .unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!("DROP TABLE {leaf}")))
        .execute(&mut *retire)
        .await
        .unwrap();
    retire.commit().await.unwrap();
    let source_state: (i64, i64, i64) = sqlx::query_as(
        "SELECT (SELECT COUNT(*) FROM request_records WHERE id=$1),
                (SELECT COUNT(*) FROM request_record_locators WHERE id=$1 AND finished_event_envelope_json IS NOT NULL),
                CAST(CASE WHEN to_regclass($2) IS NULL THEN 1 ELSE 0 END AS BIGINT)",
    )
    .bind(id.to_string())
    .bind(&leaf)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(source_state, (0, 1, 1));
    db = db
        .with_deferred_request_events(crate::config::DeferredRequestEvents::Off)
        .unwrap();
    assert!(!db.should_defer_terminal_events());
    assert!(db.can_drain_deferred_terminal_events());
    gate.rollback().await.unwrap();
    db.publish_pending_proxy_started_events().await.unwrap();
    db.publish_pending_proxy_started_events().await.unwrap();
    assert_counts_for_event(&db, id, reservation.id, 1, "finished").await;
    let usage: (i64, i64, i64) = sqlx::query_as(
        "SELECT input_tokens,output_tokens,cost_micros FROM request_events WHERE request_id=$1 AND event_kind='finished'",
    )
    .bind(id.to_string())
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!((usage.0, usage.1), (7, 3));
    assert!(usage.2 > 0);
    let pending: Option<String> = sqlx::query_scalar(
        "SELECT finished_event_envelope_json FROM request_record_locators WHERE id=$1",
    )
    .bind(id.to_string())
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert!(pending.is_none());
    db.close().await;
    isolated.cleanup().await;
}

#[tokio::test]
#[ignore = "requires CI PostgreSQL"]
async fn postgres_generation_admission_and_preparation_failure_commit_under_sse_cursor() {
    let url = std::env::var("MTC_TEST_POSTGRES_URL").expect("CI PostgreSQL required");
    let fixture = crate::db::test_support::PostgresTestDatabase::create(&url).await;
    let mut db = Database::connect_with_max(fixture.url(), 6).await.unwrap();
    db.migrate().await.unwrap();
    let (key, _, _) = admitted(&db, false).await;
    let tenant: String = sqlx::query_scalar("SELECT external_id FROM tenants WHERE id=$1")
        .bind(key.tenant_id.to_string())
        .fetch_one(&db.pool)
        .await
        .unwrap();
    let upstream = db
        .create_upstream_account(
            CreateUpstreamAccountInput {
                tenant_external_id: tenant,
                name: "generation-events".into(),
                driver: "comfyui".into(),
                config: serde_json::json!({"base_url": "http://127.0.0.1:1"}),
                credential: UpstreamCredential::None,
                oauth_session_id: None,
                oauth_driver: None,
                oauth_refresh_url: None,
            },
            b"generation event acceptance test pepper",
        )
        .await
        .unwrap();
    let price = db
        .upsert_generation_price("generation-events", "USD", "job", Decimal::ONE)
        .await
        .unwrap();
    db.history_start().await.unwrap();
    db.deferred_operational_events_test = (true, true);
    assert!(matches!(
        db.verify_generation_receipt_capture().await,
        Err(sqlx::Error::Protocol(message)) if message == "generation receipt capture trigger must be upgraded before startup"
    ));
    db.migrate().await.unwrap();
    db.verify_generation_receipt_capture().await.unwrap();
    let mut gate = db.pool.begin().await.unwrap();
    sqlx::query("SELECT pg_advisory_xact_lock($1,$2)")
        .bind(0x4d54_4345_i32)
        .bind(1_i32)
        .execute(&mut *gate)
        .await
        .unwrap();
    let rollback_db = db
        .clone()
        .with_deferred_request_events(crate::config::DeferredRequestEvents::Off)
        .unwrap();
    let id = Uuid::now_v7();
    let (started_revision, finished_revision) =
        tokio::time::timeout(Duration::from_secs(5), async {
            let started = db
                .start_generation_job(
                    StartGenerationJobInput {
                        routing_snapshot: None,
                        job_id: id,
                        key: key.clone(),
                        model_route_id: Uuid::now_v7(),
                        upstream_account_id: upstream.id,
                        reservation_price: price.reservation_price().unwrap(),
                        public_model: "generation-events".into(),
                        upstream_model: "workflow".into(),
                        driver: "comfyui".into(),
                        request_hash: "a".repeat(64),
                        estimated_units: 1,
                        billing_unit: price.billing_unit.clone(),
                        micros_per_unit: price.micros_per_unit,
                    },
                    None,
                )
                .await
                .unwrap();
            assert!(matches!(started, CreateGenerationJobResult::Created(_)));
            let started_revision = generation_capture_revision(&db, id, "preparing").await;
            let failed = rollback_db
                .fail_generation_job_preparation(key.key_id, id, "generation_archive_failed")
                .await
                .unwrap();
            assert_eq!(failed.status, "failed");
            let finished_revision = generation_capture_revision(&db, id, "failed").await;
            db.publish_pending_proxy_started_events().await.unwrap();
            (started_revision, finished_revision)
        })
        .await
        .expect("generation admission, failure and drain must not wait on the SSE cursor");
    let event_count: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM request_events WHERE request_id=$1")
            .bind(id.to_string())
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert!(finished_revision > started_revision);
    assert_eq!(event_count, 0);
    gate.rollback().await.unwrap();
    for _ in 0..2 {
        rollback_db
            .publish_pending_proxy_started_events()
            .await
            .unwrap();
    }
    let events: Vec<String> = sqlx::query_scalar(
        "SELECT event_kind FROM request_events WHERE request_id=$1 ORDER BY event_at,event_id",
    )
    .bind(id.to_string())
    .fetch_all(&db.pool)
    .await
    .unwrap();
    assert_eq!(events, ["started", "finished"]);
    assert_eq!(
        generation_capture_revision(&db, id, "failed").await,
        finished_revision
    );
    let immutable_events: Vec<String> = sqlx::query_scalar(
        "SELECT e.event_kind FROM request_events e
         JOIN request_history_export x ON x.source='event' AND x.request_id=e.event_id
         JOIN request_history_immutable_outbox o ON o.source=x.source AND o.request_id=x.request_id AND o.revision=x.revision
         WHERE e.request_id=$1 ORDER BY e.event_at,e.event_id",
    )
    .bind(id.to_string())
    .fetch_all(&db.pool)
    .await
    .unwrap();
    assert_eq!(immutable_events, ["started", "finished"]);
    let pending: Option<String> =
        sqlx::query_scalar("SELECT request_event_envelope_json FROM generation_jobs WHERE id=$1")
            .bind(id.to_string())
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert!(pending.is_none());
    db.close().await;
    fixture.cleanup().await;
}

async fn generation_capture_revision(db: &Database, id: Uuid, expected_status: &str) -> i64 {
    let (revision, snapshot): (i64, String) = sqlx::query_as(
        "SELECT x.revision,o.snapshot FROM request_history_export x
         JOIN request_history_immutable_outbox o ON o.source=x.source AND o.request_id=x.request_id AND o.revision=x.revision
         WHERE x.source='generation' AND x.request_id=$1",
    )
    .bind(id.to_string())
    .fetch_one(&db.pool)
    .await
    .unwrap_or_else(|error| panic!("generation {id} in {expected_status} has no current immutable business revision: {error}"));
    let snapshot: serde_json::Value = serde_json::from_str(&snapshot).unwrap();
    assert_eq!(snapshot["originals"]["request"]["status"], expected_status);
    assert!(
        snapshot["originals"]["request"]
            .get("request_event_envelope_json")
            .is_none()
    );
    revision
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn postgres_archive_receipt_and_terminal_share_one_ordered_drain() {
    use crate::db::history_immutable_outbox::{ArchiveEventTransition, EventDraft};
    use crate::response_archive_spool::BufferedArchivePurpose;
    let url = std::env::var("MTC_TEST_POSTGRES_URL").expect("isolated PG required");
    let fixture = crate::db::test_support::PostgresTestDatabase::create(&url).await;
    let mut db = Database::connect_with_max(fixture.url(), 6)
        .await
        .unwrap()
        .with_terminal_stats_write_enabled(false);
    db.migrate().await.unwrap();
    db = db
        .with_deferred_request_events(crate::config::DeferredRequestEvents::TerminalAndArchive)
        .unwrap();
    let rollback_db = db
        .clone()
        .with_deferred_request_events(crate::config::DeferredRequestEvents::Off)
        .unwrap();
    assert!(!rollback_db.should_defer_archive_events());
    assert!(rollback_db.can_drain_archive_events());
    db.history_start().await.unwrap();
    // A bare #1249 start marker is not an accepted deferred envelope. Off
    // retains the original atomic started+finished publication even when the
    // publisher is held; it must not silently enable terminal deferral.
    let (sync_key, sync_reservation, sync_id) = admit_request(
        &rollback_db,
        false,
        None,
        "gap://terminal-stats_write/request",
        true,
    )
    .await;
    let mut publisher = db.pool.begin().await.unwrap();
    sqlx::query("SELECT pg_advisory_xact_lock($1,$2)")
        .bind(0x4d54_4345_i32)
        .bind(1_i32)
        .execute(&mut *publisher)
        .await
        .unwrap();
    let sync_finish =
        rollback_db.finish_proxy_request(finish(&sync_key, &sync_reservation, sync_id));
    tokio::pin!(sync_finish);
    assert!(
        tokio::time::timeout(Duration::from_millis(100), &mut sync_finish)
            .await
            .is_err()
    );
    let frozen: (Option<String>, Option<String>) = sqlx::query_as(
        "SELECT finished_event_envelope_json,archive_event_envelope_json FROM request_record_locators WHERE id=$1",
    ).bind(sync_id.to_string()).fetch_one(&db.pool).await.unwrap();
    assert_eq!(frozen, (None, None));
    publisher.rollback().await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), &mut sync_finish)
        .await
        .unwrap()
        .unwrap();
    let synchronous_events: Vec<String> = sqlx::query_scalar(
        "SELECT event_kind FROM request_events WHERE request_id=$1 ORDER BY event_at,event_id",
    )
    .bind(sync_id.to_string())
    .fetch_all(&db.pool)
    .await
    .unwrap();
    assert_eq!(synchronous_events, ["started", "finished"]);
    let frozen: (Option<String>, Option<String>) = sqlx::query_as(
        "SELECT finished_event_envelope_json,archive_event_envelope_json FROM request_record_locators WHERE id=$1",
    ).bind(sync_id.to_string()).fetch_one(&db.pool).await.unwrap();
    assert_eq!(frozen, (None, None));
    assert_counts_for_event(&rollback_db, sync_id, sync_reservation.id, 1, "finished").await;
    let (key, reservation, id) =
        admit_request(&db, false, None, "gap://terminal-stats_write/request", true).await;
    let rid = id.to_string();
    let events_before_cursor = sqlx::query_scalar::<_, String>(
        "SELECT event_kind FROM request_events WHERE request_id=$1 ORDER BY event_at,event_id",
    )
    .bind(&rid)
    .fetch_all(&db.pool)
    .await
    .unwrap();
    assert!(events_before_cursor.is_empty());
    let started_pending: i64 = sqlx::query_scalar(
        "SELECT CAST(COUNT(*) AS BIGINT) FROM request_started_event_duties WHERE request_id=$1",
    )
    .bind(&rid)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(started_pending, 1);
    assert!(
        db.begin_response_archive_spool(crate::db::archive_spool::ArchiveSpoolIdentity {
            request_id: id,
            tenant_id: key.tenant_id,
            reservation_id: reservation.id,
        })
        .await
        .unwrap()
    );
    sqlx::query("UPDATE response_archive_spools SET expires_at=0 WHERE request_id=$1")
        .bind(&rid)
        .execute(&db.pool)
        .await
        .unwrap();
    let mut cursor = db.pool.begin().await.unwrap();
    sqlx::query("SELECT pg_advisory_xact_lock($1,$2)")
        .bind(0x4d54_4345_i32)
        .bind(1_i32)
        .execute(&mut *cursor)
        .await
        .unwrap();

    let accept_archive = |kind: &'static str, previous, transition| {
        let (db, key, rid) = (&rollback_db, &key, &rid);
        async move {
            let mut tx = db.begin_write_transaction().await.unwrap();
            sqlx::query("SELECT id FROM request_records WHERE id=$1 FOR UPDATE")
                .bind(rid)
                .fetch_one(&mut *tx)
                .await
                .unwrap();
            let prepared = EventDraft {
                event_id: Uuid::nil().to_string(),
                tenant_id: key.tenant_id.to_string(),
                key_id: key.key_id.to_string(),
                request_id: rid.clone(),
                event_at: unix_millis(),
                event_kind: kind.into(),
                protocol: "openai".into(),
                model: "archive-event-fixture".into(),
                status_code: None,
                duration_ms: None,
                input_tokens: 0,
                output_tokens: 0,
                cost_micros: 0,
                error_code: None,
            }
            .prepare(&mut tx)
            .await
            .unwrap();
            db.publish_or_defer_archive_event_in_transaction(
                &mut tx,
                BufferedArchivePurpose::Request,
                previous,
                transition,
                Some(prepared),
                unix_millis(),
            )
            .await
            .unwrap();
            tx.commit().await.unwrap();
        }
    };
    tokio::time::timeout(Duration::from_secs(5), async {
        let mut request_lock = db.pool.begin().await.unwrap();
        sqlx::query("SELECT id FROM request_records WHERE id=$1 FOR UPDATE")
            .bind(&rid).fetch_one(&mut *request_lock).await.unwrap();
        assert_eq!(rollback_db.cleanup_response_archive_spools(1).await.unwrap(), 0);
        request_lock.rollback().await.unwrap();
        assert_eq!(db.cleanup_response_archive_spools(1).await.unwrap(), 1);
        assert_eq!(rollback_db.cleanup_response_archive_spools(1).await.unwrap(), 0);
        let state: (String, i64) = sqlx::query_as(
            "SELECT state,cipher_bytes FROM response_archive_spools WHERE request_id=$1 AND cleaned_at IS NOT NULL",
        ).bind(&rid).fetch_one(&db.pool).await.unwrap();
        assert_eq!(state, ("gap".into(), 0));
        let mut mode = db.pool.begin().await.unwrap();
        sqlx::query("SELECT id FROM request_history_state WHERE id=1 FOR UPDATE")
            .fetch_one(&mut *mode).await.unwrap();
        db.publish_pending_proxy_started_events().await.unwrap();
        let mut row = db.pool.begin().await.unwrap();
        sqlx::query("SELECT id FROM request_records WHERE id=$1 FOR UPDATE NOWAIT")
            .bind(&rid).fetch_one(&mut *row).await.unwrap();
        row.rollback().await.unwrap();
        mode.rollback().await.unwrap();
        let archive_pending: i64 = sqlx::query_scalar(
            "SELECT CAST(COUNT(*) AS BIGINT) FROM request_record_locators WHERE id=$1 AND archive_event_envelope_json IS NOT NULL AND finished_event_envelope_json IS NULL",
        ).bind(&rid).fetch_one(&db.pool).await.unwrap();
        assert_eq!(archive_pending, 1);
        rollback_db.finish_proxy_request(finish(&key, &reservation, id))
            .await
            .unwrap();
        accept_archive("archive_bound", "gap", ArchiveEventTransition::Bound).await;
        db.publish_pending_proxy_started_events().await.unwrap();
    })
    .await
    .expect("archive and settled receipts commit before the global cursor is released");
    let held = sqlx::query_scalar::<_, String>(
        "SELECT event_kind FROM request_events WHERE request_id=$1 ORDER BY event_at,event_id",
    )
    .bind(&rid)
    .fetch_all(&db.pool)
    .await
    .unwrap();
    assert_eq!(held, events_before_cursor);
    let mut deletion = db.pool.begin().await.unwrap();
    let error = sqlx::query("DELETE FROM request_record_locators WHERE id=$1")
        .bind(&rid)
        .execute(&mut *deletion)
        .await
        .unwrap_err();
    assert!(
        matches!(error, sqlx::Error::Database(ref cause) if cause.message().contains("unpublished archive event"))
    );
    deletion.rollback().await.unwrap();
    cursor.rollback().await.unwrap();
    for _ in 0..4 {
        rollback_db
            .publish_pending_proxy_started_events()
            .await
            .unwrap();
    }
    let events: Vec<String> = sqlx::query_scalar(
        "SELECT e.event_kind FROM request_events e
         JOIN request_history_export h ON h.source='event' AND h.request_id=e.event_id
         JOIN request_history_immutable_outbox o ON o.source=h.source AND o.request_id=h.request_id AND o.revision=h.revision
         WHERE e.request_id=$1 ORDER BY e.event_at,e.event_id",
    ).bind(&rid).fetch_all(&db.pool).await.unwrap();
    assert_eq!(
        events,
        ["started", "archive_gap", "finished", "archive_bound"]
    );
    let pending: (Option<String>, Option<String>) = sqlx::query_as(
        "SELECT archive_event_envelope_json,finished_event_envelope_json FROM request_record_locators WHERE id=$1",
    ).bind(&rid).fetch_one(&db.pool).await.unwrap();
    assert_eq!(pending, (None, None));
    db.close().await;
    fixture.cleanup().await;
}
