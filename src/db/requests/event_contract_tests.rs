use super::*;

#[tokio::test]
async fn sqlite_event_enrichment_preserves_recorded_fields_and_tenant_ownership() {
    let directory = tempfile::tempdir().unwrap();
    let url = format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("events.db").display()
    );
    let database = Database::connect(&url).await.unwrap();
    database.migrate().await.unwrap();
    assert_event_enrichment(&database, false).await;
}

#[tokio::test]
async fn postgres_event_enrichment_preserves_recorded_fields_and_tenant_ownership() {
    let Ok(url) = std::env::var("MTC_TEST_POSTGRES_URL") else {
        return;
    };
    let database = Database::connect(&url).await.unwrap();
    database.migrate().await.unwrap();
    assert_event_enrichment(&database, false).await;
}

#[tokio::test]
async fn postgres_event_partition_locks_prune_draft_and_source_under_generic_plans() {
    let Ok(url) = std::env::var("MTC_TEST_POSTGRES_URL") else {
        assert!(
            std::env::var_os("CI").is_none(),
            "PostgreSQL required in CI"
        );
        return;
    };
    let isolated = crate::db::test_support::PostgresTestDatabase::create(&url).await;
    let database = Database::connect(isolated.url()).await.unwrap();
    database.migrate().await.unwrap();
    for ddl in [
        "CREATE TABLE event_unrelated_record PARTITION OF request_records FOR VALUES FROM (-1000) TO (0)",
        "CREATE TABLE event_unrelated_event PARTITION OF request_events FOR VALUES FROM (-1000) TO (0)",
    ] {
        sqlx::query(ddl).execute(&database.pool).await.unwrap();
    }
    assert_event_enrichment(&database, true).await;
    database.close().await;
    isolated.cleanup().await;
}

async fn assert_event_enrichment(database: &Database, check_locks: bool) {
    let list_sql = build_request_list_query(
        RequestListScope::Global,
        &RequestListFilter {
            limit: 10,
            ..RequestListFilter::default()
        },
    );
    let event_sql = enriched_request_events_sql("SELECT * FROM request_events WHERE 1 = 0");
    for sql in [&list_sql.statement, &event_sql] {
        assert!(
            !sql.contains("__REQUEST_"),
            "unexpanded request fields token"
        );
    }

    let tenant = Uuid::now_v7().to_string();
    let foreign_tenant = Uuid::now_v7().to_string();
    let external = format!("event-fields-{tenant}");
    let foreign_external = format!("event-fields-{foreign_tenant}");
    let key = Uuid::now_v7().to_string();
    let request = Uuid::now_v7().to_string();
    let upstream = Uuid::now_v7();
    let route = Uuid::now_v7();
    let now = unix_millis();
    sqlx::query(
        "INSERT INTO tenants (id, external_id, created_at) VALUES ($1, $2, $3), ($4, $5, $3)",
    )
    .bind(&tenant)
    .bind(&external)
    .bind(now)
    .bind(&foreign_tenant)
    .bind(&foreign_external)
    .execute(&database.pool)
    .await
    .unwrap();
    let principal = Uuid::now_v7().to_string();
    let account = Uuid::now_v7().to_string();
    sqlx::query("INSERT INTO principals (id, tenant_id, external_id, created_at) VALUES ($1, $2, 'compaction-fixture', $3)")
        .bind(&principal).bind(&tenant).bind(now).execute(&database.pool).await.unwrap();
    sqlx::query("INSERT INTO credit_accounts (id, tenant_id, principal_id, currency, available_micros, reserved_micros, created_at, updated_at) VALUES ($1, $2, $3, 'USD', 0, 0, $4, $4)")
        .bind(&account).bind(&tenant).bind(&principal).bind(now).execute(&database.pool).await.unwrap();
    sqlx::query("INSERT INTO key_records (id, tenant_id, principal_id, account_id, alias, currency, policy_json, status, credential_generation, created_at, updated_at) VALUES ($1, $2, $3, $4, 'compaction-fixture', 'USD', '{}', 'active', 1, $5, $5)")
        .bind(&key).bind(&tenant).bind(&principal).bind(&account).bind(now).execute(&database.pool).await.unwrap();
    sqlx::query("INSERT INTO request_record_locators (id, created_at, tenant_id, key_id) VALUES ($1, $2, $3, $4)")
        .bind(&request).bind(now).bind(&tenant).bind(&key)
        .execute(&database.pool).await.unwrap();
    sqlx::query("INSERT INTO request_records (id, tenant_id, key_id, created_at, completed_at, protocol, model, status_code, duration_ms, input_tokens, output_tokens, cached_input_tokens, cache_write_tokens, cost_micros, currency, request_object, reservation_id, upstream_account_id, model_route_id, conversation_cluster_id) VALUES ($1, $2, $3, $4, $5, 'openai', 'event-model', 200, 25, 100, 20, 30, 10, 1000000, 'USD', 'gap://fixture', $6, $7, $8, $9)")
        .bind(&request).bind(&tenant).bind(&key).bind(now).bind(now + 25)
        .bind(Uuid::now_v7().to_string()).bind(upstream.to_string()).bind(route.to_string()).bind("recorded-session")
        .execute(&database.pool).await.unwrap();
    sqlx::query("INSERT INTO conversation_observations (id, cluster_id, request_id, key_id, atom_hashes_json, created_at, inference_version, session_name, task_kind, agent_id, metadata_source) VALUES ($1, 'recorded-session', $2, $3, '{\"context_prefix_v1\":null,\"atom_count\":0}', $4, 1, 'recorded-name', 'task', 'agent', 'declared')")
        .bind(Uuid::now_v7().to_string()).bind(&request).bind(&key).bind(now)
        .execute(&database.pool).await.unwrap();
    sqlx::query("UPDATE request_records SET first_output_ms = 5, generation_duration_ms = 15 WHERE id = $1 AND created_at = $2")
        .bind(&request).bind(now).execute(&database.pool).await.unwrap();
    sqlx::query("INSERT INTO request_egress_attempts (request_id, attempt_id, outbound_attempt, connect_attempt, route_id, upstream_account_id, credential_generation, transport_revision, observed_at, snapshot_json, transport_json, final_response) VALUES ($1, 'recorded-egress', 1, 1, $2, $3, 1, 1, $4, '{\"kind\":\"direct\"}', '{}', 1)")
        .bind(&request).bind(route.to_string()).bind(upstream.to_string()).bind(now + 25)
        .execute(&database.pool).await.unwrap();
    // The foreign event deliberately references the same request/key. It must
    // never inherit the first tenant's routing or conversation fields.
    for event_tenant in [&tenant, &foreign_tenant] {
        sqlx::query("INSERT INTO request_events (event_id, tenant_id, key_id, request_id, event_at, event_kind, protocol, model, status_code, duration_ms, input_tokens, output_tokens, cost_micros) VALUES ($1, $2, $3, $4, $5, 'finished', 'openai', 'event-model', 200, 25, 100, 20, 1000000)")
            .bind(Uuid::now_v7().to_string()).bind(event_tenant).bind(&key).bind(&request).bind(now + 50)
            .execute(&database.pool).await.unwrap();
        let row = sqlx::query(
            "SELECT * FROM request_events WHERE request_id=$1 AND tenant_id=$2 AND event_at=$3",
        )
        .bind(&request)
        .bind(event_tenant)
        .bind(now + 50)
        .fetch_one(&database.pool)
        .await
        .unwrap();
        let mut draft = crate::db::history_immutable_outbox::EventDraft::from_row(&row).unwrap();
        let mut tx = database.pool.begin().await.unwrap();
        if check_locks {
            sqlx::query("SET LOCAL plan_cache_mode=force_generic_plan")
                .execute(&mut *tx)
                .await
                .unwrap();
        }
        let (captured, source) = Database::history_draft_event_in_transaction(&mut tx, &draft)
            .await
            .unwrap();
        assert_eq!(source, "native");
        let captured = captured.unwrap();
        if event_tenant == &tenant {
            assert_eq!(captured.created_at, Some(now));
            assert_eq!(captured.first_output_ms, Some(5));
            assert!(captured.egress.is_some());
        } else {
            assert_eq!(captured.created_at, None);
            assert!(captured.first_output_ms.is_none());
            assert!(captured.egress.is_none());
        }
        if event_tenant == &tenant {
            // Compare the projected fast path with the canonical full parent
            // read, including identity, conversation, billing and egress.
            draft.event_kind = "projected".into();
            draft.input_tokens = 999;
            let (projected, source) = Database::history_draft_event_in_transaction(&mut tx, &draft)
                .await
                .unwrap();
            let mut expected = captured;
            expected.event_kind = draft.event_kind;
            assert_eq!(source, "native");
            assert_eq!(
                serde_json::to_value(projected.unwrap()).unwrap(),
                serde_json::to_value(expected).unwrap()
            );
        }
        if check_locks {
            let locks: i64 = sqlx::query_scalar(
                "SELECT COUNT(*) FROM pg_locks WHERE pid=pg_backend_pid() AND granted AND relation IN ('event_unrelated_record'::regclass, 'event_unrelated_event'::regclass)"
            ).fetch_one(&mut *tx).await.unwrap();
            assert_eq!(locks, 0, "draft enrichment must not lock unrelated leaves");
        }
        tx.rollback().await.unwrap();
    }
    if check_locks {
        return;
    }
    let hints = serde_json::json!({
        "session_id": "captured-thread",
        "compaction": false,
        "labels": {
            "mtc_session_identity_source": "header:thread-id",
            "mtc_client_session_id": "shared-client-group",
            "mtc_parent_thread_id": "declared-parent"
        }
    });
    sqlx::query("INSERT INTO conversation_projection_outbox (request_id,tenant_id,key_id,principal_id,request_json,hints_json,observed_at) VALUES ($1,$2,$3,$4,'{}',$5,$6)")
        .bind(&request).bind(&tenant).bind(&key).bind(&principal).bind(hints.to_string()).bind(now)
        .execute(&database.pool).await.unwrap();
    let expected_captured = serde_json::json!({"thread_id":"captured-thread","declared_id":null,"client_session_id":"shared-client-group","parent_thread_id":"declared-parent","source":"header:thread-id"});
    // Ingress declarations survive before semantic archive; no confirmed
    // cluster or observation is required, and this read does not publish one.
    sqlx::query(
        "UPDATE request_records SET conversation_cluster_id=NULL WHERE id=$1 AND created_at=$2",
    )
    .bind(&request)
    .bind(now)
    .execute(&database.pool)
    .await
    .unwrap();
    let pending = database
        .list_requests(Uuid::parse_str(&key).unwrap(), 10)
        .await
        .unwrap();
    let pending_json = serde_json::to_value(&pending[0]).unwrap();
    assert_eq!(pending_json["first_output_ms"], 5);
    assert_eq!(pending_json["generation_duration_ms"], 15);
    assert_eq!(
        pending_json["session_context"]["captured"],
        expected_captured
    );
    assert_eq!(pending_json["session_context"]["association"], "unlinked");
    assert!(pending_json["session_context"]["session_id"].is_null());
    let pending_event = database
        .request_events_after(&external, now, None, 500)
        .await
        .unwrap();
    assert_eq!(
        serde_json::to_value(&pending_event[0]).unwrap()["session_context"],
        pending_json["session_context"]
    );
    // Keep a good row in the same bounded page as the optional legacy/bad
    // row. One unavailable attribution must not prevent either delivery.
    let good_neighbor = Uuid::now_v7().to_string();
    sqlx::query(
        "INSERT INTO request_record_locators(id,created_at,tenant_id,key_id) VALUES($1,$2,$3,$4)",
    )
    .bind(&good_neighbor)
    .bind(now - 1)
    .bind(&tenant)
    .bind(&key)
    .execute(&database.pool)
    .await
    .unwrap();
    sqlx::query("INSERT INTO request_records(id,tenant_id,key_id,created_at,completed_at,protocol,model,status_code,duration_ms,input_tokens,output_tokens,cost_micros,currency,request_object,reservation_id) SELECT $1,tenant_id,key_id,$2,completed_at,protocol,model,status_code,duration_ms,input_tokens,output_tokens,cost_micros,currency,request_object,reservation_id FROM request_records WHERE id=$3 AND created_at=$4")
        .bind(&good_neighbor).bind(now-1).bind(&request).bind(now).execute(&database.pool).await.unwrap();
    sqlx::query("INSERT INTO conversation_projection_outbox(request_id,tenant_id,key_id,principal_id,request_json,hints_json,observed_at) SELECT $1,tenant_id,key_id,principal_id,request_json,hints_json,observed_at FROM conversation_projection_outbox WHERE request_id=$2")
        .bind(&good_neighbor).bind(&request).execute(&database.pool).await.unwrap();
    let neighbor_event = Uuid::now_v7().to_string();
    sqlx::query("INSERT INTO request_events(event_id,tenant_id,key_id,request_id,event_at,event_kind,protocol,model,status_code,duration_ms,input_tokens,output_tokens,cost_micros) VALUES($1,$2,$3,$4,$5,'finished','openai','event-model',200,25,100,20,1000000)")
        .bind(&neighbor_event).bind(&tenant).bind(&key).bind(&good_neighbor).bind(now+51).execute(&database.pool).await.unwrap();
    for legacy_hints in ["{}", "{malformed"] {
        sqlx::query("UPDATE conversation_projection_outbox SET hints_json=$1 WHERE request_id=$2")
            .bind(legacy_hints)
            .bind(&request)
            .execute(&database.pool)
            .await
            .unwrap();
        let list = database
            .list_requests(Uuid::parse_str(&key).unwrap(), 10)
            .await
            .unwrap();
        let events = database
            .request_events_after(&external, now, None, 500)
            .await
            .unwrap();
        assert_eq!(list.len(), 2);
        assert_eq!(events.len(), 2);
        let bad_id = Uuid::parse_str(&request).unwrap();
        let good_id = Uuid::parse_str(&good_neighbor).unwrap();
        let bad_list = list.iter().find(|row| row.request_id == bad_id).unwrap();
        let bad_event = events.iter().find(|row| row.request_id == bad_id).unwrap();
        for context in [
            bad_list.session_context.as_ref().unwrap(),
            bad_event.session_context.as_ref().unwrap(),
        ] {
            assert!(context.captured.is_none());
            assert_eq!(context.association, RequestSessionAssociation::Unlinked);
        }
        for context in [
            list.iter()
                .find(|row| row.request_id == good_id)
                .unwrap()
                .session_context
                .as_ref()
                .unwrap(),
            events
                .iter()
                .find(|row| row.request_id == good_id)
                .unwrap()
                .session_context
                .as_ref()
                .unwrap(),
        ] {
            assert_eq!(
                serde_json::to_value(&context.captured).unwrap(),
                expected_captured
            );
        }
        assert_eq!(bad_list.status_code, Some(200));
        assert_eq!(bad_event.status_code, Some(200));
    }
    sqlx::query("DELETE FROM request_events WHERE event_id=$1 AND event_at=$2")
        .bind(neighbor_event)
        .bind(now + 51)
        .execute(&database.pool)
        .await
        .unwrap();
    sqlx::query("DELETE FROM conversation_projection_outbox WHERE request_id=$1")
        .bind(&good_neighbor)
        .execute(&database.pool)
        .await
        .unwrap();
    sqlx::query("DELETE FROM request_records WHERE id=$1 AND created_at=$2")
        .bind(&good_neighbor)
        .bind(now - 1)
        .execute(&database.pool)
        .await
        .unwrap();
    sqlx::query("DELETE FROM request_record_locators WHERE id=$1")
        .bind(&good_neighbor)
        .execute(&database.pool)
        .await
        .unwrap();
    sqlx::query("UPDATE conversation_projection_outbox SET hints_json=$1 WHERE request_id=$2")
        .bind(hints.to_string())
        .bind(&request)
        .execute(&database.pool)
        .await
        .unwrap();
    sqlx::query("UPDATE request_records SET conversation_cluster_id='recorded-session' WHERE id=$1 AND created_at=$2")
        .bind(&request).bind(now).execute(&database.pool).await.unwrap();
    let identity = crate::request_history::HistoryIdentity {
        tenant_id: Uuid::parse_str(&tenant).unwrap(),
        key_id: Uuid::parse_str(&key).unwrap(),
        request_id: Uuid::parse_str(&request).unwrap(),
        created_at: now,
        source: "native".into(),
    };
    let mut capture = database.pool.begin().await.unwrap();
    let frozen_view = Database::history_original_view_in_transaction(&mut capture, &identity)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        serde_json::to_value(&frozen_view).unwrap()["session_context"]["captured"],
        expected_captured
    );
    let timing_json = serde_json::to_value(&frozen_view).unwrap();
    assert_eq!(timing_json["first_output_ms"], 5);
    assert_eq!(timing_json["generation_duration_ms"], 15);
    capture.rollback().await.unwrap();
    let events = database
        .request_events_after(&external, now, None, 500)
        .await
        .unwrap();
    assert_eq!(events.len(), 1);
    let event = &events[0];
    assert_eq!(event.created_at, Some(now));
    assert_eq!(event.completed_at, Some(now + 25));
    assert_eq!(event.event_at, now + 50);
    assert_eq!(event.upstream_account_id, Some(upstream));
    assert_eq!(event.route_id, Some(route));
    assert_eq!(event.currency.as_deref(), Some("USD"));
    assert_eq!(event.first_output_ms, Some(5));
    assert_eq!(event.generation_duration_ms, Some(15));
    let serialized = serde_json::to_value(event).unwrap();
    assert_eq!(serialized["first_output_ms"], 5);
    assert_eq!(serialized["generation_duration_ms"], 15);
    assert_eq!(event.cached_input_tokens, 30);
    assert_eq!(event.cache_write_tokens, 10);
    let context = event.session_context.as_ref().unwrap();
    assert_eq!(context.session_id.as_deref(), Some("recorded-session"));
    assert_eq!(
        serde_json::to_value(&context.captured).unwrap(),
        expected_captured
    );
    assert_eq!(context.session_name.as_deref(), Some("recorded-name"));
    let foreign = database
        .request_events_after(&foreign_external, now, None, 500)
        .await
        .unwrap();
    assert_eq!(foreign.len(), 1);
    assert!(foreign[0].created_at.is_none());
    assert!(foreign[0].first_output_ms.is_none());
    assert!(foreign[0].generation_duration_ms.is_none());
    assert!(foreign[0].upstream_account_id.is_none());
    assert!(foreign[0].route_id.is_none());
    assert!(foreign[0].currency.is_none());
    assert_eq!(foreign[0].cached_input_tokens, 0);
    assert!(
        foreign[0]
            .usage
            .tokens
            .as_ref()
            .unwrap()
            .cached_input_tokens
            .is_none()
    );
    assert!(foreign[0].session_context.is_none());
    let foreign_json = serde_json::to_value(&foreign[0]).unwrap();
    assert!(foreign_json["cached_input_tokens"].is_null());
    // Reuse the same persisted request and bounded read paths. A long request
    // and a legacy default-zero observation are not proof of compaction.
    sqlx::query(
        "UPDATE request_records SET duration_ms = 287000 WHERE id = $1 AND created_at = $2",
    )
    .bind(&request)
    .bind(now)
    .execute(&database.pool)
    .await
    .unwrap();
    let key_id = Uuid::parse_str(&key).unwrap();
    let request_id = Uuid::parse_str(&request).unwrap();
    // After projection retention expires the same request still has a
    // durable thread identity. Exercise the same list, detail and event
    // reads below without creating an independent second fixture.
    sqlx::query("UPDATE conversation_observations SET explicit_session_id = $1, labels_json = $2 WHERE request_id = $3 AND key_id = $4")
        .bind("captured-thread")
        .bind(hints["labels"].to_string())
        .bind(&request)
        .bind(&key)
        .execute(&database.pool)
        .await
        .unwrap();
    sqlx::query("DELETE FROM conversation_projection_outbox WHERE request_id=$1 AND key_id=$2")
        .bind(&request)
        .bind(&key)
        .execute(&database.pool)
        .await
        .unwrap();
    for marker in [0_i64, 1, 0] {
        sqlx::query("UPDATE conversation_observations SET compaction = $1 WHERE request_id = $2 AND key_id = $3")
            .bind(marker).bind(&request).bind(&key).execute(&database.pool).await.unwrap();
        let expected = (marker == 1).then_some(true);
        let list = database.list_requests(key_id, 10).await.unwrap();
        assert_eq!(list.len(), 1);
        assert_eq!(list[0].compaction, expected);
        let operator_list = database.list_all_requests(&external, 10).await.unwrap();
        assert_eq!(operator_list.len(), 1);
        assert_eq!(operator_list[0].compaction, expected);
        let global_list = database
            .list_global_requests_filtered(RequestListFilter {
                key_id: Some(key_id),
                limit: 10,
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(global_list.len(), 1);
        assert_eq!(global_list[0].compaction, expected);
        let detail = database
            .request_archive_refs(key_id, request_id)
            .await
            .unwrap();
        assert_eq!(detail.view.compaction, expected);
        let events = database
            .request_events_after(&external, now, None, 500)
            .await
            .unwrap();
        assert_eq!(events[0].compaction, expected);
        for value in [
            serde_json::to_value(&list[0]).unwrap(),
            serde_json::to_value(&detail.view).unwrap(),
            serde_json::to_value(&events[0]).unwrap(),
        ] {
            let identity = &value["session_context"]["captured"];
            assert_eq!(identity["thread_id"], expected_captured["thread_id"]);
            assert_eq!(identity["source"], "header:thread-id");
            assert!(identity["client_session_id"].is_null());
            assert_eq!(value["cached_input_tokens"], 30);
            assert_eq!(value["compaction"], serde_json::to_value(expected).unwrap());
            assert_ne!(value["compaction"], serde_json::json!(false));
        }
        let foreign = database
            .request_events_after(&foreign_external, now, None, 500)
            .await
            .unwrap();
        assert!(
            foreign[0].compaction.is_none(),
            "a foreign-tenant event cannot inherit even a true marker"
        );
    }
    let own_events = database
        .request_events_after(&external, now, None, 500)
        .await
        .unwrap();
    let foreign_events = database
        .request_events_after(&foreign_external, now, None, 500)
        .await
        .unwrap();
    assert!(own_events[0].egress.is_some());
    assert!(foreign_events[0].egress.is_none());
    // One persisted native inline channel feeds list/detail/enriched event JSON.
    // Old, unsafe and object-store bodies are never parsed by the fields.
    let safe = format!(
        "inline-json:{}",
        serde_json::json!({"error": {
            "type": "upstream_error", "code": "no_active_plan",
            "message": "当前账号没有可用套餐", "mtc_safe_reason": "no_active_plan"
        }})
    );
    let fixed = serde_json::json!({"code": "no_active_plan", "message": "当前账号没有可用套餐", "category": "quota", "retryable": false, "action": "check_plan"});
    let unsafe_body = safe.replace("当前账号没有可用套餐", "private%2Fcanary");
    for (body, status, completed, expected) in [
        (Some(safe.clone()), 402_i64, Some(now + 25), fixed.clone()),
        (Some("inline-json:{\"error\":{\"type\":\"upstream_error\",\"message\":\"upstream rejected the request\"}}".to_owned()), 402, Some(now + 25), serde_json::Value::Null),
        (Some(unsafe_body), 402, Some(now + 25), fixed.clone()),
        (Some(safe.replace("no_active_plan", "unknown_reason")), 402, Some(now + 25), serde_json::json!({"code":"unknown_reason","message":"当前账号没有可用套餐","category":"upstream","retryable":false,"action":"inspect_upstream_error"})),
        (Some(format!("inline-json:{}", " ".repeat(5000))), 402, Some(now + 25), serde_json::Value::Null),
        (Some("objects://untrusted-response".to_owned()), 402, Some(now + 25), serde_json::Value::Null),
        (None, 402, Some(now + 25), serde_json::Value::Null),
        (Some(safe.clone()), 200, Some(now + 25), serde_json::Value::Null),
        (Some(safe.clone()), 402, None, serde_json::Value::Null),
    ] {
        sqlx::query("UPDATE request_records SET response_object = $1, status_code = $2, completed_at = $3 WHERE id = $4 AND created_at = $5")
            .bind(body).bind(status).bind(completed).bind(&request).bind(now)
            .execute(&database.pool).await.unwrap();
        // A blocked object summary must not block any overview reader.
        let (archive, delayed_store) = crate::archive::ArchiveStore::memory_for_test().with_read_delay_for_test();
        archive.publish_supplier_summary(parse_uuid(tenant.clone()).unwrap(), request_id, &safe).await.unwrap();
        delayed_store.config_mut(|config| config.wait_get_per_call = std::time::Duration::from_secs(60));
        assert!(tokio::time::timeout(std::time::Duration::from_millis(20), archive.supplier_summary(parse_uuid(tenant.clone()).unwrap(), request_id)).await.is_err());
        let overview = database.clone().with_archive(archive);
        for value in [
            serde_json::to_value(&overview.list_requests(key_id, 10).await.unwrap()[0]).unwrap(),
            serde_json::to_value(&overview.list_all_requests(&external, 10).await.unwrap()[0]).unwrap(),
            serde_json::to_value(&overview.request_events_after(&external, now, None, 500).await.unwrap()[0]).unwrap(),
            serde_json::to_value(overview.all_request_events_after(now, None, 500).await.unwrap().iter().find(|event| event.request_id == request_id && event.created_at == Some(now)).unwrap()).unwrap(),
        ] {
            assert_eq!(value["supplier_error"], expected);
            assert_eq!(value["status_code"], status);
            assert_eq!(value["input_tokens"], if completed.is_some() { serde_json::json!(100) } else { serde_json::Value::Null });
            assert_eq!(value["output_tokens"], if completed.is_some() { serde_json::json!(20) } else { serde_json::Value::Null });
            let baseline = serde_json::to_value(&database.list_requests(key_id, 10).await.unwrap()[0]).unwrap();
            for field in ["status_code", "input_tokens", "output_tokens", "cost", "duration_ms", "supplier_error"] {
                assert_eq!(value[field], baseline[field], "overview field {field}");
            }
        }
        let list = database.list_requests(key_id, 10).await.unwrap();
        let operator = database.list_all_requests(&external, 10).await.unwrap();
        let detail = database.request_archive_refs(key_id, request_id).await.unwrap();
        let operator_detail = database.request_archive_refs_for_tenant(&external, request_id).await.unwrap();
        let events = database.request_events_after(&external, now, None, 500).await.unwrap();
        assert_eq!(list.len(), 1);
        assert_eq!(operator.len(), 1);
        assert_eq!(events.len(), 1);
        for value in [serde_json::to_value(&list[0]).unwrap(), serde_json::to_value(&operator[0]).unwrap(),
            serde_json::to_value(&detail.view).unwrap(), serde_json::to_value(&operator_detail.view).unwrap(),
            serde_json::to_value(&events[0]).unwrap()] {
            assert_eq!(value.as_object().unwrap().get("supplier_error"), Some(&expected));
            assert_eq!(value["request_id"], request);
            assert!(!value.to_string().contains("private%2Fcanary"));
            assert!(!value.to_string().contains("mtc_safe_reason"));
        }
        let foreign = database.request_events_after(&foreign_external, now, None, 500).await.unwrap();
        assert!(serde_json::to_value(&foreign[0]).unwrap()["supplier_error"].is_null());
        assert!(database.request_archive_refs_for_tenant(&foreign_external, request_id).await.is_err());
        assert!(database.list_all_requests(&foreign_external, 10).await.unwrap().is_empty());
    }
    // Native TPM terminals keep their safe fields in every scope and
    // the native event path, independently of the response archive locator.
    sqlx::query("UPDATE request_records SET status_code = 502, error_code = 'rate_limited', response_object = NULL, completed_at = $1 WHERE id = $2 AND created_at = $3")
        .bind(now + 25).bind(&request).bind(now).execute(&database.pool).await.unwrap();
    let rate_limited = serde_json::json!({
        "code": "rate_limited", "message": "The upstream request rate limit was exceeded",
        "category": "rate_limit", "retryable": true, "action": "retry_later"
    });
    let self_list = database.list_requests(key_id, 10).await.unwrap();
    let operator_list = database.list_all_requests(&external, 10).await.unwrap();
    let global_list = database.list_global_requests(10).await.unwrap();
    let self_detail = database
        .request_archive_refs(key_id, request_id)
        .await
        .unwrap();
    let operator_detail = database
        .request_archive_refs_for_tenant(&external, request_id)
        .await
        .unwrap();
    let global_detail = database
        .request_archive_refs_global(request_id)
        .await
        .unwrap();
    let events = database
        .request_events_after(&external, now, None, 500)
        .await
        .unwrap();
    let global_request = global_list
        .iter()
        .find(|row| row.request_id == request_id)
        .unwrap();
    for value in [
        serde_json::to_value(&self_list[0]).unwrap(),
        serde_json::to_value(&operator_list[0]).unwrap(),
        serde_json::to_value(global_request).unwrap(),
        serde_json::to_value(&self_detail.view).unwrap(),
        serde_json::to_value(&operator_detail.view).unwrap(),
        serde_json::to_value(&global_detail.view).unwrap(),
        serde_json::to_value(&events[0]).unwrap(),
    ] {
        assert_eq!(value["supplier_error"], rate_limited);
        assert!(value.get("native_terminal").is_none());
    }
    sqlx::query("UPDATE request_records SET status_code = 200, error_code = NULL, completed_at = $1, response_object = NULL WHERE id = $2 AND created_at = $3")
        .bind(now + 25).bind(&request).bind(now).execute(&database.pool).await.unwrap();
    // A missing observation is also unknown, independently of the legacy zero.
    sqlx::query("UPDATE conversation_observations SET cluster_id = 'unmatched-compaction-fixture' WHERE request_id = $1 AND key_id = $2")
        .bind(&request).bind(&key).execute(&database.pool).await.unwrap();
    assert!(
        database.list_requests(key_id, 10).await.unwrap()[0]
            .compaction
            .is_none()
    );
    assert!(
        database
            .request_archive_refs(key_id, request_id)
            .await
            .unwrap()
            .view
            .compaction
            .is_none()
    );
    sqlx::query("UPDATE conversation_observations SET cluster_id = 'recorded-session' WHERE request_id = $1 AND key_id = $2")
        .bind(&request).bind(&key).execute(&database.pool).await.unwrap();
    // Exercise the same terminal UPDATE used by production, independently of
    // the event fixture's deliberately different event/receipt timestamps.
    let mut transaction = database.pool.begin().await.unwrap();
    sqlx::query("UPDATE request_records SET completed_at = NULL WHERE id = $1 AND created_at = $2")
        .bind(&request)
        .bind(now)
        .execute(&mut *transaction)
        .await
        .unwrap();
    crate::db::requests::lifecycle::record_request_finished_in_transaction(
        &mut transaction,
        &FinishRequest {
            request_id: Uuid::parse_str(&request).unwrap(),
            first_output_ms: Some(7),
            generation_duration_ms: Some(11),
            status_code: 200,
            duration_ms: 25,
            input_tokens: 100,
            cached_input_tokens: 30,
            cache_write_tokens: 10,
            output_tokens: 20,
            service_tier: None,
            cost_micros: 1000000,
            error_code: None,
            response_object: "gap://fixture".to_owned(),
        },
        now + 25,
        false,
    )
    .await
    .unwrap();
    let timing: (Option<i64>, Option<i64>) = sqlx::query_as("SELECT first_output_ms, generation_duration_ms FROM request_records WHERE id = $1 AND created_at = $2")
        .bind(&request).bind(now).fetch_one(&mut *transaction).await.unwrap();
    assert_eq!(timing, (Some(7), Some(11)));
    transaction.rollback().await.unwrap();
    // Execution has completed while financial settlement has not: both read
    // surfaces must use the same operational receipt, without inventing money.
    sqlx::query("INSERT INTO proxy_operational_terminals (request_id, request_created_at, tenant_id, key_id, account_id, reservation_id, owner_token, fence, contract_digest, receipt_id, operational_digest, status_code, completed_at, duration_ms, response_object, recorded_at, upstream_account_id, model_route_id) SELECT id, created_at, tenant_id, key_id, $1, reservation_id, 'owner', 'fence', 'contract', 'receipt', 'digest', 200, created_at + 25, 25, 'gap://fixture', created_at + 30, upstream_account_id, model_route_id FROM request_records WHERE id = $2 AND created_at = $3")
        .bind(&account).bind(&request).bind(now).execute(&database.pool).await.unwrap();
    sqlx::query("INSERT INTO pending_proxy_settlements (request_id, tenant_id, key_id, account_id, reservation_id, owner_token, fence, contract_digest, contract_json, state, created_at, updated_at) SELECT id, tenant_id, key_id, $1, reservation_id, 'owner', 'fence', 'contract', '{}', 'pending', created_at, created_at + 30 FROM request_records WHERE id = $2 AND created_at = $3")
        .bind(&account).bind(&request).bind(now).execute(&database.pool).await.unwrap();
    sqlx::query("UPDATE request_records SET status_code = NULL, completed_at = NULL WHERE id = $1 AND created_at = $2")
        .bind(&request).bind(now).execute(&database.pool).await.unwrap();
    let rest = database.list_all_requests(&external, 10).await.unwrap();
    let live = database
        .request_events_after(&external, now, None, 500)
        .await
        .unwrap();
    let rest = serde_json::to_value(&rest[0]).unwrap();
    let live = serde_json::to_value(&live[0]).unwrap();
    for field in [
        "status_code",
        "duration_ms",
        "operational_terminal",
        "egress",
        "cost",
        "usage",
        "billing",
    ] {
        assert_eq!(
            live[field], rest[field],
            "operational pending field {field}"
        );
    }
    assert_eq!(live["status_code"], 200);
    assert_eq!(live["operational_terminal"]["financial_state"], "pending");
    assert!(live["cost"].is_null());
    sqlx::query("UPDATE request_records SET status_code = 200, completed_at = $1, input_tokens = 124319, output_tokens = 156, cost_micros = 2000000 WHERE id = $2 AND created_at = $3")
        .bind(now + 80).bind(&request).bind(now).execute(&database.pool).await.unwrap();
    sqlx::query("UPDATE pending_proxy_settlements SET state = 'applied', receipt_id = 'settled', receipt_digest = 'settled-digest', cost_micros = 2000000, status_code = 200, response_object = 'gap://fixture', applied_at = $1, updated_at = $1 WHERE request_id = $2")
        .bind(now + 80).bind(&request).execute(&database.pool).await.unwrap();
    let rest = database.list_all_requests(&external, 10).await.unwrap();
    let live = database
        .request_events_after(&external, now, None, 500)
        .await
        .unwrap();
    let rest = serde_json::to_value(&rest[0]).unwrap();
    let live = serde_json::to_value(&live[0]).unwrap();
    for field in [
        "status_code",
        "duration_ms",
        "operational_terminal",
        "egress",
        "cost",
        "usage",
        "billing",
    ] {
        assert_eq!(live[field], rest[field], "settled receipt field {field}");
    }
    assert_eq!(live["input_tokens"], 124319);
    assert_eq!(live["operational_terminal"]["financial_state"], "applied");
    // A separate operational failure remains authoritative before settlement,
    // including its bounded safe error and valid response archive locator.
    sqlx::query("UPDATE request_records SET status_code = NULL, completed_at = NULL, response_object = NULL, request_object = 'objects://fixture/request' WHERE id = $1 AND created_at = $2")
        .bind(&request).bind(now).execute(&database.pool).await.unwrap();
    sqlx::query("UPDATE proxy_operational_terminals SET status_code = 502, error_code = 'no_active_plan', response_object = $1 WHERE request_id = $2")
        .bind(&safe).bind(&request).execute(&database.pool).await.unwrap();
    let rest = database.list_all_requests(&external, 10).await.unwrap();
    let live = database
        .request_events_after(&external, now, None, 500)
        .await
        .unwrap();
    let rest = serde_json::to_value(&rest[0]).unwrap();
    let live = serde_json::to_value(&live[0]).unwrap();
    for field in [
        "status_code",
        "duration_ms",
        "archive_state",
        "supplier_error",
        "egress",
    ] {
        assert_eq!(
            live[field], rest[field],
            "operational failure field {field}"
        );
    }
    assert_eq!(live["status_code"], 502);
    assert_eq!(live["archive_state"], "bound");
    assert_eq!(live["supplier_error"], fixed);
    // The SQLite fixture owns its pool. PostgreSQL CI shares its database
    // with concurrent high-volume tests, so a global first page is not ours.
    if matches!(database.backend, DatabaseBackend::Sqlite) {
        let global = database
            .all_request_events_after(now, None, 500)
            .await
            .unwrap();
        assert_eq!(global.len(), 2);
        assert_eq!(
            global
                .iter()
                .filter(|event| event.upstream_account_id == Some(upstream))
                .count(),
            1
        );
    }
}
