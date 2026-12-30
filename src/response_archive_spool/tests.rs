use bytes::Bytes;
use sqlx::Row;
use uuid::Uuid;

use super::*;
use crate::{AppState, config::Config, db::ArchiveSpoolIdentity};

const PEPPER: &[u8] = b"existing-test-pepper-over-thirty-two-bytes";

#[tokio::test]
async fn late_response_capture_settles_against_retired_semantics_without_restoring_raw_binding() {
    let (_directory, state, pool, identity) = fixture().await;
    let baseline = state.proxy_memory_budget.snapshot().0;
    let input = state
        .archive
        .put_tenant_content(
            identity.tenant_id,
            Bytes::from_static(br#"{"messages":[{"role":"user","content":"retired original"}]}"#),
        )
        .await
        .unwrap();
    let bytes = Bytes::from_static(br#"{"choices":[{"message":{"role":"assistant","content":"complete answer"},"finish_reason":"stop"}]}"#);
    let response = state
        .archive
        .put_tenant_content(identity.tenant_id, bytes.clone())
        .await
        .unwrap();
    let prepared = state
        .archive
        .prepare_session_body_streamed(
            identity.tenant_id,
            identity.request_id,
            crate::conversation::ConversationHints::default(),
            input.object_locator,
            Some(response.object_locator.clone()),
            true,
        )
        .await
        .unwrap()
        .unwrap();
    assert!(prepared.coverage_complete);
    let proof = crate::archive::SemanticBindingProof {
        tenant_id: identity.tenant_id,
        request_id: identity.request_id,
        node_hash: prepared.nodes.last().unwrap().node_hash.clone(),
        projected_at: 1,
    };
    state
        .archive
        .retire_covered_raw_roots(&prepared.publication, &proof)
        .await
        .unwrap();
    for _ in 0..2 {
        let mut producer = ResponseArchiveProducer::begin_original(&state, identity)
            .await
            .unwrap();
        assert!(producer.append_with_backpressure(bytes.clone()).await);
        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            producer.seal().unwrap().wait_result_for_test(),
        )
        .await
        .unwrap()
        .unwrap()
        .unwrap();
        assert!(
            state
                .archive
                .raw_capture_reference(identity.tenant_id, identity.request_id, "response")
                .await
                .unwrap()
                .is_none()
        );
        let binding: Option<String> =
            sqlx::query_scalar("SELECT response_object FROM request_records WHERE id = $1")
                .bind(identity.request_id.to_string())
                .fetch_one(&pool)
                .await
                .unwrap();
        assert!(
            binding.is_none(),
            "semantic retirement cannot be a new raw binding ACK"
        );
        assert_eq!(
            state
                .archive
                .get_tenant_content(identity.tenant_id, &response, bytes.len())
                .await
                .unwrap(),
            bytes
        );
        assert_eq!(state.proxy_memory_budget.snapshot().0, baseline);
        assert_eq!(
            state.proxy_archive_stream_permits.available_permits(),
            crate::PROXY_ARCHIVE_STREAM_CONCURRENCY
        );
    }
}

#[tokio::test]
async fn shared_capture_reaches_eof_while_all_upload_slots_are_held() {
    let (_directory, state, _pool, identity) = fixture().await;
    let baseline = state.proxy_memory_budget.snapshot().0;
    let slots = state.proxy_archive_stream_permits.clone();
    let held = slots
        .clone()
        .acquire_many_owned(crate::PROXY_ARCHIVE_STREAM_CONCURRENCY as u32)
        .await
        .unwrap();
    let expected = Bytes::from(vec![b's'; super::CHUNK_BYTES * 2 + 7]);
    let mut producer = ResponseArchiveProducer::begin_original(&state, identity)
        .await
        .unwrap();
    assert!(
        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            producer.append_with_backpressure(expected.clone())
        )
        .await
        .unwrap()
    );
    let sealed = producer.seal().unwrap();
    assert!(state.persistence.stream_memory.snapshot().0 > 0);
    assert!(
        state
            .archive
            .raw_capture_reference(identity.tenant_id, identity.request_id, "response")
            .await
            .unwrap()
            .is_none()
    );
    drop(held);
    tokio::time::timeout(std::time::Duration::from_secs(5), sealed.wait())
        .await
        .unwrap();
    let object = state
        .archive
        .raw_capture_reference(identity.tenant_id, identity.request_id, "response")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(object.size_bytes, expected.len() as u64);
    assert_eq!(
        object.blake3_digest,
        blake3::hash(&expected).to_hex().to_string()
    );
    assert_eq!(
        state
            .archive
            .get_tenant_content(identity.tenant_id, &object, expected.len())
            .await
            .unwrap(),
        expected
    );
    assert_eq!(state.proxy_memory_budget.snapshot().0, baseline);
    assert_eq!(
        slots.available_permits(),
        crate::PROXY_ARCHIVE_STREAM_CONCURRENCY
    );
}

#[tokio::test]
async fn original_stream_capture_uses_selected_backend_without_legacy_body_copy() {
    for training in [false, true] {
        let (_directory, mut state, pool, identity) = fixture().await;
        if training {
            state.archive = crate::archive::ArchiveStore::bound_staging_memory_for_test();
            state.db = state.db.clone().with_archive(state.archive.clone());
            state.persistence_db = state
                .persistence_db
                .clone()
                .with_archive(state.archive.clone());
        }
        let body = Bytes::from(vec![b'x'; super::CHUNK_BYTES + 17]);
        let held = state
            .persistence
            .upload_workspace
            .temporary(super::RAW_UPLOAD_WORKSPACE_BYTES)
            .unwrap();
        let mut producer = ResponseArchiveProducer::begin_original(&state, identity)
            .await
            .unwrap();
        assert!(producer.append_with_backpressure(body.clone()).await);
        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            producer.seal().unwrap().wait_result_for_test(),
        )
        .await
        .expect("resident response must not need multipart buffers")
        .unwrap()
        .unwrap();
        drop(held);
        let writes = state.archive.readiness_metrics();
        let backend = if training {
            "configured_archive"
        } else {
            "primary"
        };
        assert!(writes.contains(&format!(
            "archive_logical_operations_total{{backend=\"{backend}\",purpose=\"cas\",operation=\"put\",outcome=\"success\"}} 1\n"
        )));
        assert!(!writes.contains("purpose=\"staging\""));
        assert!(!writes.contains("operation=\"copy\""));
        assert!(!writes.contains("operation=\"multipart_begin\""));
        assert_eq!(state.persistence.stream_memory.snapshot().0, 0);
        let object = state
            .archive
            .raw_capture_reference(identity.tenant_id, identity.request_id, "response")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            object.object_locator.starts_with("stores/training/"),
            training
        );
        assert_eq!(object.size_bytes, body.len() as u64);
        assert_eq!(
            object.blake3_digest,
            blake3::hash(&body).to_hex().to_string()
        );
        assert_eq!(
            state
                .archive
                .get_tenant_content(identity.tenant_id, &object, body.len())
                .await
                .unwrap(),
            body
        );
        if training {
            let bare = object.object_locator.splitn(4, '/').nth(3).unwrap();
            assert!(state.archive.head_size(bare).await.is_err());
        }
        let chunks: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM response_archive_spool_chunks")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(
            chunks, 0,
            "raw stream must not duplicate the body into SQL chunks"
        );
    }
}

#[tokio::test]
async fn object_capture_recovers_a_completed_request_without_a_response_locator() {
    let capture_directory = tempfile::tempdir().unwrap();
    let configured = capture_directory
        .path()
        .join("configured")
        .join("request-spool");
    let (_directory, state, pool, identity) =
        fixture_with_capture_directory(false, Some(configured.clone())).await;
    sqlx::query(
        "UPDATE request_records SET completed_at = 2, response_object = NULL WHERE id = $1",
    )
    .bind(identity.request_id.to_string())
    .execute(&pool)
    .await
    .unwrap();
    let body = Bytes::from_static(b"{\"output\":\"original delivered response\"}");
    let mut archive = ResponseArchiveProducer::begin(
        &state,
        identity,
        state.persistence.stream_memory.reservation(),
    )
    .unwrap();
    assert!(archive.append_with_backpressure(body.clone()).await);
    assert!(
        !configured.exists(),
        "object-only capture must not create the configured local spool"
    );
    archive.seal().unwrap().wait().await;
    assert!(
        !configured.exists(),
        "publishing the recovered original must not create a local spool"
    );
    let reference = state
        .archive
        .raw_capture_reference(identity.tenant_id, identity.request_id, "response")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        state
            .archive
            .get_tenant_content(identity.tenant_id, &reference, 1024)
            .await
            .unwrap(),
        body
    );
    let chunks: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM response_archive_spool_chunks")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(chunks, 0);
    let completed_at: i64 =
        sqlx::query_scalar("SELECT completed_at FROM request_records WHERE id = $1")
            .bind(identity.request_id.to_string())
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(completed_at, 2);
}

#[tokio::test]
async fn failed_terminal_captures_retain_legacy_bodies_and_budget_until_verified_migration() {
    for compressed in [false, true] {
        for (status_code, error_code, early_upload) in [
            (503_i64, None),
            (502, Some("stream_incomplete")),
            (200, Some("stream_incomplete")),
            (429, None),
        ]
        .into_iter()
        .flat_map(|(status, error)| [(status, error, true), (status, error, false)])
        {
            let (_dir, mut state, pool, identity) = fixture().await;
            sqlx::query("INSERT INTO request_record_locators (id, created_at, tenant_id, key_id) SELECT id, created_at, tenant_id, key_id FROM request_records WHERE id = $1")
                .bind(identity.request_id.to_string()).execute(&pool).await.unwrap();
            std::sync::Arc::make_mut(&mut state.config).archive_object_compression_enabled =
                compressed;
            let request = Bytes::from_static(b"{\"input\":\"diagnostic request\"}");
            let response =
                Bytes::from_static(b"{\"error\":{\"message\":\"upstream request failed\"}}");
            for (purpose, body) in [
                (BufferedArchivePurpose::Request, request.clone()),
                (BufferedArchivePurpose::Response, response.clone()),
            ] {
                assert!(capture_buffered(&state, identity, purpose, body).await);
            }
            sqlx::query("UPDATE request_records SET request_object = $1 WHERE id = $2")
                .bind(format!("gap://{}/request", identity.request_id))
                .bind(identity.request_id.to_string())
                .execute(&pool)
                .await
                .unwrap();
            sqlx::query("UPDATE request_records SET status_code = $1, error_code = $2, input_tokens = 45, output_tokens = 67, cost_micros = 123 WHERE id = $3")
                .bind(status_code).bind(error_code).bind(identity.request_id.to_string())
                .execute(&pool).await.unwrap();
            if !early_upload {
                sqlx::query("UPDATE request_records SET completed_at = 2 WHERE id = $1")
                    .bind(identity.request_id.to_string())
                    .execute(&pool)
                    .await
                    .unwrap();
            }
            let retained: i64 = sqlx::query_scalar(
                "SELECT cipher_bytes FROM response_archive_spool_budget WHERE singleton = 1",
            )
            .fetch_one(&pool)
            .await
            .unwrap();
            assert!(retained > 0);
            // Sealed bodies can bind on either side of settlement.
            assert!(process_one_for_test(&state).await);
            assert!(process_one_for_test(&state).await);
            let early = sqlx::query("SELECT completed_at, request_object, response_object FROM request_records WHERE id = $1")
                .bind(identity.request_id.to_string()).fetch_one(&pool).await.unwrap();
            assert_eq!(
                early.get::<Option<i64>, _>("completed_at").is_none(),
                early_upload
            );
            let before_cleanup: i64 = sqlx::query_scalar(
                "SELECT cipher_bytes FROM response_archive_spool_budget WHERE singleton = 1",
            )
            .fetch_one(&pool)
            .await
            .unwrap();
            let remaining = sqlx::query("SELECT COUNT(*) AS spool_count, SUM(cipher_bytes) AS cipher_bytes FROM (SELECT cipher_bytes FROM request_archive_spools WHERE cipher_bytes > 0 UNION ALL SELECT cipher_bytes FROM response_archive_spools WHERE cipher_bytes > 0) remaining")
                .fetch_one(&pool).await.unwrap();
            assert!(before_cleanup > 0 && before_cleanup <= retained);
            assert_eq!(before_cleanup, remaining.get::<i64, _>("cipher_bytes"));
            assert_eq!(
                state.db.cleanup_response_archive_spools(32).await.unwrap(),
                0
            );
            // Settlement preserves the already-bound locators.
            if early_upload {
                sqlx::query("UPDATE request_records SET completed_at = 2 WHERE id = $1")
                    .bind(identity.request_id.to_string())
                    .execute(&pool)
                    .await
                    .unwrap();
            }
            for _ in 0..2 {
                assert!(!process_one_for_test(&state).await);
            }
            assert_eq!(
                state.db.cleanup_response_archive_spools(32).await.unwrap(),
                0
            );
            let budget = sqlx::query("SELECT cipher_bytes, request_cipher_bytes FROM response_archive_spool_budget WHERE singleton = 1")
                .fetch_one(&pool).await.unwrap();
            assert_eq!(budget.get::<i64, _>("cipher_bytes"), before_cleanup);
            assert!(budget.get::<i64, _>("request_cipher_bytes") > 0);
            let row = sqlx::query("SELECT completed_at, request_object, response_object, status_code, error_code, input_tokens, output_tokens, cost_micros FROM request_records WHERE id = $1")
                .bind(identity.request_id.to_string()).fetch_one(&pool).await.unwrap();
            assert_eq!(row.get::<i64, _>("completed_at"), 2);
            assert_eq!(row.get::<i64, _>("status_code"), status_code);
            assert_eq!(
                row.get::<Option<String>, _>("error_code").as_deref(),
                error_code
            );
            assert_eq!(row.get::<i64, _>("input_tokens"), 45);
            assert_eq!(row.get::<i64, _>("output_tokens"), 67);
            assert_eq!(row.get::<i64, _>("cost_micros"), 123);
            for (column, body, purpose) in [
                ("request_object", request, "request"),
                ("response_object", response, "response"),
            ] {
                let locator: String = row.get(column);
                assert_eq!(locator, early.get::<String, _>(column));
                assert!(!locator.starts_with("gap://"));
                assert!(!locator.contains("/cas/"));
                assert_eq!(locator.ends_with(".mtcz1"), compressed);
                assert_eq!(state.archive.get(&locator).await.unwrap(), body);
                let bound: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM archive_staging_attempts WHERE owner_kind = 'proxy_request' AND owner_id = $1 AND purpose = $2 AND state = 'bound' AND bound_locator = $3 AND lease_owner IS NULL AND lease_token IS NULL AND lease_expires_at IS NULL")
                    .bind(identity.request_id.to_string()).bind(purpose).bind(&locator)
                    .fetch_one(&pool).await.unwrap();
                assert_eq!(bound, 1);
            }
            let spools: i64 = sqlx::query_scalar("SELECT (SELECT COUNT(*) FROM request_archive_spools WHERE request_id = $1 AND state = 'bound' AND attempts = 1 AND cipher_bytes > 0 AND cleaned_at IS NULL AND lease_owner IS NULL AND lease_token IS NULL AND lease_expires_at IS NULL) + (SELECT COUNT(*) FROM response_archive_spools WHERE request_id = $1 AND state = 'bound' AND attempts = 1 AND cipher_bytes > 0 AND cleaned_at IS NULL AND lease_owner IS NULL AND lease_token IS NULL AND lease_expires_at IS NULL)")
                .bind(identity.request_id.to_string()).fetch_one(&pool).await.unwrap();
            assert_eq!(spools, 2);
            let events: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM request_events WHERE request_id = $1 AND event_kind = 'archive_bound'")
                .bind(identity.request_id.to_string()).fetch_one(&pool).await.unwrap();
            assert_eq!(events, 2);
            let gaps: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM request_events WHERE request_id = $1 AND event_kind = 'archive_gap'")
                .bind(identity.request_id.to_string()).fetch_one(&pool).await.unwrap();
            assert_eq!(gaps, 0);
        }
    }
}

#[tokio::test]
async fn inline_failure_summary_keeps_captured_request_and_legacy_budget() {
    let (_dir, state, pool, identity) = fixture().await;
    let request = Bytes::from_static(b"{\"input\":\"diagnostic request\"}");
    assert!(
        capture_buffered(
            &state,
            identity,
            BufferedArchivePurpose::Request,
            request.clone()
        )
        .await
    );
    finish(&pool, identity).await;
    let summary = "inline-json:{\"error\":{\"message\":\"upstream rejected the request\"}}";
    sqlx::query("UPDATE request_records SET status_code = 429, request_object = $1, response_object = $2 WHERE id = $3")
        .bind(format!("gap://{}/request", identity.request_id)).bind(summary)
        .bind(identity.request_id.to_string()).execute(&pool).await.unwrap();
    assert!(process_one_for_test(&state).await);
    assert!(!process_one_for_test(&state).await);
    let row =
        sqlx::query("SELECT request_object, response_object FROM request_records WHERE id = $1")
            .bind(identity.request_id.to_string())
            .fetch_one(&pool)
            .await
            .unwrap();
    let locator: String = row.get("request_object");
    assert!(!locator.contains("/cas/"));
    assert_eq!(state.archive.get(&locator).await.unwrap(), request);
    assert_eq!(row.get::<String, _>("response_object"), summary);
    let budget: i64 = sqlx::query_scalar(
        "SELECT cipher_bytes FROM response_archive_spool_budget WHERE singleton = 1",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert!(budget > 0, "unverified legacy chunks remain charged");
}

#[tokio::test]
async fn corrupt_or_missing_spool_chunks_never_publish_a_locator() {
    for (missing, status_code) in [(false, 200_i64), (true, 200), (false, 502), (true, 502)] {
        let (_dir, state, pool, identity) = fixture().await;
        assert!(
            capture_buffered(
                &state,
                identity,
                BufferedArchivePurpose::Response,
                Bytes::from_static(b"complete text")
            )
            .await
        );
        finish(&pool, identity).await;
        sqlx::query("UPDATE request_records SET status_code = $1 WHERE id = $2")
            .bind(status_code)
            .bind(identity.request_id.to_string())
            .execute(&pool)
            .await
            .unwrap();
        if missing {
            sqlx::query("DELETE FROM response_archive_spool_chunks WHERE request_id = $1")
                .bind(identity.request_id.to_string())
                .execute(&pool)
                .await
                .unwrap();
        } else {
            sqlx::query("UPDATE response_archive_spool_chunks SET ciphertext = 'corrupt' WHERE request_id = $1")
                .bind(identity.request_id.to_string()).execute(&pool).await.unwrap();
        }
        assert!(process_one_for_test(&state).await);
        let locator: String =
            sqlx::query_scalar("SELECT response_object FROM request_records WHERE id = $1")
                .bind(identity.request_id.to_string())
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(locator, format!("gap://{}/response", identity.request_id));
        let bound: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM response_archive_spools WHERE request_id = $1 AND state = 'bound'")
            .bind(identity.request_id.to_string()).fetch_one(&pool).await.unwrap();
        assert_eq!(bound, 0);
    }
}

#[tokio::test]
async fn both_buffered_purposes_recover_exact_bytes_before_and_after_terminal() {
    for early_upload in [true, false] {
        buffered_purposes_recover(false, early_upload).await;
    }
}

#[tokio::test]
async fn compressed_objects_bind_both_purposes_and_recover_original_bytes() {
    for early_upload in [true, false] {
        buffered_purposes_recover(true, early_upload).await;
    }
}

async fn buffered_purposes_recover(compressed: bool, early_upload: bool) {
    let (_dir, mut state, pool, identity) = fixture().await;
    std::sync::Arc::make_mut(&mut state.config).archive_object_compression_enabled = compressed;
    let request = Bytes::from_static(b"{\"messages\":[{\"content\":\"private request\"}]}");
    let response = Bytes::from_static(b"{\"output\":\"complete private response\"}");
    assert!(
        capture_buffered(
            &state,
            identity,
            BufferedArchivePurpose::Request,
            request.clone()
        )
        .await
    );
    assert!(
        capture_buffered(
            &state,
            identity,
            BufferedArchivePurpose::Response,
            response.clone()
        )
        .await
    );
    sqlx::query("UPDATE request_records SET request_object = $1 WHERE id = $2")
        .bind(format!("gap://{}/request", identity.request_id))
        .bind(identity.request_id.to_string())
        .execute(&pool)
        .await
        .unwrap();
    if !early_upload {
        finish(&pool, identity).await;
    }
    let permits = state.proxy_archive_stream_permits.clone();
    let held = permits
        .clone()
        .acquire_many_owned(permits.available_permits() as u32)
        .await
        .unwrap();
    assert!(!process_one_for_test(&state).await);
    for table in ["request_archive_spools", "response_archive_spools"] {
        let row = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT state, attempts, lease_owner, lease_token, lease_expires_at FROM {table} WHERE request_id = $1"
        )))
        .bind(identity.request_id.to_string())
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(row.get::<String, _>("state"), "pending");
        assert_eq!(row.get::<i64, _>("attempts"), 0);
        assert!(row.get::<Option<String>, _>("lease_owner").is_none());
        assert!(row.get::<Option<String>, _>("lease_token").is_none());
        assert!(row.get::<Option<i64>, _>("lease_expires_at").is_none());
    }
    drop(held);
    assert!(process_one_for_test(&state).await);
    assert!(process_one_for_test(&state).await);
    let row = sqlx::query(
        "SELECT completed_at, request_object, response_object FROM request_records WHERE id = $1",
    )
    .bind(identity.request_id.to_string())
    .fetch_one(&pool)
    .await
    .unwrap();
    let request_locator: String = row.get("request_object");
    let response_locator: String = row.get("response_object");
    assert_eq!(
        row.get::<Option<i64>, _>("completed_at").is_none(),
        early_upload
    );
    assert_eq!(request_locator.ends_with(".mtcz1"), compressed);
    assert_eq!(response_locator.ends_with(".mtcz1"), compressed);
    for locator in [&request_locator, &response_locator] {
        assert!(!locator.starts_with("gap://"));
        assert_eq!(
            locator.contains(&format!("tenants/{}/cas/v1/", identity.tenant_id)),
            !early_upload
        );
    }
    assert_ne!(request_locator, response_locator);
    assert_eq!(state.archive.get(&request_locator).await.unwrap(), request);
    assert_eq!(
        state.archive.get(&response_locator).await.unwrap(),
        response
    );
    let staging = sqlx::query(
        "SELECT purpose, state, bound_locator, lease_owner, lease_token, lease_expires_at FROM archive_staging_attempts WHERE owner_id = $1 ORDER BY purpose",
    )
    .bind(identity.request_id.to_string())
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(staging.len(), 2);
    for (attempt, (purpose, locator)) in staging.iter().zip([
        ("request", &request_locator),
        ("response", &response_locator),
    ]) {
        assert_eq!(attempt.get::<String, _>("purpose"), purpose);
        assert_eq!(
            attempt.get::<String, _>("state"),
            if early_upload {
                "bound"
            } else {
                "cleanup_pending"
            }
        );
        assert_eq!(
            attempt.get::<Option<String>, _>("bound_locator").as_deref(),
            early_upload.then_some(locator.as_str())
        );
        assert!(attempt.get::<Option<String>, _>("lease_owner").is_none());
        assert!(attempt.get::<Option<String>, _>("lease_token").is_none());
        assert!(attempt.get::<Option<i64>, _>("lease_expires_at").is_none());
    }
    let remaining: i64 = sqlx::query_scalar("SELECT (SELECT COUNT(*) FROM request_archive_spools WHERE cipher_bytes > 0) + (SELECT COUNT(*) FROM response_archive_spools WHERE cipher_bytes > 0)")
        .fetch_one(&pool).await.unwrap();
    assert_eq!(remaining, 2);
    let retained_budget: i64 = sqlx::query_scalar(
        "SELECT cipher_bytes FROM response_archive_spool_budget WHERE singleton = 1",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(
        state.db.cleanup_response_archive_spools(32).await.unwrap(),
        0
    );
    let budget = sqlx::query("SELECT cipher_bytes, request_cipher_bytes FROM response_archive_spool_budget WHERE singleton = 1")
        .fetch_one(&pool).await.unwrap();
    assert_eq!(budget.get::<i64, _>("cipher_bytes"), retained_budget);
    assert!(budget.get::<i64, _>("request_cipher_bytes") > 0);
    for table in ["request_archive_spools", "response_archive_spools"] {
        let bound: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT COUNT(*) FROM {table} WHERE request_id = $1 AND state = 'bound' AND attempts = 1 AND cipher_bytes > 0 AND cleaned_at IS NULL AND lease_owner IS NULL AND lease_token IS NULL AND lease_expires_at IS NULL"
        )))
        .bind(identity.request_id.to_string()).fetch_one(&pool).await.unwrap();
        assert_eq!(bound, 1);
    }
    if early_upload {
        // Successful settlement must not replace the legacy early-upload binding.
        sqlx::query("UPDATE request_records SET completed_at = 2, status_code = 200 WHERE id = $1")
            .bind(identity.request_id.to_string())
            .execute(&pool)
            .await
            .unwrap();
    }
    assert!(!process_one_for_test(&state).await);
    assert_eq!(
        state.db.cleanup_response_archive_spools(32).await.unwrap(),
        0
    );
    let settled = sqlx::query("SELECT completed_at, status_code, request_object, response_object FROM request_records WHERE id = $1")
        .bind(identity.request_id.to_string()).fetch_one(&pool).await.unwrap();
    assert_eq!(settled.get::<i64, _>("completed_at"), 2);
    assert_eq!(settled.get::<i64, _>("status_code"), 200);
    assert_eq!(settled.get::<String, _>("request_object"), request_locator);
    assert_eq!(
        settled.get::<String, _>("response_object"),
        response_locator
    );
    assert_eq!(state.archive.get(&request_locator).await.unwrap(), request);
    assert_eq!(
        state.archive.get(&response_locator).await.unwrap(),
        response
    );
}

#[test]
fn request_cipher_domain_is_distinct_and_schema71_response_aad_is_unchanged() {
    let identity = ArchiveSpoolIdentity {
        request_id: Uuid::new_v4(),
        tenant_id: Uuid::new_v4(),
        reservation_id: Uuid::new_v4(),
    };
    let payload = Bytes::from_static(b"private archive");
    let request =
        encrypt_buffered(identity, BufferedArchivePurpose::Request, &payload, PEPPER).unwrap();
    assert!(
        cipher::open(
            identity,
            0,
            &request[0].ciphertext,
            payload.len() as i64,
            PEPPER
        )
        .is_err()
    );
    assert_eq!(
        cipher::open_for_purpose(
            identity,
            0,
            &request[0].ciphertext,
            payload.len() as i64,
            PEPPER,
            BufferedArchivePurpose::Request
        )
        .unwrap(),
        payload
    );
    let legacy_aad = format!(
        "memeloop-token-center/response-archive-spool/v1/{}/{}/{}/0",
        identity.tenant_id, identity.request_id, identity.reservation_id
    );
    let legacy = crate::provider::seal_envelope(
        &serde_json::json!({"bytes":"cHJpdmF0ZSBhcmNoaXZl"}),
        PEPPER,
        legacy_aad.as_bytes(),
    )
    .unwrap();
    assert_eq!(
        cipher::open_for_purpose(
            identity,
            0,
            &legacy,
            payload.len() as i64,
            PEPPER,
            BufferedArchivePurpose::Response
        )
        .unwrap(),
        payload
    );
    assert!(
        cipher::open_for_purpose(
            identity,
            0,
            &legacy,
            payload.len() as i64,
            PEPPER,
            BufferedArchivePurpose::Request
        )
        .is_err()
    );
}

#[test]
fn encrypted_chunks_bind_every_owner_and_sequence_without_plaintext() {
    let id = ArchiveSpoolIdentity {
        request_id: Uuid::new_v4(),
        tenant_id: Uuid::new_v4(),
        reservation_id: Uuid::new_v4(),
    };
    let payload = b"private response never stored in cleartext";
    let envelope = cipher::seal(id, 0, payload, PEPPER).unwrap();
    assert!(envelope.starts_with("v2."));
    assert!(!envelope.contains("private response"));
    assert_eq!(
        cipher::open(id, 0, &envelope, payload.len() as i64, PEPPER).unwrap(),
        payload.as_slice()
    );
    for other in [
        ArchiveSpoolIdentity {
            tenant_id: Uuid::new_v4(),
            ..id
        },
        ArchiveSpoolIdentity {
            request_id: Uuid::new_v4(),
            ..id
        },
        ArchiveSpoolIdentity {
            reservation_id: Uuid::new_v4(),
            ..id
        },
    ] {
        assert!(cipher::open(other, 0, &envelope, payload.len() as i64, PEPPER).is_err());
    }
    assert!(cipher::open(id, 1, &envelope, payload.len() as i64, PEPPER).is_err());
    assert!(cipher::open(id, 0, &envelope, 1, PEPPER).is_err());
    assert!(
        cipher::open(
            id,
            0,
            &envelope,
            payload.len() as i64,
            b"wrong existing key material"
        )
        .is_err()
    );
}

pub(crate) async fn fixture() -> (
    tempfile::TempDir,
    AppState,
    sqlx::AnyPool,
    ArchiveSpoolIdentity,
) {
    fixture_with_compression(false).await
}

async fn fixture_with_compression(
    compression_enabled: bool,
) -> (
    tempfile::TempDir,
    AppState,
    sqlx::AnyPool,
    ArchiveSpoolIdentity,
) {
    fixture_with_capture_directory(compression_enabled, None).await
}

async fn fixture_with_capture_directory(
    compression_enabled: bool,
    directory: Option<std::path::PathBuf>,
) -> (
    tempfile::TempDir,
    AppState,
    sqlx::AnyPool,
    ArchiveSpoolIdentity,
) {
    fixture_for_identity(
        compression_enabled,
        directory,
        ArchiveSpoolIdentity {
            request_id: Uuid::new_v4(),
            tenant_id: Uuid::new_v4(),
            reservation_id: Uuid::new_v4(),
        },
    )
    .await
}

async fn fixture_for_identity(
    compression_enabled: bool,
    directory: Option<std::path::PathBuf>,
    identity: ArchiveSpoolIdentity,
) -> (
    tempfile::TempDir,
    AppState,
    sqlx::AnyPool,
    ArchiveSpoolIdentity,
) {
    let dir = tempfile::tempdir().unwrap();
    let url = format!(
        "sqlite://{}?mode=rwc",
        dir.path().join("spool.db").display()
    );
    let mut config = Config::for_test(url.clone());
    config.archive_spool_compression_enabled = compression_enabled;
    if let Some(directory) = directory {
        config.responses_request_spool_path = directory.to_string_lossy().into_owned();
    }
    let state = AppState::initialize(config).await.unwrap();
    let pool = sqlx::AnyPool::connect(&url).await.unwrap();
    sqlx::query("INSERT INTO request_records (id, tenant_id, key_id, created_at, protocol, model, input_tokens, output_tokens, cost_micros, request_object, reservation_id) VALUES ($1, $2, $3, 1, 'responses', 'test', 0, 0, 0, 'gap://test/request', $4)")
        .bind(identity.request_id.to_string()).bind(identity.tenant_id.to_string())
        .bind(Uuid::new_v4().to_string()).bind(identity.reservation_id.to_string())
        .execute(&pool).await.unwrap();
    (dir, state, pool, identity)
}

// Called only by the isolated RustFS restart contract. The producer, not the
// fixture, must leave the recoverable ownership record before the restart.
pub(crate) async fn rustfs_response_ack_contract(
    archive: &crate::archive::ArchiveStore,
    identity: ArchiveSpoolIdentity,
    body: Bytes,
    expected: &crate::archive::CasArchiveObject,
    restore: bool,
) {
    let (_dir, mut state, _pool, _) = fixture_for_identity(false, None, identity).await;
    let config = Arc::make_mut(&mut state.config);
    config.archive_backend = crate::config::ArchiveBackend::S3;
    config.archive_object_compression_enabled = true;
    state.archive = archive.clone();
    state.db = state.db.clone().with_archive(archive.clone());
    state.persistence_db = state.persistence_db.clone().with_archive(archive.clone());
    let root =
        || archive.raw_capture_reference(identity.tenant_id, identity.request_id, "response");
    if !restore {
        let mut lost = crate::archive::multipart_test_gate::lose_next_compressed_cas_complete(
            &expected.object_locator,
        );
        let mut producer = ResponseArchiveProducer::begin_original(&state, identity)
            .await
            .unwrap();
        assert!(producer.append_with_backpressure(body).await);
        producer
            .seal()
            .unwrap()
            .wait_result_for_test()
            .await
            .unwrap()
            .unwrap();
        assert_eq!(lost.try_recv().unwrap(), expected.object_locator);
    }
    assert!(root().await.unwrap().is_none());
    let prefix = format!(
        "request-source-recovery/v1/{}/{}/{}/",
        identity.tenant_id, identity.request_id, identity.reservation_id
    );
    let pending = || async {
        archive
            .source_recovery_keys()
            .await
            .unwrap()
            .into_iter()
            .filter(|key| key.starts_with(&prefix))
            .collect::<Vec<_>>()
    };
    let [key]: [String; 1] = pending().await.try_into().unwrap();
    let receipt = archive.read_source_recovery(&key).await.unwrap();
    assert_eq!(receipt.response, Some(CaptureTarget::Response));
    assert_eq!(&receipt.object, expected);
    if restore {
        assert!(state.db.replay_source_receipt(&key).await.unwrap());
        assert_eq!(root().await.unwrap().as_ref(), Some(expected));
        assert!(pending().await.is_empty());
    }
}

#[tokio::test]
async fn enabled_response_writer_persists_compressed_chunks_and_dual_read_uploads_exact_bytes() {
    let (_dir, state, pool, identity) = fixture_with_compression(true).await;
    let body = Bytes::from(
        serde_json::to_vec(&vec![
            serde_json::json!({
                "type": "response.output_text.delta",
                "delta": "synthetic repeated JSON content for writer coverage",
            });
            900
        ])
        .unwrap(),
    );
    let mut writer = ResponseArchiveProducer::begin_for_test(&state, identity)
        .await
        .unwrap();
    writer.append_for_test(vec![body.clone()]).await.unwrap();
    writer.seal_for_test().await.unwrap();

    let row = sqlx::query(
        "SELECT s.byte_count, s.cipher_bytes, b.cipher_bytes AS budget_bytes, 1024 + SUM(LENGTH(c.ciphertext) + 512) AS actual_bytes, MIN(CASE WHEN c.ciphertext LIKE 'zstd1.%' THEN 1 ELSE 0 END) AS compressed FROM response_archive_spools s JOIN response_archive_spool_chunks c ON c.request_id = s.request_id CROSS JOIN response_archive_spool_budget b WHERE s.request_id = $1 AND b.singleton = 1 GROUP BY s.byte_count, s.cipher_bytes, b.cipher_bytes",
    )
    .bind(identity.request_id.to_string())
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(row.get::<i64, _>("byte_count"), body.len() as i64);
    let actual = row.get::<i64, _>("actual_bytes");
    assert_eq!(row.get::<i64, _>("cipher_bytes"), actual);
    assert_eq!(row.get::<i64, _>("budget_bytes"), actual);
    assert_eq!(row.get::<i64, _>("compressed"), 1);

    finish(&pool, identity).await;
    assert!(process_one_for_test(&state).await);
    let locator: String =
        sqlx::query_scalar("SELECT response_object FROM request_records WHERE id = $1")
            .bind(identity.request_id.to_string())
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(state.archive.get(&locator).await.unwrap(), body);
}

async fn finish(pool: &sqlx::AnyPool, identity: ArchiveSpoolIdentity) {
    sqlx::query("UPDATE request_records SET completed_at=2, status_code=200, response_object=$1 WHERE id=$2")
        .bind(format!("gap://{}/response", identity.request_id))
        .bind(identity.request_id.to_string()).execute(pool).await.unwrap();
}

#[tokio::test]
async fn shutdown_at_claim_admission_preserves_attempts_and_never_starts_a_writer() {
    let (_dir, state, pool, identity) = fixture().await;
    let mut producer = ResponseArchiveProducer::begin_for_test(&state, identity)
        .await
        .unwrap();
    producer
        .append_for_test(vec![Bytes::from_static(b"data: [DONE]\n\n")])
        .await
        .unwrap();
    producer.seal_for_test().await.unwrap();
    finish(&pool, identity).await;

    for _ in 0..10 {
        let (sender, receiver) = tokio::sync::watch::channel(false);
        // The seam executes after the real SELECT, while the transaction owns
        // the budget lock, immediately before UPDATE would consume an attempt.
        assert!(
            !upload::process_one_with_admission(&state, Uuid::new_v4(), Some(&receiver), || {
                sender.send(true).unwrap();
                !*receiver.borrow()
            })
            .await
        );
        let row = sqlx::query("SELECT state, attempts, lease_token FROM response_archive_spools WHERE request_id = $1")
            .bind(identity.request_id.to_string()).fetch_one(&pool).await.unwrap();
        assert_eq!(row.get::<String, _>("state"), "pending");
        assert_eq!(row.get::<i64, _>("attempts"), 0);
        assert!(row.get::<Option<String>, _>("lease_token").is_none());
        let writers: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM archive_staging_attempts WHERE owner_id = $1 AND purpose = 'response'")
            .bind(identity.request_id.to_string()).fetch_one(&pool).await.unwrap();
        assert_eq!(
            writers, 0,
            "no staging attempt means no object writer was opened"
        );
    }

    // Once the admission decision is true, shutdown arriving before COMMIT
    // must drain exactly that one upload, never strand a paid retry attempt.
    let (sender, receiver) = tokio::sync::watch::channel(false);
    assert!(
        upload::process_one_with_admission(&state, Uuid::new_v4(), Some(&receiver), || {
            sender.send(true).unwrap();
            true
        })
        .await
    );
    assert!(!upload::process_one(&state, Uuid::new_v4()).await);
    let row =
        sqlx::query("SELECT state, attempts FROM response_archive_spools WHERE request_id = $1")
            .bind(identity.request_id.to_string())
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(row.get::<String, _>("state"), "bound");
    assert_eq!(row.get::<i64, _>("attempts"), 1);
    let writers: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM archive_staging_attempts WHERE owner_id = $1 AND purpose = 'response'")
        .bind(identity.request_id.to_string()).fetch_one(&pool).await.unwrap();
    assert_eq!(writers, 1);
}

#[tokio::test]
async fn nine_burst_frames_are_durable_before_any_object_store_consumer() {
    let (_dir, state, pool, identity) = fixture().await;
    // This regression covers durable burst buffering without a consumer. The
    // production ACK deadline has its own paused-time contract in producer.rs.
    let mut producer = ResponseArchiveProducer::begin_for_test(&state, identity)
        .await
        .unwrap();
    let frames: Vec<Bytes> = (0..9)
        .map(|i| Bytes::from(format!("data: {{\"n\":{i}}}\n\n")))
        .collect();
    producer.append_for_test(frames.clone()).await.unwrap();
    producer.seal_for_test().await.unwrap();
    finish(&pool, identity).await;
    let row =
        sqlx::query("SELECT state,chunk_count FROM response_archive_spools WHERE request_id=$1")
            .bind(identity.request_id.to_string())
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(row.get::<String, _>("state"), "pending");
    assert_eq!(row.get::<i64, _>("chunk_count"), 1);
    // A fresh worker can recover the persisted stream with the same existing
    // pepper; no in-memory queue/producer state or extra credential is needed.
    assert!(upload::process_one(&state, Uuid::new_v4()).await);
    let locator: String =
        sqlx::query_scalar("SELECT response_object FROM request_records WHERE id=$1")
            .bind(identity.request_id.to_string())
            .fetch_one(&pool)
            .await
            .unwrap();
    assert!(!locator.starts_with("gap://"));
    let output = state.archive.get(&locator).await.unwrap();
    let expected: Vec<u8> = frames.iter().flat_map(|f| f.iter().copied()).collect();
    assert_eq!(output.as_ref(), expected);
    upload::process_one(&state, Uuid::new_v4()).await;
    let complete: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM response_archive_spools WHERE request_id=$1 AND state='bound'",
    )
    .bind(identity.request_id.to_string())
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(complete, 1);
}

#[tokio::test]
async fn crlf_boundaries_and_multiple_frames_replay_exact_bytes() {
    let (_dir, state, pool, identity) = fixture().await;
    let mut producer = ResponseArchiveProducer::begin_for_test(&state, identity)
        .await
        .unwrap();
    let first = Bytes::from_static(b"data: [DONE]\r\n\r");
    let second = Bytes::from_static(b"\n: heartbeat\n\n");
    producer.append_for_test(vec![first.clone()]).await.unwrap();
    producer
        .append_for_test(vec![second.clone()])
        .await
        .unwrap();
    producer.seal_for_test().await.unwrap();
    finish(&pool, identity).await;
    upload::process_one(&state, Uuid::new_v4()).await;
    let locator: String =
        sqlx::query_scalar("SELECT response_object FROM request_records WHERE id=$1")
            .bind(identity.request_id.to_string())
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(
        state.archive.get(&locator).await.unwrap().as_ref(),
        [first.as_ref(), second.as_ref()].concat()
    );
}

#[tokio::test]
async fn rejected_capture_never_publishes_a_complete_prefix() {
    let (_dir, state, pool, identity) = fixture().await;
    let mut producer = ResponseArchiveProducer::begin_for_test(&state, identity)
        .await
        .unwrap();
    producer
        .append_for_test(vec![Bytes::from_static(b"prefix")])
        .await
        .unwrap();
    producer::mark_gap_for_test(&state, identity, "capture_failed")
        .await
        .unwrap();
    assert!(
        producer
            .append_for_test(vec![Bytes::from_static(b"suffix")])
            .await
            .is_err()
    );
    assert!(producer.seal_for_test().await.is_err());
    finish(&pool, identity).await;
    assert!(!upload::process_one(&state, Uuid::new_v4()).await);
    let locator: String =
        sqlx::query_scalar("SELECT response_object FROM request_records WHERE id=$1")
            .bind(identity.request_id.to_string())
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(locator, format!("gap://{}/response", identity.request_id));
    let staging_attempts: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM archive_staging_attempts WHERE owner_id = $1")
            .bind(identity.request_id.to_string())
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(staging_attempts, 0, "gap rows never enter CAS staging");
}

#[tokio::test]
async fn cancelled_producer_fences_a_begin_that_committed_late() {
    let (_dir, state, pool, identity) = fixture().await;
    let (fence_probe, fence_entered, release_fence) = fence_probe::install(&state);
    let (entering, release) = pause_next_begin_ack_for_test(&state);
    let memory = state.proxy_memory_budget.reservation();
    let producer = ResponseArchiveProducer::begin(&state, identity, memory).unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(1), entering)
        .await
        .expect("writer begin must commit before the deterministic pause")
        .unwrap();
    // The capture task and the paused publisher each own a registered activity.
    assert_eq!(state.persistence.pending_archives_for_test(), 2);
    assert_archive_activity_metric(&state, 2);
    let mut draining = Box::pin(state.persistence.drain());
    assert!(futures_util::poll!(&mut draining).is_pending());
    drop(producer);
    release.send(()).unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        fence_entered.await.unwrap();
        while state.persistence.pending_archives_for_test() != 1 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(fence_probe.calls(), 1);
    assert_eq!(state.persistence.pending_archives_for_test(), 1);
    assert_archive_activity_metric(&state, 1);
    assert!(
        futures_util::poll!(&mut draining).is_pending(),
        "failure fence must remain an owned archive activity"
    );
    release_fence.send(()).unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(1), async {
        while !state
            .archive
            .raw_capture_failed(identity.tenant_id, identity.request_id, "response")
            .await
            .unwrap()
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("cancelled capture must publish durable missing evidence");
    assert!(
        state
            .archive
            .raw_capture_reference(identity.tenant_id, identity.request_id, "response")
            .await
            .unwrap()
            .is_none()
    );
    let spools: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM response_archive_spools WHERE request_id = $1")
            .bind(identity.request_id.to_string())
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(spools, 0);
    assert_eq!(fence_probe.calls(), 1);
    tokio::time::timeout(std::time::Duration::from_secs(1), draining)
        .await
        .unwrap();
    assert_eq!(state.persistence.pending_archives_for_test(), 0);
    assert_archive_activity_metric(&state, 0);
}

#[tokio::test]
async fn cancelled_writer_returns_success_only_when_its_single_fence_succeeds() {
    for fail_fence in [false, true] {
        let (directory, mut state, pool, identity) = fixture().await;
        let archive_path = directory.path().join("fence-objects");
        let mut config = (*state.config).clone();
        config.archive_backend = crate::config::ArchiveBackend::Filesystem;
        config.archive_path = Some(archive_path.display().to_string());
        state.archive = crate::archive::ArchiveStore::from_config(&config)
            .await
            .unwrap();
        let (probe, entered, release) = fence_probe::install(&state);
        let memory = state.proxy_memory_budget.reservation();
        let producer = ResponseArchiveProducer::begin(&state, identity, memory).unwrap();
        let cancelled = tokio::spawn(producer.cancel_and_wait_for_test());
        tokio::time::timeout(std::time::Duration::from_secs(5), entered)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(probe.calls(), 1);
        if fail_fence {
            std::fs::remove_dir_all(&archive_path).unwrap();
            std::fs::write(&archive_path, b"object storage unavailable").unwrap();
        }
        release.send(()).unwrap();
        let result = tokio::time::timeout(std::time::Duration::from_secs(5), cancelled)
            .await
            .unwrap()
            .unwrap()
            .expect("writer task must finish without a join failure");
        assert_eq!(
            result.is_err(),
            fail_fence,
            "cancellation succeeds only when the synchronous archive fence succeeds"
        );
        assert_eq!(probe.calls(), 1);
        if fail_fence {
            // Restore storage to inspect the raw root. The background owner
            // can now publish the failure marker independently of the writer.
            assert!(archive_path.is_file());
            std::fs::remove_file(&archive_path).unwrap();
            std::fs::create_dir_all(&archive_path).unwrap();
        } else {
            assert!(
                state
                    .archive
                    .raw_capture_failed(identity.tenant_id, identity.request_id, "response")
                    .await
                    .unwrap()
            );
        }
        assert!(
            state
                .archive
                .raw_capture_reference(identity.tenant_id, identity.request_id, "response")
                .await
                .unwrap()
                .is_none()
        );
        let spools: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM response_archive_spools WHERE request_id = $1",
        )
        .bind(identity.request_id.to_string())
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(spools, 0);
    }
}

#[tokio::test]
async fn terminal_tail_survives_observer_cancellation_without_waiting_for_database_ack() {
    let (_dir, state, pool, identity) = fixture().await;
    let (entering, release) = pause_next_begin_ack_for_test(&state);
    let memory = state.proxy_memory_budget.reservation();
    let mut producer = ResponseArchiveProducer::begin(&state, identity, memory).unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(1), entering)
        .await
        .expect("owned writer must commit begin before the test pause")
        .unwrap();
    assert!(
        producer
            .append_with_backpressure(Bytes::from_static(b"onetwo"))
            .await,
        "local capture must not wait for the paused object writer"
    );
    assert!(
        state
            .archive
            .raw_capture_reference(identity.tenant_id, identity.request_id, "response")
            .await
            .unwrap()
            .is_none()
    );
    // The open capture input and the paused publisher each own an activity.
    assert_eq!(state.persistence.pending_archives_for_test(), 2);
    assert_archive_activity_metric(&state, 2);
    let settlement = producer
        .seal()
        .expect("terminal handoff must not wait for SQL");
    drop(settlement);
    let mut draining = Box::pin(state.persistence.drain());
    assert!(
        futures_util::poll!(&mut draining).is_pending(),
        "EOF and cancelled observer cannot hide the unacknowledged writer"
    );
    release.send(()).unwrap();
    let object = tokio::time::timeout(std::time::Duration::from_secs(1), async {
        loop {
            if let Some(object) = state
                .archive
                .raw_capture_reference(identity.tenant_id, identity.request_id, "response")
                .await
                .unwrap()
            {
                break object;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("runtime supervisor must retain the accepted terminal tail");
    assert_eq!(object.size_bytes, 6);
    assert_eq!(
        object.blake3_digest,
        blake3::hash(b"onetwo").to_hex().to_string()
    );
    assert_eq!(
        state
            .archive
            .get_tenant_content(identity.tenant_id, &object, 6)
            .await
            .unwrap()
            .as_ref(),
        b"onetwo"
    );
    let spools: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM response_archive_spools WHERE request_id = $1")
            .bind(identity.request_id.to_string())
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(spools, 0);
    tokio::time::timeout(std::time::Duration::from_secs(1), draining)
        .await
        .unwrap();
    assert_eq!(state.persistence.pending_archives_for_test(), 0);
    assert_archive_activity_metric(&state, 0);
}

#[tokio::test]
async fn empty_shared_carrier_publishes_the_exact_empty_original() {
    let (_dir, state, _pool, identity) = fixture().await;
    let baseline = state.proxy_memory_budget.snapshot().0;
    let producer =
        ResponseArchiveProducer::begin(&state, identity, state.proxy_memory_budget.reservation())
            .unwrap();
    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        producer.seal().unwrap().wait(),
    )
    .await
    .unwrap();
    let reference = state
        .archive
        .raw_capture_reference(identity.tenant_id, identity.request_id, "response")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(reference.size_bytes, 0);
    assert_eq!(
        reference.blake3_digest,
        blake3::hash(b"").to_hex().to_string()
    );
    assert_eq!(
        state
            .archive
            .get_tenant_content(identity.tenant_id, &reference, 1)
            .await
            .unwrap(),
        Bytes::new()
    );
    assert!(
        !state
            .archive
            .raw_capture_failed(identity.tenant_id, identity.request_id, "response")
            .await
            .unwrap()
    );
    assert_eq!(state.proxy_memory_budget.snapshot().0, baseline);
}

#[tokio::test]
async fn unavailable_local_directory_does_not_gate_complete_original() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("not-a-directory");
    std::fs::write(&path, b"blocked").unwrap();
    let (_fixture, state, _pool, identity) =
        fixture_with_capture_directory(false, Some(path.clone())).await;
    let baseline = state.proxy_memory_budget.snapshot().0;
    let expected = Bytes::from_static(b"complete supplier bytes");
    let mut producer =
        ResponseArchiveProducer::begin(&state, identity, state.proxy_memory_budget.reservation())
            .unwrap();
    assert!(producer.append_with_backpressure(expected.clone()).await);
    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        producer.seal().unwrap().wait(),
    )
    .await
    .unwrap();
    let reference = state
        .archive
        .raw_capture_reference(identity.tenant_id, identity.request_id, "response")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(reference.size_bytes, expected.len() as u64);
    assert_eq!(
        reference.blake3_digest,
        blake3::hash(&expected).to_hex().to_string()
    );
    assert_eq!(
        state
            .archive
            .get_tenant_content(identity.tenant_id, &reference, expected.len())
            .await
            .unwrap(),
        expected
    );
    assert!(
        !state
            .archive
            .raw_capture_failed(identity.tenant_id, identity.request_id, "response")
            .await
            .unwrap()
    );
    assert_eq!(std::fs::read(path).unwrap(), b"blocked");
    assert_eq!(state.proxy_memory_budget.snapshot().0, baseline);
    assert_eq!(
        state.proxy_archive_stream_permits.available_permits(),
        crate::PROXY_ARCHIVE_STREAM_CONCURRENCY
    );
}

#[tokio::test]
async fn cancelled_unsealed_carrier_releases_owned_capture_without_acknowledging_original() {
    let (_dir, state, _pool, identity) = fixture().await;
    let (writer_entering, release_writer) = pause_next_begin_ack_for_test(&state);
    let baseline = state.proxy_memory_budget.snapshot().0;
    let mut producer =
        ResponseArchiveProducer::begin(&state, identity, state.proxy_memory_budget.reservation())
            .unwrap();
    writer_entering.await.unwrap();
    let (entering, release_receipt) = producer.pause_local_write_for_test();
    let mut append =
        Box::pin(producer.append_with_backpressure(Bytes::from(vec![b'x'; super::CHUNK_BYTES])));
    tokio::select! {
        result = entering => result.unwrap(),
        _ = &mut append => panic!("capture receipt must remain paused after owning the chunk"),
    }
    assert!(state.persistence.stream_memory.snapshot().0 > 0);
    drop(append);
    drop(producer);
    release_writer.send(()).unwrap();
    // Do not release the receipt gate: cancellation must wake the capture owner.
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            if state
                .archive
                .raw_capture_failed(identity.tenant_id, identity.request_id, "response")
                .await
                .unwrap()
                && state.proxy_memory_budget.snapshot().0 == baseline
                && state.proxy_archive_stream_permits.available_permits()
                    == crate::PROXY_ARCHIVE_STREAM_CONCURRENCY
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(release_receipt.send(()).is_err());
    assert!(
        state
            .archive
            .raw_capture_reference(identity.tenant_id, identity.request_id, "response")
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn streaming_writer_batches_four_chunks_without_growing_its_memory_reservation() {
    assert_eq!(
        super::CAPTURE_DATABASE_BATCH_CHUNKS,
        super::CAPTURE_QUEUE_CHUNKS + 1
    );
    assert_eq!(
        super::CAPTURE_MEMORY_BYTES,
        (super::CAPTURE_DATABASE_BATCH_CHUNKS + 1) * super::CHUNK_BYTES
            + crate::archive::ARCHIVE_MULTIPART_PART_BYTES,
        "the batch uses four complete-chunk permits plus the producer's partial chunk"
    );
    let maximum_ciphertext = super::cipher::sealed_len(super::CHUNK_BYTES).unwrap();
    let legacy_peak_bound = super::CAPTURE_MEMORY_BYTES + 2 * maximum_ciphertext;
    let batched_peak_bound = (super::CAPTURE_DATABASE_BATCH_CHUNKS + 1) * super::CHUNK_BYTES
        + 2 * maximum_ciphertext
        + crate::archive::ARCHIVE_MULTIPART_PART_BYTES;
    assert_eq!(
        batched_peak_bound, legacy_peak_bound,
        "one-at-a-time sealing keeps the plaintext, base64 envelope, and ciphertext bound unchanged"
    );
    let (_dir, state, pool, identity) = fixture().await;
    let mut writer = ResponseArchiveProducer::begin_for_test(&state, identity)
        .await
        .unwrap();
    writer
        .append_for_test(vec![
            Bytes::from(vec![b'a'; super::CHUNK_BYTES]),
            Bytes::from(vec![b'b'; super::CHUNK_BYTES]),
            Bytes::from(vec![b'c'; super::CHUNK_BYTES]),
            Bytes::from(vec![b'd'; super::CHUNK_BYTES]),
        ])
        .await
        .unwrap();
    assert_eq!(
        writer.append_state_for_test(),
        (1, 4, (4 * super::CHUNK_BYTES) as i64)
    );
    writer.seal_for_test().await.unwrap();
    let row = sqlx::query(
        "SELECT state, chunk_count, byte_count FROM response_archive_spools WHERE request_id = $1",
    )
    .bind(identity.request_id.to_string())
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(row.get::<String, _>("state"), "pending");
    assert_eq!(row.get::<i64, _>("chunk_count"), 4);
    assert_eq!(
        row.get::<i64, _>("byte_count"),
        (4 * super::CHUNK_BYTES) as i64
    );
}

#[tokio::test]
async fn byte_charged_tap_accepts_mixed_chunks_without_fragment_count_limit() {
    for empty in [false, true] {
        let (_dir, state, _pool, identity) = fixture().await;
        let baseline = state.persistence.stream_memory.snapshot().0;
        let mut producer = ResponseArchiveProducer::begin_original(&state, identity)
            .await
            .unwrap();
        let mut expected = Vec::new();
        if !empty {
            for index in 0..1000 {
                let bytes = Bytes::from(vec![
                    b'a' + (index % 26) as u8;
                    [1, 17, 1024, 8193][index % 4]
                ]);
                expected.extend_from_slice(&bytes);
                assert!(
                    producer.try_offer(bytes),
                    "available byte credit must not reject a fragment count"
                );
            }
        }
        tokio::time::timeout(
            std::time::Duration::from_secs(10),
            producer.seal().unwrap().wait(),
        )
        .await
        .unwrap();
        let reference = state
            .archive
            .raw_capture_reference(identity.tenant_id, identity.request_id, "response")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            state
                .archive
                .get_tenant_content(identity.tenant_id, &reference, expected.len())
                .await
                .unwrap()
                .as_ref(),
            expected.as_slice()
        );
        assert_eq!(state.persistence.stream_memory.snapshot().0, baseline);
    }
}

#[tokio::test]
async fn concurrent_byte_charged_taps_preserve_every_original() {
    let (_dir, state, pool, seed) = fixture().await;
    let baseline = state.persistence.stream_memory.snapshot().0;
    let mut identities = vec![seed];
    for _ in 1..16 {
        let identity = ArchiveSpoolIdentity {
            request_id: Uuid::new_v4(),
            tenant_id: seed.tenant_id,
            reservation_id: Uuid::new_v4(),
        };
        sqlx::query("INSERT INTO request_records (id, tenant_id, key_id, created_at, protocol, model, input_tokens, output_tokens, cost_micros, request_object, reservation_id) VALUES ($1, $2, $3, 1, 'responses', 'test', 0, 0, 0, 'gap://test/request', $4)")
            .bind(identity.request_id.to_string()).bind(identity.tenant_id.to_string()).bind(Uuid::new_v4().to_string()).bind(identity.reservation_id.to_string()).execute(&pool).await.unwrap();
        identities.push(identity);
    }
    let tasks = identities.into_iter().map(|identity| {
        let state = state.clone();
        async move {
            let mut producer = ResponseArchiveProducer::begin_original(&state, identity)
                .await
                .unwrap();
            let mut expected = Vec::new();
            for index in 0..100 {
                let bytes = Bytes::from(vec![
                    b'a' + (index % 26) as u8;
                    [1, 31, 4096, 16385][index % 4]
                ]);
                expected.extend_from_slice(&bytes);
                assert!(producer.try_offer(bytes));
                tokio::task::yield_now().await;
            }
            producer.seal().unwrap().wait().await;
            let reference = state
                .archive
                .raw_capture_reference(identity.tenant_id, identity.request_id, "response")
                .await
                .unwrap()
                .unwrap();
            assert_eq!(
                state
                    .archive
                    .get_tenant_content(identity.tenant_id, &reference, expected.len())
                    .await
                    .unwrap()
                    .as_ref(),
                expected.as_slice()
            );
        }
    });
    tokio::time::timeout(
        std::time::Duration::from_secs(15),
        futures_util::future::join_all(tasks),
    )
    .await
    .unwrap();
    assert_eq!(state.persistence.stream_memory.snapshot().0, baseline);
}

#[tokio::test]
async fn exhausted_archival_credit_records_failure_without_a_prefix_root() {
    let (_dir, state, _pool, identity) = fixture().await;
    let capacity = state.persistence.stream_memory.snapshot().1;
    let mut producer = ResponseArchiveProducer::begin_original(&state, identity)
        .await
        .unwrap();
    let source_owner = producer.local_source_owner_for_test();
    // This paid prefix is still pending in the real producer when the next
    // frame exhausts source credit. It must drain without becoming a raw root.
    assert!(producer.try_offer(Bytes::from(vec![b'p'; super::CHUNK_BYTES - 1])));
    let paid_prefix = state.persistence.stream_memory.snapshot().0;
    assert!(paid_prefix > 0);
    let occupied_bytes = capacity - paid_prefix;
    let occupied = state
        .persistence
        .stream_memory
        .temporary(occupied_bytes)
        .unwrap();
    assert!(!producer.try_offer(Bytes::from_static(b"not a complete original")));
    assert!(!producer.try_offer(Bytes::from_static(b"a later fragment")));
    assert!(
        state
            .persistence
            .render()
            .contains("memeloop_token_center_deferred_persistence_total{outcome=\"capacity\"} 1\n")
    );
    drop(producer);
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while !state
            .archive
            .raw_capture_failed(identity.tenant_id, identity.request_id, "response")
            .await
            .unwrap()
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(
        state
            .archive
            .raw_capture_reference(identity.tenant_id, identity.request_id, "response")
            .await
            .unwrap()
            .is_none()
    );
    state.persistence.drain_for_test().await;
    assert!(
        source_owner.upgrade().is_none(),
        "the actual capture owner has exited"
    );
    assert_eq!(state.persistence.pending_archives_for_test(), 0);
    assert_eq!(
        state.persistence.stream_memory.snapshot().0,
        occupied_bytes,
        "zero activity cannot hide the fenced prefix in a completed JoinHandle"
    );
    assert!(
        state
            .archive
            .raw_capture_reference(identity.tenant_id, identity.request_id, "response")
            .await
            .unwrap()
            .is_none()
    );
    drop(occupied);
    assert_eq!(state.persistence.stream_memory.snapshot().0, 0);
    assert_eq!(state.proxy_memory_budget.snapshot().0, 0);
}

#[tokio::test]
async fn source_credit_survives_four_upload_contenders_without_cross_pool_starvation() {
    let (_dir, state, _pool, identity) = fixture().await;
    let envelope = super::CAPTURE_MEMORY_BYTES * crate::gateway_body::memory::CAPTURE_MEMORY_WEIGHT;
    assert_eq!(
        state.persistence.stream_memory.snapshot().1
            + state.persistence.upload_workspace.snapshot().1,
        super::RAW_STREAM_MEMORY_BYTES
    );
    let contenders = (0..4)
        .map(|_| state.persistence.upload_workspace.temporary(envelope))
        .collect::<Vec<_>>();
    assert_eq!(contenders.iter().filter(|r| r.is_ok()).count(), 2);
    assert_eq!(
        state.persistence.upload_workspace.snapshot().0,
        super::RAW_UPLOAD_WORKSPACE_BYTES
    );
    let mut producer = ResponseArchiveProducer::begin_original(&state, identity)
        .await
        .unwrap();
    let expected = Bytes::from(vec![b'w'; 512 * 1024]);
    for chunk in expected.chunks(4096) {
        assert!(producer.try_offer(Bytes::copy_from_slice(chunk)));
    }
    let sealed = producer.seal().unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    assert!(
        state.persistence.stream_memory.snapshot().0 > 0,
        "complete source remains owned while workspace is busy"
    );
    assert_eq!(state.proxy_memory_budget.snapshot().0, 0);
    assert!(
        state
            .archive
            .raw_capture_reference(identity.tenant_id, identity.request_id, "response")
            .await
            .unwrap()
            .is_none()
    );
    drop(contenders);
    tokio::time::timeout(std::time::Duration::from_secs(15), sealed.wait())
        .await
        .unwrap();
    let reference = state
        .archive
        .raw_capture_reference(identity.tenant_id, identity.request_id, "response")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        state
            .archive
            .get_tenant_content(identity.tenant_id, &reference, expected.len())
            .await
            .unwrap(),
        expected
    );
    assert_eq!(state.persistence.stream_memory.snapshot().0, 0);
    assert_eq!(state.persistence.upload_workspace.snapshot().0, 0);
}

#[tokio::test]
async fn failed_capture_fact_is_retried_after_object_storage_recovers() {
    use std::sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    };
    use wiremock::{Mock, MockServer, ResponseTemplate, matchers::any};
    let server = MockServer::start().await;
    let healthy = Arc::new(AtomicBool::new(false));
    let accepted = Arc::new(AtomicUsize::new(0));
    let health = healthy.clone();
    let acknowledgements = accepted.clone();
    Mock::given(any())
        .respond_with(move |request: &wiremock::Request| {
            // A failed conditional create probes the same key for a lost ACK.
            // Recovery during that GET cannot make a rejected PUT durable.
            if request.method.as_str() == "GET" {
                return ResponseTemplate::new(404);
            }
            if request.method.as_str() == "PUT" && health.load(Ordering::Acquire) {
                acknowledgements.fetch_add(1, Ordering::Release);
                ResponseTemplate::new(200).insert_header("ETag", "\"synthetic-failure-fact\"")
            } else {
                ResponseTemplate::new(503)
            }
        })
        .mount(&server)
        .await;
    let (_dir, mut state, _pool, identity) = fixture().await;
    let mut config = (*state.config).clone();
    config.archive_backend = crate::config::ArchiveBackend::S3;
    config.s3_endpoint = Some(server.uri());
    config.s3_bucket = Some("failure-fact-contract".into());
    config.s3_access_key = Some("synthetic".into());
    config.s3_secret_key = Some("synthetic".into());
    config.s3_allow_http = true;
    state.archive = crate::archive::ArchiveStore::from_config(&config)
        .await
        .unwrap();
    assert!(
        tokio::time::timeout(
            std::time::Duration::from_secs(20),
            producer::fence_failed_capture(&state, identity, CaptureTarget::Response)
        )
        .await
        .unwrap()
        .is_err()
    );
    assert!(
        tokio::time::timeout(
            std::time::Duration::from_millis(100),
            state.persistence.drain()
        )
        .await
        .is_err(),
        "existing background owner must retain the missing failure fact"
    );
    healthy.store(true, Ordering::Release);
    tokio::time::timeout(
        std::time::Duration::from_secs(20),
        state.persistence.drain(),
    )
    .await
    .expect("background owner must finish after the failure fact PUT is acknowledged");
    assert_eq!(accepted.load(Ordering::Acquire), 1);
    let requests = server.received_requests().await.unwrap();
    assert_eq!(
        requests.last().unwrap().method.as_str(),
        "PUT",
        "the successful create ends recovery"
    );
    let failure_path = format!(
        "/failure-fact-contract/tenants/{}/raw/v1/{}/response.json.failed",
        identity.tenant_id, identity.request_id
    );
    let mut puts = 0;
    let mut probes = 0;
    for request in requests {
        assert_eq!(
            request.url.path(),
            failure_path,
            "no prefix root or supplier replay"
        );
        match request.method.as_str() {
            "PUT" => {
                assert_eq!(request.headers.get("if-none-match").unwrap(), "*");
                assert_eq!(
                    request.body.as_slice(),
                    br#"{"format_version":1,"reason":"capture_failed"}"#
                );
                puts += 1;
            }
            "GET" => {
                assert!(puts > 0, "only probe after a conditional PUT");
                assert!(request.body.is_empty());
                probes += 1;
            }
            method => panic!("unexpected failure fact operation: {method}"),
        }
    }
    assert!(
        puts >= 2 && probes >= 1,
        "expected a rejected create, reconciliation and retry"
    );
    assert_eq!(state.persistence.stream_memory.snapshot().0, 0);
}

#[tokio::test]
async fn concurrent_staging_keeps_large_segments_under_source_credit_without_workspace_copy() {
    let (_dir, state, pool, first) = fixture().await;
    let second = ArchiveSpoolIdentity {
        request_id: Uuid::new_v4(),
        tenant_id: first.tenant_id,
        reservation_id: Uuid::new_v4(),
    };
    sqlx::query("INSERT INTO request_records (id, tenant_id, key_id, created_at, protocol, model, input_tokens, output_tokens, cost_micros, request_object, reservation_id) VALUES ($1, $2, $3, 1, 'responses', 'test', 0, 0, 0, 'gap://test/request', $4)")
        .bind(second.request_id.to_string()).bind(second.tenant_id.to_string()).bind(Uuid::new_v4().to_string()).bind(second.reservation_id.to_string()).execute(&pool).await.unwrap();
    let large = Bytes::from(vec![b'l'; 17 * 1024 * 1024]);
    let partner = Bytes::from(vec![b'p'; 8 * 1024 * 1024]);
    assert!(
        large.len()
            > super::CAPTURE_MEMORY_BYTES * crate::gateway_body::memory::CAPTURE_MEMORY_WEIGHT
    );
    let mut a = ResponseArchiveProducer::begin_original(&state, first)
        .await
        .unwrap();
    let mut b = ResponseArchiveProducer::begin_original(&state, second)
        .await
        .unwrap();
    assert!(a.try_offer(large.clone()));
    assert!(b.try_offer(partner.clone()));
    let source_used = state.persistence.stream_memory.snapshot().0;
    assert!(source_used >= large.len() + partner.len());
    assert!(source_used <= super::RAW_SOURCE_MEMORY_BYTES);
    let (a, b) = (a.seal().unwrap(), b.seal().unwrap());
    tokio::time::timeout(std::time::Duration::from_secs(30), async {
        tokio::join!(a.wait(), b.wait());
    })
    .await
    .unwrap();
    for (identity, expected) in [(first, large), (second, partner)] {
        let reference = state
            .archive
            .raw_capture_reference(identity.tenant_id, identity.request_id, "response")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            reference.blake3_digest,
            blake3::hash(&expected).to_hex().to_string()
        );
        assert_eq!(
            state
                .archive
                .get_tenant_content(identity.tenant_id, &reference, expected.len())
                .await
                .unwrap(),
            expected
        );
    }
    assert_eq!(state.persistence.stream_memory.snapshot().0, 0);
    assert_eq!(state.persistence.upload_workspace.snapshot().0, 0);
}

// Exercise the same fixed series as /metrics while a real writer/fence is gated.
fn assert_archive_activity_metric(state: &AppState, expected: usize) {
    let rendered = state.metrics.render(&crate::metrics::RuntimeMetrics {
        archive_activities: state.persistence.archive_activity_count(),
        ..Default::default()
    });
    assert!(rendered.contains(&format!(
        "memeloop_token_center_background_work_items{{queue=\"archive_activities\",state=\"active\"}} {expected}\n"
    )));
}
