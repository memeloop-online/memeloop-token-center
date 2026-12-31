use super::*;
use crate::archive_staging::{ArchiveStagingKey, ArchiveStagingOwner, ArchiveStagingPurpose};

#[tokio::test]
async fn frozen_reader_replays_durable_receipts_without_releasing_cache_originals() {
    run_sqlite(frozen_reader_replay).await;
}

async fn frozen_reader_replay(url: String) {
    use crate::archive::{ArchiveStore, request_source_recovery::SourceReceipt};
    use crate::response_archive_spool::CaptureTarget;

    let fixture = Fixture::new(url, false).await;
    let writer = ArchiveStore::writer_memory_for_test();
    let id = fixture.identity;
    let request = writer
        .select_staging_key(
            ArchiveStagingKey::new(
                ArchiveStagingOwner::ProxyRequest(id.request_id),
                ArchiveStagingPurpose::Request,
                id.request_id,
            )
            .unwrap(),
        )
        .unwrap();
    let locator = format!("{}/body.json", request.canonical_prefix());
    sqlx::query("UPDATE request_records SET request_object=$1 WHERE id=$2")
        .bind(&locator)
        .bind(id.request_id.to_string())
        .execute(&fixture.state.db.pool)
        .await
        .unwrap();
    let [(_, input), (_, output)] = archive_bodies();
    let mut originals = Vec::new();
    for (side, bytes, response) in [
        ("request", input, None),
        ("response", output, Some(CaptureTarget::Response)),
    ] {
        let key = if response.is_some() {
            writer
                .new_response_staging_key(id.request_id, None)
                .unwrap()
        } else {
            ArchiveStagingKey {
                attempt_id: Uuid::now_v7(),
                ..request
            }
        };
        let carrier = format!("{}/carrier-{}", key.canonical_prefix(), key.attempt_id);
        let receipt = SourceReceipt {
            version: 1,
            tenant_id: id.tenant_id,
            request_id: id.request_id,
            reservation_id: id.reservation_id,
            staged_locator: if response.is_some() {
                carrier.clone()
            } else {
                locator.clone()
            },
            object: writer
                .put_tenant_content(id.tenant_id, bytes.clone())
                .await
                .unwrap(),
            cleanup_attempt: Some(key.attempt_id),
            response,
        };
        let owner = receipt.cleanup_owner().unwrap().unwrap();
        assert_eq!(owner.key().unwrap(), key);
        writer.begin_carrier_object(&owner).await.unwrap();
        writer.put(&carrier, bytes.clone()).await.unwrap();
        writer.acknowledge_source_receipt(&receipt).await.unwrap();
        originals.push((side, receipt, carrier, bytes));
    }
    let frozen = writer.frozen_reader_for_test(false);
    let db = fixture.state.db.clone().with_archive(frozen.clone());
    assert_eq!(frozen.source_recovery_keys().await.unwrap().len(), 2);
    for (side, receipt, carrier, bytes) in originals {
        assert!(
            db.replay_source_receipt(&receipt.location().unwrap())
                .await
                .unwrap()
        );
        assert_eq!(
            frozen
                .raw_capture_reference(id.tenant_id, id.request_id, side)
                .await
                .unwrap(),
            Some(receipt.object)
        );
        assert_eq!(frozen.get(&carrier).await.unwrap(), bytes);
    }
    assert!(frozen.source_recovery_keys().await.unwrap().is_empty());
    let bound: String = sqlx::query_scalar(
        "SELECT bound_locator FROM request_archive_spools WHERE request_id=$1 AND state='bound'",
    )
    .bind(id.request_id.to_string())
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(bound, locator);
}

#[tokio::test]
async fn sqlite_qualified_request_source_binding() {
    run_sqlite(qualified_request_source_binding).await;
}

#[tokio::test]
async fn postgres_qualified_request_source_binding() {
    run_postgres(None, qualified_request_source_binding).await;
}

async fn qualified_request_source_binding(url: String) {
    for case in 0..6 {
        let mut fixture = Fixture::new(url.clone(), false).await;
        let writer = if case == 5 {
            crate::archive::ArchiveStore::bound_staging_memory_for_test()
        } else {
            crate::archive::ArchiveStore::writer_memory_for_test()
        };
        let archive = if case == 5 {
            writer.frozen_reader_for_test(true)
        } else {
            writer.clone()
        };
        fixture.state.archive = archive.clone();
        fixture.state.db = fixture.state.db.clone().with_archive(archive.clone());
        let db = &fixture.state.db;
        let request = fixture.request_id;
        let id = request.to_string();
        let tenant = fixture.identity.tenant_id;
        let key = writer
            .select_staging_key(
                ArchiveStagingKey::new(
                    ArchiveStagingOwner::ProxyRequest(request),
                    ArchiveStagingPurpose::Request,
                    request,
                )
                .unwrap(),
            )
            .unwrap();
        let old = format!("{}/body.json", key.canonical_prefix());
        let [(_, bytes), (_, response)] = archive_bodies();
        writer.put(&old, bytes.clone()).await.unwrap();
        if case == 5 {
            assert!(archive.validate_staging_key(key).is_err());
            assert!(archive.select_staging_key(key).is_err());
            assert!(archive.validate_staging_read_key(key).is_ok());
            assert!(archive.delete_archive_staging_segment(key).await.is_err());
        }
        let root = archive
            .put_tenant_content(tenant, bytes.clone())
            .await
            .unwrap();
        let reply = archive.put_tenant_content(tenant, response).await.unwrap();
        for (side, object) in [("request", &root), ("response", &reply)] {
            archive
                .publish_raw_capture(tenant, request, side, object)
                .await
                .unwrap();
        }
        sqlx::query("UPDATE request_records SET request_object=$1,response_object=$2 WHERE id=$3")
            .bind(&old)
            .bind(&reply.object_locator)
            .bind(&id)
            .execute(&db.pool)
            .await
            .unwrap();
        db.record_request_source(
            fixture.identity,
            &old,
            bytes.len(),
            *blake3::hash(&bytes).as_bytes(),
            true,
        )
        .await
        .unwrap();
        let owner = fixture.claim().await;
        let bind = || db.bind_raw_capture_for_archive(tenant, request, "request", &root, owner);
        let stage = "SELECT COUNT(*) FROM archive_staging_attempts WHERE attempt_id=$1
            AND state='cleanup_pending' AND bound_locator IS NULL AND historical_retirement IS NULL";
        assert_eq!(
            sqlx::query_scalar::<_, i64>(stage)
                .bind(&id)
                .fetch_one(&db.pool)
                .await
                .unwrap(),
            1
        );
        let (change, wrong, restore) = match case {
            0 => (
                "UPDATE archive_staging_attempts SET backend_identity=$2 WHERE attempt_id=$1",
                "d".repeat(64),
                key.backend_identity_text().unwrap(),
            ),
            1 => (
                "UPDATE archive_staging_attempts SET owner_id=$2 WHERE attempt_id=$1",
                Uuid::now_v7().to_string(),
                id.clone(),
            ),
            2 => (
                "UPDATE request_archive_spools SET bound_locator=$2 WHERE request_id=$1",
                format!("{old}.other"),
                old.clone(),
            ),
            3 => (
                "UPDATE request_archive_spools SET reservation_id=$2 WHERE request_id=$1",
                Uuid::now_v7().to_string(),
                fixture.identity.reservation_id.to_string(),
            ),
            4 => (
                "UPDATE request_archive_spools SET body_blake3=$2 WHERE request_id=$1",
                "e".repeat(64),
                root.blake3_digest.clone(),
            ),
            _ => (
                "UPDATE archive_staging_attempts SET intent_digest=$2 WHERE attempt_id=$1",
                "f".repeat(64),
                root.blake3_digest.clone(),
            ),
        };
        let replace = async |value: &str| {
            assert_eq!(
                sqlx::query(sqlx::AssertSqlSafe(change))
                    .bind(&id)
                    .bind(value)
                    .execute(&db.pool)
                    .await
                    .unwrap()
                    .rows_affected(),
                1
            );
        };
        replace(&wrong).await;
        assert_eq!(bind().await.unwrap(), RawBinding::Rejected);
        replace(&restore).await;
        // Change only the proof, without bumping the staging timestamp, after
        // the published bytes have been checked but before the SQL hold.
        let gate = Database::gate_coverage_read_for_test(request);
        let race = async {
            gate.0.notified().await;
            replace(&wrong).await;
            gate.1.notify_one();
        };
        let (result, ()) = tokio::time::timeout(std::time::Duration::from_secs(10), async {
            tokio::join!(bind(), race)
        })
        .await
        .unwrap();
        assert_eq!(result.unwrap(), RawBinding::Rejected);
        assert_eq!(
            sqlx::query_scalar::<_, i64>(stage)
                .bind(&id)
                .fetch_one(&db.pool)
                .await
                .unwrap(),
            1
        );
        assert_eq!(
            db.session_body_locators(request)
                .await
                .unwrap()
                .unwrap()
                .request,
            old
        );
        replace(&restore).await;
        fixture.assert_completed_by(owner, true).await;
        assert_eq!(
            db.session_body_locators(request)
                .await
                .unwrap()
                .unwrap()
                .request,
            root.object_locator
        );
        let marker: String = sqlx::query_scalar(
            "SELECT historical_retirement FROM archive_staging_attempts
             WHERE attempt_id=$1 AND backend_identity=$2 AND state='bound' AND bound_locator=$3
             AND bound_at IS NOT NULL AND next_cleanup_at IS NULL AND last_error_code IS NULL
             AND cleanup_failures=0 AND lease_owner IS NULL AND empty_observed_at IS NULL",
        )
        .bind(&id)
        .bind(key.backend_identity_text())
        .bind(&old)
        .fetch_one(&db.pool)
        .await
        .unwrap();
        let hold: crate::db::archive_staging::HistoricalStagingHold =
            serde_json::from_str(&marker).unwrap();
        assert!(!hold.bare && hold.request_copy_v1.is_none() && hold.session_v1.is_none());
        assert_eq!(hold.backend_identity, key.backend_identity_text());
        assert_eq!(hold.old_locator, old);
        assert_eq!(hold.attempt_id, id);
        assert_eq!(hold.purpose, "request");
        assert!(db.historical_staging_retirement_held(key).await.unwrap());
        assert!(
            !db.release_bound_archive_staging_attempt(key, &old)
                .await
                .unwrap()
        );
        assert_eq!(archive.get(&old).await.unwrap(), bytes);
    }
}
