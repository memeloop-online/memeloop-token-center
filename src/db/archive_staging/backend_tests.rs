use super::*;
use crate::{archive::ArchiveStore, archive_staging::ArchiveStagingPurpose};

fn input() -> BeginArchiveStagingInput {
    BeginArchiveStagingInput {
        key: ArchiveStagingKey::new(
            ArchiveStagingOwner::GenerationJob(Uuid::now_v7()),
            ArchiveStagingPurpose::Assets,
            Uuid::now_v7(),
        )
        .unwrap(),
        intent_digest: ArchiveStagingIntentDigest::new("ab".repeat(32)).unwrap(),
        lease_token: Uuid::now_v7(),
        lease_owner: ArchiveStagingLeaseOwner::new("backend-contract").unwrap(),
    }
}

async fn contract(database_url: &str) {
    let database = Database::connect_with_max(database_url, 2).await.unwrap();
    database.migrate().await.unwrap();
    let legacy_input = input();
    let BeginArchiveStagingResult::Created(legacy) = database
        .begin_archive_staging_attempt(legacy_input.clone())
        .await
        .unwrap()
    else {
        panic!("fresh legacy")
    };
    assert!(legacy.key.backend_identity.is_none());
    let training = database
        .clone()
        .with_archive(ArchiveStore::bound_staging_memory_for_test());
    // A retry after enabling new writes must return the stored NULL legacy key.
    let BeginArchiveStagingResult::Replayed(replayed) = training
        .begin_archive_staging_attempt(legacy_input)
        .await
        .unwrap()
    else {
        panic!("legacy replay")
    };
    assert_eq!(replayed.key, legacy.key);
    let new_input = input();
    let BeginArchiveStagingResult::Created(lease) = training
        .begin_archive_staging_attempt(new_input.clone())
        .await
        .unwrap()
    else {
        panic!("fresh training")
    };
    assert_eq!(lease.key.backend_identity_text(), Some("a".repeat(64)));
    let stored = training
        .archive_staging_attempt(lease.key.attempt_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored.key, lease.key);
    // Conversely disabling the default must never reinterpret an existing key.
    let BeginArchiveStagingResult::Replayed(replayed) = database
        .begin_archive_staging_attempt(new_input)
        .await
        .unwrap()
    else {
        panic!("training replay")
    };
    assert_eq!(replayed.key, lease.key);
    let mut forged = lease.clone();
    forged.key = forged
        .key
        .with_backend_identity(Some(&"b".repeat(64)))
        .unwrap();
    assert!(
        !database
            .bind_archive_staging_attempt(
                &forged,
                &format!("{}/asset", forged.key.canonical_prefix())
            )
            .await
            .unwrap()
    );
    let locator = format!("{}/asset", lease.key.canonical_prefix());
    assert!(
        database
            .bind_archive_staging_attempt(&lease, &locator)
            .await
            .unwrap()
    );
    let stored = database
        .archive_staging_attempt(lease.key.attempt_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored.key, lease.key);
    assert_eq!(stored.bound_locator.as_deref(), Some(locator.as_str()));
    sqlx::query("UPDATE archive_staging_attempts SET historical_retirement=$1 WHERE attempt_id=$2")
        .bind("unknown-marker-fails-closed")
        .bind(lease.key.attempt_id.to_string())
        .execute(&database.pool)
        .await
        .unwrap();
    assert!(
        database
            .historical_staging_retirement_held(lease.key)
            .await
            .unwrap()
    );
    assert!(
        !database
            .historical_staging_retirement_held(forged.key)
            .await
            .unwrap()
    );
    assert!(
        !database
            .release_bound_archive_staging_attempt(lease.key, &locator)
            .await
            .unwrap()
    );
    assert_eq!(
        database
            .archive_staging_attempt(lease.key.attempt_id)
            .await
            .unwrap()
            .unwrap()
            .bound_locator
            .as_deref(),
        Some(locator.as_str()),
    );
    frozen_cleanup_contract(&database, &legacy).await.unwrap();
    frozen_reader_cleanup_contract(&database).await.unwrap();
    database.pool.close().await;
}

async fn frozen_reader_cleanup_contract(database: &Database) -> Result<(), AppError> {
    let writer = ArchiveStore::writer_memory_for_test();
    let frozen = writer.frozen_reader_for_test(true);
    let active = database.clone().with_archive(frozen.clone());
    // Each attempt was issued by its then-configured writer. The oldest
    // backend is no longer configured on either side of this rotation.
    let previous = database.clone().with_archive(writer);
    let retired =
        database
            .clone()
            .with_archive(ArchiveStore::bound_object_memory_with_identity_for_test(
                "d".repeat(64),
            ));
    let owner = ArchiveStagingLeaseOwner::new("frozen-reaper")?;
    let mut protected = Vec::new();
    // A full page of cache attempts, the former durable bucket and an
    // unconfigured identity all precede the new writer's first attempt.
    for identity in std::iter::repeat_n("c", crate::archive_reaper::ARCHIVE_REAPER_CLAIM_BATCH)
        .chain(["a", "d"])
    {
        let mut old = input();
        old.key = ArchiveStagingKey::new(
            ArchiveStagingOwner::ProxyRequest(Uuid::now_v7()),
            ArchiveStagingPurpose::Response,
            old.key.attempt_id,
        )?
        .with_backend_identity(Some(&identity.repeat(64)))?;
        assert!(
            active
                .begin_archive_staging_attempt(old.clone())
                .await
                .is_err()
        );
        let issuer = if identity == "d" { &retired } else { &previous };
        let BeginArchiveStagingResult::Created(lease) =
            issuer.begin_archive_staging_attempt(old).await?
        else {
            panic!("fresh old attempt")
        };
        assert_eq!(lease.key.backend_identity_text(), Some(identity.repeat(64)));
        assert!(issuer.abandon_archive_staging_attempt(&lease).await?);
        let evidence = serde_json::json!({
            "old_locator": format!("{}/body", lease.key.canonical_prefix()),
            "attempt_id": lease.key.attempt_id,
            "backend_identity": lease.key.backend_identity_text(),
            "purpose": "response", "bare": false,
        })
        .to_string();
        verified_historical_staging_locator(lease.key, &evidence)?;
        let marker = format!("verified:{evidence}");
        sqlx::query("UPDATE archive_staging_attempts SET created_at=0, next_cleanup_at=0, historical_retirement=$1 WHERE attempt_id=$2")
            .bind(&marker).bind(lease.key.attempt_id.to_string()).execute(&database.pool).await?;
        protected.push(
            database
                .archive_staging_attempt(lease.key.attempt_id)
                .await?
                .unwrap(),
        );
        assert!(
            active
                .claim_reviewed_staging_cleanup(
                    owner.clone(),
                    lease.key,
                    &marker,
                    frozen.staging_cleanup_scope()
                )
                .await?
                .is_none()
        );
    }
    assert!(
        active
            .claim_archive_staging_cleanup(owner.clone())
            .await?
            .is_none()
    );
    let BeginArchiveStagingResult::Created(live) =
        active.begin_archive_staging_attempt(input()).await?
    else {
        panic!("fresh durable attempt")
    };
    assert_eq!(live.key.backend_identity_text(), Some("b".repeat(64)));
    let locator = format!("{}/asset", live.key.canonical_prefix());
    frozen
        .put(&locator, bytes::Bytes::from_static(b"live"))
        .await?;
    assert!(active.abandon_archive_staging_attempt(&live).await?);
    let reaper = crate::archive_reaper::ArchiveReaper::new(previous, frozen.clone(), owner);
    let pass = reaper.reap_once().await?;
    assert_eq!((pass.claimed, pass.observed_empty), (1, 1));
    assert!(frozen.archive_staging_segment_is_empty(live.key).await?);
    sqlx::query(
        "UPDATE archive_staging_attempts SET created_at=created_at-$1,
         empty_observed_at=empty_observed_at-$1, next_cleanup_at=next_cleanup_at-$1
         WHERE attempt_id=$2 AND empty_observed_at IS NOT NULL",
    )
    .bind(ARCHIVE_STAGING_EMPTY_STABILITY_MILLIS)
    .bind(live.key.attempt_id.to_string())
    .execute(&database.pool)
    .await?;
    let pass = reaper.reap_once().await?;
    assert_eq!((pass.claimed, pass.cleaned), (1, 1));
    for before in protected {
        assert_eq!(
            database
                .archive_staging_attempt(before.key.attempt_id)
                .await?,
            Some(before)
        );
    }
    Ok(())
}

async fn frozen_cleanup_contract(
    database: &Database,
    legacy: &ArchiveStagingWriteLease,
) -> Result<(), AppError> {
    let old = ArchiveStore::memory_for_test();
    let split = old.cutover_for_test();
    let active = database.clone().with_archive(split.clone());
    assert!(database.abandon_archive_staging_attempt(legacy).await?);
    // A bare attempt heads the queue even if both transactions share one tick.
    sqlx::query(
        "UPDATE archive_staging_attempts SET created_at=0, next_cleanup_at=0 WHERE attempt_id=$1",
    )
    .bind(legacy.key.attempt_id.to_string())
    .execute(&database.pool)
    .await?;
    let id = legacy.key.attempt_id;
    let before = database.archive_staging_attempt(id).await?.unwrap();
    let BeginArchiveStagingResult::Created(live) =
        active.begin_archive_staging_attempt(input()).await?
    else {
        panic!("fresh staging attempt")
    };
    assert!(live.key.backend_identity.is_some());
    let locator = format!("{}/asset", live.key.canonical_prefix());
    split
        .put(&locator, bytes::Bytes::from_static(b"live"))
        .await?;
    assert!(active.abandon_archive_staging_attempt(&live).await?);

    // The proof reader may differ from the actual cleanup store.
    let owner = ArchiveStagingLeaseOwner::new("split-reaper").unwrap();
    let pass = crate::archive_reaper::ArchiveReaper::new(
        database.clone().with_archive(old),
        split.clone(),
        owner.clone(),
    )
    .reap_once()
    .await?;
    assert_eq!((pass.claimed, pass.observed_empty), (1, 1));
    assert!(split.archive_staging_segment_is_empty(live.key).await?);
    assert_eq!(database.archive_staging_attempt(id).await?, Some(before));
    // No lease, backoff or acknowledgement was written for the frozen duty.
    let pending = database
        .claim_archive_staging_cleanup(owner)
        .await?
        .unwrap();
    assert_eq!(pending.attempt.key, legacy.key);
    Ok(())
}

#[tokio::test]
async fn sqlite_staging_backend_identity_survives_default_changes() {
    let directory = tempfile::tempdir().unwrap();
    contract(&format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("staging.db").display()
    ))
    .await;
}

#[tokio::test]
async fn postgres_staging_backend_identity_survives_default_changes() {
    let Ok(url) = std::env::var("MTC_TEST_POSTGRES_URL") else {
        return;
    };
    let admin = sqlx::PgPool::connect(&url).await.unwrap();
    let schema = format!("staging_backend_{}", Uuid::now_v7().simple());
    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE SCHEMA {schema}")))
        .execute(&admin)
        .await
        .unwrap();
    let mut isolated = url::Url::parse(&url).unwrap();
    isolated
        .query_pairs_mut()
        .append_pair("options", &format!("-csearch_path={schema}"));
    contract(isolated.as_str()).await;
    sqlx::query(sqlx::AssertSqlSafe(format!("DROP SCHEMA {schema} CASCADE")))
        .execute(&admin)
        .await
        .unwrap();
    admin.close().await;
}
