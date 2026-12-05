mod checkpoint_budget_contracts {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::sync::{Semaphore, oneshot};

    async fn case() -> (
        tempfile::TempDir,
        AppState,
        InstallationRecord,
        PathBuf,
        String,
        String,
    ) {
        let (directory, state, previous, _) = fixture().await;
        let reference = format!("ghcr.io/example/new@sha256:{}", "a".repeat(64));
        let (record, run) = state
            .db
            .begin_plugin_installation(
                "budget",
                &json!([reference]),
                "budget",
                "budget",
                "bootstrap",
                crate::db::unix_millis() + 270_000,
            )
            .await
            .unwrap();
        assert!(run);
        let parent = directory.path().join("private-install-root");
        let root = parent.join(inventory_attempt_storage_id(&record.attempt_id).unwrap());
        claim_inventory_root(&root, &record.attempt_id).unwrap();
        let old = parent
            .join(inventory_attempt_storage_id(&previous.attempt_id).unwrap())
            .join("new-plugin");
        std::fs::create_dir(root.join("new-plugin")).unwrap();
        // Reuse the existing fixture's verified installer output, not a second
        // signature/install implementation. Real signatures remain separate.
        for name in ["plugin.json", ".mtc-oci-install.json"] {
            std::fs::copy(old.join(name), root.join("new-plugin").join(name)).unwrap();
        }
        let policy = state
            .application_plugins
            .as_ref()
            .unwrap()
            .install_policy()
            .await
            .unwrap();
        let trust = trust_digest(&policy).await.unwrap();
        (directory, state, record, root, reference, trust)
    }

    fn gated_scan(
        root: PathBuf,
        reference: String,
        trust: String,
        permits: Arc<Semaphore>,
    ) -> (
        impl std::future::Future<Output = Result<PackageCheckpoint, AppError>>,
        oneshot::Receiver<()>,
        std::sync::mpsc::SyncSender<()>,
        oneshot::Receiver<bool>,
    ) {
        let (start, started) = oneshot::channel();
        let (release, wait) = std::sync::mpsc::sync_channel(1);
        let (finish, finished) = oneshot::channel();
        let work = checkpoint_budget::scan(permits, CHECKPOINT_DEADLINE, move |control| {
            start.send(()).unwrap();
            wait.recv_timeout(Duration::from_secs(30))
                .map_err(|_| AppError::capacity_error("plugin_installation_capacity"))?; // Models one filesystem operation in the kernel.
            let result = control
                .check()
                .and_then(|()| read_package_checkpoint(&root, &reference, &trust, control));
            let _ = finish.send(result.is_ok());
            result
        });
        (work, started, release, finished)
    }

    async fn write_checkpoint(
        db: crate::db::Database,
        id: String,
        attempt: String,
        reference: String,
        work: impl std::future::Future<Output = Result<PackageCheckpoint, AppError>>,
        writes: Arc<AtomicUsize>,
    ) -> Result<(), AppError> {
        let value = work.await?;
        db.checkpoint_plugin_installation(&id, &attempt, &BTreeMap::from([(reference, value)]))
            .await?;
        writes.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    #[tokio::test]
    async fn scan_past_old_sixty_seconds_persists_once_with_existing_digest() {
        let (_directory, state, record, root, reference, trust) = case().await;
        let expected = package_tree_digest(&root.join("new-plugin")).unwrap();
        let permits = Arc::new(Semaphore::new(1));
        let (work, started, release, finished) =
            gated_scan(root, reference.clone(), trust, permits);
        let writes = Arc::new(AtomicUsize::new(0));
        let task = tokio::spawn(write_checkpoint(
            state.db.clone(),
            record.id.clone(),
            record.attempt_id.clone(),
            reference.clone(),
            work,
            writes.clone(),
        ));
        started.await.unwrap();
        tokio::time::pause();
        tokio::time::advance(STORAGE_DEADLINE + Duration::from_secs(1)).await;
        tokio::time::resume();
        assert!(
            !task.is_finished(),
            "checkpoint must outlive the old shared window"
        );
        release.send(()).unwrap();
        assert!(finished.await.unwrap());
        task.await.unwrap().unwrap();
        assert_eq!(
            state
                .db
                .optional_application_plugin_head()
                .await
                .unwrap()
                .unwrap()
                .revision,
            1
        );
        assert_eq!(writes.load(Ordering::SeqCst), 1);
        let saved = state.db.plugin_installation(&record.id).await.unwrap();
        assert_eq!(saved.completed_packages, 1);
        assert_eq!(saved.checkpoints.len(), 1);
        assert_eq!(saved.checkpoints[&reference].tree_digest, expected);
        assert_eq!(saved.checkpoints[&reference].plugin_id, "new-plugin");
    }

    #[tokio::test]
    async fn scan_deadline_retains_permit_and_never_writes_a_late_checkpoint() {
        let (_directory, state, record, root, reference, trust) = case().await;
        let permits = Arc::new(Semaphore::new(1));
        let (work, started, release, finished) =
            gated_scan(root, reference.clone(), trust, permits.clone());
        let writes = Arc::new(AtomicUsize::new(0));
        let task = tokio::spawn(write_checkpoint(
            state.db.clone(),
            record.id.clone(),
            record.attempt_id.clone(),
            reference,
            work,
            writes.clone(),
        ));
        started.await.unwrap();
        tokio::time::pause();
        tokio::time::advance(CHECKPOINT_DEADLINE + Duration::from_secs(1)).await;
        tokio::task::yield_now().await;
        tokio::time::resume();
        assert!(task.await.unwrap().is_err());
        assert_eq!(
            permits.available_permits(),
            0,
            "kernel wait still owns admission"
        );
        release.send(()).unwrap();
        assert!(
            !finished.await.unwrap(),
            "cancelled scanner cannot return late Ok"
        );
        let _released = tokio::time::timeout(Duration::from_secs(5), permits.acquire())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            state
                .db
                .optional_application_plugin_head()
                .await
                .unwrap()
                .unwrap()
                .revision,
            1
        );
        assert_eq!(writes.load(Ordering::SeqCst), 0);
        assert_eq!(
            state
                .db
                .plugin_installation(&record.id)
                .await
                .unwrap()
                .completed_packages,
            0
        );
    }

    #[tokio::test]
    async fn dropped_owner_cancels_scan_without_releasing_its_active_permit() {
        let (_directory, state, record, root, reference, trust) = case().await;
        let permits = Arc::new(Semaphore::new(1));
        let (work, started, release, finished) =
            gated_scan(root, reference.clone(), trust, permits.clone());
        let writes = Arc::new(AtomicUsize::new(0));
        let task = tokio::spawn(write_checkpoint(
            state.db.clone(),
            record.id.clone(),
            record.attempt_id.clone(),
            reference,
            work,
            writes.clone(),
        ));
        started.await.unwrap();
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        assert_eq!(permits.available_permits(), 0);
        release.send(()).unwrap();
        assert!(!finished.await.unwrap());
        let _released = tokio::time::timeout(Duration::from_secs(5), permits.acquire())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            state
                .db
                .optional_application_plugin_head()
                .await
                .unwrap()
                .unwrap()
                .revision,
            1
        );
        assert_eq!(writes.load(Ordering::SeqCst), 0);
        assert!(
            state
                .db
                .plugin_installation(&record.id)
                .await
                .unwrap()
                .checkpoints
                .is_empty()
        );
    }

    #[tokio::test]
    async fn real_lease_loss_cancels_scan_and_preserves_the_checkpoint_record() {
        let (_directory, state, record, root, reference, trust) = case().await;
        let permits = Arc::new(Semaphore::new(1));
        let (work, started, release, finished) =
            gated_scan(root, reference.clone(), trust, permits.clone());
        let writes = Arc::new(AtomicUsize::new(0));
        let db = state.db.clone();
        let id = record.id.clone();
        let attempt = record.attempt_id.clone();
        let writer = write_checkpoint(
            db.clone(),
            id.clone(),
            attempt.clone(),
            reference,
            work,
            writes.clone(),
        );
        let task = tokio::spawn(async move {
            run_with_lease(writer, || db.renew_plugin_installation(&id, &attempt)).await
        });
        started.await.unwrap();
        let pool = sqlx::AnyPool::connect(&state.config.database_url)
            .await
            .unwrap();
        sqlx::query("UPDATE application_plugin_installations SET lease_until=0 WHERE id=$1")
            .bind(&record.id)
            .execute(&pool)
            .await
            .unwrap();
        pool.close().await;
        tokio::time::pause();
        tokio::time::advance(LEASE_RENEWAL + Duration::from_secs(1)).await;
        tokio::time::resume();
        assert!(task.await.unwrap().is_err());
        assert_eq!(permits.available_permits(), 0);
        release.send(()).unwrap();
        assert!(!finished.await.unwrap());
        let _released = tokio::time::timeout(Duration::from_secs(5), permits.acquire())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            state
                .db
                .optional_application_plugin_head()
                .await
                .unwrap()
                .unwrap()
                .revision,
            1
        );
        assert_eq!(writes.load(Ordering::SeqCst), 0);
        assert!(
            state
                .db
                .plugin_installation(&record.id)
                .await
                .unwrap()
                .checkpoints
                .is_empty()
        );
    }

    #[tokio::test(start_paused = true)]
    async fn checkpoint_admission_keeps_the_short_wait_and_never_starts_scan() {
        let permits = Arc::new(Semaphore::new(0));
        let started = Arc::new(AtomicUsize::new(0));
        let count = started.clone();
        let before = tokio::time::Instant::now();
        assert!(
            checkpoint_budget::scan(permits, CHECKPOINT_DEADLINE, move |_| {
                count.fetch_add(1, Ordering::SeqCst);
                Ok(())
            })
            .await
            .is_err()
        );
        assert_eq!(tokio::time::Instant::now() - before, ADMISSION_WAIT);
        assert_eq!(started.load(Ordering::SeqCst), 0);
    }
}
