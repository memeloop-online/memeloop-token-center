use super::*;

/// Exactly one owned invocation of the original spill writer. Dropping the
/// capture observer never aborts an already submitted PUT.
pub(super) struct CaptureSpill {
    task: Option<tokio::task::JoinHandle<Result<CompletedSpill, AppError>>>,
    archive: ArchiveStore,
    activity: Option<crate::api::proxy::persistence::ArchiveActivity>,
    runtime: tokio::runtime::Handle,
}

impl CaptureSpill {
    pub(super) fn start(
        attempt: PreparedSpill,
        persistence: &Arc<crate::api::proxy::persistence::Persistence>,
    ) -> Self {
        let activity = persistence.register_archive();
        let archive = attempt.archive.clone();
        Self {
            task: Some(tokio::spawn(attempt.execute())),
            archive,
            activity: Some(activity),
            runtime: tokio::runtime::Handle::current(),
        }
    }

    pub(super) async fn completed(&mut self) -> Result<CompletedSpill, AppError> {
        let result = self.task.as_mut().expect("one active spill").await;
        self.task.take();
        result.map_err(|_| AppError::storage("carrier_spill_task_failed"))?
    }

    #[cfg(test)]
    pub(super) fn writer_finished(&self) -> bool {
        self.task.as_ref().is_some_and(|task| task.is_finished())
    }

    pub(super) fn handoff(mut self, source: Arc<BodyCarrier>) {
        let task = self.task.take().expect("one active spill");
        let activity = self.activity.take();
        let archive = self.archive.clone();
        self.runtime.spawn(async move {
            let _activity = activity;
            match task.await {
                Ok(Ok(completed)) => {
                    source.release_published_ram();
                    completed.finish_abandoned(&archive).await;
                }
                Ok(Err(error)) => observe_failure(&error),
                Err(_) => observe_failure(&AppError::storage("carrier_spill_task_failed")),
            }
        });
    }
}

impl Drop for CaptureSpill {
    fn drop(&mut self) {
        let Some(task) = self.task.take() else {
            return;
        };
        let archive = self.archive.clone();
        let activity = self.activity.take();
        // Capture was cancelled before returning a sealed source. Only a
        // confirmed complete exact object can enter the existing release path.
        // Errors/unknown ACKs retain the active receipt; no prefix is sealed.
        self.runtime.spawn(async move {
            let _activity = activity;
            match task.await {
                Ok(Ok(completed)) => completed.finish_abandoned(&archive).await,
                Ok(Err(error)) => observe_failure(&error),
                Err(_) => observe_failure(&AppError::storage("carrier_spill_task_failed")),
            }
        });
    }
}

pub(super) fn observe_failure(error: &AppError) {
    tracing::warn!(
        phase = "request_carrier_spill",
        error_category = error.diagnostic_category(),
        "request spill retained its original source or active receipt"
    );
}

// The existing spill writer can own one exact attempt without borrowing the
// capture loop. The original bytes/credit and mutex generation survive I/O.
pub(super) struct PreparedSpill {
    pub(super) archive: ArchiveStore,
    pub(super) slot: Arc<Mutex<Segment>>,
    pub(super) owned_objects: Weak<Mutex<OwnedCarrierObjects>>,
    pub(super) bytes: Bytes,
    pub(super) owner: CarrierObjectOwner,
    pub(super) locator: String,
    pub(super) transport: SpillTransport,
    pub(super) guard: tokio::sync::OwnedMutexGuard<()>,
}

pub(super) enum SpillTransport {
    SinglePut,
    Multipart(Option<Arc<crate::api::proxy::persistence::WorkspaceGuard>>),
}

pub(super) fn needs_multipart(bytes: &Bytes) -> bool {
    bytes.len() > crate::archive::ARCHIVE_MULTIPART_PART_BYTES
}

pub(super) struct CompletedSpill {
    pub(super) bytes: usize,
    abandoned_owner: Option<CarrierObjectOwner>,
}

impl CompletedSpill {
    async fn finish_abandoned(self, archive: &ArchiveStore) {
        if let Some(owner) = self.abandoned_owner
            && let Err(error) = archive.release_carrier_object(&owner).await
        {
            observe_failure(&error);
        }
    }
}

impl PreparedSpill {
    pub(super) async fn execute(self) -> Result<CompletedSpill, AppError> {
        let Self {
            archive,
            slot,
            owned_objects,
            bytes,
            owner,
            locator,
            transport,
            guard,
        } = self;
        archive.begin_carrier_object(&owner).await?;
        let staged = match transport {
            SpillTransport::SinglePut => {
                // The transport clone keeps the original allocation and its
                // source credit alive, even if the caller is cancelled.
                archive.put(&locator, bytes.clone()).await?;
                StagedArchiveObject {
                    object_locator: locator,
                    size_bytes: bytes.len() as u64,
                    blake3_digest: blake3::hash(&bytes).to_hex().to_string(),
                }
            }
            SpillTransport::Multipart(workspace) => {
                let mut writer = archive.start_writer(&locator).await?;
                if let Some(workspace) = workspace {
                    writer.retain_workspace(workspace);
                }
                if let Err(error) = writer.write(bytes.clone()).await {
                    let _ = writer.abort().await;
                    return Err(error);
                }
                writer.finish_staged().await?
            }
        };
        if staged.size_bytes != bytes.len() as u64
            || staged.blake3_digest != blake3::hash(&bytes).to_hex().as_str()
        {
            return Err(AppError::storage("carrier_stage_identity_mismatch"));
        }
        let length = bytes.len();
        let attached = if let Some(owned_objects) = owned_objects.upgrade() {
            // BodyCarrier::drop takes this same ledger. Exactly one side
            // keeps responsibility for releasing the confirmed object.
            let mut owned_objects = owned_objects.lock().unwrap();
            if let Some((_, settled)) = owned_objects
                .iter_mut()
                .find(|(candidate, _)| candidate == &owner)
            {
                let mut current = slot.lock().unwrap();
                if !matches!(&*current, Segment::Ram(existing) if existing.as_ptr() == bytes.as_ptr() && existing.len() == length)
                {
                    return Err(AppError::storage("carrier_spill_generation_changed"));
                }
                *current = Segment::Object(staged);
                *settled = true;
                true
            } else {
                false
            }
        } else {
            false
        };
        // The writer, not its observer, returns the confirmed RAM credit.
        // Old readers retain their own clone and naturally keep their lease.
        drop(bytes);
        drop(slot);
        drop(guard);
        Ok(CompletedSpill {
            bytes: length,
            abandoned_owner: (!attached).then_some(owner),
        })
    }
}
