use std::sync::Arc;

use bytes::{Bytes, BytesMut};
use object_store::{ObjectStore, ObjectStoreExt, path::Path};

use super::{ArchiveStore, path::archive_path, path::content_location};
use crate::error::AppError;

// A gateway may archive many streaming responses concurrently. `WriteMultipart`
// owns every queued part until its backend upload finishes, so parallel 5 MiB
// parts multiply directly by request concurrency. Keep one part in flight per
// object; request-level concurrency still supplies aggregate S3 parallelism
// while each individual writer applies bounded backpressure.
pub(crate) const ARCHIVE_MULTIPART_PART_BYTES: usize = 5 * 1024 * 1024;
const ARCHIVE_MULTIPART_MAX_IN_FLIGHT_PARTS: usize = 1;

#[must_use = "an archive writer must be finished or explicitly aborted"]
pub struct ArchiveWriter {
    pub(super) store: Arc<dyn ObjectStore>,
    pub(super) staging: Path,
    pub(super) staging_locator: String,
    pub(super) inner: Option<object_store::WriteMultipart>,
    pub(super) multipart_part_bytes: usize,
    pub(super) hasher: blake3::Hasher,
    pub(super) size_bytes: u64,
    pub(super) compressed: bool,
    pub(super) compressed_pending: BytesMut,
    pub(super) workspace: Option<Arc<dyn Send + Sync>>,
    pub(super) observation_context: super::write_observation::Context,
    pub(super) wire_bytes: u64,
}

#[derive(Clone, Debug, serde::Deserialize, serde::Serialize)]
pub struct StagedArchiveObject {
    pub object_locator: String,
    pub blake3_digest: String,
    pub size_bytes: u64,
}

impl ArchiveStore {
    pub async fn start_writer(&self, location: &str) -> Result<ArchiveWriter, AppError> {
        if location.starts_with(super::routing::LEGACY_QUALIFIED_CAS_PREFIX) {
            return Err(AppError::storage(
                "archive_qualified_location_requires_immutable_cas",
            ));
        }
        if super::path::is_any_v1_cas_location(location)
            || super::path::is_durable_root_location(location)
        {
            return Err(AppError::BadRequest(
                "archive CAS objects are immutable".into(),
            ));
        }
        self.begin_writer(location, false).await
    }

    pub(super) async fn begin_writer(
        &self,
        location: &str,
        create: bool,
    ) -> Result<ArchiveWriter, AppError> {
        let (store, staging) = self.resolve(location)?;
        #[cfg(test)]
        super::multipart_test_gate::wait(location).await;
        let observation_context = self.write_context(location);
        let mut observation =
            observation_context.start(super::write_observation::Operation::MultipartBegin, None);
        let result = if create {
            store.put_multipart_create(&staging).await
        } else {
            store.put_multipart(&staging).await
        };
        observation.result(&result);
        let upload = result?;
        Ok(ArchiveWriter {
            store: store.clone(),
            staging,
            staging_locator: location.to_owned(),
            inner: Some(object_store::WriteMultipart::new_with_chunk_size(
                upload,
                ARCHIVE_MULTIPART_PART_BYTES,
            )),
            multipart_part_bytes: ARCHIVE_MULTIPART_PART_BYTES,
            hasher: blake3::Hasher::new(),
            size_bytes: 0,
            compressed: false,
            compressed_pending: BytesMut::new(),
            workspace: None,
            observation_context,
            wire_bytes: 0,
        })
    }

    /// Opt-in text archive format. The suffix is part of the durable locator;
    /// callers must bind the returned locator, not the original staging name.
    pub async fn start_compressed_writer(&self, location: &str) -> Result<ArchiveWriter, AppError> {
        if location.ends_with(super::compressed::SUFFIX) {
            return Err(AppError::BadRequest(
                "compressed archive staging name already has a format suffix".into(),
            ));
        }
        let writer = self
            .start_writer(&format!("{location}{}", super::compressed::SUFFIX))
            .await?;
        writer.with_compression().await
    }
}

impl ArchiveWriter {
    pub(super) async fn with_compression(mut self) -> Result<Self, AppError> {
        self.write_wire(Bytes::from_static(super::compressed::MAGIC))
            .await?;
        self.compressed = true;
        Ok(self)
    }
    pub(crate) fn retain_workspace(&mut self, workspace: Arc<dyn Send + Sync>) {
        self.workspace = Some(workspace);
    }

    pub async fn write(&mut self, mut bytes: Bytes) -> Result<(), AppError> {
        let next_size = self
            .size_bytes
            .checked_add(
                u64::try_from(bytes.len()).map_err(|_| AppError::internal("multipart_write_1"))?,
            )
            .ok_or_else(|| AppError::storage("archive_object_size_overflow"))?;
        if self.inner.is_none() {
            return Err(AppError::storage("archive_writer_is_already_closed"));
        }
        self.hasher.update(&bytes);
        self.size_bytes = next_size;
        if self.compressed {
            while !bytes.is_empty() {
                let count = bytes
                    .len()
                    .min(super::compressed::BLOCK - self.compressed_pending.len());
                self.compressed_pending
                    .extend_from_slice(&bytes.split_to(count));
                if self.compressed_pending.len() == super::compressed::BLOCK {
                    let frame = super::compressed::frame(&self.compressed_pending)?;
                    self.compressed_pending.clear();
                    self.write_wire(frame).await?;
                }
            }
        } else {
            self.write_wire(bytes).await?;
        }
        Ok(())
    }

    async fn write_wire(&mut self, mut bytes: Bytes) -> Result<(), AppError> {
        while !bytes.is_empty() {
            let capacity = self
                .inner
                .as_mut()
                .expect("archive writer was checked open")
                .wait_for_capacity(ARCHIVE_MULTIPART_MAX_IN_FLIGHT_PARTS)
                .await;
            if let Err(error) = capacity {
                let inner = self.inner.take().expect("archive writer was open");
                let mut observation = self.observation_context.start(
                    super::write_observation::Operation::MultipartAbort,
                    Some(self.wire_bytes),
                );
                let result = inner.abort().await;
                observation.result(&result);
                if result.is_err() {
                    tracing::error!("failed to abort archive multipart upload after a write error");
                }
                return Err(error.into());
            }
            // `WriteMultipart::put` can enqueue multiple parts synchronously
            // when handed one large Bytes. Bound each call to one part so the
            // capacity wait above remains a hard rather than advisory limit.
            let part = bytes.split_to(bytes.len().min(self.multipart_part_bytes));
            self.wire_bytes = self.wire_bytes.saturating_add(part.len() as u64);
            self.inner
                .as_mut()
                .expect("archive writer was checked open")
                .put(part);
            let uploaded = self
                .inner
                .as_mut()
                .expect("archive writer was checked open")
                .wait_for_capacity(0)
                .await;
            if let Err(error) = uploaded {
                let inner = self.inner.take().expect("archive writer was open");
                let mut observation = self.observation_context.start(
                    super::write_observation::Operation::MultipartAbort,
                    Some(self.wire_bytes),
                );
                let result = inner.abort().await;
                observation.result(&result);
                if result.is_err() {
                    tracing::error!("failed to abort archive multipart upload after a write error");
                }
                return Err(error.into());
            }
        }
        Ok(())
    }

    pub async fn finish(mut self) -> Result<String, AppError> {
        // Shared CAS locators end in an exact 64-hex digest. Versioned text
        // objects currently bind only request-owned staged locators; do not
        // publish a suffix-bearing CAS locator that other readers reject.
        if self.compressed
            || self
                .staging_locator
                .starts_with(super::routing::LEGACY_STAGING_PREFIX)
        {
            return Err(AppError::storage("archive_writer_requires_staged_finish"));
        }
        self.finish_multipart(false).await?;
        let location = content_location(
            std::mem::replace(&mut self.hasher, blake3::Hasher::new())
                .finalize()
                .to_hex()
                .as_str(),
        );
        let destination = archive_path(&location)?;
        self.store.copy(&self.staging, &destination).await?;
        self.store.delete(&self.staging).await?;
        Ok(location)
    }

    /// Completes a durable request/job-scoped object without copying it into
    /// the shared content-addressed namespace. The caller may atomically bind
    /// this unique locator in relational metadata, or safely delete its exact
    /// staging prefix if the surrounding operation fails.
    pub async fn finish_staged(mut self) -> Result<StagedArchiveObject, AppError> {
        self.finish_multipart(false).await?;
        Ok(StagedArchiveObject {
            object_locator: self.staging_locator.clone(),
            blake3_digest: std::mem::replace(&mut self.hasher, blake3::Hasher::new())
                .finalize()
                .to_hex()
                .to_string(),
            size_bytes: self.size_bytes,
        })
    }

    pub async fn abort(mut self) -> Result<(), AppError> {
        let Some(inner) = self.inner.take() else {
            return Ok(());
        };
        let mut observation = self.observation_context.start(
            super::write_observation::Operation::MultipartAbort,
            Some(self.wire_bytes),
        );
        let result = inner.abort().await;
        observation.result(&result);
        result?;
        Ok(())
    }

    pub(super) async fn finish_multipart(&mut self, allow_existing: bool) -> Result<(), AppError> {
        if self.inner.is_none() {
            return Err(AppError::storage("archive_writer_is_already_closed"));
        }
        if self.compressed {
            if !self.compressed_pending.is_empty() {
                let frame = super::compressed::frame(&self.compressed_pending)?;
                self.compressed_pending.clear();
                self.write_wire(frame).await?;
            }
            self.write_wire(super::compressed::footer(self.size_bytes, &self.hasher))
                .await?;
        }
        let Some(mut inner) = self.inner.take() else {
            return Err(AppError::storage("archive_writer_is_already_closed"));
        };

        // object_store::WriteMultipart aborts when `complete` fails, but a
        // failed in-flight part is returned by wait_for_capacity before that
        // branch. Await it while we still own the writer so that failure can
        // also be explicitly aborted instead of being left to bucket cleanup.
        if let Err(error) = inner.wait_for_capacity(0).await {
            let mut observation = self.observation_context.start(
                super::write_observation::Operation::MultipartAbort,
                Some(self.wire_bytes),
            );
            let result = inner.abort().await;
            observation.result(&result);
            if result.is_err() {
                tracing::error!("failed to abort archive multipart upload after a part failure");
            }
            return Err(error.into());
        }
        let mut observation = self.observation_context.start(
            super::write_observation::Operation::MultipartComplete,
            Some(self.wire_bytes),
        );
        let result = inner.finish().await;
        observation.result(&result);
        if allow_existing && matches!(result, Err(object_store::Error::AlreadyExists { .. })) {
            // The CAS caller always verifies the winning object's decoded digest.
            return Ok(());
        }
        result?;
        #[cfg(test)]
        if super::multipart_test_gate::archive_complete_ack_lost(&self.staging_locator) {
            return Err(AppError::storage("fixture_multipart_complete_ack_lost"));
        }
        Ok(())
    }
}

impl Drop for ArchiveWriter {
    fn drop(&mut self) {
        let Some(inner) = self.inner.take() else {
            return;
        };
        let workspace = self.workspace.take();
        let mut observation = self.observation_context.start(
            super::write_observation::Operation::MultipartAbort,
            Some(self.wire_bytes),
        );
        match tokio::runtime::Handle::try_current() {
            Ok(runtime) => {
                // Drop cannot await network I/O. Detach a best-effort abort on
                // the current runtime; provider-side incomplete upload
                // reclamation (bucket lifecycle or global stale cleanup)
                // remains mandatory for process crashes and runtime shutdown.
                drop(runtime.spawn(async move {
                    let _workspace = workspace;
                    let result = inner.abort().await;
                    observation.result(&result);
                    if result.is_err() {
                        tracing::error!("failed to abort dropped archive multipart upload");
                    }
                }));
            }
            Err(_) => tracing::error!(
                "archive multipart writer dropped without a runtime; object-store lifecycle cleanup is required"
            ),
        }
    }
}
