//! Independent owner of an exact request original. A receipt does not claim
//! publication, resolve a conflicting canonical root, or acknowledge SQL.
use super::{ArchiveStore, CasArchiveObject};
use crate::error::AppError;
use bytes::Bytes;
use futures_util::{StreamExt, stream};
use object_store::{ObjectMeta, ObjectStore, ObjectStoreExt, path::Path};
use std::sync::Arc;
use uuid::Uuid;

pub(super) const INBOX: &str = "request-source-recovery/v1";

pub(crate) struct InboxEntry {
    pub(super) location: String,
    source: super::durable_roots::RootBackend,
    writer: Arc<dyn ObjectStore>,
    origin: String,
    version: Option<String>,
    retirement: Path,
}

impl InboxEntry {
    fn version(meta: &ObjectMeta) -> Option<&str> {
        meta.version
            .as_deref()
            .filter(|v| !v.is_empty() && *v != "null")
    }

    // LIST may omit the version ID. Index by the observable fingerprint,
    // and store the exact version separately. Without versioning, identical
    // same-second S3 rewrites can be indistinguishable. Never delete the owner.
    fn marker(origin: &str, location: &str, meta: &ObjectMeta) -> Result<Path, AppError> {
        let etag = meta.e_tag.as_deref().filter(|v| !v.is_empty());
        if Self::version(meta).is_none() && etag.is_none() {
            return Err(AppError::storage("request_source_recovery_unversioned"));
        }
        let identity = serde_json::to_vec(&(
            origin,
            location,
            etag,
            meta.size,
            // HTTP Last-Modified can be coarser than LIST timestamps.
            meta.last_modified.unix_timestamp(),
        ))
        .map_err(|_| AppError::storage("request_source_recovery_identity"))?;
        Ok(Path::from(format!(
            "request-source-retired/v2/{}",
            blake3::hash(&identity)
        )))
    }

    pub(crate) fn carrier_held(
        &self,
        archive: &ArchiveStore,
        key: crate::archive_staging::ArchiveStagingKey,
    ) -> Result<bool, AppError> {
        // A durable receipt can outlive its separate cache writer. Never
        // interpret an unconfigured backend as a known frozen original.
        archive.validate_staging_read_key(key)?;
        Ok(self.source.frozen
            || match key.backend_identity_text() {
                None => archive.legacy_staging_frozen(),
                Some(id) => {
                    archive
                        .historical_objects
                        .as_ref()
                        .is_some_and(|old| old.identity == id)
                        || (archive.staging_writer().is_none()
                            && archive
                                .staging_objects
                                .as_ref()
                                .is_some_and(|cache| cache.identity == id))
                }
            })
    }

    async fn read_version(&self) -> Result<SourceReceipt, AppError> {
        let path = super::path::archive_path(&self.location)?;
        let result = self.source.store.get(&path).await?;
        if Self::marker(&self.origin, &self.location, &result.meta)? != self.retirement
            || Self::version(&result.meta) != self.version.as_deref()
        {
            return Err(AppError::storage("request_source_recovery_replaced"));
        }
        SourceReceipt::decode(
            &self.location,
            &ArchiveStore::bounded_result(result, 4096).await?,
        )
    }

    pub(crate) async fn read(&self, archive: &ArchiveStore) -> Result<SourceReceipt, AppError> {
        let receipt = self.read_version().await?;
        // Requests without private scratch still name their staging backend.
        if receipt.response.is_none() && receipt.cleanup_attempt.is_none() {
            let key = crate::gateway_body::request_spool::request_body_staging_key(
                &receipt.staged_locator,
            )
            .ok_or_else(|| AppError::storage("request_source_recovery_identity"))?;
            archive.validate_staging_read_key(key)?;
        }
        archive
            .verify_tenant_content(receipt.tenant_id, &receipt.object)
            .await?;
        Ok(receipt)
    }

    pub(crate) async fn retire(self, receipt: &SourceReceipt) -> Result<(), AppError> {
        if self.location != receipt.location()? {
            return Err(AppError::storage("request_source_recovery_identity"));
        }
        if self.read_version().await? != *receipt {
            return Err(AppError::storage("request_source_recovery_identity"));
        }
        self.commit_retirement().await
    }

    async fn commit_retirement(self) -> Result<(), AppError> {
        // A late write can only cause another replay, never remove a replacement.
        self.writer
            .put(
                &self.retirement,
                Bytes::from(self.version.unwrap_or_default()).into(),
            )
            .await?;
        Ok(())
    }
}

pub(super) fn is_receipt_location(location: &str) -> bool {
    matches!(
        location.split('/').collect::<Vec<_>>().as_slice(),
        ["request-source-recovery", "v1", _, _, _, _]
            | ["request-source-recovery", "v1", _, _, _, _, _]
    )
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct SourceReceipt {
    pub(crate) version: u8,
    pub(crate) tenant_id: Uuid,
    pub(crate) request_id: Uuid,
    pub(crate) reservation_id: Uuid,
    pub(crate) staged_locator: String,
    pub(crate) object: CasArchiveObject,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) cleanup_attempt: Option<Uuid>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) response: Option<crate::response_archive_spool::CaptureTarget>,
}

impl SourceReceipt {
    pub(crate) fn location(&self) -> Result<String, AppError> {
        if let Some(target) = self.response {
            if self.version != 1
                || (self.cleanup_attempt.is_none() != self.staged_locator.is_empty())
            {
                return Err(AppError::storage("response_source_recovery_identity"));
            }
            self.object.validate_tenant(self.tenant_id)?;
            self.response_cleanup()?;
            let target = serde_json::to_vec(&(target, &self.staged_locator))
                .map_err(|_| AppError::storage("response_source_recovery_identity"))?;
            return Ok(format!(
                "{INBOX}/{}/{}/{}/response-{}/{}.json",
                self.tenant_id,
                self.request_id,
                self.reservation_id,
                blake3::hash(&target).to_hex(),
                self.object.blake3_digest
            ));
        }
        if self.version != 1
            || crate::gateway_body::request_spool::source_request_id(&self.staged_locator)
                != Some(self.request_id)
        {
            return Err(AppError::storage("request_source_recovery_identity"));
        }
        self.object.validate_tenant(self.tenant_id)?;
        let prefix = format!(
            "{INBOX}/{}/{}/{}",
            self.tenant_id, self.request_id, self.reservation_id
        );
        if let Some(attempt) = self.cleanup_attempt {
            if attempt == self.request_id || attempt.is_nil() {
                return Err(AppError::storage(
                    "request_source_recovery_cleanup_identity",
                ));
            }
            Ok(format!(
                "{prefix}/{attempt}/{}.json",
                self.object.blake3_digest
            ))
        } else {
            Ok(format!("{prefix}/{}.json", self.object.blake3_digest))
        }
    }

    pub(crate) fn cleanup_owner(&self) -> Result<Option<super::CarrierObjectOwner>, AppError> {
        if self.response.is_some() {
            return self.response_cleanup();
        }
        let Some(attempt) = self.cleanup_attempt else {
            return Ok(None);
        };
        self.location()?;
        let mut key =
            crate::gateway_body::request_spool::request_body_staging_key(&self.staged_locator)
                .ok_or_else(|| AppError::storage("request_source_recovery_identity"))?;
        key.attempt_id = attempt;
        super::CarrierObjectOwner::from_identity(
            key,
            format!("{}/carrier-{attempt}", key.canonical_prefix()),
            self.object.size_bytes,
            self.object.blake3_digest.clone(),
        )
        .map(Some)
    }

    fn response_cleanup(&self) -> Result<Option<super::CarrierObjectOwner>, AppError> {
        use crate::archive_staging::{
            ArchiveStagingKey, ArchiveStagingOwner, ArchiveStagingPurpose,
        };
        let Some(attempt) = self.cleanup_attempt else {
            return Ok(None);
        };
        let backend =
            super::routing::split_staging(&self.staged_locator)?.map(|(identity, _)| identity);
        let key = ArchiveStagingKey::new(
            ArchiveStagingOwner::ProxyRequest(self.request_id),
            ArchiveStagingPurpose::Response,
            attempt,
        )?
        .with_backend_identity(backend)?;
        if self.staged_locator != format!("{}/carrier-{attempt}", key.canonical_prefix()) {
            return Err(AppError::storage("response_source_recovery_identity"));
        }
        super::CarrierObjectOwner::from_identity(
            key,
            self.staged_locator.clone(),
            self.object.size_bytes,
            self.object.blake3_digest.clone(),
        )
        .map(Some)
    }

    pub(super) fn decode(location: &str, bytes: &[u8]) -> Result<Self, AppError> {
        let receipt: Self = serde_json::from_slice(bytes)
            .map_err(|_| AppError::storage("request_source_recovery_receipt_invalid"))?;
        if receipt.location()? != location {
            return Err(AppError::storage("request_source_recovery_identity"));
        }
        Ok(receipt)
    }
}

impl ArchiveStore {
    fn receipt_origin(&self, source: &super::durable_roots::RootBackend) -> String {
        if Arc::ptr_eq(
            &source.store,
            self.legacy_staging.as_ref().unwrap_or(&self.inner),
        ) {
            return "legacy".into();
        }
        let backend = if source.frozen {
            &self.historical_objects
        } else {
            &self.bound_objects
        };
        backend
            .as_ref()
            .expect("bound root source")
            .identity
            .clone()
    }

    pub(crate) async fn acknowledge_source_receipt(
        &self,
        receipt: &SourceReceipt,
    ) -> Result<(), AppError> {
        let location = receipt.location()?;
        let bytes = Bytes::from(
            serde_json::to_vec(receipt)
                .map_err(|_| AppError::internal("request_source_recovery_encode"))?,
        );
        // The common immutable restore validates this owner and its CAS bytes
        // before writing. Read back the exact receipt before releasing credit.
        self.restore_durable_root(&location, bytes).await
    }

    pub(crate) fn source_recovery_scan(
        &self,
    ) -> futures_util::stream::BoxStream<'static, Result<InboxEntry, AppError>> {
        let writer = match self.root_writer() {
            Ok(writer) => writer,
            Err(error) => return stream::once(async move { Err(error) }).boxed(),
        };
        stream::select_all(self.root_sources().map(|source| {
            let origin = self.receipt_origin(&source);
            let writer = writer.clone();
            source
                .store
                .list(Some(&Path::from(INBOX)))
                .map(move |entry| {
                    let source = source.clone();
                    let origin = origin.clone();
                    let writer = writer.clone();
                    async move {
                        let meta = entry?;
                        let location = meta.location.to_string();
                        let retirement = InboxEntry::marker(&origin, &location, &meta)?;
                        let retired = match writer.get(&retirement).await {
                            Ok(result)
                                if result.meta.size == 0
                                    && InboxEntry::version(&meta).is_none() =>
                            {
                                return Ok(None);
                            }
                            Ok(result) => Some(ArchiveStore::bounded_result(result, 4096).await?),
                            Err(object_store::Error::NotFound { .. }) => None,
                            Err(error) => return Err(AppError::from(error)),
                        };
                        let meta = if meta.version.is_none() {
                            source.store.head(&meta.location).await?
                        } else {
                            meta
                        };
                        let version = InboxEntry::version(&meta);
                        if retired
                            .as_deref()
                            .is_some_and(|id| Some(id) == version.map(str::as_bytes))
                        {
                            return Ok(None);
                        }
                        Ok(Some(InboxEntry {
                            location,
                            source,
                            retirement,
                            writer,
                            origin,
                            version: version.map(str::to_owned),
                        }))
                    }
                })
                .buffer_unordered(4)
                .filter_map(|entry| std::future::ready(entry.transpose()))
                .boxed()
        }))
        .boxed()
    }

    #[cfg(test)]
    pub(crate) async fn source_recovery_keys(&self) -> Result<Vec<String>, AppError> {
        use futures_util::TryStreamExt;
        self.source_recovery_scan()
            .map_ok(|entry| entry.location)
            .try_collect()
            .await
    }

    #[cfg(test)]
    pub(crate) async fn read_source_recovery(&self, key: &str) -> Result<SourceReceipt, AppError> {
        self.source_entry(key).await?.read(self).await
    }

    #[cfg(test)]
    pub(crate) async fn source_entry(&self, key: &str) -> Result<InboxEntry, AppError> {
        let (source, result) = self
            .find_root(
                &super::path::archive_path(key)?,
                object_store::GetOptions {
                    head: true,
                    ..Default::default()
                },
            )
            .await?;
        let origin = self.receipt_origin(&source);
        Ok(InboxEntry {
            retirement: InboxEntry::marker(&origin, key, &result.meta)?,
            origin,
            writer: self.root_writer()?,
            version: InboxEntry::version(&result.meta).map(str::to_owned),
            source,
            location: key.into(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::TryStreamExt;

    #[tokio::test]
    async fn recovery_retires_each_origin_on_the_configured_writer() {
        let old = ArchiveStore::memory_for_test();
        let tenant_id = Uuid::now_v7();
        let request_id = Uuid::now_v7();
        let receipt = SourceReceipt {
            version: 1,
            tenant_id,
            request_id,
            reservation_id: Uuid::now_v7(),
            staged_locator: crate::gateway_body::request_spool::request_body_object_key(
                &request_id.to_string(),
            )
            .unwrap(),
            object: old
                .put_tenant_content(tenant_id, Bytes::from_static(b"source"))
                .await
                .unwrap(),
            cleanup_attempt: None,
            response: None,
        };
        let mut active = ArchiveStore::bound_object_memory_for_test();
        active.inner = old.inner.clone();
        let mut current = receipt.clone();
        current.object = active
            .put_tenant_content(tenant_id, Bytes::from_static(b"source"))
            .await
            .unwrap();
        assert_ne!(current.object.object_locator, receipt.object.object_locator);
        assert_eq!(current.location().unwrap(), receipt.location().unwrap());
        active.acknowledge_source_receipt(&current).await.unwrap();
        assert!(old.source_recovery_keys().await.unwrap().is_empty());
        old.acknowledge_source_receipt(&receipt).await.unwrap();
        let split = super::super::cutover::split_for_test(&old, active.clone());
        let entries: Vec<_> = split.source_recovery_scan().try_collect().await.unwrap();
        assert_eq!(entries.len(), 2);
        let frozen = entries.into_iter().find(|e| e.source.frozen).unwrap();
        let bare =
            crate::gateway_body::request_spool::request_body_staging_key(&receipt.staged_locator)
                .unwrap();
        let cache = bare
            .with_backend_identity(Some(&split.staging_objects.as_ref().unwrap().identity))
            .unwrap();
        assert!(frozen.carrier_held(&split, cache).unwrap());
        assert!(frozen.carrier_held(&split, bare).unwrap());
        assert!(frozen.carrier_held(&active, cache).is_err());
        let live = split
            .source_entry(&current.location().unwrap())
            .await
            .unwrap();
        assert!(live.carrier_held(&split, bare).unwrap());
        assert!(!live.carrier_held(&split, cache).unwrap());
        let mut rotated = active.clone();
        rotated.historical_objects = rotated.bound_objects.take();
        let historical = bare
            .with_backend_identity(Some(&rotated.historical_objects.as_ref().unwrap().identity))
            .unwrap();
        assert!(live.carrier_held(&rotated, historical).unwrap());
        assert!(!live.carrier_held(&active, bare).unwrap());
        assert_eq!(frozen.read(&split).await.unwrap(), receipt);
        let marker = frozen.retirement.clone();
        let meta = old
            .inner
            .head(&Path::from(frozen.location.as_str()))
            .await
            .unwrap();
        assert_ne!(
            marker,
            InboxEntry::marker(&live.origin, &frozen.location, &meta).unwrap()
        );
        let legacy = active
            .source_recovery_scan()
            .try_collect::<Vec<_>>()
            .await
            .unwrap()
            .into_iter()
            .find(|e| Arc::ptr_eq(&e.source.store, &old.inner))
            .unwrap();
        assert!(!legacy.source.frozen);
        assert_eq!(legacy.retirement, marker);
        frozen.retire(&receipt).await.unwrap();
        assert_eq!(split.source_recovery_keys().await.unwrap().len(), 1);
        assert!(split.root_writer().unwrap().head(&marker).await.is_ok());
        assert_eq!(legacy.read(&active).await.unwrap(), receipt);
        legacy.retire(&receipt).await.unwrap();
        assert!(matches!(
            old.inner.head(&marker).await,
            Err(object_store::Error::NotFound { .. })
        ));
        assert_eq!(old.source_recovery_keys().await.unwrap().len(), 1);
        assert_eq!(active.source_recovery_keys().await.unwrap().len(), 1);
        let entry = active
            .source_recovery_scan()
            .try_next()
            .await
            .unwrap()
            .unwrap();
        assert_eq!(entry.read(&active).await.unwrap(), current);
        assert!(entry.retire(&receipt).await.is_err());
        active
            .source_recovery_scan()
            .try_next()
            .await
            .unwrap()
            .unwrap()
            .retire(&current)
            .await
            .unwrap();
        assert!(active.source_recovery_keys().await.unwrap().is_empty());

        // Simulate replacement between the last verified GET and committing
        // retirement. This memory store assigns a new ETag to identical bytes;
        // an unversioned S3 store need not do so.
        let key = current.location().unwrap();
        let writer = active.root_writer().unwrap();
        let bytes = Bytes::from(serde_json::to_vec(&current).unwrap());
        writer
            .put(&Path::from(key.as_str()), bytes.clone().into())
            .await
            .unwrap();
        let stale = active.source_entry(&key).await.unwrap();
        let late = active.source_entry(&key).await.unwrap();
        let verified = stale.read(&active).await.unwrap();
        assert_eq!(late.read_version().await.unwrap(), verified);
        writer
            .put(&Path::from(key.as_str()), bytes.into())
            .await
            .unwrap();
        late.commit_retirement().await.unwrap();
        assert!(stale.retire(&verified).await.is_err());
        assert_eq!(
            active.source_recovery_keys().await.unwrap(),
            vec![key.clone()]
        );
        assert_eq!(active.read_source_recovery(&key).await.unwrap(), current);
    }

    #[tokio::test]
    async fn conflicting_root_survives_independently_and_cannot_ack_the_wrong_bytes() {
        let store = ArchiveStore::memory_for_test();
        let tenant_id = Uuid::now_v7();
        let request_id = Uuid::now_v7();
        let first = store
            .put_tenant_content(tenant_id, Bytes::from_static(b"canonical"))
            .await
            .unwrap();
        store
            .publish_raw_capture(tenant_id, request_id, "request", &first)
            .await
            .unwrap();
        let exact = store
            .put_tenant_content(tenant_id, Bytes::from_static(b"other original"))
            .await
            .unwrap();
        let receipt = SourceReceipt {
            version: 1,
            tenant_id,
            request_id,
            reservation_id: Uuid::now_v7(),
            staged_locator: crate::gateway_body::request_spool::request_body_object_key(
                &request_id.to_string(),
            )
            .unwrap(),
            object: exact.clone(),
            cleanup_attempt: None,
            response: None,
        };
        store.acknowledge_source_receipt(&receipt).await.unwrap();
        store.acknowledge_source_receipt(&receipt).await.unwrap();
        let key = receipt.location().unwrap();
        assert!(
            store
                .durable_roots()
                .try_collect::<Vec<_>>()
                .await
                .unwrap()
                .contains(&key)
        );
        assert!(store.delete(&key).await.is_err());
        assert_eq!(
            store
                .raw_capture_reference(tenant_id, request_id, "request")
                .await
                .unwrap(),
            Some(first)
        );
        let read =
            SourceReceipt::decode(&key, &store.get_bounded(&key, 4096).await.unwrap()).unwrap();
        assert_eq!(
            store
                .get_tenant_content(tenant_id, &read.object, 1024)
                .await
                .unwrap(),
            Bytes::from_static(b"other original")
        );
        let mut invalid = receipt;
        invalid.object.size_bytes += 1;
        assert!(store.acknowledge_source_receipt(&invalid).await.is_err());
    }
}
