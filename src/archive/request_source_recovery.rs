//! Independent owner of an exact request original. A receipt does not claim
//! publication, resolve a conflicting canonical root, or acknowledge SQL.
use super::{ArchiveStore, CasArchiveObject};
use crate::error::AppError;
use bytes::Bytes;
use futures_util::{StreamExt, stream};
use object_store::{ObjectStoreExt, path::Path};
use uuid::Uuid;

pub(super) const INBOX: &str = "request-source-recovery/v1";

pub(crate) struct InboxEntry {
    pub(super) location: String,
    source: super::durable_roots::RootBackend,
}

impl InboxEntry {
    pub(crate) async fn read(&self, archive: &ArchiveStore) -> Result<SourceReceipt, AppError> {
        let path = super::path::archive_path(&self.location)?;
        let bytes =
            ArchiveStore::read_bounded_from(self.source.store.as_ref(), &path, 4096).await?;
        let receipt = SourceReceipt::decode(&self.location, &bytes)?;
        archive
            .verify_tenant_content(receipt.tenant_id, &receipt.object)
            .await?;
        Ok(receipt)
    }

    pub(crate) async fn retire(self, receipt: &SourceReceipt) -> Result<(), AppError> {
        if self.location != receipt.location()? {
            return Err(AppError::storage("request_source_recovery_identity"));
        }
        // Rotation and full cutover make these sources read-only. Never
        // redirect retirement to an active copy with the same logical key.
        if self.source.frozen {
            return Ok(());
        }
        let key = super::path::archive_path(&self.location)?;
        // A digest alone does not identify the CAS backend. Another reaper
        // may already have retired this key before it was published again.
        let result = match self.source.store.get(&key).await {
            Ok(result) => result,
            Err(object_store::Error::NotFound { .. }) => return Ok(()),
            Err(error) => return Err(error.into()),
        };
        let bytes = ArchiveStore::bounded_result(result, 4096).await?;
        if SourceReceipt::decode(&self.location, &bytes)? != *receipt {
            return Err(AppError::storage("request_source_recovery_identity"));
        }
        match self.source.store.delete(&key).await {
            Ok(_) | Err(object_store::Error::NotFound { .. }) => Ok(()),
            Err(error) => Err(error.into()),
        }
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
        stream::select_all(self.root_sources().map(|source| {
            source
                .store
                .list(Some(&Path::from(INBOX)))
                .map(move |entry| {
                    Ok(InboxEntry {
                        location: entry?.location.to_string(),
                        source: source.clone(),
                    })
                })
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
        let (source, _) = self
            .find_root(
                &super::path::archive_path(key)?,
                object_store::GetOptions {
                    head: true,
                    ..Default::default()
                },
            )
            .await?;
        Ok(InboxEntry {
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
    async fn recovery_retires_only_the_listed_writable_copy() {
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
        assert_eq!(frozen.read(&split).await.unwrap(), receipt);
        frozen.retire(&receipt).await.unwrap();
        assert_eq!(active.source_recovery_keys().await.unwrap().len(), 2);
        let entries: Vec<_> = active.source_recovery_scan().try_collect().await.unwrap();
        let legacy = entries
            .into_iter()
            .find(|e| std::sync::Arc::ptr_eq(&e.source.store, &old.inner))
            .unwrap();
        assert_eq!(legacy.read(&active).await.unwrap(), receipt);
        legacy.retire(&receipt).await.unwrap();
        assert!(old.source_recovery_keys().await.unwrap().is_empty());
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
