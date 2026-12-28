//! Durable ownership for disposable carrier objects. Active receipts are not GC
//! permission; only the final carrier owner may publish a release intent.
use bytes::{Bytes, BytesMut};
use futures_util::StreamExt;
use object_store::{ObjectStore, ObjectStoreExt, PutMode, PutOptions, PutPayload, path::Path};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

use super::{ArchiveStore, path::archive_path};
use crate::{archive_staging::ArchiveStagingKey, error::AppError};

const OWNERS: &str = "carrier-owners/v1";
const RELEASES: &str = "carrier-releases/v1";
const MAX_METADATA_BYTES: usize = 4096;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct CarrierObjectOwner {
    version: u8,
    owner_kind: String,
    owner_id: String,
    purpose: String,
    attempt_id: String,
    backend_identity: Option<String>,
    object_locator: String,
    byte_len: u64,
    blake3_digest: String,
}

impl CarrierObjectOwner {
    pub(crate) fn new(
        key: ArchiveStagingKey,
        locator: String,
        bytes: &Bytes,
    ) -> Result<Self, AppError> {
        Self::from_identity(
            key,
            locator,
            bytes.len() as u64,
            blake3::hash(bytes).to_hex().to_string(),
        )
    }

    /// Records exact expected identity before a streamed writer starts. This
    /// declaration does not acknowledge completion or authorize source release.
    pub(crate) fn from_identity(
        key: ArchiveStagingKey,
        locator: String,
        size_bytes: u64,
        digest: String,
    ) -> Result<Self, AppError> {
        crate::archive_staging::validate_bound_locator(key, &locator)?;
        let value = Self {
            version: 1,
            owner_kind: key.owner.kind().into(),
            owner_id: key.owner.id().to_string(),
            purpose: key.purpose.as_str().into(),
            attempt_id: key.attempt_id.to_string(),
            backend_identity: key.backend_identity_text(),
            object_locator: locator,
            byte_len: size_bytes,
            blake3_digest: digest,
        };
        value.key()?;
        Ok(value)
    }

    pub(crate) fn key(&self) -> Result<ArchiveStagingKey, AppError> {
        if self.version != 1
            || self.blake3_digest.len() != 64
            || blake3::Hash::from_hex(&self.blake3_digest).is_err()
        {
            return Err(invalid());
        }
        let key = ArchiveStagingKey::from_database(
            &self.owner_kind,
            &self.owner_id,
            &self.purpose,
            &self.attempt_id,
        )?
        .with_backend_identity(self.backend_identity.as_deref())?;
        if !Self::is_exact_carrier_locator(key, &self.object_locator) {
            return Err(invalid());
        }
        crate::archive_staging::validate_bound_locator(key, &self.object_locator)?;
        Ok(key)
    }

    /// Both the carrier release capability and historical binding use this
    /// same physical discriminator. A carrier-owned object is never an
    /// authoritative old staging candidate for historical replacement.
    pub(crate) fn is_exact_carrier_locator(key: ArchiveStagingKey, locator: &str) -> bool {
        let prefix = format!("{}/carrier-", key.canonical_prefix());
        locator.strip_prefix(&prefix).is_some_and(|suffix| {
            uuid::Uuid::parse_str(suffix).is_ok_and(|id| id.to_string() == suffix)
        })
    }

    fn path(&self, prefix: &str) -> Result<Path, AppError> {
        let encoded = serde_json::to_vec(self).map_err(|_| invalid())?;
        archive_path(&format!(
            "{prefix}/{}.json",
            blake3::hash(&encoded).to_hex()
        ))
    }
}

fn invalid() -> AppError {
    AppError::storage("carrier_ownership_invalid")
}

async fn read_metadata(
    store: &Arc<dyn ObjectStore>,
    path: &Path,
) -> Result<Option<Bytes>, AppError> {
    let result = match store.get(path).await {
        Ok(result) => result,
        Err(object_store::Error::NotFound { .. }) => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    if result.meta.size > MAX_METADATA_BYTES as u64 {
        return Err(invalid());
    }
    let mut stream = result.into_stream();
    let mut output = BytesMut::new();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk?;
        if chunk.len() > MAX_METADATA_BYTES.saturating_sub(output.len()) {
            return Err(invalid());
        }
        output.extend_from_slice(&chunk);
    }
    Ok(Some(output.freeze()))
}

async fn remove_marker(store: &Arc<dyn ObjectStore>, path: &Path) -> Result<(), AppError> {
    match store.delete(path).await {
        Ok(_) | Err(object_store::Error::NotFound { .. }) => Ok(()),
        Err(error) => Err(error.into()),
    }
}

async fn immutable_metadata(
    store: &Arc<dyn ObjectStore>,
    path: &Path,
    bytes: Bytes,
) -> Result<(), AppError> {
    match store
        .put_opts(
            path,
            PutPayload::from_bytes(bytes.clone()),
            PutOptions {
                mode: PutMode::Create,
                ..Default::default()
            },
        )
        .await
    {
        Ok(_) | Err(object_store::Error::AlreadyExists { .. }) => {}
        Err(error) => return Err(AppError::from(error).storage_phase("owner_receipt_put")),
    }
    if read_metadata(store, path)
        .await
        .map_err(|error| error.storage_phase("owner_receipt_get"))?
        != Some(bytes)
    {
        return Err(invalid());
    }
    Ok(())
}

impl ArchiveStore {
    /// Must be confirmed before starting any body upload. An unknown receipt
    /// write cannot authorize upload or release the sole RAM source.
    pub(crate) async fn begin_carrier_object(
        &self,
        owner: &CarrierObjectOwner,
    ) -> Result<(), AppError> {
        let key = owner.key()?;
        let (store, _) = self.resolve(&key.canonical_prefix())?;
        let bytes = serde_json::to_vec(owner).map_err(|_| invalid())?;
        immutable_metadata(store, &owner.path(OWNERS)?, Bytes::from(bytes)).await
    }

    /// Persist retryable cleanup responsibility before the first deletion.
    /// Called only after the last source/reader/publisher Arc has gone away.
    pub(crate) async fn release_carrier_object(
        &self,
        owner: &CarrierObjectOwner,
    ) -> Result<(), AppError> {
        let key = owner.key()?;
        let store = if owner.backend_identity.is_none() {
            &self.inner
        } else {
            self.resolve(&key.canonical_prefix())?.0
        };
        immutable_metadata(
            store,
            &owner.path(RELEASES)?,
            Bytes::from(serde_json::to_vec(owner).map_err(|_| invalid())?),
        )
        .await?;
        self.finish_carrier_release(store, owner).await
    }

    async fn finish_carrier_release(
        &self,
        release_store: &Arc<dyn ObjectStore>,
        owner: &CarrierObjectOwner,
    ) -> Result<(), AppError> {
        let key = owner.key()?;
        let deletion = self
            .delete_archive_staging_object(key, &owner.object_locator)
            .await;
        let (store, object_path) = self.resolve_staging_cleanup(&owner.object_locator)?;
        match store.head(&object_path).await {
            Err(object_store::Error::NotFound { .. }) => {}
            Ok(_) => {
                return Err(deletion
                    .err()
                    .unwrap_or_else(|| AppError::storage("carrier_cleanup_not_confirmed")));
            }
            Err(error) => return Err(error.into()),
        }
        // A missing owner is valid after an interrupted previous cleanup. The
        // release itself contains the complete immutable identity for recovery.
        let owner_path = owner.path(OWNERS)?;
        if let Some(bytes) = read_metadata(store, &owner_path).await? {
            if bytes.as_ref() != serde_json::to_vec(owner).map_err(|_| invalid())?.as_slice() {
                return Err(invalid());
            }
            remove_marker(store, &owner_path).await?;
        }
        remove_marker(release_store, &owner.path(RELEASES)?).await
    }

    /// The existing reaper resumes released objects without depending on RAM
    /// Drop tasks. Active receipts remain protected pending real release proof.
    pub(crate) async fn reap_released_carrier_objects(
        &self,
        database: Option<&crate::db::Database>,
    ) -> Result<u64, AppError> {
        let prefix = archive_path(RELEASES)?;
        let mut stores = vec![(
            self.legacy_staging
                .clone()
                .unwrap_or_else(|| self.inner.clone()),
            None,
        )];
        if self.legacy_staging.is_some() {
            let durable = self.bound_objects.as_ref().ok_or_else(invalid)?;
            stores.push((super::cutover::primary(durable.store.clone()), None));
        }
        for backend in self.bound_objects.iter().chain(self.staging_writer()) {
            stores.push((backend.store.clone(), Some(backend.identity.clone())));
        }
        let mut cleaned = 0;
        for (store, identity) in stores {
            // A release on either primary can still name a bare legacy body.
            // Keep both the intent and its owner until retirement is enabled.
            if identity.is_none() && self.legacy_staging_frozen() {
                continue;
            }
            let mut listed = store.list(Some(&prefix));
            while let Some(item) = listed.next().await {
                let release = async {
                    let meta = item?;
                    // The original releaser may finish between LIST and GET.
                    let Some(bytes) = read_metadata(&store, &meta.location).await? else {
                        return Ok(false);
                    };
                    let owner: CarrierObjectOwner =
                        serde_json::from_slice(&bytes).map_err(|_| invalid())?;
                    let key = owner.key()?;
                    if owner.backend_identity != identity || owner.path(RELEASES)? != meta.location
                    {
                        return Err(invalid());
                    }
                    if let Some(database) = database
                        && database.historical_staging_retirement_held(key).await?
                    {
                        return Ok(false);
                    }
                    self.finish_carrier_release(&store, &owner).await?;
                    Ok(true)
                };
                match release.await {
                    Ok(done) => cleaned += u64::from(done),
                    Err(error) => tracing::warn!(
                        stage = "carrier_cleanup",
                        error_category = error.diagnostic_category(),
                        "durable carrier cleanup deferred"
                    ),
                }
            }
        }
        Ok(cleaned)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::archive_staging::{ArchiveStagingOwner, ArchiveStagingPurpose};

    #[tokio::test]
    async fn cleanup_tolerates_a_marker_removed_after_listing() {
        let archive = super::super::tests::memory_store();
        let path = archive_path(&format!("{RELEASES}/listed")).unwrap();
        let bytes = Bytes::from_static(b"marker");
        immutable_metadata(&archive.inner, &path, bytes.clone())
            .await
            .unwrap();
        assert_eq!(
            read_metadata(&archive.inner, &path).await.unwrap(),
            Some(bytes)
        );
        remove_marker(&archive.inner, &path).await.unwrap();
        assert_eq!(read_metadata(&archive.inner, &path).await.unwrap(), None);
        remove_marker(&archive.inner, &path).await.unwrap();
    }

    #[tokio::test]
    async fn active_owner_is_retained_and_durable_release_resumes_exact_cleanup() {
        let archive = super::super::tests::memory_store();
        let key = ArchiveStagingKey::new(
            ArchiveStagingOwner::ProxyRequest(uuid::Uuid::now_v7()),
            ArchiveStagingPurpose::Request,
            uuid::Uuid::now_v7(),
        )
        .unwrap();
        let locator = format!(
            "{}/carrier-{}",
            key.canonical_prefix(),
            uuid::Uuid::now_v7()
        );
        let bytes = Bytes::from_static(b"only temporary source");
        let owner = CarrierObjectOwner::new(key, locator.clone(), &bytes).unwrap();
        archive.begin_carrier_object(&owner).await.unwrap();
        archive.put(&locator, bytes.clone()).await.unwrap();
        let neighbor = format!(
            "{}/carrier-{}",
            key.canonical_prefix(),
            uuid::Uuid::now_v7()
        );
        archive.put(&neighbor, bytes.clone()).await.unwrap();
        assert_eq!(
            archive.reap_released_carrier_objects(None).await.unwrap(),
            0
        );
        assert_eq!(archive.get(&locator).await.unwrap(), bytes);
        // Model a crash after release intent, before body deletion. A fresh
        // pass recovers from remote metadata without the original RAM owner.
        // Unreadable earlier receipts must not starve the valid release.
        for i in 0..5 {
            archive
                .put(&format!("{RELEASES}/-bad-{i}"), Bytes::from_static(b"bad"))
                .await
                .unwrap();
        }
        immutable_metadata(
            &archive.inner,
            &owner.path(RELEASES).unwrap(),
            Bytes::from(serde_json::to_vec(&owner).unwrap()),
        )
        .await
        .unwrap();
        let frozen = super::super::cutover::split_memory(&archive);
        assert!(frozen.release_carrier_object(&owner).await.is_err());
        assert_eq!(frozen.reap_released_carrier_objects(None).await.unwrap(), 0);
        assert_eq!(frozen.get(&locator).await.unwrap(), bytes);
        for prefix in [OWNERS, RELEASES] {
            let path = owner.path(prefix).unwrap();
            archive.inner.head(&path).await.unwrap();
        }
        assert_eq!(
            archive
                .clone()
                .reap_released_carrier_objects(None)
                .await
                .unwrap(),
            1
        );
        assert!(
            archive
                .inner
                .head(&archive_path(&locator).unwrap())
                .await
                .is_err()
        );
        assert_eq!(archive.get(&neighbor).await.unwrap(), bytes);
        assert_eq!(
            archive.reap_released_carrier_objects(None).await.unwrap(),
            0
        );
    }
}
