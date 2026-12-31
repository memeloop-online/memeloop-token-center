use bytes::Bytes;
use futures_util::StreamExt;
use object_store::{ObjectStoreExt, PutMode, PutOptions, PutPayload};
use uuid::Uuid;

use super::{ArchiveStore, StagedArchiveObject, compressed, path};
use crate::error::AppError;

enum StreamTarget {
    Staging,
    Cas(Option<std::sync::Arc<dyn Send + Sync>>),
}

#[derive(Clone, Debug, Eq, PartialEq, Hash, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CasArchiveObject {
    pub object_locator: String,
    pub blake3_digest: String,
    pub size_bytes: u64,
}

impl CasArchiveObject {
    pub(crate) fn validate_tenant(&self, tenant_id: Uuid) -> Result<(), AppError> {
        let compressed = self.object_locator.ends_with(super::compressed::SUFFIX);
        if path::tenant_cas_location(tenant_id, &self.blake3_digest, compressed)?
            != super::routing::split(&self.object_locator)?
                .map(|(_, key)| key)
                .unwrap_or(&self.object_locator)
        {
            return Err(AppError::storage("archive_cas_reference_invalid"));
        }
        Ok(())
    }
}

impl ArchiveStore {
    pub(crate) async fn verify_or_restore_atom(
        &self,
        tenant: Uuid,
        object: &CasArchiveObject,
        source: &mut String,
    ) -> Result<(), AppError> {
        let error = match self.verify_tenant_content(tenant, object).await {
            Err(error @ AppError::Storage { facts, .. }) if facts.kind == Some("not_found") => {
                error
            }
            result => return result,
        };
        let current = self.new_cas_locator(path::tenant_cas_location(
            tenant,
            &object.blake3_digest,
            false,
        )?)?;
        if current != object.object_locator
            || source.len() as u64 != object.size_bytes
            || blake3::hash(source.as_bytes()).to_hex().as_str() != object.blake3_digest
        {
            return Err(error);
        }
        self.create_cas_payload(
            &current,
            PutPayload::from_bytes(Bytes::from(std::mem::take(source))),
        )
        .await?;
        self.verify_tenant_content(tenant, object).await
    }

    pub async fn put_tenant_content(
        &self,
        tenant_id: Uuid,
        data: Bytes,
    ) -> Result<CasArchiveObject, AppError> {
        let blake3_digest = blake3::hash(&data).to_hex().to_string();
        let size_bytes = data.len() as u64;
        let object_locator =
            self.new_cas_locator(path::tenant_cas_location(tenant_id, &blake3_digest, false)?)?;
        self.create_cas_payload(&object_locator, PutPayload::from_bytes(data))
            .await?;
        self.verify_exact_object(&object_locator, size_bytes, &blake3_digest)
            .await?;
        Ok(CasArchiveObject {
            object_locator,
            blake3_digest,
            size_bytes,
        })
    }

    /// Raw response placement follows the authenticated attempt, which may
    /// select a different backend than the default tenant CAS.
    pub(crate) async fn put_resident_response(
        &self,
        tenant: Uuid,
        expected: &StagedArchiveObject,
        segments: &[Bytes],
    ) -> Result<CasArchiveObject, AppError> {
        let object = self.staged_cas_reference(tenant, expected)?;
        let mut hash = blake3::Hasher::new();
        for segment in segments {
            hash.update(segment);
        }
        let payload: PutPayload = segments.iter().cloned().collect();
        if payload.content_length() as u64 != object.size_bytes
            || hash.finalize().to_hex().as_str() != object.blake3_digest
            || object.object_locator.ends_with(compressed::SUFFIX)
        {
            return Err(AppError::storage(
                "response_carrier_stage_identity_mismatch",
            ));
        }
        self.create_cas_payload(&object.object_locator, payload)
            .await?;
        self.verify_tenant_content(tenant, &object).await?;
        Ok(object)
    }

    /// Single-frame semantic bodies use the same immutable key and wire format
    /// as staged publication. Only a definitive miss permits a conditional PUT.
    pub(super) async fn publish_small_atom(
        &self,
        tenant: Uuid,
        plain: Bytes,
    ) -> Result<CasArchiveObject, AppError> {
        let mut hash = blake3::Hasher::new();
        hash.update(&plain);
        let digest = hash.finalize();
        let blake3_digest = digest.to_hex().to_string();
        let size_bytes = plain.len() as u64;
        let object_locator =
            self.new_cas_locator(path::tenant_cas_location(tenant, &blake3_digest, true)?)?;
        let (store, key) = self.resolve(&object_locator)?;
        let result = match store.get(&key).await {
            Ok(result) => result,
            Err(object_store::Error::NotFound { .. }) => {
                let payload = [
                    Bytes::from_static(compressed::MAGIC),
                    compressed::frame(&plain)?,
                    compressed::footer(size_bytes, &hash),
                ]
                .into_iter()
                .collect();
                self.create_cas_payload(&object_locator, payload).await?;
                // Also covers a concurrent winner. Never trust AlreadyExists.
                store.get(&key).await?
            }
            Err(error) => return Err(error.into()),
        };
        Self::verify_compressed_candidate(result, size_bytes, digest).await?;
        Ok(CasArchiveObject {
            object_locator,
            blake3_digest,
            size_bytes,
        })
    }

    async fn create_cas_payload(&self, locator: &str, payload: PutPayload) -> Result<(), AppError> {
        let (store, key) = self.resolve(locator)?;
        let mut observation = self.write_context(locator).start(
            super::write_observation::Operation::Put,
            Some(payload.content_length() as u64),
        );
        let result = store
            .put_opts(
                &key,
                payload,
                PutOptions {
                    mode: PutMode::Create,
                    ..Default::default()
                },
            )
            .await;
        observation.result(&result);
        match result {
            Ok(_) | Err(object_store::Error::AlreadyExists { .. }) => Ok(()),
            Err(error) => Err(error.into()),
        }
    }

    pub async fn get_tenant_content(
        &self,
        tenant_id: Uuid,
        object: &CasArchiveObject,
        maximum: usize,
    ) -> Result<Bytes, AppError> {
        object.validate_tenant(tenant_id)?;
        if object.size_bytes > maximum as u64 {
            return Err(AppError::storage("archive_cas_reference_invalid"));
        }
        let data = self.get_bounded(&object.object_locator, maximum).await?;
        if data.len() as u64 != object.size_bytes
            || blake3::hash(&data).to_hex().as_str() != object.blake3_digest
        {
            return Err(AppError::storage("archive_cas_object_integrity_failure"));
        }
        Ok(data)
    }

    pub async fn verify_tenant_content(
        &self,
        tenant_id: Uuid,
        object: &CasArchiveObject,
    ) -> Result<(), AppError> {
        object.validate_tenant(tenant_id)?;
        self.verify_exact_object(
            &object.object_locator,
            object.size_bytes,
            &object.blake3_digest,
        )
        .await
    }

    /// Publishes one completed text staging object into tenant-local immutable
    /// CAS. The source remains in staging until the relational locator and the
    /// exact staging cleanup transition commit together.
    pub async fn promote_staged_text_to_cas(
        &self,
        tenant_id: Uuid,
        staged: &StagedArchiveObject,
    ) -> Result<CasArchiveObject, AppError> {
        let object = self.staged_cas_reference(tenant_id, staged)?;
        let locator = &object.object_locator;
        let (source_store, source) = self.resolve_read(&staged.object_locator)?;
        let (store, destination) = self.resolve(locator)?;
        if std::sync::Arc::ptr_eq(source_store, store) {
            self.verify_exact_object(
                &staged.object_locator,
                staged.size_bytes,
                &staged.blake3_digest,
            )
            .await?;
            let mut observation = self
                .write_context(locator)
                .start(super::write_observation::Operation::Copy, None);
            let result = store.copy_if_not_exists(&source, &destination).await;
            observation.result(&result);
            match result {
                Ok(()) | Err(object_store::Error::AlreadyExists { .. }) => {}
                Err(error) => return Err(error.into()),
            }
        } else if (1..=compressed::BLOCK as u64).contains(&staged.size_bytes) {
            let data = self
                .get_bounded(&staged.object_locator, compressed::BLOCK)
                .await?;
            if !staged.object_locator.ends_with(compressed::SUFFIX) {
                return self.put_resident_response(tenant_id, staged, &[data]).await;
            }
            if data.len() as u64 != staged.size_bytes
                || blake3::hash(&data).to_hex().as_str() != staged.blake3_digest
            {
                return Err(AppError::storage("archive_cas_object_integrity_failure"));
            }
            return self.publish_small_atom(tenant_id, data).await;
        } else {
            // No completed intermediate key. Validate before conditional completion.
            self.stream_verified(staged, locator, StreamTarget::Cas(None))
                .await?
                .finish_multipart(true)
                .await?;
        }

        self.verify_exact_object(locator, staged.size_bytes, &staged.blake3_digest)
            .await?;
        Ok(object)
    }

    /// A carrier's raw scratch locator is also its exact cleanup capability.
    /// Transcode only the immutable destination, even on the same backend.
    pub(crate) async fn promote_compressed_response(
        &self,
        tenant: Uuid,
        staged: &StagedArchiveObject,
        workspace: std::sync::Arc<dyn Send + Sync>,
    ) -> Result<CasArchiveObject, AppError> {
        let object = self.staged_cas_reference_with_compression(tenant, staged, true)?;
        self.stream_verified(
            staged,
            &object.object_locator,
            StreamTarget::Cas(Some(workspace)),
        )
        .await?
        .finish_multipart(true)
        .await?;
        self.verify_tenant_content(tenant, &object).await?;
        Ok(object)
    }

    pub(super) fn archive_source_needs_restaging(&self, source: &str) -> Result<bool, AppError> {
        if self.legacy_staging.is_some() || self.is_cache_staging(source)? {
            return Ok(false);
        }
        let Some(identity) = self.cas_backend_identity()? else {
            return Ok(false);
        };
        let (source, _) = self.resolve_read(source)?;
        Ok(!std::sync::Arc::ptr_eq(
            source,
            &self.bound_backend(identity)?.store,
        ))
    }

    /// Archiving uses an exact source locator and a fresh typed target.
    /// Reading to EOF also validates the source's framing when compressed.
    pub(super) async fn restage_archive_source(
        &self,
        source: &StagedArchiveObject,
        target: &str,
    ) -> Result<StagedArchiveObject, AppError> {
        self.stream_verified(source, target, StreamTarget::Staging)
            .await?
            .finish_staged()
            .await
    }

    async fn stream_verified(
        &self,
        source: &StagedArchiveObject,
        target: &str,
        destination: StreamTarget,
    ) -> Result<super::ArchiveWriter, AppError> {
        let integrity = || AppError::storage("archive_cas_object_integrity_failure");
        let (store, path) = self.resolve_read(&source.object_locator)?;
        let before = store.head(&path).await?;
        if before.e_tag.is_none() && before.version.is_none() {
            return Err(integrity());
        }
        let download = self.open_stream(&source.object_locator, None).await?;
        if download.object_size != source.size_bytes {
            return Err(integrity());
        }
        let mut writer = match destination {
            StreamTarget::Cas(workspace) => {
                let mut writer = self.begin_writer(target, true).await?;
                if let Some(workspace) = workspace {
                    writer.retain_workspace(workspace);
                }
                if target.ends_with(compressed::SUFFIX) {
                    writer.with_compression().await?
                } else {
                    writer
                }
            }
            StreamTarget::Staging if source.object_locator.ends_with(compressed::SUFFIX) => {
                self.start_compressed_writer(target).await?
            }
            StreamTarget::Staging => self.start_writer(target).await?,
        };
        let mut stream = download.stream;
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.map_err(|_| integrity())?;
            if chunk.len() as u64 > source.size_bytes.saturating_sub(writer.size_bytes) {
                return Err(integrity());
            }
            writer.write(chunk).await?;
        }
        if writer.size_bytes != source.size_bytes
            || writer.hasher.finalize().to_hex().as_str() != source.blake3_digest
        {
            return Err(integrity());
        }
        let after = store.head(&path).await?;
        if before.e_tag != after.e_tag
            || before.version != after.version
            || before.size != after.size
            || before.last_modified != after.last_modified
        {
            return Err(integrity());
        }
        Ok(writer)
    }

    /// Expected destination only: callers must verify contents before handoff.
    pub(crate) fn staged_cas_reference(
        &self,
        tenant_id: Uuid,
        staged: &StagedArchiveObject,
    ) -> Result<CasArchiveObject, AppError> {
        self.staged_cas_reference_with_compression(tenant_id, staged, false)
    }

    pub(crate) fn staged_cas_reference_with_compression(
        &self,
        tenant_id: Uuid,
        staged: &StagedArchiveObject,
        compress: bool,
    ) -> Result<CasArchiveObject, AppError> {
        if super::routing::split(&staged.object_locator)?.is_some() {
            return Err(AppError::storage("archive_staging_backend_mismatch"));
        }
        let compressed = compress || staged.object_locator.ends_with(super::compressed::SUFFIX);
        let key = path::tenant_cas_location(tenant_id, &staged.blake3_digest, compressed)?;
        let staging = super::routing::split_staging(&staged.object_locator)?;
        let locator =
            if self.legacy_staging.is_some() || self.is_cache_staging(&staged.object_locator)? {
                self.resolve_read(&staged.object_locator)?;
                self.new_cas_locator(key)?
            } else {
                match staging {
                    Some((identity, _)) => format!(
                        "{}{identity}/{key}",
                        super::routing::LEGACY_QUALIFIED_CAS_PREFIX
                    ),
                    None => key,
                }
            };
        Ok(CasArchiveObject {
            object_locator: locator,
            blake3_digest: staged.blake3_digest.clone(),
            size_bytes: staged.size_bytes,
        })
    }

    /// Verify an existing immutable original against the published CAS without
    /// retaining its decoded bytes. Sources lacking a storage version fail closed.
    pub(crate) async fn verified_legacy_source(
        &self,
        locator: &str,
        object: &CasArchiveObject,
    ) -> Result<bool, AppError> {
        let (store, path) = self.resolve_read(locator)?;
        let before = store.head(&path).await?;
        if before.e_tag.is_none() && before.version.is_none() {
            return Ok(false);
        }
        let download = self.open_stream(locator, None).await?;
        let mut stream = download.stream;
        let mut size = 0_u64;
        let mut digest = blake3::Hasher::new();
        while let Some(chunk) = stream.next().await {
            let chunk =
                chunk.map_err(|_| AppError::storage("archive_cas_object_integrity_failure"))?;
            size = size
                .checked_add(chunk.len() as u64)
                .ok_or_else(|| AppError::storage("archive_cas_object_integrity_failure"))?;
            digest.update(&chunk);
        }
        let after = store.head(&path).await?;
        Ok(before.e_tag == after.e_tag
            && before.version == after.version
            && before.size == after.size
            && before.last_modified == after.last_modified
            && size == object.size_bytes
            && digest.finalize().to_hex().as_str() == object.blake3_digest)
    }

    async fn verify_exact_object(
        &self,
        locator: &str,
        expected_size: u64,
        expected_digest: &str,
    ) -> Result<(), AppError> {
        let download = self.open_stream(locator, None).await?;
        if download.object_size != expected_size {
            return Err(AppError::storage("local_storage_failed"));
        }
        let mut stream = download.stream;
        let mut size = 0_u64;
        let mut digest = blake3::Hasher::new();
        while let Some(chunk) = stream.next().await {
            let chunk =
                chunk.map_err(|_| AppError::storage("archive_cas_object_integrity_failure"))?;
            size = size
                .checked_add(
                    u64::try_from(chunk.len())
                        .map_err(|_| AppError::internal("cas_verify_exact_object_1"))?,
                )
                .ok_or_else(|| AppError::storage("archive_cas_object_integrity_failure"))?;
            digest.update(&chunk);
        }
        if size != expected_size || digest.finalize().to_hex().as_str() != expected_digest {
            return Err(AppError::storage("local_storage_failed"));
        }
        Ok(())
    }
}

#[cfg(test)]
#[tokio::test]
async fn compressed_response_checks_source_before_create_and_keeps_raw_cas_readable() {
    let archive = ArchiveStore::memory_for_test();
    let tenant = Uuid::now_v7();
    let key = archive
        .new_response_staging_key(Uuid::now_v7(), None)
        .unwrap();
    let locator = format!("{}/carrier-{}", key.canonical_prefix(), key.attempt_id);
    let bytes = Bytes::from(vec![0xff; 332_767]);
    let mut writer = archive.start_writer(&locator).await.unwrap();
    writer.write(bytes.clone()).await.unwrap();
    let staged = writer.finish_staged().await.unwrap();
    let original = archive
        .promote_staged_text_to_cas(tenant, &staged)
        .await
        .unwrap();
    let workspace = std::sync::Arc::new(());
    let mut wrong = staged.clone();
    wrong.blake3_digest = "0".repeat(64);
    let rejected = archive
        .staged_cas_reference_with_compression(tenant, &wrong, true)
        .unwrap();
    assert!(
        archive
            .promote_compressed_response(tenant, &wrong, workspace.clone())
            .await
            .is_err()
    );
    let (store, path) = archive.resolve_read(&rejected.object_locator).unwrap();
    assert!(matches!(
        store.head(&path).await,
        Err(object_store::Error::NotFound { .. })
    ));

    let expected = archive
        .staged_cas_reference_with_compression(tenant, &staged, true)
        .unwrap();
    for _ in 0..2 {
        let published = archive
            .promote_compressed_response(tenant, &staged, workspace.clone())
            .await
            .unwrap();
        assert_eq!(published, expected);
    }
    let (store, path) = archive.resolve_read(&expected.object_locator).unwrap();
    assert!(store.head(&path).await.unwrap().size < staged.size_bytes);
    for object in [&original, &expected] {
        assert_eq!(
            archive
                .get_tenant_content(tenant, object, bytes.len())
                .await
                .unwrap(),
            bytes
        );
    }
    assert_eq!(
        archive.get_bounded(&locator, bytes.len()).await.unwrap(),
        bytes
    );
}
