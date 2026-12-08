use bytes::{Bytes, BytesMut};
use futures_util::StreamExt;
use object_store::{ObjectStoreExt, PutPayload};

use super::{
    ArchiveStore,
    path::{archive_path, content_location, is_any_v1_cas_location, is_durable_root_location},
};
use crate::error::AppError;

const DEFAULT_ARCHIVE_READ_LIMIT: usize = 16 * 1024 * 1024;

impl ArchiveStore {
    pub(crate) async fn source_object_exists(&self, location: &str) -> Result<bool, AppError> {
        let (store, path) = self.resolve_read(location)?;
        match store.head(&path).await {
            Ok(_) => Ok(true),
            Err(object_store::Error::NotFound { .. }) => Ok(false),
            Err(error) => Err(error.into()),
        }
    }

    pub async fn put(&self, location: &str, data: Bytes) -> Result<(), AppError> {
        self.put_payload(location, PutPayload::from_bytes(data))
            .await
    }

    pub(crate) async fn put_payload(
        &self,
        location: &str,
        payload: PutPayload,
    ) -> Result<(), AppError> {
        if location.starts_with(super::routing::LEGACY_QUALIFIED_CAS_PREFIX) {
            return Err(AppError::storage(
                "archive_qualified_location_requires_immutable_cas",
            ));
        }
        if is_any_v1_cas_location(location) || is_durable_root_location(location) {
            return Err(AppError::BadRequest(
                "archive CAS objects are immutable".into(),
            ));
        }
        let (store, path) = self.resolve(location)?;
        let mut observation = self.write_context(location).start(
            super::write_observation::Operation::Put,
            Some(payload.content_length() as u64),
        );
        let result = store.put(&path, payload).await;
        observation.result(&result);
        result?;
        Ok(())
    }

    pub async fn put_content(&self, data: Bytes) -> Result<String, AppError> {
        let location = content_location(blake3::hash(&data).to_hex().as_str());
        self.put(&location, data).await?;
        Ok(location)
    }

    pub async fn delete(&self, location: &str) -> Result<(), AppError> {
        if location.starts_with(super::routing::LEGACY_QUALIFIED_CAS_PREFIX)
            || location.starts_with(super::routing::LEGACY_STAGING_PREFIX)
        {
            return Err(AppError::storage(
                "archive_typed_objects_require_cleanup_capability",
            ));
        }
        if is_any_v1_cas_location(location) || is_durable_root_location(location) {
            return Err(AppError::BadRequest(
                "archive CAS objects are immutable".into(),
            ));
        }
        self.inner.delete(&archive_path(location)?).await?;
        Ok(())
    }

    pub async fn get_bounded(&self, location: &str, maximum: usize) -> Result<Bytes, AppError> {
        if location.ends_with(super::compressed::SUFFIX) {
            let download = self.open_stream(location, None).await?;
            if download.object_size > maximum as u64 {
                return Err(AppError::storage("local_storage_failed"));
            }
            let mut body = BytesMut::with_capacity(download.object_size as usize);
            let mut stream = download.stream;
            while let Some(chunk) = stream.next().await {
                let chunk =
                    chunk.map_err(|_| AppError::storage("archive_compressed_read_failed"))?;
                if body.len().saturating_add(chunk.len()) > maximum {
                    return Err(AppError::storage("local_storage_failed"));
                }
                body.extend_from_slice(&chunk);
            }
            return Ok(body.freeze());
        }
        let (store, path) = self.resolve_read(location)?;
        let metadata = store.head(&path).await?;
        if metadata.size > maximum as u64 {
            return Err(AppError::storage("archive_object_exceeds_byte_read_limit"));
        }

        let initial_capacity = usize::try_from(metadata.size)
            .map_err(|_| AppError::storage("archive_object_size_exceeds_this_platform"))?;
        let mut body = BytesMut::with_capacity(initial_capacity);
        let mut stream = store.get(&path).await?.into_stream();
        while let Some(chunk) = stream.next().await {
            let chunk = chunk?;
            if body.len().saturating_add(chunk.len()) > maximum {
                return Err(AppError::storage("archive_object_exceeds_byte_read_limit"));
            }
            body.extend_from_slice(&chunk);
        }
        Ok(body.freeze())
    }

    pub async fn get(&self, location: &str) -> Result<Bytes, AppError> {
        self.get_bounded(location, DEFAULT_ARCHIVE_READ_LIMIT).await
    }

    pub async fn head_size(&self, location: &str) -> Result<u64, AppError> {
        if location.ends_with(super::compressed::SUFFIX) {
            return self.compressed_size(location).await;
        }
        let (store, path) = self.resolve_read(location)?;
        Ok(store.head(&path).await?.size)
    }
}
