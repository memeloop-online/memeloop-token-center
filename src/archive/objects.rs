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
        if super::durable_roots::routed_root(location) {
            return match self.head_size(location).await {
                Ok(_) => Ok(true),
                Err(AppError::NotFound) => Ok(false),
                Err(error) => Err(error),
            };
        }
        if super::raw_capture::is_capture_key(location) {
            return match self.raw_head(&archive_path(location)?).await {
                Ok(_) => Ok(true),
                Err(object_store::Error::NotFound { .. }) => Ok(false),
                Err(error) => Err(error.into()),
            };
        }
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
        if self.requires_typed_cleanup(location) {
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
        if super::durable_roots::routed_root(location) {
            let path = archive_path(location)?;
            let (_, result) = self.find_root(&path, Default::default()).await?;
            return Self::bounded_result(result, maximum).await;
        }
        if super::raw_capture::is_capture_key(location) {
            return self.raw_bytes(location, maximum).await;
        }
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
        if store.head(&path).await?.size > maximum as u64 {
            return Err(AppError::storage("archive_object_exceeds_byte_read_limit"));
        }
        Self::read_bounded_from(store.as_ref(), &path, maximum).await
    }

    pub(super) async fn read_bounded_from(
        store: &dyn object_store::ObjectStore,
        path: &object_store::path::Path,
        maximum: usize,
    ) -> Result<Bytes, AppError> {
        Self::bounded_result(store.get(path).await?, maximum).await
    }

    pub(super) async fn bounded_result(
        result: object_store::GetResult,
        maximum: usize,
    ) -> Result<Bytes, AppError> {
        if result.meta.size > maximum as u64 {
            return Err(AppError::storage("archive_object_exceeds_byte_read_limit"));
        }

        let initial_capacity = usize::try_from(result.meta.size)
            .map_err(|_| AppError::storage("archive_object_size_exceeds_this_platform"))?;
        let mut body = BytesMut::with_capacity(initial_capacity);
        let mut stream = result.into_stream();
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
        if super::durable_roots::routed_root(location) {
            let path = archive_path(location)?;
            return Ok(self
                .find_root(
                    &path,
                    object_store::GetOptions {
                        head: true,
                        ..Default::default()
                    },
                )
                .await?
                .1
                .meta
                .size);
        }
        if super::raw_capture::is_capture_key(location) {
            return Ok(self.raw_head(&archive_path(location)?).await?);
        }
        if location.ends_with(super::compressed::SUFFIX) {
            return self.compressed_size(location).await;
        }
        let (store, path) = self.resolve_read(location)?;
        Ok(store.head(&path).await?.size)
    }
}
