use std::sync::Arc;

use bytes::{Bytes, BytesMut};
use futures_util::StreamExt;
use object_store::{
    Error, GetOptions, GetResult, ObjectStore, ObjectStoreExt, PutMode, PutOptions, PutPayload,
    path::Path,
};

use super::{AppError, ArchiveStore, archive_path};

type Store = Arc<dyn ObjectStore>;

// Keep public root names unchanged. In particular supplier-summary.json and
// semantic coverage receipts have independent publication protocols.
pub(in crate::archive) fn is_capture_key(key: &str) -> bool {
    let Some(("tenants", rest)) = key.split_once('/') else {
        return false;
    };
    let Some((_, rest)) = rest.split_once('/') else {
        return false;
    };
    let Some((_, suffix)) = rest.strip_prefix("raw/v1/").and_then(|s| s.split_once('/')) else {
        return false;
    };
    let name = suffix.strip_suffix(".failed").unwrap_or(suffix);
    if matches!(name, "request.json" | "response.json") {
        return true;
    }
    let Some(attempt) = name.strip_prefix("attempts/") else {
        return false;
    };
    let mut parts = attempt.split('/');
    if !parts
        .next()
        .is_some_and(|s| s.parse::<usize>().is_ok_and(|v| v > 0))
    {
        return false;
    }
    if parts.clone().next() == Some("subattempts") {
        parts.next();
        if !parts
            .next()
            .is_some_and(|s| s.parse::<u8>().is_ok_and(|v| v > 0))
        {
            return false;
        }
    }
    parts.next() == Some("response.json") && parts.next().is_none()
}

pub(super) async fn bounded(result: GetResult, limit: usize) -> Result<Bytes, AppError> {
    let size = result.meta.size;
    if size > limit as u64 {
        return Err(AppError::storage("archive_object_exceeds_byte_read_limit"));
    }
    let mut bytes = BytesMut::with_capacity(size as usize);
    let mut stream = result.into_stream();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk?;
        if bytes.len().saturating_add(chunk.len()) > size as usize {
            return Err(AppError::storage("raw_capture_reference_invalid"));
        }
        bytes.extend_from_slice(&chunk);
    }
    if bytes.len() != size as usize {
        return Err(AppError::storage("raw_capture_reference_invalid"));
    }
    Ok(bytes.freeze())
}

impl ArchiveStore {
    pub(super) fn raw_writer(&self) -> Result<&Store, AppError> {
        match self.cas_backend_identity()? {
            Some(id) => Ok(&self.bound_backend(id)?.store),
            None => Ok(&self.inner),
        }
    }

    pub(in crate::archive) fn raw_archives(&self) -> impl Iterator<Item = &Store> {
        self.bound_objects
            .iter()
            .chain(self.historical_objects.iter())
            .map(|b| &b.store)
            .filter(|s| !Arc::ptr_eq(s, &self.inner))
    }

    // A missing *key*, not an unreadable object or a stream error, permits
    // fallback. Return the exact origin and its GET version for retirement.
    pub(in crate::archive) async fn raw_get(
        &self,
        path: &Path,
        opts: GetOptions,
    ) -> object_store::Result<(&Store, GetResult)> {
        for store in self.raw_archives() {
            match store.get_opts(path, opts.clone()).await {
                Err(Error::NotFound { .. }) => continue,
                result => return result.map(|r| (store, r)),
            }
        }
        self.inner
            .get_opts(path, opts)
            .await
            .map(|r| (&self.inner, r))
    }

    pub(in crate::archive) async fn raw_bytes(
        &self,
        key: &str,
        limit: usize,
    ) -> Result<Bytes, AppError> {
        let (_, result) = self
            .raw_get(&archive_path(key)?, GetOptions::default())
            .await?;
        bounded(result, limit).await
    }

    pub(in crate::archive) async fn raw_head(&self, path: &Path) -> object_store::Result<u64> {
        let (_, result) = self
            .raw_get(
                path,
                GetOptions {
                    head: true,
                    ..Default::default()
                },
            )
            .await?;
        Ok(result.meta.size)
    }

    pub(super) async fn raw_optional(&self, key: &str) -> Result<Option<Bytes>, AppError> {
        match self
            .raw_get(&archive_path(key)?, GetOptions::default())
            .await
        {
            Ok((_, result)) => Ok(Some(bounded(result, 4096).await?)),
            Err(Error::NotFound { .. }) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    // The writer's conditional create is its existence check. Only look at
    // earlier stores once, without a HEAD + GET or a second search on replay.
    // As with primary cutover, previous writers must be drained before rotation.
    pub(super) async fn create_raw(
        &self,
        key: &str,
        bytes: Bytes,
    ) -> Result<Option<Bytes>, AppError> {
        let path = archive_path(key)?;
        let writer = self.raw_writer()?;
        let mut skipped_writer = false;
        for previous in self.raw_archives().chain(std::iter::once(&self.inner)) {
            if Arc::ptr_eq(previous, writer) {
                skipped_writer = true;
                continue;
            }
            match previous.get(&path).await {
                Ok(result) => {
                    // A retired historical root can be shadowed by an active
                    // marker. Replay against the same version readers see.
                    if skipped_writer {
                        match writer.get(&path).await {
                            Ok(active) => return Ok(Some(bounded(active, 4096).await?)),
                            Err(Error::NotFound { .. }) => {}
                            Err(e) => return Err(e.into()),
                        }
                    }
                    return Ok(Some(bounded(result, 4096).await?));
                }
                Err(Error::NotFound { .. }) => {}
                Err(e) => return Err(e.into()),
            }
        }
        let result = writer
            .put_opts(
                &path,
                PutPayload::from_bytes(bytes),
                PutOptions {
                    mode: PutMode::Create,
                    ..Default::default()
                },
            )
            .await;
        match result {
            Ok(_) => Ok(None),
            Err(error) => match writer.get(&path).await {
                Ok(result) => Ok(Some(bounded(result, 4096).await?)),
                Err(Error::NotFound { .. }) => Err(error.into()),
                Err(e) => Err(e.into()),
            },
        }
    }

    pub(in crate::archive) async fn restore_raw(
        &self,
        key: &str,
        bytes: Bytes,
    ) -> Result<(), AppError> {
        if let Some(existing) = self.create_raw(key, bytes.clone()).await?
            && existing != bytes
        {
            return Err(AppError::Conflict(
                "raw archive root content conflict".into(),
            ));
        }
        Ok(())
    }
}
