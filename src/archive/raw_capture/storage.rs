use bytes::Bytes;
use object_store::{Error, GetResult, ObjectStoreExt, PutMode, PutOptions, PutPayload};

use super::{AppError, ArchiveStore, archive_path};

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
    let bytes = ArchiveStore::bounded_result(result, limit).await?;
    if bytes.len() as u64 != size {
        return Err(AppError::storage("raw_capture_reference_invalid"));
    }
    Ok(bytes)
}

impl ArchiveStore {
    pub(super) async fn raw_optional(&self, key: &str) -> Result<Option<Bytes>, AppError> {
        match self
            .find_root(&archive_path(key)?, Default::default())
            .await
        {
            Ok((_, result)) => Ok(Some(bounded(result, 4096).await?)),
            Err(AppError::NotFound) => Ok(None),
            Err(e) => Err(e),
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
        let writer = self.root_writer()?;
        let mut skipped_writer = false;
        for previous in self.root_sources() {
            if previous.writer {
                skipped_writer = true;
                continue;
            }
            match previous.store.get(&path).await {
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
