//! Dedicated immutable recovery inbox; never traverses supplier payload archives.
use super::ArchiveStore;
use crate::error::AppError;
use bytes::Bytes;
use futures_util::StreamExt;
use object_store::{ObjectStoreExt, PutMode, PutOptions, PutPayload};

pub(crate) const PREFIX: &str = "quota-reset-results/v1/";
impl ArchiveStore {
    // Receipt durability is explicitly the configured object backend,
    // independent of the write placement policy. A backend switch must
    // drain the old identity with its old configuration before retiring it.
    pub(crate) fn quota_reset_backend_identity(&self) -> String {
        self.bound_objects
            .as_ref()
            .map(|store| store.identity.clone())
            .unwrap_or_default()
    }
    fn quota_reset_store(
        &self,
        identity: &str,
    ) -> Result<&std::sync::Arc<dyn object_store::ObjectStore>, AppError> {
        if self.bound_objects.is_none() {
            return Err(AppError::storage("quota_reset_receipt_backend_missing"));
        }
        self.bound_backend(identity)
            .map(|backend| &backend.store)
            .map_err(|_| AppError::storage("quota_reset_receipt_backend_mismatch"))
    }
    pub(crate) async fn publish_quota_reset_receipt(
        &self,
        identity: &str,
        key: &str,
        bytes: Bytes,
    ) -> Result<(), AppError> {
        let store = self.quota_reset_store(identity)?;
        let path = object_store::path::Path::from(key);
        match store
            .put_opts(
                &path,
                PutPayload::from_bytes(bytes.clone()),
                PutOptions {
                    mode: PutMode::Create,
                    ..Default::default()
                },
            )
            .await
        {
            Ok(_) => Ok(()),
            Err(object_store::Error::AlreadyExists { .. }) => {
                if self.read_quota_reset_receipt(identity, key).await? == bytes {
                    Ok(())
                } else {
                    Err(AppError::storage("quota_reset_receipt_conflict"))
                }
            }
            Err(error) => Err(error.into()),
        }
    }
    pub(crate) async fn read_quota_reset_receipt(
        &self,
        identity: &str,
        key: &str,
    ) -> Result<Bytes, AppError> {
        let store = self.quota_reset_store(identity)?;
        let path = object_store::path::Path::from(key);
        if store.head(&path).await?.size > 4096 {
            return Err(AppError::storage("quota_reset_receipt_too_large"));
        }
        let mut stream = store.get(&path).await?.into_stream();
        let mut bytes = bytes::BytesMut::new();
        while let Some(chunk) = stream.next().await {
            let chunk = chunk?;
            if bytes.len() + chunk.len() > 4096 {
                return Err(AppError::storage("quota_reset_receipt_too_large"));
            }
            bytes.extend_from_slice(&chunk);
        }
        Ok(bytes.freeze())
    }
    pub(crate) async fn delete_quota_reset_receipt(
        &self,
        identity: &str,
        key: &str,
    ) -> Result<(), AppError> {
        self.quota_reset_store(identity)?
            .delete(&object_store::path::Path::from(key))
            .await?;
        Ok(())
    }
    pub(crate) async fn quota_reset_receipts(
        &self,
        after: Option<&str>,
    ) -> Result<Vec<String>, AppError> {
        // Only a configured object backend can contain a reset inbox.
        let Some(backend) = &self.bound_objects else {
            return Ok(Vec::new());
        };
        let store = &backend.store;
        let prefix = object_store::path::Path::from(format!("{PREFIX}{}/", backend.identity));
        let offset = after.map(object_store::path::Path::from);
        let mut objects = match offset.as_ref() {
            Some(offset) => store.list_with_offset(Some(&prefix), offset),
            None => store.list(Some(&prefix)),
        };
        let mut keys = Vec::new();
        while let Some(object) = objects.next().await {
            keys.push(object?.location.to_string());
            if keys.len() >= 100 {
                break;
            }
        }
        Ok(keys)
    }
}
