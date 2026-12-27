use std::sync::Arc;

use bytes::Bytes;
use futures_util::{Stream, StreamExt, stream};
use object_store::{
    GetOptions, GetResult, ObjectStore, PutMode, PutOptions, PutPayload, path::Path,
};

use super::{
    ArchiveStore,
    path::{archive_path, is_durable_root_location},
};
use crate::error::AppError;

#[derive(Clone)]
pub(super) struct RootBackend {
    pub store: Arc<dyn ObjectStore>,
    pub frozen: bool,
}

pub(super) fn routed_root(key: &str) -> bool {
    super::path::is_history_root_location(key)
        || (key.starts_with("request-source-recovery/")
            && super::request_source_recovery::is_receipt_location(key))
}

impl ArchiveStore {
    // Keep the logical keys in historical snapshots unchanged. Use the same
    // physical namespace before and after installing the full cutover overlay.
    pub(super) fn root_writer(&self) -> Result<Arc<dyn ObjectStore>, AppError> {
        match self.cas_backend_identity()? {
            Some(id) => Ok(super::cutover::primary(
                self.bound_backend(id)?.store.clone(),
            )),
            None if self.legacy_staging.is_none() => Ok(self.inner.clone()),
            None => Err(AppError::storage("archive_object_backend_missing")),
        }
    }

    pub(super) fn root_sources(&self) -> impl Iterator<Item = RootBackend> + use<> {
        let active = self.bound_objects.as_ref().map(|b| RootBackend {
            store: super::cutover::primary(b.store.clone()),
            frozen: false,
        });
        let historical = self.historical_objects.as_ref().map(|b| RootBackend {
            store: super::cutover::primary(b.store.clone()),
            frozen: true,
        });
        let legacy = RootBackend {
            store: self.legacy_staging.as_ref().unwrap_or(&self.inner).clone(),
            frozen: self.legacy_staging.is_some(),
        };
        active.into_iter().chain(historical).chain([legacy])
    }

    pub(super) async fn find_root(
        &self,
        path: &Path,
        options: GetOptions,
    ) -> Result<(RootBackend, GetResult), AppError> {
        for source in self.root_sources() {
            match source.store.get_opts(path, options.clone()).await {
                Ok(result) => return Ok((source, result)),
                Err(object_store::Error::NotFound { .. }) => continue,
                Err(error) => return Err(error.into()),
            }
        }
        Err(AppError::NotFound)
    }

    /// Stream durable root identities, independently of optional SQL indexes.
    /// CAS bodies, staging objects and evictable request caches are excluded.
    /// Consumers must not assume backend listing order or retain a list cursor.
    pub fn durable_roots(&self) -> impl Stream<Item = Result<String, AppError>> + Send + '_ {
        // Only explicit inventory walks tenant prefixes. The reaper lists
        // just the receipt inbox, never this full inventory.
        let extra = self
            .bound_objects
            .iter()
            .filter(|_| self.legacy_staging.is_none())
            .chain(&self.historical_objects)
            .map(|b| super::cutover::primary(b.store.clone()));
        let history = stream::iter(extra)
            .flat_map(|store| store.list(Some(&Path::from("tenants"))))
            .filter(|entry| {
                std::future::ready(match entry {
                    Ok(meta) => super::path::is_history_root_location(meta.location.as_ref()),
                    Err(_) => true,
                })
            });
        let captures = stream::iter(self.raw_archives())
            .flat_map(|store| store.list(Some(&Path::from("tenants"))))
            .filter_map(|entry| async move {
                match entry {
                    Ok(entry) if super::raw_capture::is_capture_key(entry.location.as_ref()) => {
                        Some(Ok(entry.location.to_string()))
                    }
                    Ok(_) => None,
                    Err(error) => Some(Err(AppError::from(error))),
                }
            });
        self.inner
            .list(Some(&Path::from("tenants")))
            .chain(history)
            .filter_map(|entry| async move {
                match entry {
                    Ok(entry) if is_durable_root_location(entry.location.as_ref()) => {
                        Some(Ok(entry.location.to_string()))
                    }
                    Ok(_) => None,
                    Err(error) => Some(Err(error.into())),
                }
            })
            .chain(
                self.source_recovery_scan()
                    .map(|entry| entry.map(|item| item.location)),
            )
            .chain(captures)
    }

    /// Restore an independently verified durable root without replacing any
    /// existing root. References must be restored and verified by the caller
    /// before publication, just as for a newly captured conversation.
    pub async fn restore_durable_root(&self, location: &str, bytes: Bytes) -> Result<(), AppError> {
        let path = archive_path(location)?;
        if !is_durable_root_location(location) {
            return Err(AppError::BadRequest("invalid durable root location".into()));
        }
        if super::raw_capture::is_capture_key(location) {
            return self.restore_raw(location, bytes).await;
        }
        if super::path::is_history_root_location(location) {
            let root = super::HistoryArchiveRoot::decode(location, &bytes)?;
            self.verify_tenant_content(root.tenant_id, &root.object)
                .await?;
            // Historical snapshots carry only a logical root key. Never
            // shadow an earlier owner with a different key_id or CAS locator.
            if self.bound_objects.is_some() || self.historical_objects.is_some() {
                match self.find_root(&path, GetOptions::default()).await {
                    Err(AppError::NotFound) => (),
                    Err(error) => return Err(error),
                    Ok((_, result)) => {
                        if Self::bounded_result(result, bytes.len()).await? != bytes {
                            return Err(AppError::Conflict(
                                "history archive root content conflict".into(),
                            ));
                        }
                        return Ok(());
                    }
                }
            }
        }
        if super::request_source_recovery::is_receipt_location(location) {
            let receipt = super::request_source_recovery::SourceReceipt::decode(location, &bytes)?;
            self.verify_tenant_content(receipt.tenant_id, &receipt.object)
                .await?;
        }
        let store = if routed_root(location) {
            self.root_writer()?
        } else {
            self.inner.clone()
        };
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
            Ok(_) if !routed_root(location) => Ok(()),
            // A fallback copy is not evidence that this write was durable.
            Ok(_) | Err(object_store::Error::AlreadyExists { .. }) => {
                if Self::read_bounded_from(store.as_ref(), &path, bytes.len()).await? == bytes {
                    Ok(())
                } else {
                    Err(AppError::Conflict("durable root content conflict".into()))
                }
            }
            Err(error) => Err(error.into()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::TryStreamExt;
    use uuid::Uuid;

    #[tokio::test]
    async fn durable_roots_are_discoverable_without_sql_and_cannot_be_replaced() {
        let source = super::super::tests::memory_store();
        let target = super::super::tests::memory_store();
        let tenant = Uuid::now_v7();
        let request = Uuid::now_v7();
        let body = source
            .put_tenant_content(tenant, Bytes::from_static(b"original"))
            .await
            .unwrap();
        source
            .publish_raw_capture(tenant, request, "request", &body)
            .await
            .unwrap();
        source
            .put("staging/proxy/unindexed/body", Bytes::from_static(b"cache"))
            .await
            .unwrap();
        let roots: Vec<_> = source.durable_roots().try_collect().await.unwrap();
        assert_eq!(
            roots,
            vec![format!("tenants/{tenant}/raw/v1/{request}/request.json")]
        );
        let encoded = source.get(&roots[0]).await.unwrap();
        target
            .restore_durable_root(&roots[0], encoded.clone())
            .await
            .unwrap();
        target
            .restore_durable_root(&roots[0], encoded.clone())
            .await
            .unwrap();
        assert!(
            target
                .restore_durable_root(&roots[0], Bytes::from_static(b"changed"))
                .await
                .is_err()
        );
        assert_eq!(target.get(&roots[0]).await.unwrap(), encoded);
        assert!(
            target
                .restore_durable_root(&body.object_locator, Bytes::new())
                .await
                .is_err()
        );
        assert!(target.delete(&roots[0]).await.is_err());
    }
}
