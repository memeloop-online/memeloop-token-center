use std::sync::Arc;

use futures_util::{StreamExt, TryStreamExt, stream};
use object_store::{ObjectStore, ObjectStoreExt, path::Path};

use super::{ArchiveStore, path::archive_path};
use crate::{archive_staging::ArchiveStagingKey, error::AppError};

/// Cleanup authority comes from the deleting store, not the proof reader.
/// Unconfigured stores can only handle legacy (NULL) bindings.
#[derive(Clone, Copy, Default)]
pub struct StagingCleanupScope<'a> {
    pub(crate) legacy_frozen: bool,
    pub(crate) qualified: [Option<&'a str>; 3],
}

impl StagingCleanupScope<'_> {
    pub(crate) fn allows(self, key: ArchiveStagingKey) -> bool {
        match key.backend_identity_text() {
            None => !self.legacy_frozen,
            Some(id) => self.qualified.contains(&Some(id.as_str())),
        }
    }
}

/// The narrow object-store capability used by the durable staging reaper.
///
/// Both operations accept a typed key rather than a database or caller supplied
/// path. Implementations must derive the canonical prefix from that key and
/// apply segment-boundary matching to every object returned by a lexical list.
#[async_trait::async_trait]
pub trait ArchiveStagingObjectStore: Send + Sync {
    /// The cleanup store, not the proof reader, owns the physical freeze.
    fn legacy_staging_frozen(&self) -> bool {
        false
    }

    fn staging_cleanup_scope(&self) -> StagingCleanupScope<'_> {
        StagingCleanupScope {
            legacy_frozen: self.legacy_staging_frozen(),
            ..Default::default()
        }
    }

    /// Resume only durably released carrier objects. Active receipts are not
    /// permission to delete a body or a shared CAS object.
    async fn reap_released_carrier_objects(
        &self,
        _database: &crate::db::Database,
    ) -> Result<u64, AppError> {
        Ok(0)
    }

    /// Historical evidence identifies only one owned physical object.
    async fn delete_and_verify_archive_staging_object(
        &self,
        _key: ArchiveStagingKey,
        _locator: &str,
    ) -> Result<bool, AppError> {
        Err(AppError::storage("exact_staging_cleanup_unavailable"))
    }

    async fn delete_archive_staging_segment(&self, key: ArchiveStagingKey) -> Result<(), AppError>;

    async fn archive_staging_segment_is_empty(
        &self,
        key: ArchiveStagingKey,
    ) -> Result<bool, AppError>;
}

impl ArchiveStore {
    // Generic deletes use the primary view, which cannot identify the owner
    // of bare staging after cutover. Protect segment roots as well as leaves.
    pub(super) fn requires_typed_cleanup(&self, location: &str) -> bool {
        location.starts_with(super::routing::LEGACY_QUALIFIED_CAS_PREFIX)
            || location.starts_with(super::routing::LEGACY_STAGING_PREFIX)
            || matches!(location, "stores" | "stores/staging" | "stores/training")
            || (self.legacy_staging.is_some()
                && (location == "staging" || location.starts_with("staging/")))
    }

    pub async fn delete_prefix(&self, prefix: &str) -> Result<(), AppError> {
        if self.requires_typed_cleanup(prefix) {
            return Err(AppError::storage("archive_cas_objects_are_immutable"));
        }
        if super::path::may_include_v1_cas_location(prefix) {
            return Err(AppError::BadRequest(
                "archive CAS objects are immutable".into(),
            ));
        }
        let prefix = archive_path(prefix)?;
        Self::delete_segment_prefix(&self.inner, prefix).await
    }

    /// Deletes exactly one typed staging segment, including an object whose key
    /// equals the segment and all segment descendants. A lexical UUID neighbour
    /// can never enter the deletion stream.
    pub async fn delete_archive_staging_segment(
        &self,
        key: ArchiveStagingKey,
    ) -> Result<(), AppError> {
        let locator = key.canonical_prefix();
        let (store, prefix) = self.resolve_staging_cleanup(&locator)?;
        let mut observation = self
            .write_context(&locator)
            .start(super::write_observation::Operation::Cleanup, None);
        let result = Self::delete_segment_prefix(store, prefix).await;
        observation.app_result(&result);
        result
    }

    /// Deletes only the owned object, never other objects in the typed segment.
    pub(crate) async fn delete_archive_staging_object(
        &self,
        key: ArchiveStagingKey,
        locator: &str,
    ) -> Result<(), AppError> {
        crate::archive_staging::validate_bound_locator(key, locator)?;
        let (store, path) = self.resolve_staging_cleanup(locator)?;
        let mut observation = self
            .write_context(locator)
            .start(super::write_observation::Operation::Cleanup, None);
        let result = store.delete(&path).await;
        observation.result(&result);
        result?;
        Ok(())
    }

    /// Verifies that the exact typed segment is empty. As with deletion, S3's
    /// lexical list results are filtered again at the path-segment boundary.
    pub async fn archive_staging_segment_is_empty(
        &self,
        key: ArchiveStagingKey,
    ) -> Result<bool, AppError> {
        let locator = key.canonical_prefix();
        let (store, prefix) = self.resolve_staging_inspection(&locator)?;
        match store.head(&prefix).await {
            Ok(_) => return Ok(false),
            Err(object_store::Error::NotFound { .. }) => {}
            Err(error) => return Err(error.into()),
        }

        let mut objects = store.list(Some(&prefix));
        while let Some(metadata) = objects.next().await {
            let metadata = metadata?;
            if metadata.location.prefix_matches(&prefix) {
                return Ok(false);
            }
        }
        Ok(true)
    }

    async fn delete_segment_prefix(
        store: &Arc<dyn ObjectStore>,
        prefix: Path,
    ) -> Result<(), AppError> {
        // ObjectStore::list is allowed to use a raw lexical prefix (notably on
        // S3), so `staging/x` can also return `staging/x2`. Filter every result
        // with Path's segment-aware matcher before allowing bulk deletion.
        // `list` normally omits an object whose key exactly equals the prefix;
        // HEAD it separately because callers also use this method to clean an
        // exact staged object locator.
        let exact = match store.head(&prefix).await {
            Ok(_) => Some(Ok(prefix.clone())),
            Err(object_store::Error::NotFound { .. }) => None,
            Err(error) => return Err(error.into()),
        };
        let listed_prefix = prefix.clone();
        let descendants = store
            .list(Some(&prefix))
            .try_filter(move |metadata| {
                futures_util::future::ready(
                    metadata.location != listed_prefix
                        && metadata.location.prefix_matches(&listed_prefix)
                        && !super::path::is_any_v1_cas_location(metadata.location.as_ref()),
                )
            })
            .map_ok(|metadata| metadata.location)
            .boxed();
        let locations = stream::iter(exact).chain(descendants).boxed();
        store
            .delete_stream(locations)
            .try_for_each(|_| futures_util::future::ready(Ok(())))
            .await?;
        Ok(())
    }
}

#[async_trait::async_trait]
impl ArchiveStagingObjectStore for ArchiveStore {
    fn legacy_staging_frozen(&self) -> bool {
        ArchiveStore::legacy_staging_frozen(self)
    }

    fn staging_cleanup_scope(&self) -> StagingCleanupScope<'_> {
        StagingCleanupScope {
            legacy_frozen: self.legacy_staging_frozen(),
            qualified: [
                self.bound_objects.as_ref().map(|b| b.identity.as_str()),
                self.staging_writer().map(|b| b.identity.as_str()),
                self.historical_staging_cleanup()
                    .map(|b| b.identity.as_str()),
            ],
        }
    }

    async fn reap_released_carrier_objects(
        &self,
        database: &crate::db::Database,
    ) -> Result<u64, AppError> {
        ArchiveStore::reap_released_carrier_objects(self, Some(database)).await
    }

    async fn delete_and_verify_archive_staging_object(
        &self,
        key: ArchiveStagingKey,
        locator: &str,
    ) -> Result<bool, AppError> {
        crate::archive_staging::validate_bound_locator(key, locator)?;
        let deletion = self.delete_archive_staging_object(key, locator).await;
        let (store, path) = self.resolve_staging_cleanup(locator)?;
        match store.head(&path).await {
            Err(object_store::Error::NotFound { .. }) => Ok(true),
            Ok(_) => deletion.map(|_| false),
            Err(error) => Err(error.into()),
        }
    }

    async fn delete_archive_staging_segment(&self, key: ArchiveStagingKey) -> Result<(), AppError> {
        ArchiveStore::delete_archive_staging_segment(self, key).await
    }

    async fn archive_staging_segment_is_empty(
        &self,
        key: ArchiveStagingKey,
    ) -> Result<bool, AppError> {
        ArchiveStore::archive_staging_segment_is_empty(self, key).await
    }
}
