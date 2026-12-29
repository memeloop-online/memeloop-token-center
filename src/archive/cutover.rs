//! Bare locators remain readable after freezing the old primary. Qualified
//! CAS and staging bypass this adapter entirely. The old bucket must be
//! quiescent before activation; there is no cross-bucket conditional PUT.
use std::sync::Arc;

use futures_util::{StreamExt, stream::BoxStream};
use object_store::{
    CopyOptions, Error, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta,
    ObjectStore, ObjectStoreExt, PutMode, PutMultipartOptions, PutOptions, PutPayload, PutResult,
    Result, path::Path, prefix::PrefixStore,
};

#[derive(Debug)]
struct Cutover {
    active: Arc<dyn ObjectStore>,
    frozen: Arc<dyn ObjectStore>,
}

pub(super) fn primary(active: Arc<dyn ObjectStore>) -> Arc<dyn ObjectStore> {
    Arc::new(PrefixStore::new(active, "archive-primary/v1"))
}

pub(super) fn overlay(
    active: Arc<dyn ObjectStore>,
    frozen: Arc<dyn ObjectStore>,
) -> Arc<dyn ObjectStore> {
    // Keep NULL bindings physically distinct from qualified keys in the
    // same bucket (including carrier release lists and staging cleanup).
    Arc::new(Cutover {
        active: primary(active),
        frozen,
    })
}

impl std::fmt::Display for Cutover {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("archive-cutover")
    }
}

#[async_trait::async_trait]
impl ObjectStore for Cutover {
    async fn put_opts(
        &self,
        path: &Path,
        payload: PutPayload,
        mut opts: PutOptions,
    ) -> Result<PutResult> {
        match &opts.mode {
            PutMode::Create if super::path::is_durable_root_location(path.as_ref()) => {
                // Preserve immutable-root conflicts and lost-ACK replay across
                // the cutover, not just within the new bucket.
                match self.frozen.head(path).await {
                    Ok(_) => {
                        return Err(Error::AlreadyExists {
                            path: path.to_string(),
                            source: "frozen archive root".into(),
                        });
                    }
                    Err(Error::NotFound { .. }) => {}
                    Err(e) => return Err(e),
                }
            }
            PutMode::Update(version)
                if super::path::is_conversation_root_location(path.as_ref()) =>
            {
                // The retirement fence was persisted first. Never use an old
                // ETag to replace an active object, even on a concurrent retry.
                match self.active.head(path).await {
                    Ok(_) => {}
                    Err(Error::NotFound { .. }) => {
                        let old = self.frozen.head(path).await?;
                        if old.e_tag != version.e_tag
                            || old.version != version.version
                            || (old.e_tag.is_none() && old.version.is_none())
                        {
                            return Err(Error::Precondition {
                                path: path.to_string(),
                                source: "frozen archive version changed".into(),
                            });
                        }
                        opts.mode = PutMode::Create;
                    }
                    Err(e) => return Err(e),
                }
            }
            _ => {}
        }
        self.active.put_opts(path, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        path: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.active.put_multipart_opts(path, opts).await
    }

    async fn get_opts(&self, path: &Path, opts: GetOptions) -> Result<GetResult> {
        match self.active.get_opts(path, opts.clone()).await {
            Err(Error::NotFound { .. }) if !path.as_ref().starts_with("readiness/") => {
                self.frozen.get_opts(path, opts).await
            }
            other => other,
        }
    }

    fn delete_stream(
        &self,
        paths: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        self.active.delete_stream(paths)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.active
            .list(prefix)
            .chain(self.frozen.list(prefix))
            .boxed()
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        let (mut current, previous) = tokio::try_join!(
            self.active.list_with_delimiter(prefix),
            self.frozen.list_with_delimiter(prefix),
        )?;
        current.common_prefixes.extend(previous.common_prefixes);
        current.objects.extend(previous.objects);
        Ok(current)
    }

    async fn copy_opts(&self, from: &Path, to: &Path, opts: CopyOptions) -> Result<()> {
        self.active.copy_opts(from, to, opts).await
    }
}

#[cfg(test)]
pub(super) fn split_memory(previous: &super::ArchiveStore) -> super::ArchiveStore {
    split_for_test(
        previous,
        super::ArchiveStore::bound_object_memory_for_test(),
    )
}

#[cfg(test)]
pub(super) fn split_for_test(
    previous: &super::ArchiveStore,
    store: super::ArchiveStore,
) -> super::ArchiveStore {
    frozen_for_test(previous, store, false)
}

#[cfg(test)]
impl super::ArchiveStore {
    /// Reopen the very same stores; optionally rotate the former durable writer.
    pub(crate) fn frozen_reader_for_test(&self, rotate: bool) -> Self {
        let mut store = self.clone();
        if rotate {
            store.historical_objects =
                store
                    .bound_objects
                    .replace(super::routing::BoundObjectBackend {
                        store: Arc::new(object_store::memory::InMemory::new()),
                        identity: "b".repeat(64),
                    });
        }
        frozen_for_test(self, store, true)
    }
}

#[cfg(test)]
fn frozen_for_test(
    previous: &super::ArchiveStore,
    mut store: super::ArchiveStore,
    frozen_reader: bool,
) -> super::ArchiveStore {
    let durable = store.bound_objects.as_ref().unwrap();
    let cache =
        store
            .staging_objects
            .take()
            .unwrap_or_else(|| super::routing::BoundObjectBackend {
                store: Arc::new(object_store::memory::InMemory::new()),
                identity: "c".repeat(64),
            });
    let mut rules = serde_json::json!({
        "version": 1, "rules": [], "defaults": {
            "cas_backend_identity": durable.identity,
            "staging_backend_identity": cache.identity,
        }
    });
    if frozen_reader {
        rules["staging_rollout"] = "frozen_reader".into();
        rules["defaults"]["staging_backend_identity"] = durable.identity.as_str().into();
    }
    store.write_rules = Arc::new(
        super::routing::ArchiveWriteRules::parse_backends(
            Some(&rules.to_string()),
            Some(&durable.identity),
            Some(&cache.identity),
        )
        .unwrap(),
    );
    store.inner = overlay(durable.store.clone(), previous.inner.clone());
    store.legacy_staging = Some(previous.inner.clone());
    store.staging_objects = Some(cache);
    store
}

#[cfg(test)]
pub(super) async fn exercise_split_promotion(durable: super::ArchiveStore, frozen_reader: bool) {
    use crate::archive_staging::{ArchiveStagingKey, ArchiveStagingOwner, ArchiveStagingPurpose};
    use bytes::Bytes;
    use futures_util::TryStreamExt;
    use uuid::Uuid;

    let (old, freeze, rejected_writes) = super::ArchiveStore::freezable_for_test();
    let tenant = Uuid::now_v7();
    let request = Uuid::now_v7();
    let body = Bytes::from_static(b"original");
    let original = old.put_tenant_content(tenant, body.clone()).await.unwrap();
    old.publish_raw_capture(tenant, request, "request", &original)
        .await
        .unwrap();
    let key = ArchiveStagingKey::new(
        ArchiveStagingOwner::ProxyRequest(request),
        ArchiveStagingPurpose::Request,
        Uuid::now_v7(),
    )
    .unwrap();
    let mut before = old
        .start_writer(&format!("{}/body", key.canonical_prefix()))
        .await
        .unwrap();
    before.write(body.clone()).await.unwrap();
    let before = before.finish_staged().await.unwrap();
    let frozen = old.inner.list(None).try_collect::<Vec<_>>().await.unwrap();
    freeze();
    let archive = frozen_for_test(&old, durable, frozen_reader);
    archive.readiness_check().await.unwrap();
    assert!(archive.delete_archive_staging_segment(key).await.is_err());
    assert_eq!(
        archive
            .raw_capture_reference(tenant, request, "request")
            .await
            .unwrap(),
        Some(original.clone())
    );
    archive
        .verify_tenant_content(tenant, &original)
        .await
        .unwrap();
    let promoted = archive
        .promote_staged_text_to_cas(tenant, &before)
        .await
        .unwrap();
    assert_eq!(
        archive
            .get_tenant_content(tenant, &promoted, 8)
            .await
            .unwrap(),
        body
    );
    assert_ne!(promoted.object_locator, original.object_locator);
    archive
        .publish_raw_capture(tenant, request, "request", &promoted)
        .await
        .unwrap();
    assert_eq!(
        archive
            .raw_capture_reference(tenant, request, "request")
            .await
            .unwrap(),
        Some(original)
    );
    let other = archive
        .put_tenant_content(tenant, Bytes::from_static(b"different"))
        .await
        .unwrap();
    assert!(
        archive
            .publish_raw_capture(tenant, request, "request", &other)
            .await
            .is_err()
    );
    let new = Uuid::now_v7();
    archive
        .publish_raw_capture(tenant, new, "request", &promoted)
        .await
        .unwrap();
    let roots = archive
        .durable_roots()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    let roots: Vec<_> = roots
        .iter()
        .filter(|key| key.starts_with(&format!("tenants/{tenant}/")))
        .collect();
    assert_eq!(roots.len(), 2);
    assert!(
        old.raw_capture_reference(tenant, new, "request")
            .await
            .unwrap()
            .is_none()
    );
    let key = archive.new_response_staging_key(new, None).unwrap();
    let cache = archive.staging_objects.as_ref().unwrap();
    let active = archive.bound_objects.as_ref().unwrap();
    let owner = if frozen_reader { active } else { cache };
    assert_eq!(key.backend_identity_text().as_ref(), Some(&owner.identity));
    let data = Bytes::from(vec![42; super::compressed::BLOCK + 1]);
    let mut writer = archive
        .start_compressed_writer(&format!("{}/body", key.canonical_prefix()))
        .await
        .unwrap();
    writer.write(data.clone()).await.unwrap();
    let staged = writer.finish_staged().await.unwrap();
    let (source, _) = archive.resolve_read(&staged.object_locator).unwrap();
    assert!(Arc::ptr_eq(source, &owner.store));
    let mut corrupt = staged.clone();
    corrupt.blake3_digest = "0".repeat(64);
    assert!(
        archive
            .promote_staged_text_to_cas(tenant, &corrupt)
            .await
            .is_err()
    );
    let cas = archive
        .promote_staged_text_to_cas(tenant, &staged)
        .await
        .unwrap();
    let (target, path) = archive.resolve(&cas.object_locator).unwrap();
    let winner = target.head(&path).await.unwrap();
    assert_eq!(
        archive
            .promote_staged_text_to_cas(tenant, &staged)
            .await
            .unwrap(),
        cas
    );
    assert_eq!(target.head(&path).await.unwrap(), winner);
    let other_tenant = Uuid::now_v7();
    let conflict = archive.staged_cas_reference(other_tenant, &staged).unwrap();
    let (_, collision) = archive.resolve(&conflict.object_locator).unwrap();
    target
        .put(&collision, Bytes::from_static(b"winner").into())
        .await
        .unwrap();
    assert!(
        archive
            .promote_staged_text_to_cas(other_tenant, &staged)
            .await
            .is_err()
    );
    assert_eq!(
        target.get(&collision).await.unwrap().bytes().await.unwrap(),
        "winner"
    );
    assert_eq!(
        super::routing::split(&cas.object_locator)
            .unwrap()
            .unwrap()
            .0,
        archive.bound_objects.as_ref().unwrap().identity
    );
    assert_eq!(archive.get(&staged.object_locator).await.unwrap(), data);
    archive.delete_archive_staging_segment(key).await.unwrap();
    assert!(archive.archive_staging_segment_is_empty(key).await.unwrap());
    assert!(cache.store.list(None).next().await.is_none());
    assert_eq!(archive.get(&cas.object_locator).await.unwrap(), data);
    assert_eq!(
        old.inner.list(None).try_collect::<Vec<_>>().await.unwrap(),
        frozen
    );
    assert_eq!(rejected_writes(), 0, "attempted a frozen-store mutation");
}
