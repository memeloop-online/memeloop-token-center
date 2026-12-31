//! Publication primitives for the single semantic body authority. Publishing
//! objects is not acknowledgement of SQL binding or permission to delete raw.
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{ArchiveStore, CasArchiveObject, SemanticInstancePage, SemanticManifestV2};
use crate::error::AppError;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct SemanticPublication {
    pub format_version: u32,
    pub tenant_id: Uuid,
    pub request_id: Uuid,
    #[serde(rename = "projection_version")]
    pub archive_format_version: u32,
    pub revision: u64,
    pub manifest: CasArchiveObject,
}

/// A permanent semantic authority for metadata consumers such as history.
/// Raw provenance is deliberately excluded from this durable ownership view.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SemanticArchiveAuthority {
    pub publication: SemanticPublication,
    pub semantic_head: super::SemanticHead,
    pub coverage: super::SemanticCoverage,
}

impl ArchiveStore {
    /// The caller obtains `leaf` from its already authorized SQL observation.
    /// This performs metadata reads only; atom bytes remain in the single
    /// semantic body store and are read through the verified semantic reader.
    pub async fn semantic_archive_authority(
        &self,
        tenant: Uuid,
        request: Uuid,
        leaf: &str,
    ) -> Result<Option<SemanticArchiveAuthority>, AppError> {
        let Some(revision) = self
            .published_semantic_revision(tenant, request, leaf)
            .await?
        else {
            return Ok(None);
        };
        let (publication, manifest) = self
            .semantic_publication_manifest(tenant, request, revision, None)
            .await?;
        Ok(Some(authority_for_leaf(publication, &manifest, leaf)?))
    }

    /// Verify only the explicitly authorized publication. This does not discover
    /// or assert that it is the current preferred revision. No sibling is read.
    pub async fn semantic_archive_authority_at_publication(
        &self,
        expected: &SemanticPublication,
        leaf: &str,
    ) -> Result<(SemanticArchiveAuthority, SemanticManifestV2), AppError> {
        if expected.format_version != 2
            || expected.revision == 0
            || expected.archive_format_version == 0
            || leaf.len() != 64
            || !leaf
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        {
            return Err(AppError::storage("semantic_publication_identity_mismatch"));
        }
        // Validate caller-authorized tenant and configured backend before even
        // reading the fixed publication metadata, never after following its ref.
        expected.manifest.validate_tenant(expected.tenant_id)?;
        self.resolve_read(&expected.manifest.object_locator)?;
        let (publication, manifest) = self
            .semantic_publication_manifest(
                expected.tenant_id,
                expected.request_id,
                expected.revision,
                Some(expected),
            )
            .await?;
        let authority = authority_for_leaf(publication, &manifest, leaf)?;
        Ok((authority, manifest))
    }

    fn semantic_prefix_target(
        &self,
        manifest: &SemanticManifestV2,
        node: &super::SemanticNode,
    ) -> Result<(&dyn object_store::ObjectStore, object_store::path::Path), AppError> {
        manifest.validate(manifest.tenant_id)?;
        node.validate(&super::SemanticHead {
            node_hash: node.node_hash.clone(),
            depth: node.depth,
        })?;
        let store = match manifest.backend_identity.as_deref() {
            None => &self.inner,
            Some(identity) => {
                &self
                    .bound_backend(identity)
                    .map_err(|_| AppError::storage("semantic_manifest_backend_mismatch"))?
                    .store
            }
        };
        let path = super::path::archive_path(&format!(
            "tenants/{}/semantic/v2/nodes/{}.json",
            manifest.tenant_id, node.node_hash,
        ))?;
        Ok((store.as_ref(), path))
    }

    /// Check the actual write target, never a historical read fallback. Only
    /// an initial NotFound can authorize a Create, not a broken response body.
    pub(super) async fn semantic_prefix_present(
        &self,
        manifest: &SemanticManifestV2,
        node: &super::SemanticNode,
    ) -> Result<bool, AppError> {
        use object_store::ObjectStoreExt;
        let (store, path) = self.semantic_prefix_target(manifest, node)?;
        let download = match store.get(&path).await {
            Ok(download) => download,
            Err(object_store::Error::NotFound { .. }) => return Ok(false),
            Err(error) => return Err(error.into()),
        };
        let size = download.meta.size;
        let bytes = Self::bounded_result(download, 4096).await?;
        let read: super::SemanticNode = serde_json::from_slice(&bytes)
            .map_err(|_| AppError::storage("semantic_prefix_node_invalid"))?;
        // All four fields must match the already validated local identity.
        if bytes.len() as u64 != size
            || read.node_hash != node.node_hash
            || read.depth != node.depth
            || read.atom_hash != node.atom_hash
            || read.parent_hash != node.parent_hash
        {
            return Err(AppError::storage("semantic_prefix_identity_conflict"));
        }
        Ok(true)
    }

    /// Store exactly the existing relational prefix identity as recoverable
    /// metadata, not another body/event tree. Conflicts are never overwritten.
    pub async fn put_semantic_prefix_node(
        &self,
        manifest: &SemanticManifestV2,
        node: &super::SemanticNode,
    ) -> Result<(), AppError> {
        use object_store::{PutMode, PutOptions, PutPayload};
        let (store, path) = self.semantic_prefix_target(manifest, node)?;
        let bytes = Bytes::from(
            serde_json::to_vec(node).map_err(|_| AppError::internal("semantic_prefix_encode"))?,
        );
        match store
            .put_opts(
                &path,
                PutPayload::from_bytes(bytes),
                PutOptions {
                    mode: PutMode::Create,
                    ..Default::default()
                },
            )
            .await
        {
            Ok(_) | Err(object_store::Error::AlreadyExists { .. }) => {}
            Err(error) => return Err(error.into()),
        }
        let read = self
            .get_semantic_prefix_node(
                manifest,
                &super::SemanticHead {
                    node_hash: node.node_hash.clone(),
                    depth: node.depth,
                },
            )
            .await?;
        if read.atom_hash != node.atom_hash || read.parent_hash != node.parent_hash {
            return Err(AppError::storage("semantic_prefix_identity_conflict"));
        }
        Ok(())
    }

    /// Publish an immutable metadata page only after its referenced payloads
    /// are readable. This does not duplicate their bytes in the page.
    pub async fn put_semantic_instance_page(
        &self,
        manifest: &SemanticManifestV2,
        page: &SemanticInstancePage,
    ) -> Result<CasArchiveObject, AppError> {
        manifest.validate(manifest.tenant_id)?;
        page.validate(manifest)?;
        // Repeated turns keep their identities. Only share the immutable
        // object verification within this validated, single-tenant page.
        let mut verified = std::collections::HashSet::with_capacity(page.instances.len());
        for instance in &page.instances {
            if verified.insert(&instance.body) {
                self.verify_tenant_content(manifest.tenant_id, &instance.body)
                    .await?;
            }
        }
        if let Some(previous) = &page.previous {
            let previous_page = self.get_semantic_instance_page(manifest, previous).await?;
            if previous_page
                .first_ordinal
                .checked_add(previous_page.instances.len() as u64)
                != Some(page.first_ordinal)
            {
                return Err(AppError::storage("semantic_instance_sequence_invalid"));
            }
        } else if page.first_ordinal != 0 {
            return Err(AppError::storage("semantic_instance_sequence_invalid"));
        }
        let encoded =
            serde_json::to_vec(page).map_err(|_| AppError::internal("semantic_instance_encode"))?;
        // Same metadata bound as the reader; never a cap on body contents.
        if encoded.len() > 256 * 1024 {
            return Err(AppError::storage("semantic_instance_page_invalid"));
        }
        self.put_tenant_content(manifest.tenant_id, Bytes::from(encoded))
            .await
    }

    /// The durable index pins a manifest before any optional SQL handoff. It
    /// contains references only. A separate exact binding/coverage receipt is
    /// still required before releasing temporary extraction/retry sources.
    pub async fn publish_semantic_manifest(
        &self,
        manifest: &SemanticManifestV2,
    ) -> Result<SemanticPublication, AppError> {
        let publication = self.prepare_semantic_manifest(manifest).await?;
        self.restore_durable_root(
            &format!(
                "tenants/{}/semantic/v2/requests/{}/{}.json",
                manifest.tenant_id, manifest.request_id, manifest.revision,
            ),
            Bytes::from(
                serde_json::to_vec(&publication)
                    .map_err(|_| AppError::internal("semantic_publication_encode"))?,
            ),
        )
        .await?;
        Ok(publication)
    }

    /// Validate the canonical graph and persist its immutable manifest without
    /// creating a discoverable publication root. Import visibility remains an
    /// independent, atomic catalog obligation.
    pub async fn prepare_semantic_manifest(
        &self,
        manifest: &SemanticManifestV2,
    ) -> Result<SemanticPublication, AppError> {
        manifest.validate(manifest.tenant_id)?;
        let mut page_ref = manifest.instances_head.clone();
        let mut expected_end = None;
        let mut expected_node = manifest.semantic_head.clone();
        while let Some(reference) = page_ref {
            let page = self
                .get_semantic_instance_page(manifest, &reference)
                .await?;
            let end = page
                .first_ordinal
                .checked_add(page.instances.len() as u64)
                .ok_or_else(|| AppError::storage("semantic_instance_sequence_invalid"))?;
            if expected_end.is_some_and(|expected| expected != end) {
                return Err(AppError::storage("semantic_instance_sequence_invalid"));
            }
            if page.previous.is_some() && page.first_ordinal == 0 {
                return Err(AppError::storage("semantic_instance_sequence_invalid"));
            }
            // Instance order and canonical prefix order must describe the same
            // atoms. A valid CAS body or page alone is not coverage proof.
            for instance in page.instances.iter().rev() {
                let head = expected_node
                    .as_ref()
                    .ok_or_else(|| AppError::storage("semantic_instance_prefix_mismatch"))?;
                if head.node_hash != instance.node_hash {
                    return Err(AppError::storage("semantic_instance_prefix_mismatch"));
                }
                let node = self.get_semantic_prefix_node(manifest, head).await?;
                if node.atom_hash != instance.atom_hash
                    || Some(node.depth) != instance.ordinal.checked_add(1)
                {
                    return Err(AppError::storage("semantic_instance_prefix_mismatch"));
                }
                expected_node = node.parent_hash.map(|node_hash| super::SemanticHead {
                    node_hash,
                    depth: node.depth - 1,
                });
            }
            expected_end = Some(page.first_ordinal);
            page_ref = page.previous;
        }
        if expected_node.is_some() || expected_end.is_some_and(|first| first != 0) {
            return Err(AppError::storage("semantic_instance_sequence_invalid"));
        }
        if manifest.semantic_head.is_some() != manifest.instances_head.is_some() {
            return Err(AppError::storage("semantic_manifest_invalid"));
        }
        // Only a validated depth-one head (ordinal zero, no previous page)
        // has no intervening await. Recheck after reading any parents.
        if let Some(head) = &manifest.semantic_head
            && head.depth != 1
        {
            self.get_semantic_prefix_node(manifest, head).await?;
        }
        let encoded = serde_json::to_vec(manifest)
            .map_err(|_| AppError::internal("semantic_manifest_encode"))?;
        let object = self
            .put_tenant_content(manifest.tenant_id, Bytes::from(encoded))
            .await?;
        // Validate actual selected backend rather than trusting write flags.
        self.get_semantic_manifest_streamed(manifest.tenant_id, &object)
            .await?;
        let publication = SemanticPublication {
            format_version: 2,
            tenant_id: manifest.tenant_id,
            request_id: manifest.request_id,
            archive_format_version: manifest.archive_format_version,
            revision: manifest.revision,
            manifest: object,
        };
        Ok(publication)
    }
}

/// An exact observation of the committed SQL handoff. Construction stays in
/// Database; a caller cannot substitute an object-exists boolean for binding.
#[derive(Serialize)]
pub(crate) struct SemanticBindingProof {
    pub(crate) tenant_id: Uuid,
    pub(crate) request_id: Uuid,
    pub(crate) node_hash: String,
    pub(crate) projected_at: i64,
}

impl ArchiveStore {
    pub(crate) async fn confirm_semantic_coverage(
        &self,
        publication: &SemanticPublication,
        proof: &SemanticBindingProof,
    ) -> Result<(), AppError> {
        let manifest = self
            .get_semantic_manifest_streamed(publication.tenant_id, &publication.manifest)
            .await?;
        if manifest.request_id != proof.request_id
            || manifest.tenant_id != proof.tenant_id
            || publication.request_id != proof.request_id
            || publication.archive_format_version != manifest.archive_format_version
            || publication.revision != manifest.revision
            || manifest.coverage.coverage_state != super::SemanticCoverageState::Complete
            || !manifest.coverage.observed_terminal
            || !manifest.coverage.gaps.is_empty()
            || manifest
                .semantic_head
                .as_ref()
                .map(|head| head.node_hash.as_str())
                != Some(proof.node_hash.as_str())
        {
            return Err(AppError::storage("semantic_coverage_binding_mismatch"));
        }
        #[derive(Serialize)]
        struct Receipt<'a> {
            format_version: u32,
            publication: &'a SemanticPublication,
            binding: &'a SemanticBindingProof,
            coverage: &'a super::SemanticCoverage,
            #[serde(skip_serializing_if = "Option::is_none")]
            raw_sources: Option<&'a super::semantic_manifest::SemanticRawSources>,
        }
        let receipt = Receipt {
            format_version: 2,
            publication,
            binding: proof,
            coverage: &manifest.coverage,
            raw_sources: manifest.raw_sources.as_ref(),
        };
        #[cfg(test)]
        crate::db::Database::semantic_coverage_test_boundary("coverage_put")?;
        self.restore_durable_root(
            &format!(
                "tenants/{}/semantic/v2/requests/{}/{}-coverage.json",
                proof.tenant_id, proof.request_id, publication.revision,
            ),
            Bytes::from(
                serde_json::to_vec(&receipt)
                    .map_err(|_| AppError::internal("semantic_coverage_encode"))?,
            ),
        )
        .await
    }
}

pub(super) fn authority_for_leaf(
    publication: SemanticPublication,
    manifest: &SemanticManifestV2,
    leaf: &str,
) -> Result<SemanticArchiveAuthority, AppError> {
    let head = manifest
        .semantic_head
        .clone()
        .ok_or_else(|| AppError::storage("semantic_head_missing"))?;
    if head.node_hash != leaf
        || manifest.request_id != publication.request_id
        || manifest.revision != publication.revision
        || manifest.archive_format_version != publication.archive_format_version
    {
        return Err(AppError::storage("semantic_publication_identity_mismatch"));
    }
    Ok(SemanticArchiveAuthority {
        publication,
        semantic_head: head,
        coverage: manifest.coverage.clone(),
    })
}

#[cfg(test)]
mod exact_read_tests {
    use super::*;
    use futures_util::stream::BoxStream;
    use object_store::{
        CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
        ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult, memory::InMemory,
        path::Path,
    };
    use std::sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    };

    #[derive(Debug, Default)]
    struct ObservedStore {
        inner: InMemory,
        gets: Mutex<Vec<String>>,
        delete_on_get: Mutex<Option<(Path, Path)>>,
        heads: AtomicUsize,
        next_payload: Mutex<Option<object_store::GetResultPayload>>,
        lists: AtomicUsize,
        puts: AtomicUsize,
        miss_once: AtomicBool,
        fail_once: AtomicBool,
        read_only: AtomicBool,
        rejected_writes: AtomicUsize,
    }
    impl ObservedStore {
        fn writable(&self) -> object_store::Result<()> {
            if self.read_only.load(Ordering::SeqCst) {
                self.rejected_writes.fetch_add(1, Ordering::SeqCst);
                return Err(object_store::Error::Generic {
                    store: "frozen",
                    source: "read-only archive".into(),
                });
            }
            Ok(())
        }
    }
    impl ArchiveStore {
        pub(in crate::archive) fn freezable_for_test() -> (Self, impl FnOnce(), impl Fn() -> usize)
        {
            let store = Arc::new(ObservedStore::default());
            let mut archive = Self::memory_for_test();
            archive.inner = store.clone();
            let guard = store.clone();
            (
                archive,
                move || guard.read_only.store(true, Ordering::SeqCst),
                move || store.rejected_writes.load(Ordering::SeqCst),
            )
        }

        pub(crate) fn counting_body_reads_for_test() -> (Self, impl Fn() -> usize) {
            let store = Arc::new(ObservedStore::default());
            let mut archive = super::super::tests::memory_store();
            archive.inner = store.clone();
            (archive, move || {
                std::mem::take(&mut *store.gets.lock().unwrap()).len()
            })
        }
    }
    impl std::fmt::Display for ObservedStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("exact-publication-synthetic-store")
        }
    }
    #[async_trait::async_trait]
    impl ObjectStore for ObservedStore {
        async fn put_opts(
            &self,
            path: &Path,
            payload: PutPayload,
            opts: PutOptions,
        ) -> object_store::Result<PutResult> {
            self.writable()?;
            self.puts.fetch_add(1, Ordering::SeqCst);
            self.inner.put_opts(path, payload, opts).await
        }
        async fn put_multipart_opts(
            &self,
            path: &Path,
            opts: PutMultipartOptions,
        ) -> object_store::Result<Box<dyn MultipartUpload>> {
            self.writable()?;
            self.inner.put_multipart_opts(path, opts).await
        }
        async fn put_multipart_create(
            &self,
            path: &Path,
        ) -> object_store::Result<Box<dyn MultipartUpload>> {
            self.writable()?;
            self.inner.put_multipart_create(path).await
        }
        async fn get_opts(&self, path: &Path, opts: GetOptions) -> object_store::Result<GetResult> {
            // ObjectStore::head also delegates to get_opts(head=true).
            // Count payload GETs separately from metadata HEAD operations.
            if opts.head {
                self.heads.fetch_add(1, Ordering::SeqCst);
            } else {
                self.gets.lock().unwrap().push(path.to_string());
            }
            if self.fail_once.swap(false, Ordering::SeqCst) {
                return Err(object_store::Error::Generic {
                    store: "synthetic",
                    source: "read failed".into(),
                });
            }
            if self.miss_once.swap(false, Ordering::SeqCst) {
                return Err(object_store::Error::NotFound {
                    path: path.to_string(),
                    source: "synthetic race".into(),
                });
            }
            let head = opts.head;
            let mut result = self.inner.get_opts(path, opts).await?;
            let deletion = self
                .delete_on_get
                .lock()
                .unwrap()
                .take_if(|pair| !head && pair.0 == *path);
            if let Some((_, target)) = deletion {
                self.inner.delete(&target).await?;
            }
            if !head && let Some(payload) = self.next_payload.lock().unwrap().take() {
                result.payload = payload;
            }
            Ok(result)
        }
        fn delete_stream(
            &self,
            locations: BoxStream<'static, object_store::Result<Path>>,
        ) -> BoxStream<'static, object_store::Result<Path>> {
            if let Err(error) = self.writable() {
                return Box::pin(futures_util::stream::once(async move { Err(error) }));
            }
            self.inner.delete_stream(locations)
        }
        fn list(
            &self,
            prefix: Option<&Path>,
        ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
            self.lists.fetch_add(1, Ordering::SeqCst);
            self.inner.list(prefix)
        }
        async fn list_with_delimiter(
            &self,
            prefix: Option<&Path>,
        ) -> object_store::Result<ListResult> {
            self.lists.fetch_add(1, Ordering::SeqCst);
            self.inner.list_with_delimiter(prefix).await
        }
        async fn copy_opts(
            &self,
            from: &Path,
            to: &Path,
            opts: CopyOptions,
        ) -> object_store::Result<()> {
            self.writable()?;
            self.inner.copy_opts(from, to, opts).await
        }
    }

    #[tokio::test]
    async fn raw_reference_rechecks_all_retirement_roots_after_full_cutover() {
        let active = Arc::new(ObservedStore::default());
        let historical = Arc::new(ObservedStore::default());
        let legacy = Arc::new(ObservedStore::default());
        let mut old = ArchiveStore::memory_for_test();
        old.inner = legacy.clone();
        let mut durable = ArchiveStore::bound_object_memory_for_test();
        durable.bound_objects.as_mut().unwrap().store = active.clone();
        durable.historical_objects = Some(super::super::routing::BoundObjectBackend {
            store: historical.clone(),
            identity: "b".repeat(64),
        });
        let archive = super::super::cutover::split_for_test(&old, durable);
        let tenant = Uuid::now_v7();
        let request = Uuid::now_v7();
        let object = archive
            .put_tenant_content(
                tenant,
                Bytes::from_static(br#"{"messages":[{"role":"user","content":"request"}]}"#),
            )
            .await
            .unwrap();
        archive
            .publish_raw_capture(tenant, request, "request", &object)
            .await
            .unwrap();
        let fence = format!("tenants/{tenant}/semantic/v2/requests/{request}/retired-request.json");
        let qualified = format!("archive-primary/v1/{fence}");
        let reference =
            format!("archive-primary/v1/tenants/{tenant}/raw/v1/{request}/request.json");
        let read = || archive.raw_capture_reference(tenant, request, "request");
        for _ in 0..2 {
            for store in [&active, &historical, &legacy] {
                store.gets.lock().unwrap().clear();
                store.heads.store(0, Ordering::SeqCst);
            }
            assert_eq!(read().await.unwrap().as_ref(), Some(&object));
            assert_eq!(
                *active.gets.lock().unwrap(),
                [qualified.as_str(), reference.as_str(), qualified.as_str()]
            );
            assert_eq!(*historical.gets.lock().unwrap(), [qualified.as_str(); 2]);
            assert_eq!(*legacy.gets.lock().unwrap(), [fence.as_str(); 2]);
            for store in [&active, &historical, &legacy] {
                assert_eq!(store.heads.load(Ordering::SeqCst), 0);
            }
        }

        // Publish real coverage, then model a reader that missed the fence
        // and still saw the live reference before the retirement marker.
        let response = r#"inline-json:{"choices":[{
            "message":{"role":"assistant","content":"answer"},"finish_reason":"stop"
        }]}"#;
        let prepared = archive
            .prepare_session_body_streamed(
                tenant,
                request,
                crate::conversation::ConversationHints::default(),
                object.object_locator.clone(),
                Some(response.into()),
                true,
            )
            .await
            .unwrap()
            .unwrap();
        assert!(prepared.coverage_complete);
        let proof = SemanticBindingProof {
            tenant_id: tenant,
            request_id: request,
            node_hash: prepared.nodes.last().unwrap().node_hash.clone(),
            projected_at: 1,
        };
        archive
            .retire_covered_raw_roots(&prepared.publication, &proof)
            .await
            .unwrap();
        active
            .put(
                &Path::from(reference.as_str()),
                Bytes::from(serde_json::to_vec(&object).unwrap()).into(),
            )
            .await
            .unwrap();
        let coverage = format!(
            "archive-primary/v1/tenants/{tenant}/semantic/v2/requests/{request}/{}-coverage.json",
            prepared.publication.revision
        );
        // A visible retirement must short-circuit even the raw locator GET.
        active.gets.lock().unwrap().clear();
        assert_eq!(read().await.unwrap(), None);
        assert_eq!(
            *active.gets.lock().unwrap(),
            [qualified.as_str(), coverage.as_str()]
        );

        // Hide the real fence on the first lookup only, on each possible root.
        let marker = Path::from(qualified.as_str());
        let bytes = active.get(&marker).await.unwrap().bytes().await.unwrap();
        for (store, path) in [
            (&active, marker.clone()),
            (&historical, marker),
            (&legacy, Path::from(fence)),
        ] {
            store.put(&path, bytes.clone().into()).await.unwrap();
            active.gets.lock().unwrap().clear();
            store.miss_once.store(true, Ordering::SeqCst);
            assert_eq!(read().await.unwrap(), None);
            assert_eq!(
                *active.gets.lock().unwrap(),
                [
                    qualified.as_str(),
                    reference.as_str(),
                    qualified.as_str(),
                    coverage.as_str()
                ]
            );

            // A malformed late fence must not expose the old body or authorize retirement.
            store
                .put(&path, Bytes::from_static(b"{}").into())
                .await
                .unwrap();
            store.miss_once.store(true, Ordering::SeqCst);
            assert_eq!(
                read().await.unwrap_err().diagnostic_category(),
                "raw_retirement_invalid"
            );
            store.delete(&path).await.unwrap();
        }
    }

    #[tokio::test]
    async fn raw_reference_keeps_legacy_fallback_and_rechecks_unfrozen_roots() {
        let legacy = Arc::new(ObservedStore::default());
        let mut old = ArchiveStore::memory_for_test();
        old.inner = legacy.clone();
        let tenant = Uuid::now_v7();
        let request = Uuid::now_v7();
        let object = old
            .put_tenant_content(tenant, Bytes::from_static(b"response"))
            .await
            .unwrap();
        old.publish_raw_capture(tenant, request, "response", &object)
            .await
            .unwrap();
        let mut rolling = ArchiveStore::bound_object_memory_for_test();
        rolling.inner = legacy.clone();
        let split = super::super::cutover::split_memory(&old);
        assert_eq!(
            split
                .raw_capture_reference(tenant, request, "response")
                .await
                .unwrap(),
            Some(object)
        );
        let fence =
            format!("tenants/{tenant}/semantic/v2/requests/{request}/retired-response.json");
        legacy
            .put(&Path::from(fence), Bytes::from_static(b"{}").into())
            .await
            .unwrap();
        // Rolling deployments can still publish to the bare root. The split
        // reader must also rediscover the fence on an independent lookup.
        legacy.miss_once.store(true, Ordering::SeqCst);
        for reader in [&rolling, &split] {
            let error = reader
                .raw_capture_reference(tenant, request, "response")
                .await
                .unwrap_err();
            assert_eq!(error.diagnostic_category(), "raw_retirement_invalid");
        }
    }

    #[tokio::test]
    async fn bounded_read_uses_one_get_and_preserves_missing_objects_as_errors() {
        let store = Arc::new(ObservedStore::default());
        let mut archive = super::super::tests::memory_store();
        archive.inner = store.clone();
        let body = Bytes::from_static(b"body");
        let location = archive.put_content(body.clone()).await.unwrap();
        assert_eq!(
            archive.get_bounded(&location, body.len()).await.unwrap(),
            body
        );
        let missing = "missing/object";
        let error = archive.get_bounded(missing, 4).await.unwrap_err();
        assert!(
            matches!(error, AppError::Storage { code: "object_storage_failed", facts }
            if facts.kind == Some("not_found"))
        );
        assert_eq!(*store.gets.lock().unwrap(), [location.as_str(), missing]);
        assert_eq!(store.heads.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn bounded_read_checks_get_metadata_before_polling_and_counts_actual_chunks() {
        use object_store::GetResultPayload;
        let store = Arc::new(ObservedStore::default());
        let mut archive = super::super::tests::memory_store();
        archive.inner = store.clone();
        let location = archive
            .put_content(Bytes::from_static(b"ab"))
            .await
            .unwrap();
        let unpollable = futures_util::stream::poll_fn(|_| panic!("oversized payload was polled"));
        *store.next_payload.lock().unwrap() = Some(GetResultPayload::Stream(Box::pin(unpollable)));
        let error = archive.get_bounded(&location, 1).await.unwrap_err();
        assert_eq!(
            error.diagnostic_category(),
            "archive_object_exceeds_byte_read_limit"
        );

        // Metadata still reports two bytes, but a later chunk exceeds the limit.
        let chunks = futures_util::stream::iter([
            Ok(Bytes::from_static(b"ab")),
            Ok(Bytes::from_static(b"c")),
        ]);
        *store.next_payload.lock().unwrap() = Some(GetResultPayload::Stream(Box::pin(chunks)));
        let error = archive.get_bounded(&location, 2).await.unwrap_err();
        assert_eq!(
            error.diagnostic_category(),
            "archive_object_exceeds_byte_read_limit"
        );
        assert_eq!(*store.gets.lock().unwrap(), [location.as_str(); 2]);
        assert_eq!(store.heads.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn small_atom_counts_verified_hits_creates_races_and_read_errors() {
        let store = Arc::new(ObservedStore::default());
        let mut archive = super::super::tests::memory_store();
        archive.inner = store.clone();
        let tenant = Uuid::now_v7();
        let publish = || archive.publish_small_atom(tenant, Bytes::from_static(b"synthetic body"));
        let counts = || {
            (
                std::mem::take(&mut *store.gets.lock().unwrap()).len(),
                store.puts.swap(0, Ordering::SeqCst),
            )
        };
        let first = publish().await.unwrap();
        assert_eq!(counts(), (2, 1));
        let (text, total) = archive
            .read_tenant_text_range(tenant, &first, 0..3)
            .await
            .unwrap();
        assert_eq!((text.as_str(), total), ("syn", 14));
        assert_eq!(counts(), (1, 0));
        assert!(
            archive
                .read_tenant_text_range(Uuid::now_v7(), &first, 0..3)
                .await
                .is_err()
        );
        assert_eq!(counts(), (0, 0));
        assert_eq!(publish().await.unwrap(), first);
        assert_eq!(counts(), (1, 0));
        store.miss_once.store(true, Ordering::SeqCst);
        assert_eq!(publish().await.unwrap(), first);
        assert_eq!(counts(), (2, 1));
        store.fail_once.store(true, Ordering::SeqCst);
        assert!(publish().await.is_err());
        assert_eq!(counts(), (1, 0));

        // A well-framed object for the wrong plaintext must not be accepted
        // even if the conditional create lost a race with its writer.
        let wrong = archive
            .publish_small_atom(tenant, Bytes::from_static(b"synthetic typo"))
            .await
            .unwrap();
        assert_eq!(wrong.size_bytes, first.size_bytes);
        let (_, from) = archive.resolve(&wrong.object_locator).unwrap();
        let (_, to) = archive.resolve(&first.object_locator).unwrap();
        store.inner.copy(&from, &to).await.unwrap();
        assert_eq!(counts(), (2, 1));
        assert!(
            archive
                .read_tenant_text_range(tenant, &first, 0..3)
                .await
                .is_err()
        );
        assert_eq!(counts(), (1, 0));
        store.miss_once.store(true, Ordering::SeqCst);
        assert!(publish().await.is_err());
        assert_eq!(counts(), (2, 1));
        assert!(publish().await.is_err());
        assert_eq!(counts(), (1, 0));
    }

    #[tokio::test]
    async fn shared_prefix_pages_read_every_node_and_repair_only_missing_parents() {
        let mut archive = super::super::tests::memory_store();
        let tenant = Uuid::now_v7();
        let messages: Vec<_> = (0..128)
            .map(|i| serde_json::json!({"role":"user","content":format!("turn {i}")}))
            .collect();
        let prepared = archive
            .prepare_session_body_streamed(
                tenant,
                Uuid::now_v7(),
                crate::conversation::ConversationHints::default(),
                format!("inline-json:{}", serde_json::json!({"messages":messages})),
                None,
                false,
            )
            .await
            .unwrap()
            .unwrap();
        let mut manifest = archive
            .get_semantic_manifest_streamed(tenant, &prepared.publication.manifest)
            .await
            .unwrap();
        manifest.instances_head = None;
        manifest.raw_sources = None;
        let nodes = &prepared.nodes;
        assert_eq!(nodes.len(), 128);

        // Count only prefix operations, starting with an empty destination.
        let store = Arc::new(ObservedStore::default());
        archive.inner = store.clone();
        let counts = || {
            (
                store.puts.swap(0, Ordering::SeqCst),
                std::mem::take(&mut *store.gets.lock().unwrap()).len(),
            )
        };
        archive
            .publish_prefix_nodes(&manifest, nodes)
            .await
            .unwrap();
        assert_eq!(counts(), (128, 129), "only one cold miss");
        manifest.request_id = Uuid::now_v7();
        let publish = || archive.publish_prefix_nodes(&manifest, nodes);
        publish().await.unwrap();
        assert_eq!(counts(), (0, 128), "shared across requests, still read");

        let parent = Path::from(format!(
            "tenants/{tenant}/semantic/v2/nodes/{}.json",
            nodes[1].node_hash
        ));
        store.inner.delete(&parent).await.unwrap();
        publish().await.unwrap();
        assert_eq!(counts(), (1, 129), "recreate and verify the missing parent");
        store.miss_once.store(true, Ordering::SeqCst);
        publish().await.unwrap();
        assert_eq!(counts(), (128, 129), "concurrent Create still needs GET");
        store.fail_once.store(true, Ordering::SeqCst);
        assert!(publish().await.is_err());
        assert_eq!(counts(), (0, 1), "read failure is not absence");
        let broken = futures_util::stream::iter([Err(object_store::Error::NotFound {
            path: "synthetic".into(),
            source: "interrupted download".into(),
        })]);
        *store.next_payload.lock().unwrap() =
            Some(object_store::GetResultPayload::Stream(Box::pin(broken)));
        assert!(publish().await.is_err());
        assert_eq!(counts(), (0, 1), "a stream error cannot authorize Create");

        let other = serde_json::to_vec(&nodes[2]).unwrap();
        store.inner.put(&parent, other.into()).await.unwrap();
        assert_eq!(
            publish().await.unwrap_err().diagnostic_category(),
            "semantic_prefix_identity_conflict"
        );
        assert_eq!(counts().0, 0, "do not overwrite a conflicting parent");
        manifest.tenant_id = Uuid::now_v7();
        archive
            .publish_prefix_nodes(&manifest, nodes)
            .await
            .unwrap();
        assert_eq!(counts(), (128, 129), "a different tenant is cold");
        archive
            .publish_prefix_nodes(&manifest, &nodes[..2])
            .await
            .unwrap();
        assert_eq!(counts(), (2, 2), "short sessions keep Create + GET");
        manifest.backend_identity = Some("a".repeat(64));
        assert!(
            archive
                .publish_prefix_nodes(&manifest, nodes)
                .await
                .is_err()
        );
        assert_eq!(counts(), (0, 0), "never fall back from an unbound backend");
    }

    #[tokio::test]
    async fn manifest_rechecks_the_head_if_it_disappears_during_a_parent_read() {
        let store = Arc::new(ObservedStore::default());
        let mut archive = super::super::tests::memory_store();
        archive.inner = store.clone();
        let tenant = Uuid::now_v7();
        let prepared = archive
            .prepare_session_body_streamed(
                tenant,
                Uuid::now_v7(),
                crate::conversation::ConversationHints::default(),
                r#"inline-json:{"messages":[{"role":"user","content":"a"},{"role":"assistant","content":"b"}]}"#.into(),
                None,
                false,
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(prepared.nodes.len(), 2);
        let manifest = archive
            .get_semantic_manifest_streamed(tenant, &prepared.publication.manifest)
            .await
            .unwrap();
        let node = |hash: &str| format!("tenants/{tenant}/semantic/v2/nodes/{hash}.json");
        let parent = node(&prepared.nodes[0].node_hash);
        let head = node(&prepared.nodes[1].node_hash);
        store.gets.lock().unwrap().clear();
        store.puts.store(0, Ordering::SeqCst);
        *store.delete_on_get.lock().unwrap() =
            Some((Path::from(parent.as_str()), Path::from(head.as_str())));
        let error = archive
            .prepare_semantic_manifest(&manifest)
            .await
            .unwrap_err();
        assert!(
            matches!(error, AppError::Storage { code: "object_storage_failed", facts }
            if facts.kind == Some("not_found"))
        );
        assert!(
            store
                .gets
                .lock()
                .unwrap()
                .ends_with(&[head.clone(), parent, head])
        );
        assert_eq!(store.puts.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn prepared_manifest_is_verified_but_not_discoverable_until_normal_publish() {
        verify_v2_publication(serde_json::json!({"role":"user","parts":[{"kind":"text","text":"synthetic immutable import"}]})).await;
    }

    #[tokio::test]
    async fn legacy_projection_keeps_empty_turns_without_inferring_a_checkpoint() {
        verify_v2_publication(serde_json::json!({"role":"user","parts":[]})).await;
    }

    async fn verify_v2_publication(atom: serde_json::Value) {
        let store = Arc::new(ObservedStore::default());
        let mut archive = super::super::tests::memory_store();
        archive.inner = store.clone();
        let tenant = Uuid::now_v7();
        let request = Uuid::now_v7();
        let encoded = serde_json::to_vec(&atom).unwrap();
        let atom_hash = blake3::hash(&encoded).to_hex().to_string();
        let leaf = crate::conversation::digest_parts(None, &atom_hash);
        let body = archive
            .put_tenant_content(tenant, Bytes::from(encoded))
            .await
            .unwrap();
        let mut manifest = SemanticManifestV2 {
            format_version: 2,
            archive_format_version: 2,
            tenant_id: tenant,
            session_id: "synthetic-import".into(),
            branch_id: "main".into(),
            parent_branch_id: None,
            parent_turn_id: None,
            request_id: request,
            revision: 1,
            backend_identity: None,
            semantic_head: Some(super::super::SemanticHead {
                node_hash: leaf.clone(),
                depth: 1,
            }),
            instances_head: None,
            raw_sources: None,
            coverage: super::super::SemanticCoverage {
                observed_terminal: true,
                coverage_state: super::super::SemanticCoverageState::Complete,
                omissions: vec![],
                gaps: vec![],
            },
        };
        archive
            .put_semantic_prefix_node(
                &manifest,
                &super::super::SemanticNode {
                    node_hash: leaf.clone(),
                    parent_hash: None,
                    atom_hash: atom_hash.clone(),
                    depth: 1,
                },
            )
            .await
            .unwrap();
        let page = super::super::SemanticInstancePage {
            format_version: 2,
            tenant_id: tenant,
            session_id: manifest.session_id.clone(),
            branch_id: manifest.branch_id.clone(),
            first_ordinal: 0,
            previous: None,
            instances: vec![super::super::SemanticTurnInstance {
                role: Some("user".into()),
                instance_id: "one".into(),
                request_id: request,
                attempt_id: None,
                message_id: None,
                turn_id: None,
                branch_id: "main".into(),
                parent_instance_id: None,
                origin: "request".into(),
                ordinal: 0,
                atom_hash,
                node_hash: leaf.clone(),
                terminal_state: "completed".into(),
                body,
            }],
        };
        manifest.instances_head = Some(
            archive
                .put_semantic_instance_page(&manifest, &page)
                .await
                .unwrap(),
        );
        let node_path = format!("tenants/{tenant}/semantic/v2/nodes/{leaf}.json");
        let take_node_reads = || {
            std::mem::take(&mut *store.gets.lock().unwrap())
                .into_iter()
                .filter(|path| path == &node_path)
                .count()
        };
        assert_eq!(take_node_reads(), 1, "node PUT readback");
        let prepared = archive.prepare_semantic_manifest(&manifest).await.unwrap();
        assert_eq!(take_node_reads(), 1, "verify the head once per traversal");
        assert_eq!(
            archive
                .published_semantic_revision(tenant, request, &leaf)
                .await
                .unwrap(),
            None
        );
        let decoded = archive
            .get_semantic_manifest_streamed(tenant, &prepared.manifest)
            .await
            .unwrap();
        assert_eq!(decoded.semantic_head.unwrap().node_hash, leaf);
        assert_eq!(
            archive.prepare_semantic_manifest(&manifest).await.unwrap(),
            prepared
        );
        assert_eq!(take_node_reads(), 1, "a new preparation must read again");
        assert_eq!(
            archive
                .published_semantic_revision(tenant, request, &leaf)
                .await
                .unwrap(),
            None
        );
        let fixed = archive
            .semantic_manifest_at_verified_reference(&prepared)
            .await
            .unwrap();
        assert_eq!(fixed.revision, manifest.revision);
        let exact_page = archive
            .read_semantic_page_at_receipt(&prepared, &leaf, None)
            .await
            .unwrap();
        assert_eq!(
            exact_page.instances[0].instance_id,
            page.instances[0].instance_id
        );
        assert!(
            archive
                .read_semantic_page_at_receipt(&prepared, "wrong-leaf", None)
                .await
                .is_err()
        );
        let mut wrong = prepared.clone();
        wrong.request_id = Uuid::now_v7();
        assert!(
            archive
                .semantic_manifest_at_verified_reference(&wrong)
                .await
                .is_err()
        );
        wrong = prepared.clone();
        wrong.tenant_id = Uuid::now_v7();
        assert!(
            archive
                .semantic_manifest_at_verified_reference(&wrong)
                .await
                .is_err()
        );
        let published = archive.publish_semantic_manifest(&manifest).await.unwrap();
        assert_eq!(published, prepared);
        let view = archive
            .read_semantic_view_page(tenant, request, published.revision, None)
            .await
            .unwrap();
        let decoded = archive
            .get_semantic_atom(tenant, &view.instances[0])
            .await
            .unwrap();
        assert_eq!(serde_json::to_value(decoded).unwrap(), atom);
        assert_eq!(
            archive
                .published_semantic_revision(tenant, request, &leaf)
                .await
                .unwrap(),
            Some(1)
        );
        store.inner.delete(&Path::from(node_path)).await.unwrap();
        assert!(archive.prepare_semantic_manifest(&manifest).await.is_err());

        let mut repeated = page;
        let mut next = repeated.instances[0].clone();
        next.instance_id = "two".into();
        next.ordinal = 1;
        next.node_hash = crate::conversation::digest_parts(Some(&leaf), &next.atom_hash);
        repeated.instances.push(next);
        store.gets.lock().unwrap().clear();
        let object = archive
            .put_semantic_instance_page(&manifest, &repeated)
            .await
            .unwrap();
        let (_, path) = archive
            .resolve(&repeated.instances[0].body.object_locator)
            .unwrap();
        let reads = std::mem::take(&mut *store.gets.lock().unwrap());
        assert_eq!(
            reads.iter().filter(|p| p.as_str() == path.as_ref()).count(),
            1
        );
        let stored = archive
            .get_semantic_instance_page(&manifest, &object)
            .await
            .unwrap();
        assert_eq!(stored.instances.len(), 2);
        repeated.instances[1].body.size_bytes += 1;
        assert!(
            archive
                .put_semantic_instance_page(&manifest, &repeated)
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn fixed_publication_checks_full_reference_before_manifest_get_and_never_discovers() {
        let store = Arc::new(ObservedStore::default());
        let mut archive = super::super::tests::memory_store();
        archive.inner = store.clone();
        let tenant = Uuid::now_v7();
        let request = Uuid::now_v7();
        let leaf = "a".repeat(64);
        let raw = archive
            .put_tenant_content(
                tenant,
                Bytes::from_static(b"synthetic original, not authorized by this metadata read"),
            )
            .await
            .unwrap();
        let manifest = SemanticManifestV2 {
            format_version: 2,
            archive_format_version: 2,
            tenant_id: tenant,
            session_id: "synthetic".into(),
            branch_id: "synthetic".into(),
            parent_branch_id: None,
            parent_turn_id: None,
            request_id: request,
            revision: 1,
            backend_identity: None,
            semantic_head: Some(super::super::SemanticHead {
                node_hash: leaf.clone(),
                depth: 1,
            }),
            instances_head: None,
            coverage: super::super::SemanticCoverage {
                observed_terminal: true,
                coverage_state: super::super::SemanticCoverageState::Complete,
                omissions: vec![],
                gaps: vec![],
            },
            raw_sources: Some(super::super::semantic_manifest::SemanticRawSources {
                request: raw.clone(),
                response: None,
            }),
        };
        let reference = archive
            .put_tenant_content(tenant, Bytes::from(serde_json::to_vec(&manifest).unwrap()))
            .await
            .unwrap();
        let publication = SemanticPublication {
            format_version: 2,
            tenant_id: tenant,
            request_id: request,
            archive_format_version: 2,
            revision: 1,
            manifest: reference.clone(),
        };
        let qualified = ArchiveStore::bound_object_memory_for_test();
        let mut original = manifest.clone();
        original.backend_identity = Some("a".repeat(64));
        let bytes = serde_json::to_vec(&original).unwrap();
        let mut bound = publication.clone();
        bound.manifest = qualified
            .put_tenant_content(tenant, Bytes::copy_from_slice(&bytes))
            .await
            .unwrap();
        let file = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(file.path(), &bytes).unwrap();
        assert!(
            qualified
                .read_reviewed_manifest(&bound, &leaf, file.path())
                .await
                .is_ok()
        );
        assert!(
            archive
                .read_reviewed_manifest(&bound, &leaf, file.path())
                .await
                .is_err()
        );
        assert!(
            qualified
                .read_reviewed_manifest(&bound, &"b".repeat(64), file.path())
                .await
                .is_err()
        );
        bound.revision += 1;
        assert!(
            qualified
                .read_reviewed_manifest(&bound, &leaf, file.path())
                .await
                .is_err()
        );
        bound.revision -= 1;
        std::fs::write(file.path(), [&bytes[..], b" "].concat()).unwrap();
        assert!(
            qualified
                .read_reviewed_manifest(&bound, &leaf, file.path())
                .await
                .is_err()
        );
        let key = format!("tenants/{tenant}/semantic/v2/requests/{request}/1.json");
        store
            .inner
            .put(
                &Path::from(key.clone()),
                Bytes::from(serde_json::to_vec(&publication).unwrap()).into(),
            )
            .await
            .unwrap();
        // A discovery scan would follow this sibling; exact reads must not touch it.
        store
            .inner
            .put(
                &Path::from(format!(
                    "tenants/{tenant}/semantic/v2/requests/{request}/2.json"
                )),
                Bytes::from_static(b"invalid sibling must not be read").into(),
            )
            .await
            .unwrap();
        store.gets.lock().unwrap().clear();
        let (authority, read) = archive
            .semantic_archive_authority_at_publication(&publication, &leaf)
            .await
            .unwrap();
        assert_eq!(authority.publication, publication);
        assert_eq!(read.revision, 1);
        let gets = store.gets.lock().unwrap().clone();
        assert!(gets.contains(&key));
        assert!(gets.contains(&reference.object_locator));
        assert!(!gets.contains(&raw.object_locator));
        assert!(!gets.iter().any(|path| path.ends_with("/2.json")));
        assert_eq!(store.lists.load(Ordering::SeqCst), 0);
        for changed in [
            SemanticPublication {
                manifest: CasArchiveObject {
                    size_bytes: reference.size_bytes + 1,
                    ..reference.clone()
                },
                ..publication.clone()
            },
            SemanticPublication {
                archive_format_version: 3,
                ..publication.clone()
            },
        ] {
            store.gets.lock().unwrap().clear();
            assert!(
                archive
                    .semantic_archive_authority_at_publication(&changed, &leaf)
                    .await
                    .is_err()
            );
            assert_eq!(*store.gets.lock().unwrap(), vec![key.clone()]);
        }
        let other = SemanticPublication {
            tenant_id: Uuid::now_v7(),
            ..publication.clone()
        };
        store.gets.lock().unwrap().clear();
        assert!(
            archive
                .semantic_archive_authority_at_publication(&other, &leaf)
                .await
                .is_err()
        );
        assert!(store.gets.lock().unwrap().is_empty());
        assert_eq!(store.lists.load(Ordering::SeqCst), 0);
    }
}
