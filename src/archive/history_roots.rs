use bytes::Bytes;
use uuid::Uuid;

use super::{ArchiveStore, CasArchiveObject};
use crate::error::AppError;

/// An immutable owner of an already verified CAS object. Publishing or ACKing
/// a ClickHouse row never removes this root. URI provenance is not ownership.
#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HistoryArchiveRoot {
    pub version: u8,
    pub tenant_id: Uuid,
    pub key_id: Uuid,
    pub source: String,
    pub request_id: Uuid,
    pub created_at: i64,
    pub revision: i64,
    pub object: CasArchiveObject,
}

impl HistoryArchiveRoot {
    pub fn location(&self) -> Result<String, AppError> {
        if self.version != 1
            || self.revision <= 0
            || !matches!(
                self.source.as_str(),
                "native" | "generation" | "archive" | "event"
            )
        {
            return Err(AppError::storage("history_archive_root_invalid"));
        }
        self.object.validate_tenant(self.tenant_id)?;
        Ok(format!(
            "tenants/{}/history/v1/{}/{}/{}/{}.json",
            self.tenant_id, self.source, self.request_id, self.revision, self.object.blake3_digest
        ))
    }

    pub(super) fn decode(location: &str, bytes: &[u8]) -> Result<Self, AppError> {
        let root: Self = serde_json::from_slice(bytes)
            .map_err(|_| AppError::storage("history_archive_root_invalid"))?;
        if root.location()? != location {
            return Err(AppError::storage("history_archive_root_identity_mismatch"));
        }
        Ok(root)
    }
}

impl ArchiveStore {
    /// Verify the complete typed object before publishing its independent root.
    /// Create/unknown/retry cannot overwrite a different owner at this identity.
    pub async fn publish_history_root(
        &self,
        root: &HistoryArchiveRoot,
    ) -> Result<String, AppError> {
        let location = root.location()?;
        let bytes = Bytes::from(
            serde_json::to_vec(root)
                .map_err(|_| AppError::storage("history_archive_root_invalid"))?,
        );
        self.restore_durable_root(&location, bytes).await?;
        Ok(location)
    }

    pub fn read_history_root_bytes(
        location: &str,
        bytes: &[u8],
    ) -> Result<HistoryArchiveRoot, AppError> {
        HistoryArchiveRoot::decode(location, bytes)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::TryStreamExt;

    #[tokio::test]
    async fn history_keeps_logical_keys_across_binding_cutover_and_rotation() {
        let old = ArchiveStore::memory_for_test();
        let tenant_id = Uuid::now_v7();
        let mut root = HistoryArchiveRoot {
            version: 1,
            tenant_id,
            key_id: Uuid::now_v7(),
            source: "native".into(),
            request_id: Uuid::now_v7(),
            created_at: 1,
            revision: 1,
            object: old
                .put_tenant_content(tenant_id, Bytes::from_static(b"old"))
                .await
                .unwrap(),
        };
        let first = old.publish_history_root(&root).await.unwrap();
        let mut active = ArchiveStore::bound_object_memory_for_test();
        active.inner = old.inner.clone();
        let mut wrong = root.clone();
        wrong.key_id = Uuid::now_v7();
        assert!(active.publish_history_root(&wrong).await.is_err());
        assert_eq!(
            active.get(&first).await.unwrap(),
            old.get(&first).await.unwrap()
        );
        root.revision += 1;
        root.object = active
            .put_tenant_content(tenant_id, Bytes::from_static(b"new"))
            .await
            .unwrap();
        let second = active.publish_history_root(&root).await.unwrap();
        assert!(!old.source_object_exists(&second).await.unwrap());
        let encoded = active.get(&second).await.unwrap();
        active
            .restore_durable_root(&second, encoded.clone())
            .await
            .unwrap();
        let keys: Vec<_> = active.durable_roots().try_collect().await.unwrap();
        assert_eq!(keys.len(), 2);
        assert!(keys.contains(&first) && keys.contains(&second));
        let split = super::super::cutover::split_for_test(&old, active.clone());
        assert_eq!(split.get(&second).await.unwrap(), encoded);
        assert_eq!(
            split.get(&first).await.unwrap(),
            old.get(&first).await.unwrap()
        );
        active.historical_objects = active.bound_objects.take();
        active.set_write_defaults_for_test(Some(false), None);
        assert_eq!(
            active.head_size(&second).await.unwrap(),
            encoded.len() as u64
        );
        assert_eq!(active.get(&second).await.unwrap(), encoded);
        assert_eq!(
            active.open_stream(&second, Some(0..2)).await.unwrap().range,
            0..2
        );
    }

    #[tokio::test]
    async fn request_history_roots_reuse_cas_and_keep_exact_owner_after_retry() {
        let store = super::super::tests::memory_store();
        let tenant = Uuid::now_v7();
        let body = Bytes::from_static(b"history originals without a local body file");
        let object = store
            .put_tenant_content(tenant, body.clone())
            .await
            .unwrap();
        assert_eq!(
            store
                .put_tenant_content(tenant, body.clone())
                .await
                .unwrap(),
            object
        );
        let root = HistoryArchiveRoot {
            version: 1,
            tenant_id: tenant,
            key_id: Uuid::now_v7(),
            source: "native".into(),
            request_id: Uuid::now_v7(),
            created_at: 1,
            revision: 2,
            object,
        };
        let location = store.publish_history_root(&root).await.unwrap();
        assert_eq!(store.publish_history_root(&root).await.unwrap(), location);
        let roots: Vec<_> = store.durable_roots().try_collect().await.unwrap();
        assert_eq!(roots, vec![location.clone()]);
        let encoded = store.get(&location).await.unwrap();
        assert_eq!(
            ArchiveStore::read_history_root_bytes(&location, &encoded).unwrap(),
            root
        );
        let mut wrong = root.clone();
        wrong.key_id = Uuid::now_v7();
        assert!(store.publish_history_root(&wrong).await.is_err());
        wrong.tenant_id = Uuid::now_v7();
        assert!(store.publish_history_root(&wrong).await.is_err());
        assert!(store.put(&location, Bytes::new()).await.is_err());
        assert!(store.delete(&location).await.is_err());
        assert!(
            store
                .delete_prefix(&format!("tenants/{tenant}/history"))
                .await
                .is_err()
        );
        assert!(store.start_writer(&location).await.is_err());
        let target = super::super::tests::memory_store();
        assert!(
            target
                .restore_durable_root(&location, encoded.clone())
                .await
                .is_err()
        );
        target.put_tenant_content(tenant, body).await.unwrap();
        target
            .restore_durable_root(&location, encoded.clone())
            .await
            .unwrap();
        target
            .restore_durable_root(&location, encoded)
            .await
            .unwrap();
        assert!(
            target
                .restore_durable_root(&location, Bytes::from_static(b"{}"))
                .await
                .is_err()
        );
        assert_eq!(
            target
                .get_tenant_content(tenant, &root.object, root.object.size_bytes as usize)
                .await
                .unwrap(),
            store
                .get_tenant_content(tenant, &root.object, root.object.size_bytes as usize)
                .await
                .unwrap()
        );
    }
}
