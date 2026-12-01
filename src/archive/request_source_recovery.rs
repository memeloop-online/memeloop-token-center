//! Independent owner of an exact request original. A receipt does not claim
//! publication, resolve a conflicting canonical root, or acknowledge SQL.
use super::{ArchiveStore, CasArchiveObject};
use crate::error::AppError;
use bytes::Bytes;
use futures_util::StreamExt;
use object_store::{ObjectStoreExt, PutMode, PutOptions, PutPayload, path::Path};
use uuid::Uuid;

const INBOX: &str = "request-source-recovery-inbox/v1";

pub(super) fn is_receipt_location(location: &str) -> bool {
    matches!(
        location.split('/').collect::<Vec<_>>().as_slice(),
        ["tenants", _, "request-source-recovery", "v1", _, _, _]
    )
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct SourceReceipt {
    pub(crate) version: u8,
    pub(crate) tenant_id: Uuid,
    pub(crate) request_id: Uuid,
    pub(crate) reservation_id: Uuid,
    pub(crate) staged_locator: String,
    pub(crate) object: CasArchiveObject,
}

impl SourceReceipt {
    pub(crate) fn location(&self) -> Result<String, AppError> {
        if self.version != 1
            || crate::gateway_body::request_spool::source_request_id(&self.staged_locator)
                != Some(self.request_id)
        {
            return Err(AppError::storage("request_source_recovery_identity"));
        }
        self.object.validate_tenant(self.tenant_id)?;
        Ok(format!(
            "tenants/{}/request-source-recovery/v1/{}/{}/{}.json",
            self.tenant_id, self.request_id, self.reservation_id, self.object.blake3_digest
        ))
    }

    pub(super) fn decode(location: &str, bytes: &[u8]) -> Result<Self, AppError> {
        let receipt: Self = serde_json::from_slice(bytes)
            .map_err(|_| AppError::storage("request_source_recovery_receipt_invalid"))?;
        if receipt.location()? != location {
            return Err(AppError::storage("request_source_recovery_identity"));
        }
        Ok(receipt)
    }
}

impl ArchiveStore {
    fn source_inbox_key(receipt: &SourceReceipt) -> Result<String, AppError> {
        Ok(format!(
            "{INBOX}/{}.json",
            blake3::hash(receipt.location()?.as_bytes()).to_hex()
        ))
    }

    pub(crate) async fn acknowledge_source_receipt(
        &self,
        receipt: &SourceReceipt,
    ) -> Result<(), AppError> {
        let location = receipt.location()?;
        let bytes = Bytes::from(
            serde_json::to_vec(receipt)
                .map_err(|_| AppError::internal("request_source_recovery_encode"))?,
        );
        // The common immutable restore validates this owner and its CAS bytes
        // before writing. Read back the exact receipt before releasing credit.
        self.restore_durable_root(&location, bytes.clone()).await?;
        if SourceReceipt::decode(&location, &self.get_bounded(&location, bytes.len()).await?)?
            != *receipt
        {
            return Err(AppError::storage("request_source_recovery_ack_mismatch"));
        }
        let key = Self::source_inbox_key(receipt)?;
        let path = Path::from(key.as_str());
        match self
            .inner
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
            Ok(_) | Err(object_store::Error::AlreadyExists { .. }) => {}
            Err(error) => return Err(error.into()),
        }
        if self.get_bounded(&key, bytes.len()).await? != bytes {
            return Err(AppError::storage("request_source_recovery_inbox_mismatch"));
        }
        Ok(())
    }

    pub(crate) async fn source_recovery_batch(
        &self,
        after: Option<&str>,
    ) -> Result<Vec<String>, AppError> {
        let prefix = Path::from(INBOX);
        let offset = after.map(Path::from);
        let mut listing = match offset.as_ref() {
            None => self.inner.list(Some(&prefix)),
            Some(offset) => self.inner.list_with_offset(Some(&prefix), offset),
        };
        let mut batch = Vec::new();
        while let Some(entry) = listing.next().await {
            batch.push(entry?.location.to_string());
            if batch.len() == 4 {
                break;
            }
        }
        Ok(batch)
    }

    pub(crate) async fn read_source_recovery(&self, key: &str) -> Result<SourceReceipt, AppError> {
        let bytes = self.get_bounded(key, 4096).await?;
        let receipt: SourceReceipt = serde_json::from_slice(&bytes)
            .map_err(|_| AppError::storage("request_source_recovery_receipt_invalid"))?;
        if Self::source_inbox_key(&receipt)? != key
            || self.get_bounded(&receipt.location()?, 4096).await? != bytes
        {
            return Err(AppError::storage("request_source_recovery_inbox_mismatch"));
        }
        self.verify_tenant_content(receipt.tenant_id, &receipt.object)
            .await?;
        Ok(receipt)
    }

    pub(crate) async fn clear_source_recovery(
        &self,
        receipt: &SourceReceipt,
    ) -> Result<(), AppError> {
        let key = Path::from(Self::source_inbox_key(receipt)?.as_str());
        match self.inner.delete(&key).await {
            Ok(_) | Err(object_store::Error::NotFound { .. }) => Ok(()),
            Err(error) => Err(error.into()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::TryStreamExt;

    #[tokio::test]
    async fn conflicting_root_survives_independently_and_cannot_ack_the_wrong_bytes() {
        let store = ArchiveStore::memory_for_test();
        let tenant_id = Uuid::now_v7();
        let request_id = Uuid::now_v7();
        let first = store
            .put_tenant_content(tenant_id, Bytes::from_static(b"canonical"))
            .await
            .unwrap();
        store
            .publish_raw_capture(tenant_id, request_id, "request", &first)
            .await
            .unwrap();
        let exact = store
            .put_tenant_content(tenant_id, Bytes::from_static(b"other original"))
            .await
            .unwrap();
        let receipt = SourceReceipt {
            version: 1,
            tenant_id,
            request_id,
            reservation_id: Uuid::now_v7(),
            staged_locator: crate::gateway_body::request_spool::request_body_object_key(
                &request_id.to_string(),
            )
            .unwrap(),
            object: exact.clone(),
        };
        store.acknowledge_source_receipt(&receipt).await.unwrap();
        store.acknowledge_source_receipt(&receipt).await.unwrap();
        let key = receipt.location().unwrap();
        assert!(
            store
                .durable_roots()
                .try_collect::<Vec<_>>()
                .await
                .unwrap()
                .contains(&key)
        );
        assert!(store.delete(&key).await.is_err());
        assert_eq!(
            store
                .raw_capture_reference(tenant_id, request_id, "request")
                .await
                .unwrap(),
            Some(first)
        );
        let read =
            SourceReceipt::decode(&key, &store.get_bounded(&key, 4096).await.unwrap()).unwrap();
        assert_eq!(
            store
                .get_tenant_content(tenant_id, &read.object, 1024)
                .await
                .unwrap(),
            Bytes::from_static(b"other original")
        );
        let mut invalid = receipt;
        invalid.object.size_bytes += 1;
        assert!(store.acknowledge_source_receipt(&invalid).await.is_err());
    }
}
