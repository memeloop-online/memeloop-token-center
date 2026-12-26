use std::collections::BTreeSet;

use bytes::{Bytes, BytesMut};
use futures_util::{Stream, StreamExt};
use object_store::ObjectStoreExt;
use uuid::Uuid;

use super::{ArchiveStore, path::archive_path};
use crate::error::AppError;

type TerminalReceipt = (String, Option<[u8; 32]>);
const TERMINAL_RECEIPT_ROOT: &str = "terminal-receipts/v1";
pub(crate) const TERMINAL_RECEIPT_READ_LIMIT: usize = 16 * 1024 * 1024;

#[cfg(test)]
tokio::task_local! {
    static BLOCK_RECEIPT_LISTS: ();
}

fn terminal_receipt_location(namespace: &str, receipt_id: Uuid) -> String {
    format!("{TERMINAL_RECEIPT_ROOT}/{namespace}/{receipt_id}.json")
}

pub(crate) fn valid_receipt_namespace(namespace: &str) -> bool {
    !matches!(namespace, "" | "." | "..")
        && namespace.len() <= 128
        && namespace
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
}

impl ArchiveStore {
    #[cfg(test)]
    pub(crate) async fn with_stalled_receipt_lists<F: std::future::Future>(future: F) -> F::Output {
        BLOCK_RECEIPT_LISTS.scope((), future).await
    }

    /// Stream only the internal receipt namespace; never enumerate request bodies.
    pub(crate) fn terminal_receipts(
        &self,
        namespace: &str,
    ) -> Result<impl Stream<Item = Result<TerminalReceipt, AppError>> + Send + '_, AppError> {
        self.check_terminal_namespace(namespace)?;
        let prefix = archive_path(&format!("terminal-receipts/v1/{namespace}"))?;
        #[cfg(test)]
        assert!(
            BLOCK_RECEIPT_LISTS.try_with(|_| ()).is_err(),
            "unexpected receipt scan"
        );
        Ok(self.inner.list(Some(&prefix)).filter_map(move |entry| {
            let prefix = prefix.clone();
            async move {
                match entry {
                    Ok(entry) if entry.location.prefix_matches(&prefix) => {
                        Some(Ok((entry.location.to_string(), receipt_version(&entry))))
                    }
                    Ok(_) => None,
                    Err(error) => Some(Err(error.into())),
                }
            }
        }))
    }

    /// Background discovery only. Never put a delimiter LIST on the DB page path.
    pub(crate) async fn terminal_receipt_namespaces(
        &self,
        current_namespace: &str,
    ) -> Result<Vec<String>, AppError> {
        if let Some(names) = self.terminal_scope() {
            self.check_terminal_namespace(current_namespace)?;
            return Ok(names.to_vec());
        }
        let root = archive_path(TERMINAL_RECEIPT_ROOT)?;
        #[cfg(test)]
        if BLOCK_RECEIPT_LISTS.try_with(|_| ()).is_ok() {
            std::future::pending::<()>().await;
        }
        let listed = self.inner.list_with_delimiter(Some(&root)).await?;
        let root_prefix = format!("{TERMINAL_RECEIPT_ROOT}/");
        let mut namespaces = BTreeSet::new();
        if valid_receipt_namespace(current_namespace) {
            namespaces.insert(current_namespace.to_owned());
        }
        for common in listed.common_prefixes {
            let common = common.to_string();
            let Some(namespace) = common.strip_prefix(&root_prefix) else {
                continue;
            };
            if valid_receipt_namespace(namespace) {
                namespaces.insert(namespace.to_owned());
            }
        }
        Ok(namespaces.into_iter().collect())
    }

    /// Read the active key first, but do not short-circuit on a hit: a second
    /// matching identity can carry conflicting financial evidence.
    pub(crate) async fn terminal_receipt_sources(
        &self,
        current: &str,
        namespaces: &[String],
        receipt_id: Uuid,
    ) -> Result<Vec<(String, Bytes)>, AppError> {
        let mut sources = Vec::new();
        for namespace in std::iter::once(current).chain(
            namespaces
                .iter()
                .map(String::as_str)
                .filter(|ns| *ns != current),
        ) {
            if let Some(source) = self.terminal_receipt_at(namespace, receipt_id).await? {
                sources.push(source);
            }
        }
        Ok(sources)
    }

    pub(crate) async fn terminal_receipt_at(
        &self,
        namespace: &str,
        receipt_id: Uuid,
    ) -> Result<Option<(String, Bytes)>, AppError> {
        self.check_terminal_namespace(namespace)?;
        if !valid_receipt_namespace(namespace) {
            return Ok(None);
        }
        let location = terminal_receipt_location(namespace, receipt_id);
        let path = archive_path(&location)?;
        let result = match self.inner.get(&path).await {
            Ok(result) => result,
            Err(object_store::Error::NotFound { .. }) => return Ok(None),
            Err(error) => return Err(error.into()),
        };
        if result.meta.size > TERMINAL_RECEIPT_READ_LIMIT as u64 {
            return Err(AppError::storage("terminal_receipt_exceeds_read_limit"));
        }
        let mut bytes = BytesMut::with_capacity(result.meta.size as usize);
        let mut stream = result.into_stream();
        while let Some(chunk) = stream.next().await {
            let chunk = chunk?;
            if bytes.len().saturating_add(chunk.len()) > TERMINAL_RECEIPT_READ_LIMIT {
                return Err(AppError::storage("terminal_receipt_exceeds_read_limit"));
            }
            bytes.extend_from_slice(&chunk);
        }
        Ok(Some((location, bytes.freeze())))
    }

    pub(crate) fn terminal_scope(&self) -> Option<&[String]> {
        self.terminal_scope.as_deref()
    }

    fn check_terminal_namespace(&self, namespace: &str) -> Result<(), AppError> {
        if self
            .terminal_scope()
            .is_some_and(|names| !names.iter().any(|name| name == namespace))
        {
            return Err(AppError::storage("terminal_namespace_out_of_scope"));
        }
        Ok(())
    }
}

fn receipt_version(entry: &object_store::ObjectMeta) -> Option<[u8; 32]> {
    (entry.e_tag.as_ref().is_some_and(|value| !value.is_empty())
        || entry
            .version
            .as_ref()
            .is_some_and(|value| !value.is_empty()))
    .then(|| {
        *blake3::hash(
            format!(
                "{:?}:{:?}:{}:{}",
                entry.e_tag,
                entry.version,
                receipt_timestamp(entry.last_modified),
                entry.size
            )
            .as_bytes(),
        )
        .as_bytes()
    })
}

// Keep receipt identities byte-compatible with the previous UTC timestamp Display.
fn receipt_timestamp(at: time::OffsetDateTime) -> String {
    let at = at.to_offset(time::UtcOffset::UTC);
    let date_time = at
        .format(time::macros::format_description!(
            "[year]-[month]-[day] [hour]:[minute]:[second]"
        ))
        .expect("object metadata UTC timestamp must format");
    let nanos = at.nanosecond();
    match nanos {
        0 => format!("{date_time} UTC"),
        n if n % 1_000_000 == 0 => format!("{date_time}.{:03} UTC", n / 1_000_000),
        n if n % 1_000 == 0 => format!("{date_time}.{:06} UTC", n / 1_000),
        n => format!("{date_time}.{n:09} UTC"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn receipt_version_retains_historical_utc_timestamp_bytes() {
        // The expected strings are chrono 0.4 UTC Display output. Hash the
        // fixed preimages rather than deriving them from the new date formatter.
        let cases = [
            ("2025-02-03T04:05:06Z", "2025-02-03 04:05:06 UTC"),
            (
                "2025-02-03T05:05:06.120+01:00",
                "2025-02-03 04:05:06.120 UTC",
            ),
            (
                "2025-02-02T23:05:06.123450-05:00",
                "2025-02-03 04:05:06.123450 UTC",
            ),
            (
                "2025-02-03T04:05:06.123456789Z",
                "2025-02-03 04:05:06.123456789 UTC",
            ),
        ];
        for (input, legacy) in cases {
            let timestamp =
                time::OffsetDateTime::parse(input, &time::format_description::well_known::Rfc3339)
                    .unwrap();
            let metadata = object_store::ObjectMeta {
                location: object_store::path::Path::from("receipt.json"),
                last_modified: timestamp,
                size: 123,
                e_tag: Some("etag".into()),
                version: None,
            };
            let preimage = format!(r#"Some("etag"):None:{legacy}:123"#);
            assert_eq!(receipt_timestamp(timestamp), legacy);
            assert_eq!(
                receipt_version(&metadata),
                Some(*blake3::hash(preimage.as_bytes()).as_bytes())
            );
        }
    }

    #[test]
    fn size_and_timestamp_cannot_hide_replaced_receipt_evidence() {
        let mut metadata = object_store::ObjectMeta {
            location: object_store::path::Path::from("receipt.json"),
            last_modified: time::OffsetDateTime::now_utc(),
            size: 100,
            e_tag: None,
            version: None,
        };
        assert_eq!(receipt_version(&metadata), None);
        metadata.e_tag = Some(String::new());
        assert_eq!(receipt_version(&metadata), None);
        metadata.e_tag = Some("before".into());
        let before = receipt_version(&metadata).unwrap();
        metadata.e_tag = Some("after".into());
        assert_ne!(receipt_version(&metadata).unwrap(), before);
        metadata.e_tag = None;
        metadata.version = Some("versioned-object".into());
        assert!(receipt_version(&metadata).is_some());
    }

    #[tokio::test]
    async fn terminal_receipt_candidates_find_exact_id_across_namespaces() {
        let store = ArchiveStore::memory_for_test();
        let receipt_id = Uuid::now_v7();
        let first = "a".repeat(64);
        let second = "b".repeat(64);
        let matching = format!("{TERMINAL_RECEIPT_ROOT}/{first}/{receipt_id}.json");
        let other = format!("{TERMINAL_RECEIPT_ROOT}/{second}/{}.json", Uuid::now_v7());
        store
            .put(&matching, Bytes::from_static(b"first"))
            .await
            .unwrap();
        store
            .put(&other, Bytes::from_static(b"other"))
            .await
            .unwrap();

        let namespaces = store.terminal_receipt_namespaces(&second).await.unwrap();
        assert_eq!(namespaces, vec![first, second]);
        let candidate = store
            .terminal_receipt_at(&namespaces[0], receipt_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(candidate.0, matching);
        assert_eq!(candidate.1.as_ref(), b"first");
    }

    #[tokio::test]
    async fn terminal_receipt_candidates_discover_the_sixty_fifth_namespace() {
        let store = ArchiveStore::memory_for_test();
        let receipt_id = Uuid::now_v7();
        let namespaces = (0..65)
            .map(|index| format!("{index:064x}"))
            .collect::<Vec<_>>();
        for (index, namespace) in namespaces.iter().enumerate() {
            store
                .put(
                    &terminal_receipt_location(namespace, receipt_id),
                    Bytes::from(index.to_string()),
                )
                .await
                .unwrap();
        }

        let discovered = store
            .terminal_receipt_namespaces(&namespaces[0])
            .await
            .unwrap();
        assert_eq!(discovered, namespaces);
        let candidate = store
            .terminal_receipt_at(&discovered[64], receipt_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(candidate.1.as_ref(), b"64");
    }
}
