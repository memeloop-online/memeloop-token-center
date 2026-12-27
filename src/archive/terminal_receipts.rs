use std::{collections::BTreeSet, sync::Arc};

use bytes::{Bytes, BytesMut};
use futures_util::{Stream, StreamExt};
use object_store::{ObjectStore, ObjectStoreExt};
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

// The tag belongs to the in-memory recovery proof, never to the wire receipt
// or the object key. Do not use the overlay GET: it hides same-key conflicts.
struct ReceiptStore {
    tag: String,
    store: Arc<dyn ObjectStore>,
    frozen: bool,
}

pub(crate) fn valid_receipt_namespace(namespace: &str) -> bool {
    !matches!(namespace, "" | "." | "..")
        && namespace.len() <= 128
        && namespace
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
}

impl ArchiveStore {
    pub(crate) fn split_terminal_receipts(&self) -> bool {
        self.bound_objects.is_some() || self.historical_objects.is_some()
    }

    fn receipt_stores(&self) -> Vec<ReceiptStore> {
        let mut stores = Vec::new();
        for backend in self.bound_objects.iter().chain(&self.historical_objects) {
            stores.push(ReceiptStore {
                tag: format!("{}:", backend.identity),
                store: super::cutover::primary(backend.store.clone()),
                frozen: self
                    .historical_objects
                    .as_ref()
                    .is_some_and(|old| old.identity == backend.identity),
            });
        }
        stores.push(ReceiptStore {
            tag: String::new(),
            store: self.legacy_staging.as_ref().unwrap_or(&self.inner).clone(),
            frozen: self.legacy_staging.is_some(),
        });
        stores
    }

    pub(crate) async fn put_terminal_receipt(
        &self,
        namespace: &str,
        id: Uuid,
        bytes: Bytes,
    ) -> Result<String, AppError> {
        self.check_terminal_namespace(namespace)?;
        let key = terminal_receipt_location(namespace, id);
        if let Some(identity) = self.cas_backend_identity()? {
            if !valid_receipt_namespace(namespace) {
                return Err(AppError::storage("terminal_receipt_key_invalid"));
            }
            let store = super::cutover::primary(self.bound_backend(identity)?.store.clone());
            store.put(&archive_path(&key)?, bytes.into()).await?;
            Ok(format!("{identity}:{key}"))
        } else {
            self.put(&key, bytes).await?;
            Ok(key)
        }
    }

    // Only retire exact, previously verified versions. A failed check leaves
    // every copy intact. Frozen sources are evidence, never deletion targets.
    pub(crate) async fn retire_terminal_receipts(
        &self,
        id: Uuid,
        copies: &[(String, blake3::Hash)],
    ) -> Result<(), AppError> {
        let stores = self.receipt_stores();
        let mut deletes = Vec::new();
        let mut checked = BTreeSet::new();
        for (source, _) in copies {
            let key = source.rsplit(':').next().unwrap_or_default();
            if !stores
                .iter()
                .any(|store| source.strip_prefix(store.tag.as_str()) == Some(key))
            {
                return Err(AppError::storage("terminal_receipt_source_changed"));
            }
            if !checked.insert(key) {
                continue;
            }
            let ns = key
                .strip_prefix("terminal-receipts/v1/")
                .and_then(|s| s.split_once('/'))
                .map(|(ns, _)| ns)
                .filter(|ns| {
                    valid_receipt_namespace(ns) && terminal_receipt_location(ns, id) == key
                })
                .ok_or_else(|| AppError::storage("terminal_receipt_key_invalid"))?;
            self.check_terminal_namespace(ns)?;
            let path = archive_path(key)?;
            // A sibling that appeared since discovery must not be left as
            // the sole authority after we delete the acknowledged copy.
            for target in &stores {
                let Some(bytes) = read_receipt(&target.store, &path).await? else {
                    continue;
                };
                let label = format!("{}{key}", target.tag);
                if !copies.contains(&(label, blake3::hash(&bytes))) {
                    return Err(AppError::storage("terminal_receipt_source_changed"));
                }
                if !target.frozen {
                    deletes.push((&target.store, path.clone()));
                }
            }
        }
        for (store, path) in deletes {
            match store.delete(&path).await {
                Ok(()) | Err(object_store::Error::NotFound { .. }) => {}
                Err(error) => return Err(error.into()),
            }
        }
        Ok(())
    }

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
        let streams = self
            .receipt_stores()
            .into_iter()
            .map(|source| source.store.list(Some(&prefix)))
            .collect::<Vec<_>>();
        let split = streams.len() > 1;
        Ok(
            futures_util::stream::select_all(streams).filter_map(move |entry| {
                let prefix = prefix.clone();
                async move {
                    match entry {
                        Ok(entry) if entry.location.prefix_matches(&prefix) => {
                            // No single ETag can prove that a sibling is unchanged.
                            let version = if split { None } else { receipt_version(&entry) };
                            Some(Ok((entry.location.to_string(), version)))
                        }
                        Ok(_) => None,
                        Err(error) => Some(Err(error.into())),
                    }
                }
            }),
        )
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
        let root_prefix = format!("{TERMINAL_RECEIPT_ROOT}/");
        let mut namespaces = BTreeSet::new();
        if valid_receipt_namespace(current_namespace) {
            namespaces.insert(current_namespace.to_owned());
        }
        for source in self.receipt_stores() {
            for common in source
                .store
                .list_with_delimiter(Some(&root))
                .await?
                .common_prefixes
            {
                let common = common.to_string();
                let Some(namespace) = common.strip_prefix(&root_prefix) else {
                    continue;
                };
                if valid_receipt_namespace(namespace) {
                    namespaces.insert(namespace.to_owned());
                }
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
        let stores = self.receipt_stores();
        for namespace in std::iter::once(current).chain(
            namespaces
                .iter()
                .map(String::as_str)
                .filter(|ns| *ns != current),
        ) {
            self.check_terminal_namespace(namespace)?;
            if !valid_receipt_namespace(namespace) {
                continue;
            }
            let location = terminal_receipt_location(namespace, receipt_id);
            let path = archive_path(&location)?;
            for source in &stores {
                if let Some(bytes) = read_receipt(&source.store, &path).await? {
                    sources.push((format!("{}{location}", source.tag), bytes));
                }
            }
        }
        Ok(sources)
    }

    #[cfg(test)]
    pub(crate) async fn terminal_receipt_at(
        &self,
        namespace: &str,
        receipt_id: Uuid,
    ) -> Result<Option<(String, Bytes)>, AppError> {
        Ok(self
            .terminal_receipt_sources(namespace, &[], receipt_id)
            .await?
            .into_iter()
            .next())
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

async fn read_receipt(
    store: &Arc<dyn ObjectStore>,
    path: &object_store::path::Path,
) -> Result<Option<Bytes>, AppError> {
    let result = match store.get(path).await {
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
    Ok(Some(bytes.freeze()))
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

    #[tokio::test]
    async fn missing_durable_receipt_writer_does_not_fall_back_to_legacy() {
        let mut archive = ArchiveStore::bound_object_memory_for_test();
        archive.bound_objects = None;
        let id = Uuid::now_v7();
        assert!(
            archive
                .put_terminal_receipt("current", id, Bytes::from_static(b"receipt"))
                .await
                .is_err()
        );
        assert!(
            !archive
                .source_object_exists(&terminal_receipt_location("current", id))
                .await
                .unwrap()
        );
    }

    #[tokio::test]
    async fn receipt_cutover_reads_both_physical_sources_and_keeps_frozen_evidence() {
        use futures_util::TryStreamExt;
        let old = ArchiveStore::memory_for_test();
        let id = Uuid::now_v7();
        let key = terminal_receipt_location("current", id);
        let bytes = Bytes::from_static(b"old");
        assert_eq!(
            old.put_terminal_receipt("current", id, bytes.clone())
                .await
                .unwrap(),
            key
        );
        let split = super::super::cutover::split_memory(&old);
        let new = Bytes::from_static(b"new");
        let source = split
            .put_terminal_receipt("current", id, new.clone())
            .await
            .unwrap();
        assert_ne!(source, key);
        assert_eq!(old.get(&key).await.unwrap(), bytes);
        assert_eq!(split.get(&key).await.unwrap(), new);
        let listed: Vec<_> = split
            .terminal_receipts("current")
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        assert_eq!(listed.len(), 2);
        let sources = split
            .terminal_receipt_sources("current", &[], id)
            .await
            .unwrap();
        assert_eq!(
            sources,
            vec![(source.clone(), new.clone()), (key.clone(), bytes.clone())]
        );
        let copies = vec![
            (source, blake3::hash(&new)),
            (key.clone(), blake3::hash(&bytes)),
        ];
        assert!(
            split
                .retire_terminal_receipts(id, &copies[..1])
                .await
                .is_err()
        );
        split
            .put_terminal_receipt("current", id, Bytes::from_static(b"changed"))
            .await
            .unwrap();
        assert!(split.retire_terminal_receipts(id, &copies).await.is_err());
        assert_eq!(
            split
                .terminal_receipt_sources("current", &[], id)
                .await
                .unwrap()
                .len(),
            2
        );
        split
            .put_terminal_receipt("current", id, new)
            .await
            .unwrap();
        split.retire_terminal_receipts(id, &copies).await.unwrap();
        split.retire_terminal_receipts(id, &copies).await.unwrap();
        assert_eq!(
            split
                .terminal_receipt_sources("current", &[], id)
                .await
                .unwrap(),
            vec![(key, bytes)]
        );
    }

    #[tokio::test]
    async fn receipt_reader_discovers_new_namespaces_before_enabling_writes() {
        let writer = ArchiveStore::bound_object_memory_for_test();
        let mut reader = writer.clone();
        reader.set_write_defaults_for_test(Some(false), None);
        let id = Uuid::now_v7();
        let data = Bytes::from_static(b"receipt");
        reader
            .put_terminal_receipt("old", id, data.clone())
            .await
            .unwrap();
        writer
            .put_terminal_receipt("new", id, data.clone())
            .await
            .unwrap();
        assert!(
            !writer
                .source_object_exists(&terminal_receipt_location("new", id))
                .await
                .unwrap()
        );
        let names = reader.terminal_receipt_namespaces("current").await.unwrap();
        assert_eq!(names, ["current", "new", "old"]);
        let copies = reader
            .terminal_receipt_sources("current", &names, id)
            .await
            .unwrap();
        assert_eq!(copies.len(), 2);
        let old = terminal_receipt_location("old", id);
        writer
            .retire_terminal_receipts(id, &[(old.clone(), blake3::hash(&data))])
            .await
            .unwrap();
        assert!(!reader.source_object_exists(&old).await.unwrap());
        assert_eq!(
            reader
                .terminal_receipt_sources("current", &names, id)
                .await
                .unwrap(),
            vec![copies[0].clone()]
        );
    }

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
