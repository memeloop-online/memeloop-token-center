use std::collections::BTreeSet;

use bytes::Bytes;
use futures_util::{Stream, StreamExt, TryStreamExt, future::try_join_all};
use object_store::{GetOptions, ObjectStoreExt, PutMode, PutOptions, UpdateVersion, path::Path};
use uuid::Uuid;

use super::{ArchiveStore, durable_roots::RootBackend, path::archive_path};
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
struct ObservedReceipt {
    label: String,
    source: RootBackend,
    sidecar: bool,
    meta: object_store::ObjectMeta,
    bytes: Bytes,
}

fn retirement_ack(label: &str, meta: &object_store::ObjectMeta) -> Result<Path, AppError> {
    let version = receipt_version(meta)
        .ok_or_else(|| AppError::storage("terminal_receipt_version_missing"))?;
    let mut hash = blake3::Hasher::new();
    hash.update(&version).update(label.as_bytes());
    archive_path(&format!(
        "terminal-receipt-retirements/v1/{}",
        hash.finalize()
    ))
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

    fn receipt_stores(&self) -> impl Iterator<Item = (String, RootBackend)> + '_ {
        self.bound_objects
            .iter()
            .chain(&self.historical_objects)
            .map(|backend| format!("{}:", backend.identity))
            .chain([String::new()])
            .zip(self.root_sources())
    }

    pub(crate) async fn put_terminal_receipt(
        &self,
        namespace: &str,
        id: Uuid,
        bytes: Bytes,
    ) -> Result<String, AppError> {
        self.check_terminal_namespace(namespace)?;
        let key = terminal_receipt_location(namespace, id);
        if !valid_receipt_namespace(namespace) || bytes.is_empty() {
            return Err(AppError::storage("terminal_receipt_key_invalid"));
        }
        self.root_writer()?
            .put(&archive_path(&key)?, bytes.into())
            .await?;
        Ok(match self.root_backend_identity()? {
            Some(identity) => format!("{identity}:{key}"),
            None => key,
        })
    }

    async fn observe_receipts(
        &self,
        key: &str,
        recovery: bool,
    ) -> Result<Vec<ObservedReceipt>, AppError> {
        let path = archive_path(key)?;
        let reads = self.receipt_stores().map(|(tag, source)| {
            let path = &path;
            async move {
                let result = match source.store.get(path).await {
                    Ok(result) if result.meta.size == 0 => return Ok(None),
                    Ok(result) => result,
                    Err(object_store::Error::NotFound { .. }) => return Ok(None),
                    Err(error) => return Err(AppError::from(error)),
                };
                let label = format!("{tag}{key}");
                let meta = result.meta.clone();
                // The filesystem implementation has no conditional PUT.
                let sidecar = !source.writer
                    || matches!(&result.payload, object_store::GetResultPayload::File(..));
                // Either source may have been retired by the opposite rollout
                // role. Only recovery needs the extra check for a tagged writer:
                // retirement already fences its own version by conditional PUT.
                if (sidecar || ((recovery || tag.is_empty()) && self.split_terminal_receipts()))
                    && self.has_retirement_ack(&label, &meta).await?
                {
                    return Ok(None);
                }
                let bytes = Self::bounded_result(result, TERMINAL_RECEIPT_READ_LIMIT).await?;
                if bytes.len() as u64 != meta.size {
                    return Err(AppError::storage("terminal_receipt_incomplete"));
                }
                Ok(Some(ObservedReceipt {
                    label,
                    source,
                    meta,
                    bytes,
                    sidecar,
                }))
            }
        });
        Ok(try_join_all(reads).await?.into_iter().flatten().collect())
    }

    async fn has_retirement_ack(
        &self,
        label: &str,
        meta: &object_store::ObjectMeta,
    ) -> Result<bool, AppError> {
        let path = retirement_ack(label, meta)?;
        let head = GetOptions {
            head: true,
            ..Default::default()
        };
        match self.find_root(&path, head).await {
            Ok(_) => Ok(true),
            Err(AppError::NotFound) => Ok(false),
            Err(error) => Err(error),
        }
    }

    pub(crate) async fn retire_terminal_receipts(
        &self,
        id: Uuid,
        copies: &[(String, blake3::Hash)],
    ) -> Result<(), AppError> {
        let mut verified = Vec::new();
        let mut checked = BTreeSet::new();
        for (source, _) in copies {
            let key = source.rsplit(':').next().unwrap_or_default();
            if !self
                .receipt_stores()
                .any(|(tag, _)| source.strip_prefix(tag.as_str()) == Some(key))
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
            for mut observed in self.observe_receipts(key, false).await? {
                let digest = blake3::hash(&observed.bytes);
                // A newly discovered sibling needs byte-identical evidence for
                // this key. A known source must still match its own proof.
                let authorized = match copies.iter().find(|(name, _)| *name == observed.label) {
                    Some((_, expected)) => *expected == digest,
                    None => copies.iter().any(|(name, hash)| {
                        name.rsplit(':').next() == Some(key) && *hash == digest
                    }),
                };
                if !authorized {
                    return Err(AppError::storage("terminal_receipt_source_changed"));
                }
                observed.bytes = Bytes::new();
                verified.push(observed);
            }
        }
        for observed in verified {
            self.retire_observed(observed).await?;
        }
        Ok(())
    }

    async fn retire_observed(&self, observed: ObservedReceipt) -> Result<(), AppError> {
        let meta = observed.meta;
        if observed.sidecar {
            let ack = retirement_ack(&observed.label, &meta)?;
            self.root_writer()?.put(&ack, Bytes::new().into()).await?;
            return Ok(());
        }
        // DELETE has no version precondition. Reserve a zero-length object for
        // retirement and never unlink it: a concurrent PUT may already own it.
        if receipt_version(&meta).is_none() {
            return Err(AppError::storage("terminal_receipt_version_missing"));
        }
        let mode = PutMode::Update(UpdateVersion {
            e_tag: meta.e_tag,
            version: meta.version,
        });
        observed
            .source
            .store
            .put_opts(
                &meta.location,
                Bytes::new().into(),
                PutOptions {
                    mode,
                    ..Default::default()
                },
            )
            .await?;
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
        let split = self.split_terminal_receipts();
        let streams = self
            .receipt_stores()
            .map(|(tag, source)| {
                let prefix = prefix.clone();
                source
                    .store
                    .list(Some(&prefix))
                    .map_err(AppError::from)
                    .try_filter_map(move |entry| {
                        let eligible = entry.size != 0 && entry.location.prefix_matches(&prefix);
                        let label = (eligible && split).then(|| format!("{tag}{}", entry.location));
                        async move {
                            if !eligible {
                                return Ok(None);
                            }
                            let version = receipt_version(&entry);
                            if let Some(label) = label
                                && version.is_some()
                                && self.has_retirement_ack(&label, &entry).await?
                            {
                                return Ok(None);
                            }
                            // No single ETag can prove that a sibling is unchanged.
                            Ok(Some((
                                entry.location.to_string(),
                                if split { None } else { version },
                            )))
                        }
                    })
                    .boxed()
            })
            .collect::<Vec<_>>();
        Ok(futures_util::stream::select_all(streams))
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
        let lists = self.root_sources().map(|source| {
            let root = &root;
            async move { source.store.list_with_delimiter(Some(root)).await }
        });
        for list in try_join_all(lists).await? {
            for common in list.common_prefixes {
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
            sources.extend(
                self.observe_receipts(&location, true)
                    .await?
                    .into_iter()
                    .map(|receipt| (receipt.label, receipt.bytes)),
            );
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

fn receipt_version(entry: &object_store::ObjectMeta) -> Option<[u8; 32]> {
    (entry.e_tag.as_ref().is_some_and(|value| !value.is_empty())
        || entry
            .version
            .as_ref()
            .is_some_and(|value| !value.is_empty() && value != "null"))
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
        assert_eq!(old.get(&key).await.unwrap(), bytes);
        assert!(
            split
                .terminal_receipt_at("current", id)
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            split
                .terminal_receipts("current")
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap()
                .is_empty()
        );
        let replacement = Bytes::from_static(b"replacement");
        old.put_terminal_receipt("current", id, replacement.clone())
            .await
            .unwrap();
        assert_eq!(
            split.terminal_receipt_at("current", id).await.unwrap(),
            Some((key, replacement))
        );
        assert!(split.retire_terminal_receipts(id, &copies).await.is_err());
    }

    #[tokio::test]
    async fn retirement_cannot_replace_a_concurrent_publication() {
        let archive = ArchiveStore::memory_for_test();
        let id = Uuid::now_v7();
        let key = archive
            .put_terminal_receipt("current", id, Bytes::from_static(b"original"))
            .await
            .unwrap();
        let stale = archive
            .observe_receipts(&key, false)
            .await
            .unwrap()
            .pop()
            .unwrap();
        let new = Bytes::from_static(b"new financial evidence");
        archive
            .put_terminal_receipt("current", id, new.clone())
            .await
            .unwrap();
        assert!(archive.retire_observed(stale).await.is_err());
        assert_eq!(archive.get(&key).await.unwrap(), new);
    }

    #[tokio::test]
    async fn identical_late_sibling_is_reverified_and_retired_by_source() {
        let old = ArchiveStore::memory_for_test();
        let split = super::super::cutover::split_memory(&old);
        let id = Uuid::now_v7();
        let bytes = Bytes::from_static(b"matching");
        let active = split
            .put_terminal_receipt("current", id, bytes.clone())
            .await
            .unwrap();
        let copies = [(active, blake3::hash(&bytes))];
        let legacy = old
            .put_terminal_receipt("current", id, bytes.clone())
            .await
            .unwrap();
        split.retire_terminal_receipts(id, &copies).await.unwrap();
        assert_eq!(old.get(&legacy).await.unwrap(), bytes);
        assert!(
            split
                .terminal_receipt_at("current", id)
                .await
                .unwrap()
                .is_none()
        );
        split
            .put_terminal_receipt("current", id, bytes.clone())
            .await
            .unwrap();
        assert_eq!(
            split
                .terminal_receipt_sources("current", &[], id)
                .await
                .unwrap(),
            vec![(copies[0].0.clone(), bytes)]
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
        let legacy = writer.root_sources().last().unwrap();
        assert!(!legacy.writer && !legacy.frozen);
        assert_eq!(reader.get(&old).await.unwrap(), data);
        assert_eq!(legacy.store.list(None).count().await, 1);
        assert!(
            writer
                .terminal_receipt_at("old", id)
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(
            reader
                .terminal_receipt_sources("current", &names, id)
                .await
                .unwrap(),
            vec![copies[0].clone()]
        );
        reader
            .retire_terminal_receipts(id, &[(copies[0].0.clone(), blake3::hash(&data))])
            .await
            .unwrap();
        assert!(
            writer
                .terminal_receipt_at("new", id)
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            writer
                .terminal_receipts("new")
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap()
                .is_empty()
        );
        let replacement = Bytes::from_static(b"new evidence");
        writer
            .put_terminal_receipt("new", id, replacement.clone())
            .await
            .unwrap();
        assert_eq!(
            writer.terminal_receipt_at("new", id).await.unwrap(),
            Some((copies[0].0.clone(), replacement))
        );
        assert_eq!(
            writer
                .terminal_receipts("new")
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap()
                .len(),
            1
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
