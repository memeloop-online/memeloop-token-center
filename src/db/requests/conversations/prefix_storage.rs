//! The observation fingerprint is a view of existing immutable prefix nodes.
//! It is deliberately distinct from the full semantic leaf: inference has
//! used at most 1024 atoms in the current writer; the leaf retains the entire sequence.
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use super::*;

// Direct probes bind the tenant once and one parameter per key. Recursive
// pages still need their own row budget because one seed can yield many rows.
const PREFIX_READ_KEYS: usize = CONVERSATION_INSERT_BATCH_BIND_LIMIT - 1;
// Bound cold random reads per statement. A retry can reuse each completed page.
const COLD_PROBE_KEYS: usize = 128;

#[derive(Debug, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Fingerprint {
    #[serde(deserialize_with = "required_head")]
    pub(crate) context_prefix_v1: Option<String>,
    pub(crate) atom_count: usize,
}

fn required_head<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<String>, D::Error> {
    <Option<String> as serde::Deserialize>::deserialize(deserializer)
}

impl Fingerprint {
    pub(crate) fn from_hashes(hashes: &[String]) -> Self {
        let mut parent = None;
        for hash in hashes {
            parent = Some(crate::conversation::digest_parts(parent.as_deref(), hash));
        }
        Self {
            context_prefix_v1: parent,
            atom_count: hashes.len(),
        }
    }
}

#[derive(Clone)]
pub(crate) struct StoredNode {
    pub(crate) parent: Option<String>,
    pub(crate) atom: String,
    pub(crate) depth: i64,
}

// One per database. Independent reads see committed rows; publish new writes
// only after the PG body transaction commits.
// Node values come from SELECT or RETURNING, never from the request.
// Nodes are append-only and atom identity survives body relocation.
#[derive(Default)]
pub(super) struct CommittedPrefixes(std::sync::Mutex<Probe>);

// Only canonical lowercase hashes round-trip byte-for-byte. Leave all
// other keys to the database, which compares the exact text.
type Digest = [u8; 32];
type ProbeKey = ([u8; 36], Digest);
fn pack(hash: &str) -> Option<Digest> {
    if hash.len() != 64 || hash.bytes().any(|b| b.is_ascii_uppercase()) {
        return None;
    }
    Some(*blake3::Hash::from_hex(hash).ok()?.as_bytes())
}

fn unpack(hash: Digest) -> String {
    blake3::Hash::from_bytes(hash).to_hex().to_string()
}

fn probe_key(tenant: &str, hash: &str) -> Option<ProbeKey> {
    Some((tenant.as_bytes().try_into().ok()?, pack(hash)?))
}

#[derive(Clone, Copy)]
struct PackedNode {
    parent: Option<Digest>,
    atom: Digest,
    depth: i64,
}

impl PackedNode {
    fn from_row(row: &StoredNode) -> Option<Self> {
        Some(Self {
            parent: match row.parent.as_deref() {
                Some(hash) => Some(pack(hash)?),
                None => None,
            },
            atom: pack(&row.atom)?,
            depth: row.depth,
        })
    }

    fn expand(self) -> StoredNode {
        StoredNode {
            parent: self.parent.map(unpack),
            atom: unpack(self.atom),
            depth: self.depth,
        }
    }
}

// Per database, not per tenant. At capacity the two LRUs hold 27 MiB
// of inline keys and values, excluding map overhead; no text or bodies.
const PROBE_CAPACITY: usize = 131_072;
struct Probe {
    atoms: hashlink::LruCache<ProbeKey, ()>,
    nodes: hashlink::LruCache<ProbeKey, PackedNode>,
}

impl Default for Probe {
    fn default() -> Self {
        Self {
            atoms: hashlink::LruCache::new(PROBE_CAPACITY),
            nodes: hashlink::LruCache::new(PROBE_CAPACITY),
        }
    }
}

impl CommittedPrefixes {
    // A lease retry has a leaf but no longer owns the original batch.
    // Return a complete chain or nothing: a partial hit would suppress the
    // recursive SQL seed. The normal verify_batch still checks every edge.
    pub(super) fn recall_leaf(&self, tenant: &str, leaf: &str) -> Option<PrefixPaths> {
        let mut paths = PrefixPaths::default();
        let mut cache = self.0.try_lock().ok()?;
        let (scope, mut cursor) = probe_key(tenant, leaf)?;
        loop {
            let node = *cache.nodes.get(&(scope, cursor))?;
            if paths.nodes.insert(unpack(cursor), node.expand()).is_some() {
                return None;
            }
            match node.parent {
                Some(hash) => cursor = hash,
                None => return Some(paths),
            }
        }
    }

    pub(super) fn remember_read(&self, prepared: &PreparedCandidatePaths) {
        self.remember(
            &prepared.tenant_id,
            std::iter::empty(),
            prepared.paths.nodes.iter(),
        );
    }

    pub(super) fn remember_committed(
        &self,
        tenant: &str,
        atoms: &[SemanticAtom],
        paths: &PrefixPaths,
    ) {
        // Each atom either existed or was inserted (ON CONFLICT included).
        // Deferred node conflicts are deliberately absent until read back.
        self.remember(
            tenant,
            atoms.iter().map(|atom| &atom.content_hash),
            paths.nodes.iter(),
        );
    }

    fn remember<'a>(
        &self,
        tenant: &str,
        atoms: impl Iterator<Item = &'a String>,
        nodes: impl Iterator<Item = (&'a String, &'a StoredNode)>,
    ) {
        let Ok(mut cache) = self.0.try_lock() else {
            return;
        };
        for hash in atoms.take(PROBE_CAPACITY) {
            if let Some(key) = probe_key(tenant, hash) {
                cache.atoms.insert(key, ());
            }
        }
        for (hash, node) in nodes.take(PROBE_CAPACITY) {
            if let Some(key) = probe_key(tenant, hash)
                && cache.nodes.get(&key).is_none()
                && let Some(packed) = PackedNode::from_row(node)
            {
                cache.nodes.insert(key, packed);
            }
        }
    }
}

#[derive(Default)]
pub(crate) struct PrefixPaths {
    nodes: HashMap<String, StoredNode>,
    verified: bool,
    // Only concurrent inserts missed by the lookup need a later read.
    deferred_keys: Option<Vec<String>>,
    // Worker-only pre-probe result, consumed when content is inserted.
    known_atoms: Option<HashSet<String>>,
    #[cfg(test)]
    pub(super) page_sizes: Vec<usize>,
    #[cfg(test)]
    node_probe_sizes: Vec<usize>,
    #[cfg(test)]
    atom_probe_sizes: Vec<usize>,
}

fn invalid_path() -> AppError {
    AppError::Conflict("conversation prefix path is missing or inconsistent".into())
}

impl PrefixPaths {
    pub(super) fn contains_node(&self, hash: &str) -> bool {
        self.nodes.contains_key(hash)
    }

    pub(crate) fn atom_hashes(&self) -> impl Iterator<Item = &String> {
        self.nodes.values().map(|node| &node.atom)
    }

    #[cfg(test)]
    pub(super) fn node_count(&self) -> usize {
        self.nodes.len()
    }

    pub(super) fn for_worker() -> Self {
        Self {
            deferred_keys: Some(Vec::new()),
            ..Self::default()
        }
    }

    pub(super) async fn probe_committed(
        &mut self,
        connection: &mut crate::db::request_connection::RequestConnection,
        tenant_id: &str,
        atoms: &[crate::conversation::SemanticAtom],
        nodes: &[PrefixNode],
        cache: &CommittedPrefixes,
    ) -> Result<(), sqlx::Error> {
        let mut atom_hashes = HashSet::new();
        let mut missing_atoms = Vec::new();
        let mut missing_nodes = Vec::new();
        {
            let mut guard = cache.0.try_lock().ok();
            for atom in atoms {
                if let Some(cache) = guard.as_mut()
                    && let Some(key) = probe_key(tenant_id, &atom.content_hash)
                    && cache.atoms.get(&key).is_some()
                {
                    atom_hashes.insert(atom.content_hash.clone());
                } else {
                    missing_atoms.push(atom.content_hash.as_str());
                }
            }
            for node in nodes {
                if let Some(cache) = guard.as_mut()
                    && let Some(key) = probe_key(tenant_id, &node.node_hash)
                    && let Some(stored) = cache.nodes.get(&key)
                {
                    self.nodes.insert(node.node_hash.clone(), stored.expand());
                } else {
                    missing_nodes.push(node.node_hash.as_str());
                }
            }
        }
        let mut seen = HashSet::new();
        missing_atoms.retain(|hash| seen.insert(*hash));
        for batch in missing_atoms.chunks(COLD_PROBE_KEYS) {
            #[cfg(test)]
            self.atom_probe_sizes.push(batch.len());
            let found = existing_atoms(connection, tenant_id, batch.iter().copied()).await?;
            if !found.is_empty() {
                cache.remember(tenant_id, found.iter(), std::iter::empty());
            }
            atom_hashes.extend(found);
        }
        for batch in missing_nodes.chunks(COLD_PROBE_KEYS) {
            if self
                .query_keys(connection, tenant_id, batch.iter().copied())
                .await?
                > 0
            {
                cache.remember(
                    tenant_id,
                    std::iter::empty(),
                    batch
                        .iter()
                        .filter_map(|hash| self.nodes.get_key_value(*hash)),
                );
            }
        }
        self.known_atoms = Some(atom_hashes);
        Ok(())
    }

    pub(super) fn take_known_atoms(&mut self) -> Option<HashSet<String>> {
        self.known_atoms.take()
    }

    pub(super) fn extend_rows(&mut self, rows: Vec<AnyRow>) -> Result<(), sqlx::Error> {
        self.verified = false;
        for row in rows {
            self.nodes.insert(
                row.try_get("node_hash")?,
                StoredNode {
                    parent: row.try_get("parent_hash")?,
                    atom: row.try_get("atom_hash")?,
                    depth: row.try_get("depth")?,
                },
            );
        }
        Ok(())
    }

    /// RETURNING covers new nodes only. Read conflicts by known keys, never
    /// substituting input for stored content.
    pub(super) async fn load_conflicts(
        &mut self,
        transaction: &mut Transaction<'_, Any>,
        tenant_id: &str,
        batch: &[PrefixNode],
    ) -> Result<(), ConversationContentError> {
        let missing: Vec<_> = batch
            .iter()
            .map(|n| n.node_hash.as_str())
            .filter(|hash| !self.nodes.contains_key(*hash))
            .collect();
        if let Some(deferred) = &mut self.deferred_keys {
            deferred.extend(missing.into_iter().map(str::to_owned));
            return Ok(());
        }
        self.read_keys(transaction, tenant_id, &missing).await
    }

    // The writer repairs missing keys; conflict readers require every key.
    pub(super) async fn query_keys<'a>(
        &mut self,
        connection: &mut sqlx::AnyConnection,
        tenant_id: &str,
        keys: impl ExactSizeIterator<Item = &'a str>,
    ) -> Result<usize, sqlx::Error> {
        if keys.len() == 0 {
            return Ok(0);
        }
        #[cfg(test)]
        self.node_probe_sizes.push(keys.len());
        let mut query = sqlx::query(sqlx::AssertSqlSafe(select_nodes(keys.len()))).bind(tenant_id);
        for hash in keys {
            query = query.bind(hash);
        }
        let rows = query.fetch_all(connection).await?;
        let count = rows.len();
        self.extend_rows(rows)?;
        Ok(count)
    }

    async fn read_keys(
        &mut self,
        connection: &mut sqlx::AnyConnection,
        tenant_id: &str,
        missing: &[&str],
    ) -> Result<(), ConversationContentError> {
        self.query_keys(connection, tenant_id, missing.iter().copied())
            .await?;
        if missing.iter().any(|hash| !self.nodes.contains_key(*hash)) {
            return Err(invalid_path().into());
        }
        Ok(())
    }

    fn verify_node(&self, hash: &str, node: &StoredNode) -> Result<(), AppError> {
        let parent_depth = match node.parent.as_deref() {
            Some(parent) => self.nodes.get(parent).ok_or_else(invalid_path)?.depth,
            None => 0,
        };
        if node.depth < 1
            || parent_depth != node.depth - 1
            || (node.depth == 1) != node.parent.is_none()
            || crate::conversation::digest_parts(node.parent.as_deref(), &node.atom) != hash
        {
            return Err(invalid_path());
        }
        Ok(())
    }

    // Every edge decreases a positive depth by one and only depth one
    // terminates. Checking each stored edge once proves all paths complete,
    // including shared tails, without walking them again under the write gate.
    fn verify_batch(&mut self, roots: &BTreeMap<String, usize>) -> Result<(), AppError> {
        for hash in roots.keys() {
            self.nodes.get(hash).ok_or_else(invalid_path)?;
        }
        for (hash, node) in &self.nodes {
            self.verify_node(hash, node)?;
        }
        self.verified = true;
        Ok(())
    }

    fn walk(
        &self,
        head: Option<&str>,
        mut visit: impl FnMut(&str, &StoredNode),
    ) -> Result<(), AppError> {
        let mut cursor = head;
        while let Some(hash) = cursor {
            let node = self.nodes.get(hash).ok_or_else(invalid_path)?;
            if !self.verified {
                self.verify_node(hash, node)?;
            }
            visit(hash, node);
            cursor = node.parent.as_deref();
        }
        Ok(())
    }

    pub(crate) fn ancestors(&self, head: Option<&str>) -> Result<HashSet<String>, AppError> {
        let mut result = HashSet::new();
        self.walk(head, |hash, _| {
            result.insert(hash.to_owned());
        })?;
        Ok(result)
    }

    /// With no expected count this reconstructs the complete leaf losslessly.
    /// The fingerprint reader supplies its exact count, never an empty fallback.
    pub(crate) fn hashes(
        &self,
        head: Option<&str>,
        count: Option<usize>,
    ) -> Result<Vec<String>, AppError> {
        let mut hashes = Vec::new();
        self.walk(head, |_, node| hashes.push(node.atom.clone()))?;
        if count.is_some_and(|expected| expected != hashes.len()) {
            return Err(invalid_path());
        }
        hashes.reverse();
        Ok(hashes)
    }
}

pub(crate) fn decode(encoded: &str) -> Result<Fingerprint, AppError> {
    let fingerprint: Fingerprint = serde_json::from_str(encoded).map_err(|_| invalid_path())?;
    if fingerprint.atom_count > MAX_CONVERSATION_FINGERPRINT_ATOMS
        || (fingerprint.atom_count == 0) != fingerprint.context_prefix_v1.is_none()
    {
        return Err(invalid_path());
    }
    Ok(fingerprint)
}

pub(crate) fn candidate_hashes(row: &AnyRow, paths: &PrefixPaths) -> Result<Vec<String>, AppError> {
    let encoded: String = row.try_get("atom_hashes_json")?;
    let fingerprint = decode(&encoded)?;
    paths.hashes(
        fingerprint.context_prefix_v1.as_deref(),
        Some(fingerprint.atom_count),
    )
}

pub(crate) struct PreparedCandidatePaths {
    tenant_id: String,
    roots: BTreeMap<String, usize>,
    paths: PrefixPaths,
}
impl PreparedCandidatePaths {
    pub(crate) async fn load(
        connection: &mut sqlx::AnyConnection,
        tenant_id: String,
        candidates: &[AnyRow],
        leaf: Option<&str>,
        mut paths: PrefixPaths,
    ) -> Result<Self, ConversationContentError> {
        if let Some(keys) = paths.deferred_keys.take() {
            for batch in keys.chunks(PREFIX_READ_KEYS) {
                let missing: Vec<_> = batch.iter().map(String::as_str).collect();
                paths.read_keys(connection, &tenant_id, &missing).await?;
            }
        }
        let roots = candidate_roots(candidates, leaf, &paths)?;
        load_missing_paths(connection, &tenant_id, &roots, &mut paths, true).await?;
        Ok(Self {
            tenant_id,
            roots,
            paths,
        })
    }

    pub(crate) fn for_fresh_candidates(
        &self,
        tenant_id: &str,
        candidates: &[AnyRow],
        leaf: Option<&str>,
    ) -> Result<&PrefixPaths, ConversationContentError> {
        if self.tenant_id != tenant_id {
            return Err(AppError::Conflict(
                "conversation candidates changed during prefix preparation".into(),
            )
            .into());
        }
        if leaf.is_some_and(|hash| !self.roots.contains_key(hash)) {
            return Err(ConversationContentError::CandidatesChanged);
        }
        let required = candidate_roots(candidates, leaf, &self.paths)?;
        if !required.keys().all(|key| self.paths.contains_node(key)) {
            return Err(ConversationContentError::CandidatesChanged);
        }
        // Candidate metadata is always the freshly selected, locked-scope row.
        // Only tenant-scoped content-addressed nodes are reused.
        Ok(&self.paths)
    }
}

fn candidate_roots(
    candidates: &[AnyRow],
    current_leaf: Option<&str>,
    paths: &PrefixPaths,
) -> Result<BTreeMap<String, usize>, ConversationContentError> {
    let mut roots = BTreeMap::new();
    let mut current_prefixes = HashSet::new();
    if let Some(leaf) = current_leaf {
        roots.insert(leaf.to_owned(), 0);
        if candidates.len() > 1 {
            // The fresh graph also contains other branches. Follow only the
            // current leaf, bounding the walk until verify_batch checks edges.
            let mut cursor = Some(leaf);
            for _ in 0..paths.nodes.len() {
                let Some(hash) = cursor else { break };
                let Some(node) = paths.nodes.get(hash) else {
                    break;
                };
                if (1..=MAX_CONVERSATION_FINGERPRINT_ATOMS as i64).contains(&node.depth) {
                    current_prefixes.insert(hash);
                }
                cursor = node.parent.as_deref();
            }
        }
    }
    for row in candidates {
        // A later turn can be archived first. Its fingerprint ends at 1024,
        // but proving a reverse continuation starts at its actual leaf.
        // Only the explicit-session lookup can select a reverse edge.
        if current_leaf.is_some() {
            match row.try_get::<Option<i64>, _>("reverse_depth") {
                Ok(Some(depth)) if depth > MAX_CONVERSATION_FINGERPRINT_ATOMS as i64 => {
                    roots.insert(row.try_get("leaf_node_hash")?, depth as usize);
                }
                Ok(_) | Err(sqlx::Error::ColumnNotFound(_)) => {}
                Err(error) => return Err(error.into()),
            }
        }
        let encoded: String = row.try_get("atom_hashes_json")?;
        let fingerprint = decode(&encoded)?;
        if let Some(head) = fingerprint.context_prefix_v1 {
            // In the eligible fallback window a nonempty exact fingerprint
            // prefix always ends selection (Retry/Continues, or same turn
            // for a conflicting session). Keep that row for count validation.
            let decisive = current_prefixes.contains(head.as_str());
            roots.insert(head, fingerprint.atom_count);
            if decisive {
                break;
            }
        }
    }
    Ok(roots)
}

pub(crate) async fn load_candidate_paths(
    transaction: &mut Transaction<'_, Any>,
    tenant_id: &str,
    candidates: &[AnyRow],
    current_leaf: Option<&str>,
) -> Result<PrefixPaths, ConversationContentError> {
    let mut paths = PrefixPaths::default();
    let roots = candidate_roots(candidates, current_leaf, &paths)?;
    load_missing_paths(transaction, tenant_id, &roots, &mut paths, false).await?;
    Ok(paths)
}

pub(crate) async fn load_paths(
    transaction: &mut Transaction<'_, Any>,
    tenant_id: &str,
    roots: BTreeSet<String>,
) -> Result<PrefixPaths, ConversationContentError> {
    let roots = roots.into_iter().map(|hash| (hash, 0)).collect();
    let mut paths = PrefixPaths::default();
    load_missing_paths(transaction, tenant_id, &roots, &mut paths, false).await?;
    Ok(paths)
}

pub(super) fn placeholders(count: usize) -> String {
    (2..count + 2)
        .map(|index| format!("${index}"))
        .collect::<Vec<_>>()
        .join(",")
}

pub(super) async fn existing_atoms<'a>(
    connection: &mut sqlx::AnyConnection,
    tenant_id: &str,
    hashes: impl ExactSizeIterator<Item = &'a str>,
) -> Result<std::collections::HashSet<String>, sqlx::Error> {
    let statement = format!(
        "SELECT content_hash FROM semantic_atoms WHERE tenant_id = $1 AND content_hash IN ({})",
        placeholders(hashes.len())
    );
    let mut query = sqlx::query(sqlx::AssertSqlSafe(statement)).bind(tenant_id);
    for hash in hashes {
        query = query.bind(hash);
    }
    query
        .fetch_all(connection)
        .await?
        .into_iter()
        .map(|row| row.try_get("content_hash"))
        .collect()
}

fn select_nodes(count: usize) -> String {
    let placeholders = placeholders(count);
    format!(
        "SELECT node_hash, parent_hash, atom_hash, depth FROM context_nodes WHERE tenant_id = $1 AND node_hash IN ({placeholders})"
    )
}

async fn load_missing_paths(
    connection: &mut sqlx::AnyConnection,
    tenant_id: &str,
    roots: &BTreeMap<String, usize>,
    paths: &mut PrefixPaths,
    preloading: bool,
) -> Result<(), ConversationContentError> {
    let mut missing: BTreeMap<_, _> = roots
        .iter()
        .filter(|(hash, _)| !paths.nodes.contains_key(*hash))
        .map(|(hash, depth)| (hash.clone(), *depth))
        .collect();
    let postgres = connection.backend_name() == "PostgreSQL";
    let missing_leaf = missing.values().any(|depth| *depth == 0);
    // A prepared body must already contain its entire leaf. Identity-only
    // readers have no leaf, but their fingerprints have the same known bounds.
    if postgres && !paths.nodes.is_empty() && missing_leaf {
        return Err(invalid_path().into());
    }
    // Synchronous callers can already hold source locks: never add more
    // round trips there. Only the separate preload uses depth bands.
    let paged = preloading && postgres && !missing_leaf;
    let mut known = BTreeMap::new();
    if paged && let Some(&highest) = missing.values().max() {
        // A reverse continuation can join the loaded path beyond the fingerprint.
        for (hash, node) in &paths.nodes {
            if (1..=highest as i64).contains(&node.depth) {
                known.insert(node.depth as usize, hash.clone());
            }
        }
    }
    while !missing.is_empty() {
        // At most 50 candidates plus the current path. UNION collapses common
        // ancestors before recursion, so a shared 1024-atom prefix is visited once,
        // rather than once per observation. Both seed and recursive PK lookups are
        // tenant scoped. No context_nodes scan and no per-candidate SQL.
        // Descending, non-overlapping depth bands let unequal branches join
        // before the next page. Even disjoint roots share one node batch.
        let high = missing.values().copied().max().unwrap();
        let budget = CONVERSATION_INSERT_BATCH_BIND_LIMIT / CONTEXT_NODE_INSERT_BIND_COUNT;
        let low = if paged {
            high.saturating_sub((budget / missing.len()).saturating_sub(1))
                .max(1)
        } else {
            0
        };
        let batch: Vec<_> = missing
            .extract_if(.., |_, depth| *depth >= low)
            .map(|(hash, _)| hash)
            .collect();
        let mut seed = select_nodes(batch.len());
        let mut stop = String::new();
        if paged {
            seed.push_str(&format!(" AND depth BETWEEN {low} AND {high}"));
            stop = format!(" AND child.depth > {low}");
        }
        let shared: Vec<_> = known.range(low..=high).map(|(_, hash)| hash).collect();
        if !shared.is_empty() {
            let first = batch.len() + 2;
            let keys = (first..first + shared.len())
                .map(|index| format!("${index}"))
                .collect::<Vec<_>>()
                .join(",");
            stop.push_str(&format!(" AND child.parent_hash NOT IN ({keys})"));
        }
        let statement = format!(
            "WITH RECURSIVE paths(node_hash, parent_hash, atom_hash, depth) AS ({seed} UNION SELECT parent.node_hash, parent.parent_hash, parent.atom_hash, parent.depth FROM context_nodes parent JOIN paths child ON parent.node_hash = child.parent_hash AND parent.depth = child.depth - 1 WHERE parent.tenant_id = $1{stop}) SELECT node_hash, parent_hash, atom_hash, depth FROM paths"
        );
        let mut query = sqlx::query(sqlx::AssertSqlSafe(statement)).bind(tenant_id);
        for root in batch.iter().chain(shared) {
            query = query.bind(root);
        }
        let started = std::time::Instant::now();
        let rows = query.fetch_all(&mut *connection).await?;
        if paged {
            tracing::debug!(
                stage = "prefix_branch_page",
                low,
                high,
                roots = batch.len(),
                rows = rows.len(),
                elapsed_ms = started.elapsed().as_millis(),
                "conversation archive stage"
            );
        }
        #[cfg(test)]
        paths.page_sizes.push(rows.len());
        if paged && low > 1 {
            for row in &rows {
                if row.try_get::<i64, _>("depth")? == low as i64 {
                    let parent = row
                        .try_get::<Option<String>, _>("parent_hash")?
                        .ok_or_else(invalid_path)?;
                    if !paths.nodes.contains_key(&parent) {
                        missing.insert(parent, low - 1);
                    }
                }
            }
        }
        paths.extend_rows(rows)?;
    }
    paths.verify_batch(roots)?;
    Ok(())
}

#[cfg(test)]
pub(crate) mod tests;
