//! A reviewed request can be readable without a response. Its receipt never
//! constitutes complete semantic coverage or authority to retire raw roots.
use super::*;
use crate::archive::{ConversationBodyReference, SemanticCoverageState, SemanticPublication};
use crate::db::ExactRequestArchiveCopy;
use crate::db::object_bodies::RequestCopyCheck;
use std::collections::BTreeSet;

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct RequestSessionReceipt {
    prior_snapshot_sha256: String,
    response_gap: String,
    leaf: String,
    publication: SemanticPublication,
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct CompletedRequestSessionReceipt {
    completed_snapshot_digest_v1: String,
}

enum RequestCopyProjectionReceipt {
    RequestSession(RequestSessionReceipt),
    Completed(RequestCopyCompletedDigest),
}

struct RequestCopyCompletedDigest {
    digest: String,
    leaf: String,
    fingerprint: prefix_storage::Fingerprint,
}

struct RetainedRequestCopy {
    snapshot: ConversationSemanticSnapshot,
    encoded: String,
    stored_prefix: prefix_storage::PrefixPaths,
    prefix_sha256: String,
}

struct VerifiedRequestPrefix {
    legacy: bool,
    stored_prefix: prefix_storage::PrefixPaths,
    atom_count: usize,
}

struct VerifiedRequestSessionManifest {
    node_hashes: Vec<String>,
    atom_hashes: Vec<String>,
    depth: u64,
}

enum PrefixPlan {
    Reuse(Box<RetainedRequestCopy>),
    Rebuild,
    RebuildBound(String),
    Reject,
}

enum ClaimedPrefix<'a> {
    Rebuilt(&'a ConversationSemanticSnapshot),
    Bound(&'a str),
}

// A capped fingerprint can omit the tail. Use it as a lookup plan only
// when it reconstructs the reviewed leaf; never synthesize stored rows.
fn complete_prefix_keys(leaf: &str, atoms: &[String]) -> Option<Vec<String>> {
    let mut keys = Vec::<String>::with_capacity(atoms.len());
    for atom in atoms {
        keys.push(crate::conversation::digest_parts(
            keys.last().map(String::as_str),
            atom,
        ));
    }
    (keys.last()?.as_str() == leaf).then_some(keys)
}

impl RequestSessionReceipt {
    fn matches(&self, copy: &ExactRequestArchiveCopy, leaf: &str) -> bool {
        self.publication.tenant_id == copy.tenant_id
            && self.publication.request_id == copy.request_id
            && Some(&self.prior_snapshot_sha256) == copy.semantic_snapshot_sha256.as_ref()
            && Some(&self.response_gap) == copy.response_gap.as_ref()
            && self.response_gap == format!("gap://{}/response", copy.request_id)
            && self.leaf == leaf
            && !leaf.is_empty()
    }
}

impl RequestCopyCompletedDigest {
    fn matches(&self, copy: &ExactRequestArchiveCopy) -> bool {
        valid_lower_hex_digest(&self.digest)
            && valid_lower_hex_digest(&self.leaf)
            && self.fingerprint.atom_count != 0
            && self
                .fingerprint
                .context_prefix_v1
                .as_deref()
                .is_some_and(valid_lower_hex_digest)
            && copy.response_gap.as_deref()
                == Some(format!("gap://{}/response", copy.request_id).as_str())
    }
}

impl Database {
    pub(crate) const ARCHIVE_HEARTBEAT_INTERVAL: std::time::Duration =
        std::time::Duration::from_secs(30);

    pub(crate) async fn drive_archive_with_heartbeat<A, R, F>(
        lease_owner: Uuid,
        request_id: Uuid,
        archive: A,
        renew: F,
    ) -> Result<bool, AppError>
    where
        A: std::future::Future<Output = Result<bool, AppError>>,
        R: std::future::Future<Output = Result<bool, AppError>>,
        F: FnMut() -> R,
    {
        Self::drive_archive_with_heartbeat_at_interval(
            lease_owner,
            request_id,
            Self::ARCHIVE_HEARTBEAT_INTERVAL,
            archive,
            renew,
        )
        .await
    }

    async fn drive_archive_with_heartbeat_at_interval<A, R, F>(
        lease_owner: Uuid,
        request_id: Uuid,
        interval: std::time::Duration,
        archive: A,
        mut renew: F,
    ) -> Result<bool, AppError>
    where
        A: std::future::Future<Output = Result<bool, AppError>>,
        R: std::future::Future<Output = Result<bool, AppError>>,
        F: FnMut() -> R,
    {
        tokio::pin!(archive);
        let mut heartbeat = tokio::time::interval(interval);
        heartbeat.tick().await;
        loop {
            tokio::select! {
                biased;
                result = &mut archive => return result,
                _ = heartbeat.tick() => {
                    // An archive write can hold the row lock needed by its
                    // renewal. Keep polling the write while renewal waits so
                    // it can commit and release that lock.
                    tracing::debug!(%request_id, %lease_owner, stage = "archive_heartbeat_renew_start", "conversation archive stage");
                    tokio::select! {
                        biased;
                        result = &mut archive => return result,
                        renewed = renew() => {
                            tracing::debug!(%request_id, %lease_owner, succeeded = renewed.is_ok(), stage = "archive_heartbeat_renew_done", "conversation archive stage");
                            if !renewed? { return Ok(false); }
                        }
                    }
                }
            }
        }
    }

    pub(crate) async fn drive_session_body_archive_with_heartbeat<A>(
        &self,
        lease_owner: Uuid,
        request_id: Uuid,
        archive: A,
    ) -> Result<bool, AppError>
    where
        A: std::future::Future<Output = Result<bool, AppError>>,
    {
        Self::drive_archive_with_heartbeat(lease_owner, request_id, archive, || {
            self.heartbeat_session_body_archive(
                lease_owner,
                request_id,
                Self::ARCHIVE_HEARTBEAT_INTERVAL,
            )
        })
        .await
    }

    async fn drive_session_body_archive_with_heartbeat_at_interval<A>(
        &self,
        lease_owner: Uuid,
        request_id: Uuid,
        interval: std::time::Duration,
        archive: A,
    ) -> Result<bool, AppError>
    where
        A: std::future::Future<Output = Result<bool, AppError>>,
    {
        Self::drive_archive_with_heartbeat_at_interval(
            lease_owner,
            request_id,
            interval,
            archive,
            || self.heartbeat_session_body_archive(lease_owner, request_id, interval),
        )
        .await
    }

    pub async fn project_exact_request_copy(
        &self,
        copy: &ExactRequestArchiveCopy,
    ) -> Result<bool, AppError> {
        self.project_exact_request_copy_at_interval(copy, Self::ARCHIVE_HEARTBEAT_INTERVAL)
            .await
    }

    pub(super) async fn project_exact_request_copy_at_interval(
        &self,
        copy: &ExactRequestArchiveCopy,
        interval: std::time::Duration,
    ) -> Result<bool, AppError> {
        self.verify_reviewed_session_archive_schema().await?;
        let Some(review) = copy.terminal_review(&copy.request.object_locator) else {
            return Ok(false);
        };
        let Some(gap) = copy.response_gap.as_ref() else {
            return Ok(false);
        };
        if !self.exact_request_archive_copy_is_bound(copy).await?
            || !self.exact_request_archive_root_is_readable(copy).await?
        {
            return Ok(false);
        }
        if self.request_copy_projection_matches(copy).await? {
            return Ok(true);
        }
        let bound = match self.retained_request_copy(copy, &review, gap).await? {
            PrefixPlan::RebuildBound(hash) => Some(hash),
            PrefixPlan::Rebuild => None,
            PrefixPlan::Reject => return Ok(false),
            PrefixPlan::Reuse(retained) => {
                let Some((owner, claimed_hash)) = self
                    .claim_request_copy_projection(
                        copy,
                        &review,
                        unix_millis(),
                        ClaimedPrefix::Bound(&retained.prefix_sha256),
                    )
                    .await?
                else {
                    return self.request_copy_projection_matches(copy).await;
                };
                let RetainedRequestCopy {
                    snapshot,
                    encoded,
                    stored_prefix,
                    ..
                } = *retained;
                let archive_write = Box::pin(self.archive_claimed_conversation(
                    owner,
                    copy.request_id,
                    Some(ExactSecondaryWrite {
                        source: ReviewedSource::Request(copy, &claimed_hash),
                        stored_prefix,
                        snapshot: &snapshot,
                        encoded: &encoded,
                    }),
                    None,
                ));
                let result = self
                    .drive_session_body_archive_with_heartbeat_at_interval(
                        owner,
                        copy.request_id,
                        interval,
                        archive_write,
                    )
                    .await;
                return self
                    .finish_exact_request_copy_projection(copy, owner, result)
                    .await;
            }
        };
        let archive = self.body_archive()?;
        let context = self.session_body_locators(copy.request_id).await?;
        if context.tenant_id != copy.tenant_id || !context.response_complete {
            return Ok(false);
        }
        let Some(body) = archive
            .prepare_session_body_with_exact_sources(
                Some(self.clone()),
                copy.tenant_id,
                copy.request_id,
                context.hints,
                copy.request.object_locator.clone(),
                None,
                false,
                None,
            )
            .await?
        else {
            return Ok(false);
        };
        let snapshot = archived_session_snapshot(&body.atoms, &body.nodes);
        let Some(leaf) = snapshot.leaf.clone() else {
            return Ok(false);
        };
        let receipt = RequestSessionReceipt {
            prior_snapshot_sha256: review.semantic_snapshot_sha256.to_owned(),
            response_gap: gap.clone(),
            leaf,
            publication: body.publication,
        };
        if body.coverage_complete || !self.request_session_readable(copy, &receipt).await? {
            return Ok(false);
        }
        let mut encoded = serde_json::to_value(&snapshot)
            .map_err(|_| AppError::storage("semantic_snapshot_invalid"))?;
        encoded["request_only_session_v1"] = serde_json::to_value(&receipt)
            .map_err(|_| AppError::storage("semantic_publication_invalid"))?;

        let now = unix_millis();
        // Claim after streaming, never across storage I/O. The final projector
        // transaction fences both locators, the hold and snapshot again.
        let Some((owner, claimed_hash)) = self
            .claim_request_copy_projection(
                copy,
                &review,
                now,
                bound
                    .as_deref()
                    .map_or(ClaimedPrefix::Rebuilt(&snapshot), ClaimedPrefix::Bound),
            )
            .await?
        else {
            return self.request_copy_projection_matches(copy).await;
        };
        let encoded = encoded.to_string();
        let archive_write = Box::pin(self.store_reviewed_body(
            owner,
            ReviewedSource::Request(copy, &claimed_hash),
            body.atoms,
            &body.nodes,
            &body.media,
            &snapshot,
            &encoded,
        ));
        let result = self
            .drive_session_body_archive_with_heartbeat_at_interval(
                owner,
                copy.request_id,
                interval,
                archive_write,
            )
            .await;
        self.finish_exact_request_copy_projection(copy, owner, result)
            .await
    }

    pub(super) async fn finish_exact_request_copy_projection(
        &self,
        copy: &ExactRequestArchiveCopy,
        owner: Uuid,
        result: Result<bool, AppError>,
    ) -> Result<bool, AppError> {
        if !matches!(result, Ok(true)) {
            sqlx::query(
                "UPDATE conversation_projection_outbox SET terminal_lease_owner=NULL,
                terminal_lease_expires_at=NULL WHERE request_id=$1 AND terminal_lease_owner=$2
                AND projected_at IS NULL",
            )
            .bind(copy.request_id.to_string())
            .bind(owner.to_string())
            .execute(&self.pool)
            .await?;
        }
        match result {
            Ok(_) => self.request_copy_projection_matches(copy).await,
            Err(error) => Err(error),
        }
    }

    async fn retained_request_copy(
        &self,
        copy: &ExactRequestArchiveCopy,
        review: &ReviewedTerminalBody<'_>,
        gap: &str,
    ) -> Result<PrefixPlan, AppError> {
        let previous = sqlx::query_scalar::<_, Option<String>>(
            "SELECT semantic_snapshot_json FROM conversation_projection_outbox
             WHERE request_id=$1 AND projected_at IS NULL AND semantic_payload_snapshot_json IS NULL
               AND (terminal_lease_expires_at<=$2 OR
                 (terminal_lease_owner IS NULL AND terminal_lease_expires_at IS NULL))",
        )
        .bind(copy.request_id.to_string())
        .bind(unix_millis())
        .fetch_optional(&self.pool)
        .await?
        .flatten();
        let Some(previous) = previous else {
            return Ok(PrefixPlan::Rebuild);
        };
        let empty = serde_json::to_string(&archived_session_snapshot(&[], &[]))
            .map_err(|_| AppError::storage("semantic_snapshot_invalid"))?;
        if previous == empty || previous == "{}" {
            return Ok(PrefixPlan::Rebuild);
        }
        use sha2::{Digest, Sha256};
        let claimed_hash = format!("{:x}", Sha256::digest(previous.as_bytes()));
        let empty_hash = format!("{:x}", Sha256::digest(empty.as_bytes()));
        if claimed_hash != review.semantic_snapshot_sha256
            && empty_hash != review.semantic_snapshot_sha256
        {
            return Ok(PrefixPlan::Reject);
        }
        let Some(snapshot) = retained_prefix_snapshot(&previous) else {
            return Ok(PrefixPlan::Reject);
        };
        let leaf = snapshot.leaf.as_deref().unwrap_or_default();
        let Some(verified) = self
            .readable_request_prefix(copy, leaf, Some(&snapshot))
            .await?
        else {
            // A snapshot can precede the first SQL insert. Only an identical
            // rebuild can fill it; never reuse conflicting persisted atoms.
            if sqlx::query(
                "SELECT node_hash FROM context_nodes WHERE tenant_id=$1 AND node_hash=$2",
            )
            .bind(copy.tenant_id.to_string())
            .bind(leaf)
            .fetch_optional(&self.pool)
            .await?
            .is_none()
            {
                return Ok(PrefixPlan::Rebuild);
            }
            return Ok(PrefixPlan::Reject);
        };
        let archive = self.body_archive()?;
        let Some(authority) = archive
            .semantic_archive_authority(copy.tenant_id, copy.request_id, leaf)
            .await?
        else {
            // The review binds the exact previous graph independently of
            // its atom encoding. Rebuild only from the bound raw request;
            // the claim rechecks the previous bytes after storage I/O.
            if claimed_hash == review.semantic_snapshot_sha256 {
                return Ok(PrefixPlan::RebuildBound(claimed_hash));
            }
            if !verified.legacy {
                return Ok(PrefixPlan::Rebuild);
            }
            // A valid tenant graph is not a request binding. An empty review
            // only authorizes a different graph after replaying this exact CAS
            // request with the historical (pre media-substitution) serializer.
            if !self
                .legacy_request_matches(copy, &snapshot, &verified)
                .await?
            {
                return Ok(PrefixPlan::Reject);
            }
            return Ok(PrefixPlan::RebuildBound(claimed_hash));
        };
        let receipt = RequestSessionReceipt {
            prior_snapshot_sha256: review.semantic_snapshot_sha256.to_owned(),
            response_gap: gap.to_owned(),
            leaf: leaf.to_owned(),
            publication: authority.publication,
        };
        if !self.request_session_readable(copy, &receipt).await? {
            return Ok(PrefixPlan::Rebuild);
        }
        let mut encoded = serde_json::to_value(&snapshot)
            .map_err(|_| AppError::storage("semantic_snapshot_invalid"))?;
        encoded["request_only_session_v1"] = serde_json::to_value(&receipt)
            .map_err(|_| AppError::storage("semantic_publication_invalid"))?;
        Ok(PrefixPlan::Reuse(Box::new(RetainedRequestCopy {
            snapshot,
            encoded: encoded.to_string(),
            stored_prefix: verified.stored_prefix,
            prefix_sha256: claimed_hash,
        })))
    }

    async fn legacy_request_matches(
        &self,
        copy: &ExactRequestArchiveCopy,
        snapshot: &ConversationSemanticSnapshot,
        verified: &VerifiedRequestPrefix,
    ) -> Result<bool, AppError> {
        let archive = self.body_archive()?;
        let (raw, _) = archive
            .read_tenant_text_range(copy.tenant_id, &copy.request, 0..copy.request.size_bytes)
            .await?;
        let Ok(document) = serde_json::from_str::<Value>(&raw) else {
            return Ok(false);
        };
        drop(raw);
        let mut body = crate::conversation::SessionBody::from_request_document(document);
        if body.turns.len() != verified.atom_count {
            return Ok(false);
        }
        let hashes = verified
            .stored_prefix
            .hashes(snapshot.leaf.as_deref(), Some(verified.atom_count))?;
        // Media placement is part of the old turn identity. Authenticate the
        // historical locator against bytes decoded from this request, never
        // against a digest supplied only by the retained graph.
        for (turn, part, bytes) in body.take_media_bytes() {
            let digest = blake3::hash(&bytes).to_hex().to_string();
            let size = bytes.len() as u64;
            let locator: Option<String> = sqlx::query_scalar(
                "SELECT object_locator FROM conversation_media_parts
                 WHERE tenant_id=$1 AND turn_id=$2 AND part_index=$3
                   AND content_blake3=$4 AND byte_length=$5",
            )
            .bind(copy.tenant_id.to_string())
            .bind(&hashes[turn])
            .bind(i64::from(body.turns[turn].parts[part].part_index))
            .bind(&digest)
            .bind(size as i64)
            .fetch_optional(&self.pool)
            .await?;
            if let Some(object_locator) = locator {
                let object = crate::archive::CasArchiveObject {
                    object_locator,
                    blake3_digest: digest,
                    size_bytes: size,
                };
                archive
                    .verify_tenant_content(copy.tenant_id, &object)
                    .await?;
                body.set_media_locator(turn, part, object.object_locator);
            }
        }
        let (atoms, nodes, _) = body.into_archive_parts();
        Ok(archived_session_snapshot(&atoms, &nodes) == *snapshot
            && atoms
                .iter()
                .map(|atom| &atom.content_hash)
                .eq(hashes.iter()))
    }

    async fn claim_request_copy_projection(
        &self,
        copy: &ExactRequestArchiveCopy,
        review: &ReviewedTerminalBody<'_>,
        now: i64,
        prefix: ClaimedPrefix<'_>,
    ) -> Result<Option<(Uuid, String)>, AppError> {
        let mut tx = self.begin_write_transaction().await?;
        let Some((prior_owner, prior_expiry, Some(previous))) =
            sqlx::query_as::<_, (Option<String>, Option<i64>, Option<String>)>(
                "SELECT terminal_lease_owner,terminal_lease_expires_at,semantic_snapshot_json
             FROM conversation_projection_outbox
             WHERE request_id=$1 AND projected_at IS NULL AND semantic_payload_snapshot_json IS NULL
               AND (terminal_lease_expires_at<=$2 OR
                 (terminal_lease_owner IS NULL AND terminal_lease_expires_at IS NULL))",
            )
            .bind(copy.request_id.to_string())
            .bind(now)
            .fetch_optional(&mut *tx)
            .await?
        else {
            tx.rollback().await?;
            return Ok(None);
        };
        use sha2::{Digest, Sha256};
        let claimed_hash = format!("{:x}", Sha256::digest(previous.as_bytes()));
        let empty = serde_json::to_string(&archived_session_snapshot(&[], &[]))
            .map_err(|_| AppError::storage("semantic_snapshot_invalid"))?;
        let empty_hash = format!("{:x}", Sha256::digest(empty.as_bytes()));
        let manifest_hash = review.semantic_snapshot_sha256;
        let accepted = match prefix {
            ClaimedPrefix::Bound(expected) => {
                claimed_hash == expected
                    && previous != empty
                    && previous != "{}"
                    && (claimed_hash == manifest_hash || empty_hash == manifest_hash)
            }
            ClaimedPrefix::Rebuilt(snapshot) => {
                if previous == empty || previous == "{}" {
                    claimed_hash == manifest_hash
                } else {
                    (claimed_hash == manifest_hash || empty_hash == manifest_hash)
                        && serde_json::from_str::<serde_json::Value>(&previous).ok()
                            == Some(
                                serde_json::to_value(snapshot)
                                    .map_err(|_| AppError::storage("semantic_snapshot_invalid"))?,
                            )
                }
            }
        };
        if !accepted {
            tx.rollback().await?;
            return Ok(None);
        }
        let claimed_review = ReviewedTerminalBody {
            tenant_id: review.tenant_id,
            key_id: review.key_id,
            request_id: review.request_id,
            created_at: review.created_at,
            expected_terminal_lease_owner: prior_owner.as_deref(),
            expected_terminal_lease_expires_at: prior_expiry,
            semantic_snapshot_sha256: &claimed_hash,
            request_locator: review.request_locator,
            response_locator: review.response_locator,
        };
        if !self
            .lock_reviewed_terminal_body(&mut tx, claimed_review, now)
            .await?
        {
            tx.rollback().await?;
            return Ok(None);
        }
        let owner = Uuid::now_v7();
        let claimed = sqlx::query(
            "UPDATE conversation_projection_outbox
            SET terminal_lease_owner=$1,terminal_lease_expires_at=$2,attempts=attempts+1
            WHERE request_id=$3 AND semantic_payload_snapshot_json IS NULL",
        )
        .bind(owner.to_string())
        .bind(now.saturating_add(CONVERSATION_ARCHIVE_LEASE_MILLIS))
        .bind(copy.request_id.to_string())
        .execute(&mut *tx)
        .await?
        .rows_affected();
        tx.commit().await?;
        Ok((claimed == 1).then_some((owner, claimed_hash)))
    }

    async fn readable_request_prefix(
        &self,
        copy: &ExactRequestArchiveCopy,
        leaf: &str,
        expected: Option<&ConversationSemanticSnapshot>,
    ) -> Result<Option<VerifiedRequestPrefix>, AppError> {
        if !valid_lower_hex_digest(leaf) {
            return Ok(None);
        }
        let paths = if let Some(keys) =
            expected.and_then(|snapshot| complete_prefix_keys(leaf, &snapshot.atom_hashes))
        {
            self.query_request_prefix_paths(copy, &keys).await?
        } else {
            let mut tx = self.pool.begin().await?;
            let result = prefix_storage::load_paths(
                &mut tx,
                &copy.tenant_id.to_string(),
                BTreeSet::from([leaf.to_owned()]),
            )
            .await;
            tx.rollback().await?;
            match result {
                Ok(paths) => paths,
                Err(ConversationContentError::Database(error)) => return Err(error.into()),
                Err(_) => return Ok(None),
            }
        };
        self.verify_readable_request_prefix(copy, leaf, expected, paths)
            .await
    }

    async fn query_request_prefix_paths(
        &self,
        copy: &ExactRequestArchiveCopy,
        keys: &[String],
    ) -> Result<prefix_storage::PrefixPaths, AppError> {
        let tenant = copy.tenant_id.to_string();
        let mut paths = prefix_storage::PrefixPaths::default();
        let mut conn = self.pool.acquire().await?;
        for batch in keys.chunks(CONVERSATION_INSERT_BATCH_BIND_LIMIT - 1) {
            paths
                .query_keys(&mut conn, &tenant, batch.iter().map(String::as_str))
                .await?;
        }
        Ok(paths)
    }

    async fn verify_readable_request_prefix(
        &self,
        copy: &ExactRequestArchiveCopy,
        leaf: &str,
        expected: Option<&ConversationSemanticSnapshot>,
        paths: prefix_storage::PrefixPaths,
    ) -> Result<Option<VerifiedRequestPrefix>, AppError> {
        let (paths, atom_count, mut encoded_atoms, legacy) = {
            // hashes walks the stored edges, checking parent, depth and digest.
            let Ok(all_atom_hashes) = paths.hashes(Some(leaf), None) else {
                return Ok(None);
            };
            if all_atom_hashes.is_empty() {
                return Ok(None);
            }
            if all_atom_hashes
                .iter()
                .any(|digest| !valid_lower_hex_digest(digest))
            {
                return Ok(None);
            }
            let atom_count = all_atom_hashes.len();
            let bounded_atom_hashes: Vec<String> = all_atom_hashes
                .iter()
                .take(MAX_CONVERSATION_FINGERPRINT_ATOMS)
                .cloned()
                .collect();
            if let Some(snapshot) = expected
                && (snapshot.leaf.as_deref() != Some(leaf)
                    || snapshot.payload_digest.is_some()
                    || snapshot.atom_hashes != bounded_atom_hashes)
            {
                return Ok(None);
            }
            let unique: BTreeSet<String> = all_atom_hashes.into_iter().collect();
            let unique: Vec<String> = unique.into_iter().collect();
            let mut encoded_atoms = Vec::with_capacity(unique.len());
            let mut legacy = false;
            for chunk in unique.chunks(128) {
                let placeholders = (2..chunk.len() + 2)
                    .map(|index| format!("${index}"))
                    .collect::<Vec<_>>()
                    .join(",");
                let statement = format!(
                    "SELECT content_hash,content_json FROM semantic_atoms
                     WHERE tenant_id=$1 AND content_hash IN ({placeholders})"
                );
                let mut query =
                    sqlx::query(sqlx::AssertSqlSafe(statement)).bind(copy.tenant_id.to_string());
                for digest in chunk {
                    query = query.bind(digest);
                }
                let rows = query.fetch_all(&self.pool).await?;
                if rows.len() != chunk.len() {
                    return Ok(None);
                }
                let expected_hashes: BTreeSet<&str> = chunk.iter().map(String::as_str).collect();
                let mut seen = BTreeSet::new();
                for row in rows {
                    let content_hash: String = row.try_get("content_hash")?;
                    let content_json: String = row.try_get("content_json")?;
                    if !expected_hashes.contains(content_hash.as_str())
                        || !seen.insert(content_hash.clone())
                    {
                        return Ok(None);
                    }
                    match serde_json::from_str::<ConversationBodyReference>(&content_json) {
                        Ok(reference) => {
                            let historical =
                                reference.conversation_body_v1.blake3_digest != content_hash;
                            if historical && expected.is_none() {
                                return Ok(None);
                            }
                            legacy |= historical;
                            encoded_atoms.push((content_json, historical.then_some(content_hash)));
                        }
                        Err(_)
                            if expected.is_some()
                                && legacy_turn_matches(&content_json, &content_hash) =>
                        {
                            legacy = true;
                        }
                        Err(_) => return Ok(None),
                    }
                }
            }
            (paths, atom_count, encoded_atoms, legacy)
        };
        encoded_atoms.sort();
        for batch in encoded_atoms.chunks(32) {
            let verified = futures_util::future::try_join_all(batch.iter().map(
                |(encoded, historical)| async move {
                    if let Some(hash) = historical {
                        let text = self.read_body_reference(copy.tenant_id, encoded).await?;
                        if !legacy_turn_matches(&text, hash) {
                            return Err(AppError::storage("semantic_atom_identity_mismatch"));
                        }
                    } else {
                        self.read_body_reference_range(copy.tenant_id, encoded, 0, 0)
                            .await?;
                    }
                    Ok(())
                },
            ))
            .await;
            match verified {
                Ok(_) => {}
                Err(AppError::Storage { .. }) => return Ok(None),
                Err(error) => return Err(error),
            }
        }
        Ok(Some(VerifiedRequestPrefix {
            legacy,
            stored_prefix: paths,
            atom_count,
        }))
    }

    async fn completed_request_session_readable(
        &self,
        copy: &ExactRequestArchiveCopy,
        receipt: &RequestCopyCompletedDigest,
    ) -> Result<bool, AppError> {
        if !valid_lower_hex_digest(&receipt.digest)
            || copy.response_gap.as_deref()
                != Some(format!("gap://{}/response", copy.request_id).as_str())
        {
            return Ok(false);
        }
        let archive = self.body_archive()?;
        let revision = match archive
            .published_semantic_revision(copy.tenant_id, copy.request_id, &receipt.leaf)
            .await
        {
            Ok(Some(revision)) => revision,
            Ok(None) => return Ok(false),
            Err(AppError::Storage { .. }) => return Ok(false),
            Err(error) => return Err(error),
        };
        // Publication and manifest identity are verified by this read. The
        // semantic-head/leaf binding is checked by the shared manifest reader.
        let (_, manifest) = match archive
            .semantic_publication_manifest(copy.tenant_id, copy.request_id, revision, None)
            .await
        {
            Ok(manifest) => manifest,
            Err(AppError::Storage { .. }) => return Ok(false),
            Err(error) => return Err(error),
        };
        let Some(manifest) = self
            .verified_request_session_manifest(copy, archive, &manifest, &receipt.leaf, true)
            .await?
        else {
            return Ok(false);
        };
        // Authenticate the expected prefix before accepting historical turn
        // bodies. Their stored bytes include origin, but their atom hash does not.
        if !valid_lower_hex_digest(&receipt.leaf) {
            return Ok(false);
        }
        let fingerprint = prefix_storage::Fingerprint::from_hashes(&manifest.atom_hashes);
        if fingerprint.context_prefix_v1 != receipt.fingerprint.context_prefix_v1
            || fingerprint.atom_count != receipt.fingerprint.atom_count
        {
            return Ok(false);
        }
        let snapshot = ConversationSemanticSnapshot {
            leaf: Some(receipt.leaf.clone()),
            atom_hashes: manifest.atom_hashes,
            payload_digest: None,
        };
        let encoded = serde_json::to_string(&snapshot)
            .map_err(|_| AppError::storage("semantic_snapshot_invalid"))?;
        if blake3::hash(encoded.as_bytes()).to_hex().as_str() != receipt.digest {
            return Ok(false);
        }
        let paths = self
            .query_request_prefix_paths(copy, &manifest.node_hashes)
            .await?;
        let verified = self
            .verify_readable_request_prefix(copy, &receipt.leaf, Some(&snapshot), paths)
            .await?;
        Ok(verified
            .is_some_and(|prefix| u64::try_from(prefix.atom_count).ok() == Some(manifest.depth)))
    }

    async fn request_session_readable(
        &self,
        copy: &ExactRequestArchiveCopy,
        receipt: &RequestSessionReceipt,
    ) -> Result<bool, AppError> {
        let archive = self.body_archive()?;
        if !receipt.matches(copy, &receipt.leaf) {
            return Ok(false);
        }
        let (_, manifest) = match archive
            .semantic_publication_manifest(
                copy.tenant_id,
                copy.request_id,
                receipt.publication.revision,
                Some(&receipt.publication),
            )
            .await
        {
            Ok(manifest) => manifest,
            Err(AppError::Storage { .. }) => return Ok(false),
            Err(error) => return Err(error),
        };
        Ok(self
            .verified_request_session_manifest(copy, archive, &manifest, &receipt.leaf, false)
            .await?
            .is_some())
    }

    async fn verified_request_session_manifest(
        &self,
        copy: &ExactRequestArchiveCopy,
        archive: &crate::archive::ArchiveStore,
        manifest: &crate::archive::SemanticManifestV2,
        leaf: &str,
        collect_prefix: bool,
    ) -> Result<Option<VerifiedRequestSessionManifest>, AppError> {
        let response_capture = match archive
            .raw_capture_reference(copy.tenant_id, copy.request_id, "response")
            .await
        {
            Ok(capture) => capture,
            Err(AppError::Storage { .. }) => return Ok(None),
            Err(error) => return Err(error),
        };
        if response_capture.is_some() {
            return Ok(None);
        }
        let Some(semantic_head) = manifest.semantic_head.as_ref() else {
            return Ok(None);
        };
        if manifest.coverage.coverage_state != SemanticCoverageState::Partial
            || manifest.coverage.observed_terminal
            || !manifest
                .coverage
                .gaps
                .iter()
                .any(|gap| gap == "response_missing")
            || manifest
                .raw_sources
                .as_ref()
                .is_none_or(|raw| raw.request != copy.request || raw.response.is_some())
            || semantic_head.node_hash != leaf
        {
            return Ok(None);
        }
        let mut node_hashes = Vec::new();
        let mut atom_hashes = Vec::new();
        let mut cursor = manifest.instances_head.clone();
        let mut expected_end = Some(semantic_head.depth);
        let mut first = true;
        let mut expected_child: Option<(String, String)> = None;
        while let Some(reference) = cursor {
            let page = match archive
                .get_semantic_instance_page(manifest, &reference)
                .await
            {
                Ok(page) => page,
                Err(AppError::Storage { .. }) => return Ok(None),
                Err(error) => return Err(error),
            };
            let page_end = page.first_ordinal.checked_add(page.instances.len() as u64);
            if page.instances.is_empty()
                || page_end != expected_end
                || page.instances.iter().enumerate().any(|(offset, instance)| {
                    instance.ordinal != page.first_ordinal + offset as u64
                })
                || (first
                    && page
                        .instances
                        .last()
                        .is_none_or(|item| item.node_hash != leaf))
            {
                return Ok(None);
            }
            if collect_prefix {
                for instance in page.instances.iter().rev() {
                    if instance.ordinal < MAX_CONVERSATION_FINGERPRINT_ATOMS as u64 {
                        atom_hashes.push(instance.atom_hash.clone());
                    }
                    node_hashes.push(instance.node_hash.clone());
                }
            }
            for pair in page.instances.windows(2) {
                if crate::conversation::digest_parts(
                    Some(pair[0].node_hash.as_str()),
                    &pair[1].atom_hash,
                ) != pair[1].node_hash
                {
                    return Ok(None);
                }
            }
            if let Some((child_node, child_atom)) = expected_child.as_ref() {
                let Some(parent) = page.instances.last() else {
                    return Ok(None);
                };
                if crate::conversation::digest_parts(Some(parent.node_hash.as_str()), child_atom)
                    != *child_node
                {
                    return Ok(None);
                }
            }
            // A manifest page bounds the working set. Stream independent bodies
            // together instead of paying a cross-node round trip per message.
            for instance in &page.instances {
                if instance.body.blake3_digest != instance.atom_hash {
                    return Ok(None);
                }
            }
            match futures_util::future::try_join_all(
                page.instances
                    .iter()
                    .map(|instance| archive.verify_tenant_content(copy.tenant_id, &instance.body)),
            )
            .await
            {
                Ok(_) => {}
                Err(AppError::Storage { .. }) => return Ok(None),
                Err(error) => return Err(error),
            }
            let Some(head) = page.instances.first() else {
                return Ok(None);
            };
            expected_child = Some((head.node_hash.clone(), head.atom_hash.clone()));
            first = false;
            expected_end = Some(page.first_ordinal);
            cursor = page.previous;
        }
        if first
            || expected_end != Some(0)
            || !expected_child.is_some_and(|(node_hash, atom_hash)| {
                crate::conversation::digest_parts(None, &atom_hash) == node_hash
            })
        {
            return Ok(None);
        }
        if collect_prefix {
            node_hashes.reverse();
            atom_hashes.reverse();
        }
        Ok(Some(VerifiedRequestSessionManifest {
            node_hashes,
            atom_hashes,
            depth: semantic_head.depth,
        }))
    }

    pub(super) async fn bind_request_copy_session(
        &self,
        tx: &mut Transaction<'_, Any>,
        owner: Uuid,
        write: &ExactSecondaryWrite<'_>,
    ) -> Result<bool, ConversationContentError> {
        use sha2::{Digest, Sha256};
        let ReviewedSource::Request(copy, claimed_hash) = write.source else {
            return Ok(false);
        };
        let id = copy.request_id.to_string();
        let lock = if matches!(self.backend, DatabaseBackend::PostgreSql) {
            // Our own heartbeat briefly updates o. Surface contention as 55P03
            // so the prepared writer retries after rollback, not as a missing
            // binding. Other source rows retain their existing skip semantics.
            " FOR UPDATE OF o NOWAIT FOR UPDATE OF r,a SKIP LOCKED"
        } else {
            ""
        };
        let select = format!("SELECT o.semantic_snapshot_json,a.historical_retirement,a.empty_observed_at
            FROM conversation_projection_outbox o
            JOIN request_records r ON r.id=o.request_id AND r.key_id=o.key_id AND r.tenant_id=o.tenant_id
            JOIN archive_staging_attempts a ON a.owner_id=r.id AND a.attempt_id=r.id
            WHERE r.id=$1 AND r.tenant_id=$2 AND r.key_id=$3 AND r.created_at=$4
              AND r.request_object=$5 AND r.response_object=$6 AND r.completed_at IS NOT NULL
              AND r.status_code BETWEEN 200 AND 299 AND r.error_code IS NULL
              AND o.terminal_lease_owner=$7 AND o.terminal_lease_expires_at>=$8
              AND o.projected_at IS NULL AND o.semantic_payload_snapshot_json IS NULL
              AND o.lease_owner='terminal-v118' AND o.lease_expires_at=9223372036854775807
              AND a.owner_kind='proxy_request' AND a.purpose='request' AND a.backend_identity IS NULL
              AND a.state='cleanup_pending' AND a.historical_retirement IS NOT NULL AND a.lease_owner IS NULL
              AND a.lease_token IS NULL AND a.bound_locator IS NULL AND a.lease_expires_at IS NULL
              AND (a.empty_observed_at IS NULL OR a.historical_retirement LIKE 'verified:%')
              AND NOT EXISTS (SELECT 1 FROM response_archive_spools s WHERE s.request_id=r.id
                AND s.state IN ('capturing','pending','uploading'))
              AND EXISTS (SELECT 1 FROM request_record_locators l WHERE l.id=r.id AND l.key_id=r.key_id
                AND l.tenant_id=r.tenant_id AND l.created_at=r.created_at){lock}");
        let Some((original, marker, first_empty)) =
            sqlx::query_as::<_, (Option<String>, String, Option<i64>)>(sqlx::AssertSqlSafe(select))
                .bind(&id)
                .bind(copy.tenant_id.to_string())
                .bind(copy.key_id.to_string())
                .bind(copy.created_at)
                .bind(&copy.request.object_locator)
                .bind(&copy.response_gap)
                .bind(owner.to_string())
                .bind(unix_millis())
                .fetch_optional(&mut **tx)
                .await?
        else {
            return Ok(false);
        };
        if !Self::request_copy_marker_matches(copy, &marker)? {
            return Ok(false);
        }
        if original.is_none_or(|s| format!("{:x}", Sha256::digest(s.as_bytes())) != claimed_hash) {
            return Ok(false);
        }
        // After the first empty the verified marker is also the only alias
        // from frozen history to the migrated CAS root. Preserve it and the
        // grace window. The reaper still fences the current native head.
        if first_empty.is_none()
            && marker.starts_with("verified:")
            && sqlx::query(
                "UPDATE archive_staging_attempts
            SET historical_retirement=$1 WHERE owner_kind='proxy_request' AND owner_id=$2
              AND attempt_id=$2 AND purpose='request' AND historical_retirement=$3",
            )
            .bind(copy.receipt(None)?)
            .bind(&id)
            .bind(marker)
            .execute(&mut **tx)
            .await?
            .rows_affected()
                != 1
        {
            return Ok(false);
        }
        Ok(sqlx::query(
            "UPDATE conversation_projection_outbox SET semantic_snapshot_json=$1
            WHERE request_id=$2 AND terminal_lease_owner=$3 AND projected_at IS NULL",
        )
        .bind(write.encoded)
        .bind(id)
        .bind(owner.to_string())
        .execute(&mut **tx)
        .await?
        .rows_affected()
            == 1)
    }

    pub(crate) async fn request_copy_projection_matches(
        &self,
        copy: &ExactRequestArchiveCopy,
    ) -> Result<bool, AppError> {
        self.read_request_copy_projection(copy, RequestCopyCheck::Recovery)
            .await
    }

    pub(in crate::db) async fn read_request_copy_projection(
        &self,
        copy: &ExactRequestArchiveCopy,
        check: RequestCopyCheck,
    ) -> Result<bool, AppError> {
        if matches!(check, RequestCopyCheck::ReadOnly)
            && !copy
                .semantic_snapshot_sha256
                .as_deref()
                .is_some_and(valid_lower_hex_digest)
        {
            return Ok(false);
        }
        let mut connection = self.pool.acquire().await?;
        let receipt = self
            .request_copy_receipt(&mut connection, copy, false)
            .await?;
        connection.finish();
        match receipt {
            Some(RequestCopyProjectionReceipt::RequestSession(receipt)) => {
                self.request_session_readable(copy, &receipt).await
            }
            // The old completion digest is BLAKE3 over a different snapshot.
            // Only request_only_session_v1 binds the reviewed prior SHA-256.
            Some(RequestCopyProjectionReceipt::Completed(_))
                if matches!(check, RequestCopyCheck::ReadOnly) =>
            {
                Ok(false)
            }
            Some(RequestCopyProjectionReceipt::Completed(receipt)) => {
                self.completed_request_session_readable(copy, &receipt)
                    .await
            }
            None => Ok(false),
        }
    }

    pub(in crate::db) async fn lock_projected_request_copy(
        &self,
        tx: &mut Transaction<'_, Any>,
        copy: &ExactRequestArchiveCopy,
    ) -> Result<bool, AppError> {
        Ok(self.request_copy_receipt(tx, copy, true).await?.is_some())
    }

    async fn request_copy_receipt(
        &self,
        conn: &mut sqlx::AnyConnection,
        copy: &ExactRequestArchiveCopy,
        lock: bool,
    ) -> Result<Option<RequestCopyProjectionReceipt>, AppError> {
        let suffix = if lock && matches!(self.backend, DatabaseBackend::PostgreSql) {
            " FOR UPDATE OF o,c SKIP LOCKED"
        } else {
            ""
        };
        let query = format!(
            "SELECT o.semantic_snapshot_json,c.leaf_node_hash AS leaf,
                    c.atom_hashes_json AS atom_hashes
            FROM conversation_projection_outbox o JOIN conversation_observations c
            ON c.request_id=o.request_id AND c.key_id=o.key_id
            WHERE o.request_id=$1 AND o.tenant_id=$2 AND o.key_id=$3
              AND o.projected_at IS NOT NULL AND o.statistics_outcome='session_body'
              AND o.lease_owner IS NULL AND o.terminal_lease_owner IS NULL{suffix}"
        );
        let Some(row) = sqlx::query(sqlx::AssertSqlSafe(query))
            .bind(copy.request_id.to_string())
            .bind(copy.tenant_id.to_string())
            .bind(copy.key_id.to_string())
            .fetch_optional(conn)
            .await?
        else {
            return Ok(None);
        };
        let Some(leaf) = row.try_get::<Option<String>, _>("leaf")? else {
            return Ok(None);
        };
        let Some(encoded) = row.try_get::<Option<String>, _>("semantic_snapshot_json")? else {
            return Ok(None);
        };
        let Ok(mut value) = serde_json::from_str::<serde_json::Value>(&encoded) else {
            return Ok(None);
        };
        if value.get("request_only_session_v1").is_some() {
            let Some(request_only) = value.get_mut("request_only_session_v1").map(Value::take)
            else {
                return Ok(None);
            };
            let Ok(receipt) = serde_json::from_value::<RequestSessionReceipt>(request_only) else {
                return Ok(None);
            };
            return Ok(receipt
                .matches(copy, &leaf)
                .then_some(RequestCopyProjectionReceipt::RequestSession(receipt)));
        }
        let Ok(receipt) = serde_json::from_value::<CompletedRequestSessionReceipt>(value) else {
            return Ok(None);
        };
        let atom_hashes: String = row.try_get("atom_hashes")?;
        let Ok(fingerprint) = prefix_storage::decode(&atom_hashes) else {
            return Ok(None);
        };
        let receipt = RequestCopyCompletedDigest {
            digest: receipt.completed_snapshot_digest_v1,
            leaf,
            fingerprint,
        };
        Ok(receipt
            .matches(copy)
            .then_some(RequestCopyProjectionReceipt::Completed(receipt)))
    }
}

// Historical turn bodies retained origin, but atom_from_turn_content hashes
// only role and parts. Never accept an arbitrary object as an inline body.
fn legacy_turn_matches(encoded: &str, hash: &str) -> bool {
    let Ok(mut turn) = serde_json::from_str::<Value>(encoded) else {
        return false;
    };
    let Some(fields) = turn.as_object_mut() else {
        return false;
    };
    fields.len() == 3
        && fields.get("role").is_some_and(Value::is_string)
        && fields.get("parts").is_some_and(Value::is_array)
        && matches!(
            fields.remove("origin").as_ref().and_then(Value::as_str),
            Some("request" | "return")
        )
        && blake3::hash(turn.to_string().as_bytes()).to_hex().as_str() == hash
}

fn valid_lower_hex_digest(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

fn retained_prefix_snapshot(encoded: &str) -> Option<ConversationSemanticSnapshot> {
    let value: serde_json::Value = serde_json::from_str(encoded).ok()?;
    let object = value.as_object()?;
    if object
        .keys()
        .any(|key| !matches!(key.as_str(), "leaf" | "atom_hashes" | "payload_digest"))
    {
        return None;
    }
    let snapshot = serde_json::from_value::<ConversationSemanticSnapshot>(value).ok()?;
    let leaf = snapshot.leaf.as_deref()?;
    if !valid_lower_hex_digest(leaf)
        || snapshot.payload_digest.is_some()
        || snapshot.atom_hashes.is_empty()
        || snapshot.atom_hashes.len() > MAX_CONVERSATION_FINGERPRINT_ATOMS
        || snapshot
            .atom_hashes
            .iter()
            .any(|digest| !valid_lower_hex_digest(digest))
    {
        return None;
    }
    Some(snapshot)
}
