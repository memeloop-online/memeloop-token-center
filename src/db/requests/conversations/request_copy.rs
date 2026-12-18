//! A reviewed request can be readable without a response. Its receipt never
//! constitutes complete semantic coverage or authority to retire raw roots.
use super::*;
use crate::archive::{SemanticCoverageState, SemanticPublication};
use crate::db::ExactRequestArchiveCopy;

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct RequestSessionReceipt {
    prior_snapshot_sha256: String,
    response_gap: String,
    leaf: String,
    publication: SemanticPublication,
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

impl Database {
    pub async fn project_exact_request_copy(
        &self,
        copy: &ExactRequestArchiveCopy,
    ) -> Result<bool, AppError> {
        self.verify_reviewed_session_archive_schema().await?;
        let Some(mut review) = copy.terminal_review(&copy.request.object_locator) else {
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
        let archive = self.body_archive()?;
        let (tenant, hints, successful) = self.conversation_object_context(copy.request_id).await?;
        if tenant != copy.tenant_id || !successful {
            return Ok(false);
        }
        let Some(body) = archive
            .prepare_session_body_with_exact_sources(
                Some(self.clone()),
                tenant,
                copy.request_id,
                hints,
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

        // Claim after streaming, never across storage I/O. The final projector
        // transaction fences both locators, the hold and snapshot again.
        let owner = Uuid::now_v7();
        let now = unix_millis();
        let mut tx = self.begin_write_transaction().await?;
        let Some((prior_owner, prior_expiry, Some(previous))) = sqlx::query_as::<_,(Option<String>,Option<i64>,Option<String>)>(
            "SELECT terminal_lease_owner,terminal_lease_expires_at,semantic_snapshot_json FROM conversation_projection_outbox
             WHERE request_id=$1 AND projected_at IS NULL AND (terminal_lease_expires_at<=$2 OR
               (terminal_lease_owner IS NULL AND terminal_lease_expires_at IS NULL))")
            .bind(copy.request_id.to_string()).bind(now).fetch_optional(&mut *tx).await?
        else { return Ok(false) };
        // A previous worker may have saved the prefix before it stopped. Accept
        // only the exact prefix rebuilt from the bound request, never a partial
        // match or a snapshot containing additional receipt fields.
        use sha2::{Digest, Sha256};
        let claimed_hash = format!("{:x}", Sha256::digest(previous.as_bytes()));
        let empty = serde_json::to_string(&archived_session_snapshot(&[], &[]))
            .map_err(|_| AppError::storage("semantic_snapshot_invalid"))?;
        let manifest_hash = review.semantic_snapshot_sha256;
        if previous == empty || previous == "{}" {
            if claimed_hash != manifest_hash {
                return Ok(false);
            }
        } else if (claimed_hash != manifest_hash
            && format!("{:x}", Sha256::digest(empty.as_bytes())) != manifest_hash)
            || serde_json::from_str::<serde_json::Value>(&previous).ok()
                != Some(
                    serde_json::to_value(&snapshot)
                        .map_err(|_| AppError::storage("semantic_snapshot_invalid"))?,
                )
        {
            return Ok(false);
        }
        review.semantic_snapshot_sha256 = &claimed_hash;
        review.expected_terminal_lease_owner = prior_owner.as_deref();
        review.expected_terminal_lease_expires_at = prior_expiry;
        if !self
            .lock_reviewed_terminal_body(&mut tx, review, now)
            .await?
        {
            tx.rollback().await?;
            return Ok(false);
        }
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
        if claimed != 1 {
            return Ok(false);
        }
        let result = self
            .store_reviewed_body(
                owner,
                ReviewedSource::Request(copy, &claimed_hash),
                body.atoms,
                &body.nodes,
                &body.media,
                &snapshot,
                &encoded.to_string(),
            )
            .await;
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
        Ok(result? && self.request_copy_projection_matches(copy).await?)
    }

    async fn request_session_readable(
        &self,
        copy: &ExactRequestArchiveCopy,
        receipt: &RequestSessionReceipt,
    ) -> Result<bool, AppError> {
        let archive = self.body_archive()?;
        if !receipt.matches(copy, &receipt.leaf)
            || archive
                .raw_capture_reference(copy.tenant_id, copy.request_id, "response")
                .await?
                .is_some()
        {
            return Ok(false);
        }
        let (_, manifest) = archive
            .semantic_publication_manifest(
                copy.tenant_id,
                copy.request_id,
                receipt.publication.revision,
                Some(&receipt.publication),
            )
            .await?;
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
            || manifest
                .semantic_head
                .as_ref()
                .is_none_or(|head| head.node_hash != receipt.leaf)
        {
            return Ok(false);
        }
        let mut cursor = manifest.instances_head.clone();
        let mut expected_end = manifest.semantic_head.as_ref().map(|head| head.depth);
        let mut first = true;
        while let Some(reference) = cursor {
            let page = archive
                .get_semantic_instance_page(&manifest, &reference)
                .await?;
            if page.instances.is_empty()
                || page.first_ordinal.checked_add(page.instances.len() as u64) != expected_end
                || (first
                    && page
                        .instances
                        .last()
                        .is_none_or(|item| item.node_hash != receipt.leaf))
            {
                return Ok(false);
            }
            // A manifest page bounds the working set. Stream independent bodies
            // together instead of paying a cross-node round trip per message.
            futures_util::future::try_join_all(
                page.instances
                    .iter()
                    .map(|instance| archive.verify_tenant_content(copy.tenant_id, &instance.body)),
            )
            .await?;
            first = false;
            expected_end = Some(page.first_ordinal);
            cursor = page.previous;
        }
        Ok(!first && expected_end == Some(0))
    }

    pub(super) async fn bind_request_copy_session(
        &self,
        tx: &mut Transaction<'_, Any>,
        owner: Uuid,
        write: &ExactSecondaryWrite<'_>,
    ) -> Result<bool, AppError> {
        use sha2::{Digest, Sha256};
        let ReviewedSource::Request(copy, claimed_hash) = write.source else {
            return Ok(false);
        };
        let id = copy.request_id.to_string();
        let lock = if matches!(self.backend, DatabaseBackend::PostgreSql) {
            " FOR UPDATE OF o,r,a SKIP LOCKED"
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
        let mut connection = self.pool.acquire().await?;
        let receipt = self
            .request_copy_receipt(&mut connection, copy, false)
            .await?;
        connection.finish();
        match receipt {
            Some(receipt) => self.request_session_readable(copy, &receipt).await,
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
    ) -> Result<Option<RequestSessionReceipt>, AppError> {
        let suffix = if lock && matches!(self.backend, DatabaseBackend::PostgreSql) {
            " FOR UPDATE OF o,c SKIP LOCKED"
        } else {
            ""
        };
        let query = format!(
            "SELECT o.semantic_snapshot_json,c.leaf_node_hash AS leaf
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
        let receipt = row
            .try_get::<Option<String>, _>("semantic_snapshot_json")?
            .and_then(|s| serde_json::from_str::<serde_json::Value>(&s).ok())
            .and_then(|mut v| {
                serde_json::from_value::<RequestSessionReceipt>(v["request_only_session_v1"].take())
                    .ok()
            });
        Ok(receipt.filter(|r| r.matches(copy, &leaf)))
    }
}
