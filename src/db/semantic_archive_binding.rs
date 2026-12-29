//! SQL acknowledgement of semantic content is distinct from financial ACK and
//! from object upload. Reviewed pointer repair is separate from retirement.
use super::*;

pub(super) const SEMANTIC_COVERAGE_PAGE: &str =
    "SELECT request_id, tenant_id, semantic_snapshot_json FROM conversation_projection_outbox
     WHERE projected_at IS NOT NULL AND lease_owner='semantic-coverage-v2'
     ORDER BY observed_at, request_id LIMIT 4";

// Same expression tree as the PostgreSQL retirement index; SQLite also
// treats a missing retry clock exactly like the original COALESCE(..., 0).
pub(super) const SEMANTIC_RETIREMENT_PAGE: &str =
    "SELECT request_id, tenant_id, semantic_snapshot_json FROM conversation_projection_outbox
     WHERE projected_at IS NOT NULL AND lease_owner='semantic-raw-retire-v1'
     ORDER BY CASE WHEN lease_expires_at IS NULL THEN CAST('0' AS BIGINT) ELSE lease_expires_at END,
              observed_at, request_id LIMIT 4";

#[cfg(test)]
tokio::task_local! {
    static COVERAGE_FAULT: std::cell::Cell<Option<&'static str>>;
}

#[cfg(test)]
type CoverageReadGates =
    std::collections::HashMap<String, std::sync::Arc<(tokio::sync::Notify, tokio::sync::Notify)>>;

#[cfg(test)]
static COVERAGE_READ_GATES: std::sync::LazyLock<std::sync::Mutex<CoverageReadGates>> =
    std::sync::LazyLock::new(Default::default);

/// Persist only references and digests, never body bytes.
#[derive(Clone, serde::Serialize, serde::Deserialize)]
pub(super) struct HistoricalRetirementReadback {
    pub(super) history: crate::request_history::HistoryIdentity,
    history_revision: i64,
    history_hash: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    shadow_target: Option<ShadowRetirementTarget>,
    #[serde(skip_serializing_if = "Option::is_none")]
    reviewed: Option<ReviewedSessionTarget>,
    request: crate::archive::CasArchiveObject,
    response: crate::archive::CasArchiveObject,
}

#[derive(Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(super) struct ShadowRetirementTarget {
    owner: String,
    epoch: i64,
    pub(super) identity: crate::request_history::HistoryTargetIdentity,
}

#[derive(Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(super) enum RequestCopyAuthority {
    Bound(ShadowRetirementTarget),
    Pinned { activation_epoch: i64 },
}

#[derive(Clone, serde::Serialize, serde::Deserialize)]
struct ReviewedSessionTarget {
    identity: crate::request_history::HistoryTargetIdentity,
    authority: RequestCopyAuthority,
    binding: ReviewedHistoryBinding,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) struct ReviewedHistoryBinding {
    publication: crate::archive::SemanticPublication,
    leaf: String,
    projected_at: i64,
    request: String,
    response: String,
}

/// The reviewed SQL publication fixes both source digests without exporting
/// the manifest or either body. Only valid for an already completed session.
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct PublishedRequestInput {
    publication: crate::archive::SemanticPublication,
    key_id: Uuid,
    created_at: i64,
    semantic_snapshot_sha256: String,
    expected_history_target: crate::request_history::HistoryTargetIdentity,
}

// Reuse the existing durable authority; a configured endpoint alone is not a binding.
const SHADOW_RETIREMENT_TARGET: &str = "SELECT r.owner,r.epoch,r.target_identity,r.read_model_version,r.activation_epoch,a.epoch AS current_activation_epoch FROM request_history_baseline_runs r JOIN request_history_activation a ON a.id=1 JOIN request_history_delivery_control d ON d.id=1 JOIN request_history_state s ON s.id=1 WHERE s.mode='shadow' AND a.phase IN ('drained','legacy') AND ((r.owner=d.owner AND r.epoch=d.epoch AND r.status='active') OR (r.owner=a.baseline_owner AND r.epoch=a.baseline_epoch AND r.status='source_complete')) ORDER BY CASE WHEN r.owner=d.owner AND r.epoch=d.epoch THEN 0 ELSE 1 END LIMIT 1";

fn shadow_retirement_target(
    row: sqlx::any::AnyRow,
) -> Result<Option<ShadowRetirementTarget>, AppError> {
    if row.try_get::<Option<i64>, _>("read_model_version")?
        != Some(crate::request_history::READ_MODEL_VERSION)
        || row.try_get::<Option<i64>, _>("activation_epoch")?
            != Some(row.try_get("current_activation_epoch")?)
    {
        return Ok(None);
    }
    let Some(encoded): Option<String> = row.try_get("target_identity")? else {
        // A current but unbound run shadows any earlier completed run.
        return Ok(None);
    };
    Ok(Some(ShadowRetirementTarget {
        owner: row.try_get("owner")?,
        epoch: row.try_get("epoch")?,
        identity: serde_json::from_str(&encoded)
            .map_err(|_| AppError::storage("historical_retirement_target_invalid"))?,
    }))
}

impl Database {
    pub(super) async fn lock_request_copy_authority(
        &self,
        tx: &mut Transaction<'_, Any>,
        expected: &crate::request_history::HistoryTargetIdentity,
    ) -> Result<Option<RequestCopyAuthority>, AppError> {
        if !matches!(self.backend, DatabaseBackend::PostgreSql) {
            return Ok(None);
        }
        if let Some(bound) = self.lock_shadow_retirement_target(tx).await? {
            return Ok((&bound.identity == expected).then_some(RequestCopyAuthority::Bound(bound)));
        }
        // No baseline may be superseded by a per-object pin. Fence the same
        // control rows used by baseline admission and the activation epoch.
        let epoch = sqlx::query_scalar::<_, i64>(
            "SELECT a.epoch FROM request_history_activation a
             JOIN request_history_state s ON s.id=1 JOIN request_history_delivery_control d ON d.id=1
             WHERE a.id=1 AND s.mode='shadow' AND a.phase='drained'
               AND a.baseline_owner IS NULL AND a.baseline_epoch IS NULL
               AND d.owner IS NULL AND d.epoch=0
               AND NOT EXISTS (SELECT 1 FROM request_history_baseline_runs)
             FOR SHARE OF a,s,d NOWAIT")
            .fetch_optional(&mut **tx).await?;
        Ok(epoch.map(|activation_epoch| RequestCopyAuthority::Pinned { activation_epoch }))
    }

    pub(super) async fn lock_shadow_retirement_target(
        &self,
        tx: &mut Transaction<'_, Any>,
    ) -> Result<Option<ShadowRetirementTarget>, AppError> {
        if !matches!(self.backend, DatabaseBackend::PostgreSql) {
            return Ok(None);
        }
        let guarded = format!("{SHADOW_RETIREMENT_TARGET} FOR SHARE OF s,a,d,r NOWAIT");
        Ok(sqlx::query(sqlx::AssertSqlSafe(guarded))
            .fetch_optional(&mut **tx)
            .await?
            .map(shadow_retirement_target)
            .transpose()?
            .flatten())
    }

    #[cfg(test)]
    pub(crate) async fn wait_raw_archive_gate_for_test(request: Uuid) {
        let gate = COVERAGE_READ_GATES
            .lock()
            .unwrap()
            .remove(&request.to_string());
        if let Some(gate) = gate {
            gate.0.notify_one();
            gate.1.notified().await;
        }
    }

    #[cfg(test)]
    pub(crate) fn gate_coverage_read_for_test(
        request: Uuid,
    ) -> std::sync::Arc<(tokio::sync::Notify, tokio::sync::Notify)> {
        let gate = std::sync::Arc::new((tokio::sync::Notify::new(), tokio::sync::Notify::new()));
        COVERAGE_READ_GATES
            .lock()
            .unwrap()
            .insert(request.to_string(), gate.clone());
        gate
    }

    #[cfg(test)]
    pub(crate) fn clear_coverage_read_gate_for_test(request: Uuid) {
        COVERAGE_READ_GATES
            .lock()
            .unwrap()
            .remove(&request.to_string());
    }

    #[cfg(test)]
    pub(crate) async fn with_semantic_coverage_fault<T>(
        stage: &'static str,
        future: impl std::future::Future<Output = T>,
    ) -> T {
        COVERAGE_FAULT
            .scope(std::cell::Cell::new(Some(stage)), future)
            .await
    }

    #[cfg(test)]
    pub(crate) fn semantic_coverage_test_boundary(stage: &'static str) -> Result<(), AppError> {
        if COVERAGE_FAULT
            .try_with(|fault| {
                if fault.get() == Some(stage) {
                    fault.set(None);
                    true
                } else {
                    false
                }
            })
            .unwrap_or(false)
        {
            return Err(AppError::storage("injected_semantic_coverage_boundary"));
        }
        Ok(())
    }

    pub(crate) async fn retain_semantic_coverage_obligation(
        &self,
        owner: Uuid,
        request: Uuid,
        publication: &crate::archive::SemanticPublication,
    ) -> Result<bool, AppError> {
        let mut tx = self.begin_write_transaction().await?;
        let row = sqlx::query("SELECT semantic_snapshot_json FROM conversation_projection_outbox WHERE request_id=$1 AND projected_at IS NULL AND COALESCE(terminal_lease_owner,lease_owner)=$2")
            .bind(request.to_string()).bind(owner.to_string()).fetch_optional(&mut *tx).await?;
        let Some(row) = row else {
            return Ok(false);
        };
        let old: String = row.try_get("semantic_snapshot_json")?;
        let mut value: serde_json::Value = serde_json::from_str(&old)
            .map_err(|_| AppError::storage("semantic_snapshot_invalid"))?;
        value["semantic_coverage_pending"] = serde_json::to_value(publication)
            .map_err(|_| AppError::storage("semantic_publication_invalid"))?;
        let updated = sqlx::query("UPDATE conversation_projection_outbox SET semantic_snapshot_json=$1 WHERE request_id=$2 AND projected_at IS NULL AND COALESCE(terminal_lease_owner,lease_owner)=$3 AND semantic_snapshot_json=$4")
            .bind(value.to_string()).bind(request.to_string()).bind(owner.to_string()).bind(old).execute(&mut *tx).await?.rows_affected()==1;
        if updated {
            tx.commit().await?;
        } else {
            tx.rollback().await?;
        }
        Ok(updated)
    }

    pub(crate) async fn recover_semantic_coverage(&self) -> Result<(), AppError> {
        self.recover_semantic_coverage_scoped(None).await
    }

    async fn recover_semantic_coverage_scoped(
        &self,
        exact: Option<&crate::db::ExactSecondaryBodyClaim>,
    ) -> Result<(), AppError> {
        let rows = if let Some(exact) = exact {
            sqlx::query("SELECT request_id,tenant_id,semantic_snapshot_json FROM conversation_projection_outbox WHERE projected_at IS NOT NULL AND lease_owner='semantic-coverage-v2' AND request_id=$1 AND tenant_id=$2 AND key_id=$3")
                .bind(exact.request_id.to_string()).bind(exact.tenant_id.to_string())
                .bind(exact.key_id.to_string()).fetch_all(&self.pool).await?
        } else {
            sqlx::query(SEMANTIC_COVERAGE_PAGE)
                .fetch_all(&self.pool)
                .await?
        };
        let archive = self
            .archive
            .as_ref()
            .ok_or_else(|| AppError::storage("semantic_archive_unavailable"))?;
        for row in rows {
            let request: String = row.try_get("request_id")?;
            let tenant: String = row.try_get("tenant_id")?;
            let old: String = row.try_get("semantic_snapshot_json")?;
            let mut value: serde_json::Value = serde_json::from_str(&old)
                .map_err(|_| AppError::storage("semantic_snapshot_invalid"))?;
            let publication: crate::archive::SemanticPublication =
                serde_json::from_value(value["semantic_coverage_pending"].clone())
                    .map_err(|_| AppError::storage("semantic_publication_invalid"))?;
            if publication.tenant_id != parse_uuid(tenant.clone())?
                || publication.request_id != parse_uuid(request.clone())?
            {
                return Err(AppError::storage("semantic_publication_owner_mismatch"));
            }
            #[cfg(test)]
            {
                let gate = COVERAGE_READ_GATES.lock().unwrap().remove(&request);
                if let Some(gate) = gate {
                    gate.0.notify_one();
                    gate.1.notified().await;
                }
            }
            let manifest = archive
                .get_semantic_manifest_streamed(publication.tenant_id, &publication.manifest)
                .await?;
            let Some(head) = manifest.semantic_head else {
                continue;
            };
            let proof = self
                .semantic_archive_binding(
                    parse_uuid(tenant)?,
                    parse_uuid(request.clone())?,
                    &head.node_hash,
                )
                .await?
                .ok_or_else(|| AppError::storage("semantic_binding_missing"))?;
            archive
                .confirm_semantic_coverage(&publication, &proof)
                .await?;
            let next = if manifest.raw_sources.is_some() {
                Some("semantic-raw-retire-v1")
            } else {
                None
            };
            value["semantic_coverage_ack"] = serde_json::json!({
                "publication": publication,
                "leaf_node_hash": head.node_hash,
                "projected_at": proof.projected_at,
            });
            sqlx::query("UPDATE conversation_projection_outbox SET lease_owner=$1, semantic_snapshot_json=$4 WHERE request_id=$2 AND projected_at IS NOT NULL AND tenant_id=$6 AND projected_at=$7 AND statistics_outcome='session_body' AND lease_owner='semantic-coverage-v2' AND semantic_snapshot_json=$3 AND EXISTS (SELECT 1 FROM conversation_observations o JOIN conversation_clusters c ON c.id=o.cluster_id WHERE o.request_id=$2 AND o.key_id=conversation_projection_outbox.key_id AND c.tenant_id=conversation_projection_outbox.tenant_id AND o.leaf_node_hash=$5)")
                .bind(next).bind(request).bind(old).bind(value.to_string()).bind(&head.node_hash).bind(proof.tenant_id.to_string()).bind(proof.projected_at).execute(&self.pool).await?;
        }
        Ok(())
    }

    /// Use the same immutable sources as the semantic publication and the
    /// selected product history reader. No object I/O under database locks.
    pub(super) async fn verify_historical_retirement_readback(
        &self,
        tenant_id: Uuid,
        request_id: Uuid,
        publication: &crate::archive::SemanticPublication,
        review: Option<(&super::ExactSecondaryBodyClaim, Option<&std::path::Path>)>,
    ) -> Result<Option<HistoricalRetirementReadback>, AppError> {
        if publication.tenant_id != tenant_id || publication.request_id != request_id {
            return Ok(None);
        }
        let archive = self.body_archive()?;
        let mut reviewed = None;
        if let Some((exact, file)) = review {
            if let Some(expected) = &exact.expected_history_target {
                let Some(binding) = self.reviewed_history_binding(exact).await? else {
                    return Ok(None);
                };
                if &binding.publication != publication {
                    return Ok(None);
                }
                let mut tx = self.begin_write_transaction().await?;
                let Some(authority) = self.lock_request_copy_authority(&mut tx, expected).await?
                else {
                    return Ok(None);
                };
                tx.commit().await?;
                reviewed = Some(ReviewedSessionTarget {
                    identity: expected.clone(),
                    authority,
                    binding,
                });
            } else if file.is_some() {
                return Ok(None);
            }
        }
        let manifest = match (reviewed.as_ref(), review.and_then(|(_, file)| file)) {
            (Some(pin), Some(file)) => {
                archive
                    .read_reviewed_manifest(publication, &pin.binding.leaf, file)
                    .await?
            }
            _ => {
                archive
                    .get_semantic_manifest_streamed(tenant_id, &publication.manifest)
                    .await?
            }
        };
        let Some(sources) = manifest.raw_sources else {
            return Ok(None);
        };
        let Some(response) = sources.response else {
            return Ok(None);
        };
        let mut connection = self.acquire_request_connection("executor_acquire").await?;
        connection.query_phase(false);
        let row = historical_retirement_row(
            &mut connection,
            self.backend,
            &request_id.to_string(),
            &tenant_id.to_string(),
        )
        .await?;
        connection.finish();
        let Some(row) = row else { return Ok(None) };
        let request_locator: Option<String> = row.try_get("request_object")?;
        let response_locator: Option<String> = row.try_get("response_object")?;
        if request_locator.as_deref() != Some(sources.request.object_locator.as_str())
            || response_locator.as_deref() != Some(response.object_locator.as_str())
        {
            return Ok(None);
        }
        let Some(history_hash): Option<String> = row.try_get("acknowledged_hash")? else {
            return Ok(None);
        };
        let history_revision = row.try_get("head_revision")?;
        let history = crate::request_history::HistoryIdentity {
            tenant_id,
            key_id: parse_uuid(row.try_get("key_id")?)?,
            created_at: row.try_get("created_at")?,
            request_id,
            source: "native".into(),
        };
        let history_error = |_| AppError::storage("historical_retirement_history_read_failed");
        let (reader, shadow_target) = if let Some(pin) = &reviewed {
            let Some(reader) = self.reviewed_history_reader(&pin.identity).await? else {
                return Ok(None);
            };
            (reader, None)
        } else if let Some(reader) = self.history_reader().await.map_err(history_error)? {
            (reader, None)
        } else {
            if review.is_none() || !matches!(self.backend, DatabaseBackend::PostgreSql) {
                return Ok(None);
            }
            let Some(bound) = sqlx::query(SHADOW_RETIREMENT_TARGET)
                .fetch_optional(&self.pool)
                .await?
                .map(shadow_retirement_target)
                .transpose()?
                .flatten()
            else {
                return Ok(None);
            };
            let Some(reader) = crate::request_history::ClickHouse::reader_from_env(
                self.http_clients
                    .handle(crate::http_settings::HttpPurpose::General),
            )
            .map_err(history_error)?
            else {
                return Ok(None);
            };
            if reader.target_identity().await.map_err(history_error)? != bound.identity {
                return Ok(None);
            }
            (reader, Some(bound))
        };
        let Some(snapshot) = reader
            .read_retirement_statistics(&history, history_revision, &history_hash)
            .await
            .map_err(history_error)?
        else {
            return Ok(None);
        };
        let history_archive = &snapshot.read_model["archive"];
        if history_archive["request_object"].as_str() != request_locator.as_deref()
            || history_archive["response_object"].as_str() != response_locator.as_deref()
        {
            return Ok(None);
        }
        archive
            .verify_tenant_content(tenant_id, &sources.request)
            .await?;
        archive.verify_tenant_content(tenant_id, &response).await?;
        Ok(Some(HistoricalRetirementReadback {
            history,
            history_revision,
            history_hash,
            shadow_target,
            reviewed,
            request: sources.request,
            response,
        }))
    }

    pub async fn reviewed_session_input(
        &self,
        bytes: &[u8],
    ) -> Result<super::ExactSecondaryBodyClaim, AppError> {
        if let Ok(claim) = serde_json::from_slice::<super::ExactSecondaryBodyClaim>(bytes) {
            return Ok(claim);
        }
        let invalid = || AppError::storage("reviewed_session_publication_mismatch");
        let input: PublishedRequestInput = serde_json::from_slice(bytes).map_err(|_| invalid())?;
        let identity = crate::request_history::HistoryIdentity {
            request_id: input.publication.request_id,
            tenant_id: input.publication.tenant_id,
            key_id: input.key_id,
            created_at: input.created_at,
            source: "native".into(),
        };
        let binding = Self::read_session_binding(&self.pool, &identity, false)
            .await?
            .filter(|binding| binding.publication == input.publication)
            .ok_or_else(invalid)?;
        let raw = self
            .body_archive()?
            .read_bound_manifest(&binding.publication, &binding.leaf)
            .await?
            .raw_sources
            .ok_or_else(invalid)?;
        let response = raw.response.ok_or_else(invalid)?;
        let id = identity.request_id;
        let old = format!("staging/proxy/{id}/request/{id}/body.json");
        if (binding.request != old && binding.request != raw.request.object_locator)
            || binding.response != response.object_locator
        {
            return Err(invalid());
        }
        Ok(super::ExactSecondaryBodyClaim {
            request_id: id,
            tenant_id: identity.tenant_id,
            key_id: identity.key_id,
            created_at: identity.created_at,
            expected_terminal_lease_owner: None,
            expected_terminal_lease_expires_at: None,
            expected_history_target: Some(input.expected_history_target),
            semantic_snapshot_sha256: input.semantic_snapshot_sha256,
            request: crate::archive::CasArchiveObject {
                object_locator: old,
                ..raw.request.clone()
            },
            response,
            bound_sources: Some((binding, raw.request)),
        })
    }

    pub(crate) async fn reviewed_history_binding(
        &self,
        exact: &crate::db::ExactSecondaryBodyClaim,
    ) -> Result<Option<ReviewedHistoryBinding>, AppError> {
        let current =
            Self::read_session_binding(&self.pool, &Self::reviewed_identity(exact), false).await?;
        Ok(current.filter(|binding| {
            exact
                .bound_sources
                .as_ref()
                .is_none_or(|(pinned, _)| pinned == binding)
        }))
    }

    fn reviewed_identity(
        exact: &super::ExactSecondaryBodyClaim,
    ) -> crate::request_history::HistoryIdentity {
        crate::request_history::HistoryIdentity {
            tenant_id: exact.tenant_id,
            request_id: exact.request_id,
            key_id: exact.key_id,
            created_at: exact.created_at,
            source: "native".into(),
        }
    }

    async fn read_session_binding<'e>(
        connection: impl sqlx::Executor<'e, Database = Any>,
        exact: &crate::request_history::HistoryIdentity,
        lock: bool,
    ) -> Result<Option<ReviewedHistoryBinding>, AppError> {
        let lock = if lock {
            " FOR SHARE OF o,l,r,obs,c NOWAIT"
        } else {
            ""
        };
        let row = sqlx::query(sqlx::AssertSqlSafe(format!("SELECT o.semantic_snapshot_json,o.projected_at,r.request_object,r.response_object,obs.leaf_node_hash
            FROM conversation_projection_outbox o JOIN request_record_locators l ON
              l.id=o.request_id AND l.tenant_id=o.tenant_id AND l.key_id=o.key_id
            JOIN request_records r ON r.id=l.id AND r.tenant_id=l.tenant_id AND r.key_id=l.key_id AND r.created_at=l.created_at
            JOIN conversation_observations obs ON obs.request_id=o.request_id AND obs.key_id=o.key_id
            JOIN conversation_clusters c ON c.id=obs.cluster_id AND c.tenant_id=o.tenant_id
            WHERE o.request_id=$1 AND o.tenant_id=$2 AND o.key_id=$3 AND l.created_at=$4
              AND o.projected_at IS NOT NULL AND o.statistics_outcome='session_body'
              AND r.request_object IS NOT NULL AND r.response_object IS NOT NULL AND obs.leaf_node_hash IS NOT NULL{lock}")))
            .bind(exact.request_id.to_string()).bind(exact.tenant_id.to_string())
            .bind(exact.key_id.to_string()).bind(exact.created_at).fetch_optional(connection).await?;
        let Some(row) = row else { return Ok(None) };
        let snapshot: Option<String> = row.try_get("semantic_snapshot_json")?;
        let Some(snapshot) = snapshot else {
            return Ok(None);
        };
        let value: serde_json::Value = serde_json::from_str(&snapshot)
            .map_err(|_| AppError::storage("semantic_snapshot_invalid"))?;
        let Ok(publication) = serde_json::from_value::<crate::archive::SemanticPublication>(
            value["semantic_coverage_ack"]["publication"].clone(),
        ) else {
            return Ok(None);
        };
        let leaf: String = row.try_get("leaf_node_hash")?;
        let projected_at: i64 = row.try_get("projected_at")?;
        if publication.tenant_id != exact.tenant_id
            || publication.request_id != exact.request_id
            || value["semantic_coverage_ack"]["publication"] != value["semantic_coverage_pending"]
            || value["semantic_coverage_ack"]["leaf_node_hash"].as_str() != Some(leaf.as_str())
            || value["semantic_coverage_ack"]["projected_at"].as_i64() != Some(projected_at)
        {
            return Ok(None);
        }
        Ok(Some(ReviewedHistoryBinding {
            publication,
            leaf,
            projected_at,
            request: row.try_get("request_object")?,
            response: row.try_get("response_object")?,
        }))
    }

    /// May deliver the exact native head only after reading both bodies
    /// behind the committed semantic publication on this same request.
    pub(crate) async fn reviewed_session_body_history_sources(
        &self,
        exact: &crate::db::ExactSecondaryBodyClaim,
        published_manifest: Option<&std::path::Path>,
    ) -> Result<
        Option<(
            ReviewedHistoryBinding,
            [crate::archive::CasArchiveObject; 2],
        )>,
        AppError,
    > {
        if published_manifest.is_some() && exact.expected_history_target.is_none() {
            return Ok(None);
        }
        if published_manifest.is_none() && exact.bound_sources.is_none() {
            self.recover_semantic_coverage_scoped(Some(exact)).await?;
        }
        self.reviewed_session_sources(exact, published_manifest, false)
            .await
    }

    async fn reviewed_session_sources(
        &self,
        exact: &super::ExactSecondaryBodyClaim,
        published_manifest: Option<&std::path::Path>,
        repair_request: bool,
    ) -> Result<
        Option<(
            ReviewedHistoryBinding,
            [crate::archive::CasArchiveObject; 2],
        )>,
        AppError,
    > {
        let Some(binding) = self.reviewed_history_binding(exact).await? else {
            return Ok(None);
        };
        let archive = self.body_archive()?;
        let (request, response) =
            if let (Some((_, request)), None) = (&exact.bound_sources, published_manifest) {
                (request.clone(), exact.response.clone())
            } else {
                let manifest = match published_manifest {
                    Some(file) => {
                        archive
                            .read_reviewed_manifest(&binding.publication, &binding.leaf, file)
                            .await?
                    }
                    None => {
                        archive
                            .read_bound_manifest(&binding.publication, &binding.leaf)
                            .await?
                    }
                };
                let Some(raw) = manifest.raw_sources else {
                    return Ok(None);
                };
                let Some(response) = raw.response else {
                    return Ok(None);
                };
                (raw.request, response)
            };
        if (binding.request != request.object_locator
            && !(repair_request && binding.request == exact.request.object_locator))
            || binding.response != response.object_locator
            || !crate::archive::same_raw_bytes(&exact.request, &request)
            || !crate::archive::same_raw_bytes(&exact.response, &response)
        {
            return Ok(None);
        }
        archive
            .verify_tenant_content(exact.tenant_id, &request)
            .await?;
        archive
            .verify_tenant_content(exact.tenant_id, &response)
            .await?;
        if self.reviewed_history_binding(exact).await?.as_ref() != Some(&binding) {
            return Ok(None);
        }
        Ok(Some((binding, [request, response])))
    }

    /// Repair only the reviewed bare pointer behind an acknowledged publication.
    /// Raw roots may already be retired; the manifest and both CAS bodies must
    /// still be readable. The unverified hold cannot authorize deletion.
    pub async fn bind_reviewed_projected_request(
        &self,
        exact: &super::ExactSecondaryBodyClaim,
        manifest: Option<&std::path::Path>,
    ) -> Result<bool, AppError> {
        use sha2::{Digest, Sha256};
        if manifest.is_none() && exact.bound_sources.is_none() {
            return Ok(false);
        }
        let Some(expected) = exact.expected_history_target.as_ref() else {
            return Ok(false);
        };
        let id = exact.request_id;
        let old = &exact.request.object_locator;
        let Some(proof) = super::object_bodies::VerifiedLegacyStaging::published_request(
            id,
            old,
            &exact.request.blake3_digest,
        ) else {
            return Ok(false);
        };
        if !proof.validates_owner(id)?
            || exact.expected_terminal_lease_owner.is_some()
            || exact.expected_terminal_lease_expires_at.is_some()
        {
            return Ok(false);
        }
        let Some((binding, [request, response])) =
            self.reviewed_session_sources(exact, manifest, true).await?
        else {
            return Ok(false);
        };
        if exact.response != response
            || !self
                .body_archive()?
                .verified_legacy_source(old, &request)
                .await?
            || self.reviewed_history_reader(expected).await?.is_none()
        {
            return Ok(false);
        }
        let mut tx = self.begin_write_transaction().await?;
        if self
            .lock_request_copy_authority(&mut tx, expected)
            .await?
            .is_none()
        {
            return Ok(false);
        }
        let already_bound = binding.request == request.object_locator;
        let snapshot = sqlx::query_scalar::<_, String>(
            "SELECT o.semantic_snapshot_json FROM conversation_projection_outbox o
             JOIN request_records r ON r.id=o.request_id AND r.tenant_id=o.tenant_id AND r.key_id=o.key_id
             WHERE o.request_id=$1 AND o.tenant_id=$2 AND o.key_id=$3 AND r.created_at=$4
               AND (($5=0 AND o.lease_owner IS NULL AND o.lease_expires_at IS NULL)
                    OR ($5=1 AND o.lease_owner='semantic-raw-retire-v1'))
               AND o.terminal_lease_owner IS NULL AND o.terminal_lease_expires_at IS NULL
               AND o.semantic_snapshot_json IS NOT NULL
             FOR UPDATE OF o,r SKIP LOCKED")
            .bind(id.to_string()).bind(exact.tenant_id.to_string()).bind(exact.key_id.to_string())
            .bind(exact.created_at).bind(i64::from(already_bound)).fetch_optional(&mut *tx).await?;
        let Some(snapshot) = snapshot else {
            return Ok(false);
        };
        if format!("{:x}", Sha256::digest(snapshot.as_bytes())) != exact.semantic_snapshot_sha256
            || Self::read_session_binding(&mut *tx, &Self::reviewed_identity(exact), true)
                .await?
                .as_ref()
                != Some(&binding)
        {
            return Ok(false);
        }
        if already_bound {
            return Ok(sqlx::query(
                "SELECT 1 FROM archive_staging_attempts WHERE attempt_id=$1 AND owner_id=$1
                 AND owner_kind='proxy_request' AND purpose='request' AND intent_digest=$2
                 AND backend_identity IS NULL AND historical_retirement=$3 AND state='cleanup_pending'")
                .bind(id.to_string()).bind(&request.blake3_digest).bind(proof.marker()?).fetch_optional(&mut *tx).await?.is_some());
        }
        if !Self::hold_verified_legacy_staging(&mut tx, id, &proof).await? {
            return Ok(false);
        }
        let changed = sqlx::query("UPDATE request_records SET request_object=$1
            WHERE id=$2 AND tenant_id=$3 AND key_id=$4 AND created_at=$5 AND request_object=$6 AND response_object=$7")
            .bind(&request.object_locator).bind(id.to_string()).bind(exact.tenant_id.to_string())
            .bind(exact.key_id.to_string()).bind(exact.created_at).bind(old).bind(&response.object_locator)
            .execute(&mut *tx).await?;
        if changed.rows_affected() != 1 {
            return Ok(false);
        }
        // The completed archive task already surrendered its retirement duty.
        // Restore only that duty for the new hold, never the archive lease.
        let armed = sqlx::query(
            "UPDATE conversation_projection_outbox
            SET lease_owner='semantic-raw-retire-v1'
            WHERE request_id=$1 AND tenant_id=$2 AND key_id=$3 AND projected_at=$4
              AND semantic_snapshot_json=$5 AND lease_owner IS NULL AND lease_expires_at IS NULL",
        )
        .bind(id.to_string())
        .bind(exact.tenant_id.to_string())
        .bind(exact.key_id.to_string())
        .bind(binding.projected_at)
        .bind(snapshot)
        .execute(&mut *tx)
        .await?;
        if armed.rows_affected() != 1 {
            return Ok(false);
        }
        super::history_immutable_outbox::capture_request_in_transaction(&mut tx, &id.to_string())
            .await?;
        tx.commit().await?;
        Ok(true)
    }

    /// Reuse the current product readback before authorizing exactly one old staging attempt.
    pub(crate) async fn prepare_reviewed_staging_cleanup(
        &self,
        exact: &crate::db::ExactSecondaryBodyClaim,
        attempt: Uuid,
        published_manifest: Option<&std::path::Path>,
    ) -> Result<Option<(crate::archive_staging::ArchiveStagingKey, String, bool)>, AppError> {
        let request = exact.request_id.to_string();
        let target = sqlx::query(
            "SELECT historical_retirement, state FROM archive_staging_attempts
            WHERE owner_kind='proxy_request' AND owner_id=$1 AND attempt_id=$2",
        )
        .bind(&request)
        .bind(attempt.to_string())
        .fetch_optional(&self.pool)
        .await?;
        let Some(target) = target else {
            return Ok(None);
        };
        let Some(marker) = target.try_get::<Option<String>, _>("historical_retirement")? else {
            return Ok(None);
        };
        let verified = marker.strip_prefix("verified:");
        let hold: super::archive_staging::HistoricalStagingHold =
            serde_json::from_str(verified.unwrap_or(&marker))
                .map_err(|_| AppError::storage("historical_retirement_hold_invalid"))?;
        let old = match hold.purpose.as_str() {
            "request" => &exact.request,
            "response" => &exact.response,
            _ => return Ok(None),
        };
        if hold.attempt_id != attempt.to_string()
            || hold.old_locator != old.object_locator
            || crate::archive::is_tenant_cas_location(exact.tenant_id, &hold.old_locator)
        {
            return Ok(None);
        }
        let key = crate::archive_staging::ArchiveStagingKey::from_database(
            "proxy_request",
            &request,
            &hold.purpose,
            &hold.attempt_id,
        )?
        .with_backend_identity(hold.backend_identity.as_deref())?;
        crate::archive_staging::validate_bound_locator(key, &hold.old_locator)?;
        if let Some(ack) = &hold.session_v1 {
            let Some(pin) = &ack.reviewed else {
                return Ok(None);
            };
            if verified.is_none()
                || hold.request_copy_v1.is_some()
                || exact.expected_history_target.as_ref() != Some(&pin.identity)
                || exact
                    .bound_sources
                    .as_ref()
                    .is_some_and(|(binding, _)| binding != &pin.binding)
                || ack.history.request_id != exact.request_id
                || ack.history.tenant_id != exact.tenant_id
                || ack.history.key_id != exact.key_id
                || ack.history.created_at != exact.created_at
                || !crate::archive::same_raw_bytes(&exact.request, &ack.request)
                || !crate::archive::same_raw_bytes(&exact.response, &ack.response)
            {
                return Ok(None);
            }
            if let Some(file) = published_manifest {
                self.body_archive()?
                    .read_reviewed_manifest(&pin.binding.publication, &pin.binding.leaf, file)
                    .await?;
            }
            let mut tx = self.begin_write_transaction().await?;
            if !self.reviewed_session_ack_current(&mut tx, ack).await? {
                return Ok(None);
            }
            tx.commit().await?;
            return Ok(Some((
                key,
                marker,
                target.try_get::<String, _>("state")? == "cleaned",
            )));
        }
        // An older verified marker has no per-publication session proof. It
        // cannot be promoted into a detached handoff by a supplied file.
        if hold.request_copy_v1.is_some() || (verified.is_some() && published_manifest.is_some()) {
            return Ok(None);
        }
        if published_manifest.is_none() && exact.bound_sources.is_none() {
            self.recover_semantic_coverage_scoped(Some(exact)).await?;
        }
        let snapshot = sqlx::query_scalar::<_, String>(
            "SELECT semantic_snapshot_json FROM conversation_projection_outbox
            WHERE request_id=$1 AND tenant_id=$2 AND key_id=$3 AND projected_at IS NOT NULL
            AND statistics_outcome='session_body' AND semantic_snapshot_json IS NOT NULL",
        )
        .bind(&request)
        .bind(exact.tenant_id.to_string())
        .bind(exact.key_id.to_string())
        .fetch_optional(&self.pool)
        .await?;
        let Some(snapshot) = snapshot else {
            return Ok(None);
        };
        let value: serde_json::Value = serde_json::from_str(&snapshot)
            .map_err(|_| AppError::storage("semantic_snapshot_invalid"))?;
        let Ok(publication) = serde_json::from_value(value["semantic_coverage_pending"].clone())
        else {
            return Ok(None);
        };
        let Some(readback) = self
            .verify_historical_retirement_readback(
                exact.tenant_id,
                exact.request_id,
                &publication,
                Some((exact, published_manifest)),
            )
            .await?
        else {
            return Ok(None);
        };
        if readback.history.key_id != exact.key_id
            || readback.history.created_at != exact.created_at
            || !crate::archive::same_raw_bytes(&exact.request, &readback.request)
            || !crate::archive::same_raw_bytes(&exact.response, &readback.response)
        {
            return Ok(None);
        }
        if verified.is_none()
            && !self
                .confirm_historical_staging_retirement(
                    &request,
                    &snapshot,
                    &readback,
                    Some((attempt, &marker)),
                )
                .await?
        {
            return Ok(None);
        }
        let cleaned = target.try_get::<String, _>("state")? == "cleaned";
        Ok(Some((
            key,
            if verified.is_some() {
                marker
            } else {
                Self::verified_session_marker(&marker, &readback)?
            },
            cleaned,
        )))
    }

    pub(super) async fn reviewed_history_target_matches(
        &self,
        reader: &crate::request_history::ClickHouse,
        expected: &crate::request_history::HistoryTargetIdentity,
    ) -> Result<bool, AppError> {
        let Some(writer) = crate::request_history::ClickHouse::from_env_role(
            self.http_clients
                .handle(crate::http_settings::HttpPurpose::General),
            "WRITER",
        )?
        else {
            return Ok(false);
        };
        Ok(&reader.target_identity().await? == expected
            && &writer.target_identity().await? == expected)
    }

    async fn reviewed_history_reader(
        &self,
        expected: &crate::request_history::HistoryTargetIdentity,
    ) -> Result<Option<crate::request_history::ClickHouse>, AppError> {
        let Some(reader) = crate::request_history::ClickHouse::reader_from_env(
            self.http_clients
                .handle(crate::http_settings::HttpPurpose::General),
        )?
        else {
            return Ok(None);
        };
        Ok(self
            .reviewed_history_target_matches(&reader, expected)
            .await?
            .then_some(reader))
    }

    fn verified_session_marker(
        marker: &str,
        readback: &HistoricalRetirementReadback,
    ) -> Result<String, AppError> {
        if readback.reviewed.is_none() {
            return Ok(format!("verified:{marker}"));
        }
        let mut hold: super::archive_staging::HistoricalStagingHold = serde_json::from_str(marker)
            .map_err(|_| AppError::storage("historical_retirement_hold_invalid"))?;
        if hold.request_copy_v1.is_some() || hold.session_v1.is_some() {
            return Err(AppError::storage("historical_retirement_hold_invalid"));
        }
        hold.session_v1 = Some(readback.clone());
        let encoded = serde_json::to_string(&hold)
            .map_err(|_| AppError::storage("historical_retirement_receipt_invalid"))?;
        Ok(format!("verified:{encoded}"))
    }

    // The staging worker does not need the history network. Recheck the same
    // durable head, activation and publication under the cleanup proof locks.
    pub(super) async fn reviewed_session_ack_current(
        &self,
        tx: &mut Transaction<'_, Any>,
        ack: &HistoricalRetirementReadback,
    ) -> Result<bool, AppError> {
        let Some(pin) = &ack.reviewed else {
            return Ok(false);
        };
        let h = &ack.history;
        if h.source != "native"
            || ack.history_revision <= 0
            || ack.history_hash.is_empty()
            || pin.binding.request != ack.request.object_locator
            || pin.binding.response != ack.response.object_locator
            || self
                .lock_request_copy_authority(tx, &pin.identity)
                .await?
                .as_ref()
                != Some(&pin.authority)
            || Self::read_session_binding(&mut **tx, h, true)
                .await?
                .as_ref()
                != Some(&pin.binding)
        {
            return Ok(false);
        }
        Ok(sqlx::query_scalar::<_, i64>(
            "SELECT head_revision FROM request_history_identities WHERE source='native' AND request_id=$1
             AND tenant_id=$2 AND key_id=$3 AND created_at=$4 AND head_revision=$5
             AND acknowledged_revision=$5 AND acknowledged_hash=$6 FOR SHARE NOWAIT")
            .bind(h.request_id.to_string()).bind(h.tenant_id.to_string()).bind(h.key_id.to_string())
            .bind(h.created_at).bind(ack.history_revision).bind(&ack.history_hash)
            .fetch_optional(&mut **tx).await?.is_some())
    }

    pub(super) async fn reviewed_session_roots_readable(
        &self,
        ack: &HistoricalRetirementReadback,
    ) -> Result<bool, AppError> {
        let Some(pin) = &ack.reviewed else {
            return Ok(false);
        };
        let manifest = self
            .body_archive()?
            .get_semantic_manifest_streamed(
                ack.history.tenant_id,
                &pin.binding.publication.manifest,
            )
            .await?;
        let Some(raw) = manifest.raw_sources else {
            return Ok(false);
        };
        Ok(manifest.request_id == ack.history.request_id
            && manifest.revision == pin.binding.publication.revision
            && manifest.archive_format_version == pin.binding.publication.archive_format_version
            && manifest
                .semantic_head
                .is_some_and(|head| head.node_hash == pin.binding.leaf)
            && raw.request == ack.request
            && raw.response.as_ref() == Some(&ack.response))
    }

    async fn confirm_historical_staging_retirement(
        &self,
        request: &str,
        snapshot: &str,
        readback: &HistoricalRetirementReadback,
        exact: Option<(Uuid, &str)>,
    ) -> Result<bool, AppError> {
        let mut new_snapshot: serde_json::Value = serde_json::from_str(snapshot)
            .map_err(|_| AppError::storage("semantic_snapshot_invalid"))?;
        if new_snapshot["semantic_coverage_ack"]["publication"]
            != new_snapshot["semantic_coverage_pending"]
            || new_snapshot["semantic_coverage_ack"]["projected_at"]
                .as_i64()
                .is_none()
            || new_snapshot["semantic_coverage_ack"]["leaf_node_hash"]
                .as_str()
                .is_none()
        {
            return Ok(false);
        }
        let markers: Vec<String> = if let Some((attempt, marker)) = exact {
            sqlx::query_scalar("SELECT historical_retirement FROM archive_staging_attempts
                WHERE owner_kind='proxy_request' AND owner_id=$1 AND attempt_id=$2 AND historical_retirement=$3")
                .bind(request).bind(attempt.to_string()).bind(marker).fetch_all(&self.pool).await?
        } else {
            sqlx::query_scalar("SELECT historical_retirement FROM archive_staging_attempts WHERE owner_kind='proxy_request' AND owner_id=$1 AND historical_retirement IS NOT NULL AND historical_retirement NOT LIKE 'verified:%' ORDER BY attempt_id LIMIT 3")
            .bind(request)
            .fetch_all(&self.pool)
            .await?
        };
        if markers.is_empty() || markers.len() > 2 {
            return Ok(false);
        }
        let holds = markers
            .iter()
            .map(|marker| {
                serde_json::from_str::<super::archive_staging::HistoricalStagingHold>(marker)
            })
            .collect::<Result<Vec<_>, _>>()
            .map_err(|_| AppError::storage("historical_retirement_hold_invalid"))?;
        let mut purposes = std::collections::BTreeSet::new();
        for hold in &holds {
            if !purposes.insert(hold.purpose.as_str())
                || !matches!(hold.purpose.as_str(), "request" | "response")
            {
                return Ok(false);
            }
            let key = crate::archive_staging::ArchiveStagingKey::from_database(
                "proxy_request",
                request,
                &hold.purpose,
                &hold.attempt_id,
            )?
            .with_backend_identity(hold.backend_identity.as_deref())?;
            crate::archive_staging::validate_bound_locator(key, &hold.old_locator)?;
            if hold.bare
                && (hold.purpose != "request"
                    || hold.attempt_id != request
                    || hold.backend_identity.is_some()
                    || hold.old_locator
                        != format!("staging/proxy/{request}/request/{request}/body.json"))
            {
                return Ok(false);
            }
        }
        let mut acknowledged = new_snapshot["historical_retirement_ack_v1"]["old_attempts"]
            .as_array()
            .cloned()
            .unwrap_or_default();
        for hold in &holds {
            acknowledged.push(
                serde_json::to_value(hold)
                    .map_err(|_| AppError::storage("historical_retirement_receipt_invalid"))?,
            );
        }
        new_snapshot["historical_retirement_ack_v1"] = serde_json::to_value(readback)
            .map_err(|_| AppError::storage("historical_retirement_receipt_invalid"))?;
        new_snapshot["historical_retirement_ack_v1"]["old_attempts"] =
            serde_json::Value::Array(acknowledged);
        let mut tx = self.begin_write_transaction().await?;
        if readback.reviewed.is_some()
            && !self.reviewed_session_ack_current(&mut tx, readback).await?
        {
            return Ok(false);
        }
        if let Some(expected) = &readback.shadow_target {
            // Keep the authority pinned through the CAS; remote I/O is already complete.
            let current = self.lock_shadow_retirement_target(&mut tx).await?;
            if current.as_ref() != Some(expected) {
                tx.rollback().await?;
                return Ok(false);
            }
        }
        let outbox = sqlx::query("UPDATE conversation_projection_outbox SET semantic_snapshot_json=$1 WHERE request_id=$2 AND tenant_id=$3 AND key_id=$4 AND semantic_snapshot_json=$5 AND projected_at IS NOT NULL AND statistics_outcome='session_body' AND lease_owner='semantic-raw-retire-v1'")
            .bind(new_snapshot.to_string())
            .bind(request)
            .bind(readback.history.tenant_id.to_string())
            .bind(readback.history.key_id.to_string())
            .bind(snapshot)
            .execute(&mut *tx)
            .await?;
        if outbox.rows_affected() != 1 {
            tx.rollback().await?;
            return Ok(false);
        }
        // Serialize against immutable history capture and repeat the exact
        // read fence. This is not a new history revision or delivery request.
        let sql = match self.backend {
            DatabaseBackend::PostgreSql => {
                "SELECT head_revision FROM request_history_identities WHERE source='native' AND request_id=$1 AND tenant_id=$2 AND key_id=$3 AND created_at=$4 AND head_revision=$5 AND acknowledged_revision=$5 AND acknowledged_hash=$6 FOR UPDATE"
            }
            DatabaseBackend::Sqlite => {
                "SELECT head_revision FROM request_history_identities WHERE source='native' AND request_id=$1 AND tenant_id=$2 AND key_id=$3 AND created_at=$4 AND head_revision=$5 AND acknowledged_revision=$5 AND acknowledged_hash=$6"
            }
        };
        let history: Option<i64> = sqlx::query_scalar(sql)
            .bind(request)
            .bind(readback.history.tenant_id.to_string())
            .bind(readback.history.key_id.to_string())
            .bind(readback.history.created_at)
            .bind(readback.history_revision)
            .bind(&readback.history_hash)
            .fetch_optional(&mut *tx)
            .await?;
        if history.is_none() {
            tx.rollback().await?;
            return Ok(false);
        }
        for (hold, marker) in holds.iter().zip(&markers) {
            let released = sqlx::query(
                "UPDATE archive_staging_attempts SET historical_retirement=$14, state='cleanup_pending', bound_locator=NULL, next_cleanup_at=$1, updated_at=$1 WHERE owner_id=$2 AND owner_kind='proxy_request' AND attempt_id=$9 AND purpose=$10 AND backend_identity IS NOT DISTINCT FROM $11 AND historical_retirement=$3 AND ((state='cleanup_pending' AND $13=1 AND bound_locator IS NULL) OR (state='bound' AND $13=0 AND bound_locator=$12)) AND lease_owner IS NULL AND lease_token IS NULL AND lease_expires_at IS NULL AND EXISTS (SELECT 1 FROM request_records WHERE id=$2 AND tenant_id=$4 AND key_id=$5 AND created_at=$6 AND request_object=$7 AND response_object=$8)",
            )
            .bind(unix_millis())
            .bind(request)
            .bind(marker)
            .bind(readback.history.tenant_id.to_string())
            .bind(readback.history.key_id.to_string())
            .bind(readback.history.created_at)
            .bind(&readback.request.object_locator)
            .bind(&readback.response.object_locator)
            .bind(&hold.attempt_id)
            .bind(&hold.purpose)
            .bind(&hold.backend_identity)
            .bind(&hold.old_locator)
            .bind(i64::from(hold.bare))
            .bind(Self::verified_session_marker(marker, readback)?)
            .execute(&mut *tx)
            .await?;
            if released.rows_affected() != 1 {
                tx.rollback().await?;
                return Ok(false);
            }
        }
        tx.commit().await?;
        Ok(true)
    }

    /// Resume retirement independently from archive and finance. The
    /// outbox marker is cleared only after every exact root is a verified
    /// reference-free marker; failures and commit-unknown retain retry duty.
    /// Return true only when a durable transition warrants another page.
    /// Rotating the retry clock of a protected row is not progress.
    pub(crate) async fn recover_semantic_raw_retirement(&self) -> Result<bool, AppError> {
        let archive = self.body_archive()?;
        let rows = sqlx::query(SEMANTIC_RETIREMENT_PAGE)
            .fetch_all(&self.pool)
            .await?;
        let mut advanced = false;
        for row in rows {
            let request: String = row.try_get("request_id")?;
            let tenant: String = row.try_get("tenant_id")?;
            let old: String = row.try_get("semantic_snapshot_json")?;
            let request_id = parse_uuid(request.clone())?;
            let tenant_id = parse_uuid(tenant)?;
            let pending: serde_json::Value = serde_json::from_str(&old)
                .map_err(|_| AppError::storage("semantic_snapshot_invalid"))?;
            let publication: crate::archive::SemanticPublication =
                serde_json::from_value(pending["semantic_coverage_pending"].clone())
                    .map_err(|_| AppError::storage("semantic_publication_invalid"))?;
            if publication.request_id != request_id || publication.tenant_id != tenant_id {
                return Err(AppError::storage("semantic_publication_owner_mismatch"));
            }
            // Reuse the original outbox retry ordering field, so a protected
            // or failing oldest row cannot starve all later retirements.
            sqlx::query("UPDATE conversation_projection_outbox SET lease_expires_at=$1 WHERE request_id=$2 AND projected_at IS NOT NULL AND lease_owner='semantic-raw-retire-v1' AND semantic_snapshot_json=$3")
                .bind(unix_millis()).bind(&request).bind(&old).execute(&self.pool).await?;
            // These short metadata reads end before object-store I/O. A late
            // publisher is fenced separately, and CAS bytes remain readable.
            let busy: i64 = sqlx::query_scalar("SELECT CAST(CASE WHEN EXISTS(SELECT 1 FROM request_archive_spools WHERE request_id=$1 AND (state IN ('capturing','pending','uploading') OR lease_owner IS NOT NULL)) OR EXISTS(SELECT 1 FROM response_archive_spools WHERE request_id=$1 AND (state IN ('capturing','pending','uploading') OR lease_owner IS NOT NULL)) OR EXISTS(SELECT 1 FROM archive_staging_attempts WHERE owner_id=$1 AND state='writing') THEN 1 ELSE 0 END AS BIGINT)")
                .bind(&request).fetch_one(&self.pool).await?;
            // Logical root retirement leaves every CAS object readable. It
            // does not use a global owner scan as physical-GC permission.
            if busy != 0 {
                continue;
            }
            let held: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM archive_staging_attempts WHERE owner_kind='proxy_request' AND owner_id=$1 AND historical_retirement IS NOT NULL AND historical_retirement NOT LIKE 'verified:%'")
                .bind(&request)
                .fetch_one(&self.pool)
                .await?;
            if held != 0 {
                if let Some(readback) = self
                    .verify_historical_retirement_readback(
                        tenant_id,
                        request_id,
                        &publication,
                        None,
                    )
                    .await?
                {
                    advanced |= self
                        .confirm_historical_staging_retirement(&request, &old, &readback, None)
                        .await?;
                }
                // Detached roots use the normal retry on the now-persisted
                // receipt, never the pre-confirmation snapshot.
                continue;
            }
            // Exact Shadow proof frees one old staging key. Current raw and
            // dialogue reads still use the published roots until formal cutover.
            if (!pending["historical_retirement_ack_v1"]["shadow_target"].is_null()
                || !pending["historical_retirement_ack_v1"]["reviewed"].is_null())
                && self
                    .history_reader()
                    .await
                    .map_err(|_| AppError::storage("historical_retirement_history_read_failed"))?
                    .is_none()
            {
                continue;
            }
            let manifest = archive
                .get_semantic_manifest_streamed(tenant_id, &publication.manifest)
                .await?;
            let Some(head) = manifest.semantic_head else {
                continue;
            };
            let proof = self
                .semantic_archive_binding(tenant_id, request_id, &head.node_hash)
                .await?
                .ok_or_else(|| AppError::storage("semantic_binding_missing"))?;
            archive
                .retire_covered_raw_roots(&publication, &proof)
                .await?;
            let cleared = sqlx::query("UPDATE conversation_projection_outbox SET lease_owner=NULL,lease_expires_at=NULL WHERE request_id=$1 AND projected_at IS NOT NULL AND lease_owner='semantic-raw-retire-v1' AND semantic_snapshot_json=$2")
                .bind(request).bind(old).execute(&self.pool).await?;
            advanced |= cleared.rows_affected() == 1;
        }
        Ok(advanced)
    }

    pub(crate) async fn published_semantic_revision(
        &self,
        scope: &SessionContextScope,
    ) -> Result<Option<u64>, AppError> {
        // This leaf belongs to the exact tenant/key/session/request authorized
        // by session_context_scope for this read, rather than the session's
        // latest leaf. Observations do not have a tenant_id column.
        let Some(leaf) = scope.leaf.as_deref() else {
            return Ok(None);
        };
        let archive = self
            .archive
            .as_ref()
            .ok_or_else(|| AppError::storage("semantic_archive_unavailable"))?;
        // The SQL connection is returned before any object-store operation.
        archive
            .published_semantic_revision(scope.tenant_id, scope.request_id, leaf)
            .await
    }

    pub(crate) async fn semantic_archive_binding(
        &self,
        tenant: Uuid,
        request: Uuid,
        expected_node: &str,
    ) -> Result<Option<crate::archive::SemanticBindingProof>, AppError> {
        let row = sqlx::query(
            "SELECT p.projected_at, o.leaf_node_hash FROM conversation_projection_outbox p
             JOIN conversation_observations o ON o.request_id = p.request_id
             WHERE p.request_id = $1 AND p.tenant_id = $2 AND p.projected_at IS NOT NULL
               AND p.statistics_outcome = 'session_body' AND o.leaf_node_hash = $3",
        )
        .bind(request.to_string())
        .bind(tenant.to_string())
        .bind(expected_node)
        .fetch_optional(&self.pool)
        .await?;
        row.map(|row| {
            Ok(crate::archive::SemanticBindingProof {
                tenant_id: tenant,
                request_id: request,
                node_hash: row.try_get("leaf_node_hash")?,
                projected_at: row.try_get("projected_at")?,
            })
        })
        .transpose()
    }
}

async fn historical_retirement_row(
    connection: &mut sqlx::AnyConnection,
    backend: DatabaseBackend,
    request_id: &str,
    tenant_id: &str,
) -> Result<Option<sqlx::any::AnyRow>, sqlx::Error> {
    // The timestamp is only a planning hint. Recheck the locator, both
    // pointers and the acknowledged native head in one statement snapshot.
    let partition = super::requests::request_partition(&mut *connection, backend, request_id)
        .await?
        .qualified();
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT l.key_id,l.created_at,r.request_object,r.response_object,h.head_revision,h.acknowledged_hash
         FROM request_record_locators l
         JOIN request_records r ON r.id=l.id AND r.created_at=l.created_at AND r.tenant_id=l.tenant_id AND r.key_id=l.key_id
         JOIN request_history_identities h ON h.source='native' AND h.request_id=l.id AND h.created_at=l.created_at AND h.tenant_id=l.tenant_id AND h.key_id=l.key_id
         WHERE l.id=$1 AND l.tenant_id=$2 AND h.head_revision=h.acknowledged_revision AND h.head_revision>0{partition}"
    )))
    .persistent(matches!(backend, DatabaseBackend::Sqlite))
    .bind(request_id)
    .bind(tenant_id)
    .fetch_optional(connection)
    .await
}

#[cfg(test)]
#[tokio::test]
async fn postgres_historical_retirement_prunes_unrelated_request_partitions() {
    use sqlx::Connection as _;

    sqlx::any::install_default_drivers();
    let url =
        std::env::var("MTC_TEST_POSTGRES_URL").expect("retirement pruning requires PostgreSQL");
    let mut conn = sqlx::AnyConnection::connect(&url).await.unwrap();
    // Commit fixture DDL before observing the production read's relation locks.
    sqlx::raw_sql(
        "CREATE TEMP TABLE request_record_locators (id TEXT PRIMARY KEY, tenant_id TEXT, key_id TEXT, created_at BIGINT);
         CREATE TEMP TABLE request_records (id TEXT, tenant_id TEXT, key_id TEXT, created_at BIGINT,
             request_object TEXT, response_object TEXT) PARTITION BY RANGE (created_at);
         CREATE TEMP TABLE retirement_target PARTITION OF request_records FOR VALUES FROM (100) TO (200);
         CREATE TEMP TABLE retirement_other PARTITION OF request_records DEFAULT;
         CREATE INDEX ON request_records (id);
         CREATE TEMP TABLE request_history_identities (source TEXT, request_id TEXT, tenant_id TEXT, key_id TEXT,
             created_at BIGINT, head_revision BIGINT, acknowledged_revision BIGINT, acknowledged_hash TEXT);
         INSERT INTO request_record_locators VALUES ('r','t','k',123);
         INSERT INTO request_records VALUES ('r','t','k',123,'req','res'), ('r','t','k',456,'other','other');
         INSERT INTO request_history_identities VALUES ('native','r','t','k',123,2,2,'ack')",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    let mut tx = conn.begin().await.unwrap();
    sqlx::query("SET LOCAL plan_cache_mode = force_generic_plan")
        .execute(&mut *tx)
        .await
        .unwrap();
    let read = async |conn: &mut sqlx::AnyConnection| {
        historical_retirement_row(conn, DatabaseBackend::PostgreSql, "r", "t")
            .await
            .unwrap()
    };
    let row = read(&mut tx).await.unwrap();
    assert_eq!(row.get::<i64, _>("created_at"), 123);
    assert_eq!(row.get::<String, _>("request_object"), "req");
    assert_eq!(row.get::<String, _>("response_object"), "res");
    assert_eq!(row.get::<i64, _>("head_revision"), 2);
    assert_eq!(row.get::<String, _>("acknowledged_hash"), "ack");
    let locks: Vec<String> = sqlx::query_scalar(
        "SELECT c.relname::text FROM pg_locks l JOIN pg_class c ON c.oid=l.relation
         WHERE l.pid=pg_backend_pid() AND l.granted AND c.relnamespace=pg_my_temp_schema()",
    )
    .fetch_all(&mut *tx)
    .await
    .unwrap();
    assert!(locks.iter().any(|name| name == "retirement_target"));
    assert!(
        !locks
            .iter()
            .any(|name| name.starts_with("retirement_other"))
    );

    assert!(
        historical_retirement_row(&mut tx, DatabaseBackend::PostgreSql, "r", "wrong")
            .await
            .unwrap()
            .is_none()
    );
    for change in [
        "UPDATE request_history_identities SET acknowledged_revision=1",
        "UPDATE request_history_identities SET head_revision=0, acknowledged_revision=0",
        "UPDATE request_history_identities SET head_revision=2, acknowledged_revision=2, key_id='other'",
        "UPDATE request_history_identities SET key_id='k', source='archive'",
        "UPDATE request_history_identities SET source='native', created_at=124",
        "UPDATE request_record_locators SET created_at=124",
        "UPDATE request_history_identities SET created_at=123",
        "DELETE FROM request_record_locators",
    ] {
        sqlx::query(change).execute(&mut *tx).await.unwrap();
        assert!(read(&mut tx).await.is_none(), "{change}");
    }
    tx.rollback().await.unwrap();
}
