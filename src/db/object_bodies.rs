use super::*;
use crate::archive::{ArchiveStore, ConversationBodyReference};
use bytes::Bytes;

use super::archive_staging::HistoricalStagingHold;
mod qualified_source;

pub(in crate::db) struct VerifiedLegacyStaging {
    hold: HistoricalStagingHold,
    origin: StagingOrigin,
}

enum StagingOrigin {
    Recorded { updated_at: i64 },
    QualifiedSource(qualified_source::Proof),
    PublishedBareRequest { digest: String },
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum RawBinding {
    Bound,
    Rejected,
    Busy { already_bound: bool },
}

impl RawBinding {
    pub(crate) fn is_bound(&self) -> bool {
        matches!(self, Self::Bound)
    }

    pub(crate) fn busy_locator_match(&self) -> Option<bool> {
        match self {
            Self::Busy { already_bound } => Some(*already_bound),
            Self::Bound | Self::Rejected => None,
        }
    }
}

/// Supply either a live archive claim or the reviewed legacy snapshot digest.
/// A gap is represented by its original nullable SQL value.
#[derive(Clone, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExactRequestArchiveCopy {
    pub tenant_id: Uuid,
    pub key_id: Uuid,
    pub request_id: Uuid,
    pub created_at: i64,
    pub lease_owner: Option<Uuid>,
    pub semantic_snapshot_sha256: Option<String>,
    pub(crate) expected_history_target: Option<crate::request_history::HistoryTargetIdentity>,
    pub old_locator: String,
    pub response_gap: Option<String>,
    pub request: crate::archive::CasArchiveObject,
}

#[derive(Clone, Copy)]
pub(super) enum RequestCopyCheck {
    ReadOnly,
    Recovery,
}

impl ExactRequestArchiveCopy {
    fn valid_locations(&self) -> bool {
        is_bare_legacy_request(self.request_id, "request", &self.old_locator)
            && self
                .response_gap
                .as_ref()
                .is_none_or(|gap| gap == &format!("gap://{}/response", self.request_id))
            && crate::archive::is_tenant_cas_location(self.tenant_id, &self.request.object_locator)
    }

    /// Static manifest check only; live archive and history proofs remain mandatory.
    pub fn has_valid_archive_identity(&self) -> bool {
        self.valid_locations() && self.request.validate_tenant(self.tenant_id).is_ok()
    }

    pub fn has_expected_history_target(&self) -> bool {
        self.expected_history_target.is_some()
    }

    pub(super) fn receipt(
        &self,
        ack: Option<(
            i64,
            &str,
            &super::semantic_archive_binding::RequestCopyAuthority,
        )>,
    ) -> Result<String, AppError> {
        let marker = serde_json::to_string(&HistoricalStagingHold {
            old_locator: self.old_locator.clone(),
            attempt_id: self.request_id.to_string(),
            backend_identity: None,
            purpose: "request".into(),
            bare: true,
            session_v1: None,
            request_copy_v1: ack.map(|(revision, hash, target)| {
                super::archive_staging::RequestCopyAck {
                    exact: self.clone(),
                    revision,
                    hash: hash.to_owned(),
                    target: target.clone(),
                }
            }),
        })
        .map_err(|_| AppError::storage("historical_retirement_receipt_invalid"))?;
        Ok(if ack.is_some() {
            format!("verified:{marker}")
        } else {
            marker
        })
    }

    pub(super) fn terminal_review<'a>(
        &'a self,
        locator: &'a str,
    ) -> Option<super::requests::conversations::ReviewedTerminalBody<'a>> {
        if self.lease_owner.is_some() || !self.valid_locations() {
            return None;
        }
        Some(super::requests::conversations::ReviewedTerminalBody {
            tenant_id: self.tenant_id,
            key_id: self.key_id,
            request_id: self.request_id,
            created_at: self.created_at,
            expected_terminal_lease_owner: None,
            expected_terminal_lease_expires_at: None,
            semantic_snapshot_sha256: self.semantic_snapshot_sha256.as_deref()?,
            request_locator: locator,
            response_locator: self.response_gap.as_deref(),
        })
    }
}

struct VerifiedLegacyBinding {
    key_id: String,
    created_at: i64,
    staging: VerifiedLegacyStaging,
}

pub(super) fn is_bare_legacy_request(request_id: Uuid, side: &str, old: &str) -> bool {
    side == "request" && old == format!("staging/proxy/{request_id}/request/{request_id}/body.json")
}

impl VerifiedLegacyStaging {
    pub(super) fn marker(&self) -> Result<String, AppError> {
        serde_json::to_string(&self.hold)
            .map_err(|_| AppError::storage("historical_retirement_receipt_invalid"))
    }

    pub(super) fn published_request(request: Uuid, old: &str, digest: &str) -> Option<Self> {
        is_bare_legacy_request(request, "request", old).then(|| Self {
            hold: HistoricalStagingHold {
                old_locator: old.to_owned(),
                attempt_id: request.to_string(),
                backend_identity: None,
                purpose: "request".to_owned(),
                bare: true,
                request_copy_v1: None,
                session_v1: None,
            },
            origin: StagingOrigin::PublishedBareRequest {
                digest: digest.to_owned(),
            },
        })
    }

    pub(super) fn validates_owner(&self, request_id: Uuid) -> Result<bool, AppError> {
        let hold = &self.hold;
        let key = crate::archive_staging::ArchiveStagingKey::from_database(
            "proxy_request",
            &request_id.to_string(),
            &hold.purpose,
            &hold.attempt_id,
        )?
        .with_backend_identity(hold.backend_identity.as_deref())?;
        Ok(
            crate::archive_staging::validate_bound_locator(key, &hold.old_locator).is_ok()
                && !crate::archive::CarrierObjectOwner::is_exact_carrier_locator(
                    key,
                    &hold.old_locator,
                ),
        )
    }
}

impl Database {
    pub(crate) async fn resolve_raw_archive_roots(
        &self,
        tenant_id: Uuid,
        refs: crate::model::RequestArchiveRefs,
    ) -> Result<crate::model::RequestArchiveRefs, AppError> {
        let archive = self.body_archive()?;
        let request_id = refs.view.request_id;
        // This detail/history read is already tenant-authorized. Complete SQL
        // metadata acquisition before any object-store operation; inference
        // admission does not depend on semantic archival.
        let leaf: Option<String> = sqlx::query_scalar("SELECT o.leaf_node_hash FROM conversation_observations o JOIN conversation_clusters c ON c.id=o.cluster_id WHERE c.tenant_id=$1 AND o.request_id=$2")
            .bind(tenant_id.to_string()).bind(request_id.to_string()).fetch_optional(&self.pool).await?.flatten();
        let authority = match leaf {
            Some(leaf) => {
                archive
                    .semantic_archive_authority(tenant_id, request_id, &leaf)
                    .await?
            }
            None => None,
        };
        self.resolve_raw_archive_roots_with_semantic_authority(tenant_id, refs, authority)
            .await
    }

    /// Resolve an already authorized immutable history identity against the
    /// current exact committed binding; immutable snapshot bytes stay intact.
    pub(crate) async fn resolve_history_raw_archive_roots(
        &self,
        tenant: Uuid,
        key: Uuid,
        mut refs: crate::model::RequestArchiveRefs,
    ) -> Result<crate::model::RequestArchiveRefs, AppError> {
        let request = refs.view.request_id;
        // A frozen native snapshot can still name the retired bare request.
        // Resolve only that exact, verified alias, never its missing response.
        if is_bare_legacy_request(request, "request", &refs.request_object) {
            let marker = sqlx::query_scalar::<_, String>(
                "SELECT historical_retirement FROM archive_staging_attempts
                 WHERE attempt_id=$1 AND owner_id=$1 AND owner_kind='proxy_request'
                   AND purpose='request' AND backend_identity IS NULL AND historical_retirement LIKE 'verified:%'")
                .bind(request.to_string()).fetch_optional(&self.pool).await?;
            if let Some(encoded) = marker.as_deref().and_then(|s| s.strip_prefix("verified:"))
                && let Some(ack) = serde_json::from_str::<HistoricalStagingHold>(encoded)
                    .map_err(|_| AppError::storage("historical_retirement_hold_invalid"))?
                    .request_copy_v1
                && ack.exact.tenant_id == tenant
                && ack.exact.key_id == key
                && ack.exact.request_id == request
                && ack.exact.created_at == refs.view.created_at
                && ack.exact.old_locator == refs.request_object
                && self
                    .exact_request_archive_root_is_readable(&ack.exact)
                    .await?
            {
                refs.request_object = ack.exact.request.object_locator;
                refs.request_archive_state = crate::model::RequestArchiveState::Bound;
                refs.request_archive_reason = None;
            }
        }
        let leaf: Option<String> = sqlx::query_scalar(
            "SELECT o.leaf_node_hash FROM conversation_observations o
             JOIN conversation_clusters c ON c.id=o.cluster_id
             JOIN request_record_locators l ON l.id=o.request_id
               AND l.tenant_id=c.tenant_id AND l.key_id=o.key_id
             WHERE c.tenant_id=$1 AND o.key_id=$2 AND o.request_id=$3
               AND l.created_at=$4 AND o.leaf_node_hash IS NOT NULL",
        )
        .bind(tenant.to_string())
        .bind(key.to_string())
        .bind(request.to_string())
        .bind(refs.view.created_at)
        .fetch_optional(&self.pool)
        .await?
        .flatten();
        // The caller already authorized this native request/key identity.
        // The durable observation is only a binding candidate: the published
        // revision and both exact retirement sources below remain mandatory.
        // A disposable outbox receipt is not a history read authority.
        // Unavailable optional authority preserves the frozen snapshot.
        let Some(leaf) = leaf else {
            return Ok(refs);
        };
        let archive = match self.body_archive() {
            Ok(archive) => archive,
            Err(AppError::Storage {
                code: "conversation_archive_not_configured",
                ..
            }) => return Ok(refs),
            Err(error) => return Err(error),
        };
        let authority = match archive
            .semantic_archive_authority(tenant, request, &leaf)
            .await
        {
            Ok(Some(authority)) => authority,
            Ok(None) => return Ok(refs),
            Err(
                error @ AppError::Storage {
                    code: "semantic_publication_identity_mismatch",
                    ..
                },
            ) => return Err(error),
            Err(AppError::Storage { .. }) => return Ok(refs),
            Err(error) => return Err(error),
        };
        for (side, locator) in [
            ("request", Some(refs.request_object.clone())),
            ("response", refs.response_object.clone()),
        ] {
            // No locator, a different source, or unknown retirement leaves the
            // whole frozen snapshot intact, including mixed-side states.
            let Some(locator) = locator else {
                return Ok(refs);
            };
            match archive
                .raw_reader_authority(
                    tenant,
                    request,
                    side,
                    Some(&locator),
                    None,
                    Some(&authority),
                )
                .await
            {
                Ok(crate::archive::RawReaderAuthority::Canonical(_)) => {}
                Err(
                    error @ AppError::Storage {
                        code:
                            "raw_retirement_invalid"
                            | "raw_retirement_coverage_invalid"
                            | "archive_cas_reference_invalid",
                        ..
                    },
                ) => return Err(error),
                Ok(_) | Err(AppError::Storage { .. }) => return Ok(refs),
                Err(error) => return Err(error),
            }
        }
        refs.semantic_archive = Some(authority);
        refs.request_archive_state = crate::model::RequestArchiveState::MetadataOnly;
        refs.response_archive_state = crate::model::RequestArchiveState::MetadataOnly;
        refs.request_archive_reason = Some("raw_retired_semantic_archive".into());
        refs.response_archive_reason = Some("raw_retired_semantic_archive".into());
        refs.response_json = None;
        Ok(refs)
    }

    /// Frozen history snapshots pass their own exact authority. None is
    /// explicit pending and never triggers a new live-observation SQL lookup.
    pub(crate) async fn resolve_raw_archive_roots_with_semantic_authority(
        &self,
        tenant_id: Uuid,
        mut refs: crate::model::RequestArchiveRefs,
        authority: Option<crate::archive::SemanticArchiveAuthority>,
    ) -> Result<crate::model::RequestArchiveRefs, AppError> {
        let archive = self.body_archive()?;
        let request_id = refs.view.request_id;
        if authority.as_ref().is_some_and(|authority| {
            authority.publication.tenant_id != tenant_id
                || authority.publication.request_id != request_id
        }) {
            return Err(AppError::storage("semantic_publication_identity_mismatch"));
        }
        refs.semantic_archive = authority;

        if refs.view.status_code.is_some_and(|status| status >= 400)
            && let Some(summary) = archive.supplier_summary(tenant_id, request_id).await?
        {
            refs.view.supplier_error = Some(summary);
        }
        // Explicit metadata-only operations (for example audio audit records)
        // have no raw-root contract until their media capture is migrated.
        if refs.request_archive_state == crate::model::RequestArchiveState::MetadataOnly
            && refs.response_archive_state == crate::model::RequestArchiveState::MetadataOnly
        {
            return Ok(refs);
        }

        for side in ["request", "response"] {
            let (locator, state, reason) = if let Some(object) = archive
                .raw_capture_reference(tenant_id, request_id, side)
                .await?
            {
                (
                    object.object_locator,
                    crate::model::RequestArchiveState::Bound,
                    None,
                )
            } else if match archive
                .raw_reader_authority(
                    tenant_id,
                    request_id,
                    side,
                    None,
                    None,
                    refs.semantic_archive.as_ref(),
                )
                .await?
            {
                crate::archive::RawReaderAuthority::Canonical(_) => true,
                crate::archive::RawReaderAuthority::LegacyBound => false,
                crate::archive::RawReaderAuthority::Unknown => {
                    return Err(AppError::storage("raw_retired_semantic_authority_missing"));
                }
            } {
                // Preserve the old URI as audit provenance while history
                // consumers switch to the typed permanent authority. It does
                // not mean raw bytes remain a permanent archive requirement.
                let provenance = if side == "request" {
                    refs.request_object.clone()
                } else {
                    refs.response_object.clone().unwrap_or_default()
                };
                (
                    provenance,
                    crate::model::RequestArchiveState::MetadataOnly,
                    Some("raw_retired_semantic_archive".into()),
                )
            } else {
                let failed = archive
                    .raw_capture_failed(tenant_id, request_id, side)
                    .await?;
                let (legacy_locator, legacy_state, legacy_reason) = if side == "request" {
                    (
                        Some(refs.request_object.as_str()),
                        refs.request_archive_state,
                        refs.request_archive_reason.as_ref(),
                    )
                } else {
                    (
                        refs.response_object.as_deref(),
                        refs.response_archive_state,
                        refs.response_archive_reason.as_ref(),
                    )
                };
                if !failed && legacy_bound_object(legacy_state, legacy_locator) {
                    // Pre-root captures retain their existing source ownership until
                    // semantic migration completes. Reading still verifies the object.
                    (
                        legacy_locator.unwrap().to_owned(),
                        legacy_state,
                        legacy_reason.cloned(),
                    )
                } else {
                    (
                        format!("gap://{request_id}/{side}"),
                        if failed {
                            crate::model::RequestArchiveState::Gap
                        } else {
                            crate::model::RequestArchiveState::Pending
                        },
                        failed.then(|| "capture_failed".to_owned()),
                    )
                }
            };
            if side == "request" {
                refs.request_object = locator;
                refs.request_archive_state = state;
                refs.request_archive_reason = reason;
            } else {
                refs.response_object = Some(locator);
                refs.response_json = None;
                refs.response_archive_state = state;
                refs.response_archive_reason = reason;
            }
        }
        refs.view.archive_state = if refs.request_archive_state
            == crate::model::RequestArchiveState::Gap
            || refs.response_archive_state == crate::model::RequestArchiveState::Gap
        {
            crate::model::RequestArchiveState::Gap
        } else if refs.request_archive_state == crate::model::RequestArchiveState::Pending
            || refs.response_archive_state == crate::model::RequestArchiveState::Pending
        {
            crate::model::RequestArchiveState::Pending
        } else {
            crate::model::RequestArchiveState::Bound
        };
        Ok(refs)
    }

    pub(crate) async fn bind_raw_capture(
        &self,
        tenant_id: Uuid,
        request_id: Uuid,
        side: &str,
        object: &crate::archive::CasArchiveObject,
    ) -> Result<bool, AppError> {
        Ok(self
            .bind_raw_capture_inner(tenant_id, request_id, side, object, None, None)
            .await?
            .is_bound())
    }

    pub(crate) async fn bind_published_response(
        &self,
        identity: ArchiveSpoolIdentity,
        object: &crate::archive::CasArchiveObject,
        turn: Option<&tokio::sync::Mutex<()>>,
    ) -> Result<bool, AppError> {
        Ok(self
            .bind_raw_capture_inner(
                identity.tenant_id,
                identity.request_id,
                "response",
                object,
                None,
                turn,
            )
            .await?
            .is_bound())
    }

    pub(crate) async fn bind_raw_capture_for_archive(
        &self,
        tenant_id: Uuid,
        request_id: Uuid,
        side: &str,
        object: &crate::archive::CasArchiveObject,
        owner: Uuid,
    ) -> Result<RawBinding, AppError> {
        self.bind_raw_capture_inner(tenant_id, request_id, side, object, Some(owner), None)
            .await
    }

    async fn bind_raw_capture_inner(
        &self,
        tenant_id: Uuid,
        request_id: Uuid,
        side: &str,
        object: &crate::archive::CasArchiveObject,
        owner: Option<Uuid>,
        turn: Option<&tokio::sync::Mutex<()>>,
    ) -> Result<RawBinding, AppError> {
        let archive = self.body_archive()?;
        let (effective, published) = match archive
            .verified_published_raw_capture(tenant_id, request_id, side, object)
            .await?
        {
            Some(published) => (published, true),
            None => {
                archive.verify_tenant_content(tenant_id, object).await?;
                (object.clone(), false)
            }
        };
        // An archive worker may discover a CAS root produced from a historical
        // original. Verify that original outside SQL locks; only the exact
        // observed pointer and complete request identity may then be replaced.
        let partition =
            super::requests::request_partition(&self.pool, self.backend, &request_id.to_string())
                .await?;
        let legacy = if owner.is_some() {
            let query = match side {
                "request" => {
                    "SELECT r.request_object AS old_locator, r.key_id, r.created_at FROM request_record_locators l JOIN request_records r ON r.id=l.id AND r.created_at=l.created_at AND r.tenant_id=l.tenant_id AND r.key_id=l.key_id WHERE l.id=$1 AND l.tenant_id=$2"
                }
                "response" => {
                    "SELECT r.response_object AS old_locator, r.key_id, r.created_at FROM request_record_locators l JOIN request_records r ON r.id=l.id AND r.created_at=l.created_at AND r.tenant_id=l.tenant_id AND r.key_id=l.key_id WHERE l.id=$1 AND l.tenant_id=$2"
                }
                _ => return Err(AppError::BadRequest("invalid raw archive side".into())),
            };
            let row = sqlx::query(sqlx::AssertSqlSafe(format!(
                "{query}{}",
                partition.qualified()
            )))
            .persistent(matches!(self.backend, DatabaseBackend::Sqlite))
            .bind(request_id.to_string())
            .bind(tenant_id.to_string())
            .fetch_optional(&self.pool)
            .await?;
            if let Some(row) = row {
                let old: Option<String> = row.try_get("old_locator")?;
                if let Some(old) = old.filter(|old| {
                    !old.is_empty()
                        && old != &effective.object_locator
                        && old != &format!("gap://{request_id}/{side}")
                }) {
                    let staging = match self
                        .inspect_legacy_staging(
                            request_id,
                            side,
                            &old,
                            published.then_some((tenant_id, &effective)),
                        )
                        .await?
                    {
                        Some(staging) => staging,
                        // Publication may beat the gateway's SQL registration.
                        // Recover an exact hold, not a writer lease or a spool.
                        None if published && side == "request" => {
                            let Some(proof) = VerifiedLegacyStaging::published_request(
                                request_id,
                                &old,
                                &effective.blake3_digest,
                            ) else {
                                return Ok(RawBinding::Rejected);
                            };
                            proof
                        }
                        None => return Ok(RawBinding::Rejected),
                    };
                    if !staging.validates_owner(request_id)? {
                        return Ok(RawBinding::Rejected);
                    }
                    // A recovered request has a verified CAS root and a bound
                    // receipt, but its interrupted staging PUT may never have
                    // created an object. Match the receipt to the original
                    // pointer and bytes before falling back to a legacy read.
                    let recovered = matches!(staging.origin, StagingOrigin::QualifiedSource(_))
                        || published
                        && side == "request"
                        && sqlx::query("SELECT 1 FROM request_archive_spools WHERE request_id=$1 AND tenant_id=$2 AND state='bound' AND bound_locator=$3 AND body_blake3=$4 AND body_byte_count=$5")
                            .bind(request_id.to_string())
                            .bind(tenant_id.to_string())
                            .bind(&old)
                            .bind(&effective.blake3_digest)
                            .bind(i64::try_from(effective.size_bytes).map_err(|_| AppError::storage("request_source_recovery_length"))?)
                            .fetch_optional(&self.pool)
                            .await?
                            .is_some();
                    if recovered || archive.verified_legacy_source(&old, &effective).await? {
                        Some(VerifiedLegacyBinding {
                            key_id: row.try_get("key_id")?,
                            created_at: row.try_get("created_at")?,
                            staging,
                        })
                    } else {
                        return Ok(RawBinding::Rejected);
                    }
                } else {
                    None
                }
            } else {
                None
            }
        } else {
            None
        };
        #[cfg(test)]
        if legacy.is_some() {
            Self::wait_raw_archive_gate_for_test(request_id).await;
        }
        let statement = match side {
            "request" => {
                "UPDATE request_records SET request_object = $1 WHERE id = $2 AND tenant_id = $3 AND (($7 = 0 AND (request_object IS NULL OR request_object = '' OR request_object = 'gap://' || id || '/request')) OR ($7 = 1 AND request_object = $4 AND created_at = $5 AND key_id = $6))"
            }
            "response" => {
                "UPDATE request_records SET response_object = $1 WHERE id = $2 AND tenant_id = $3 AND (($7 = 0 AND (response_object IS NULL OR response_object = '' OR response_object = 'gap://' || id || '/response')) OR ($7 = 1 AND response_object = $4 AND created_at = $5 AND key_id = $6))"
            }
            _ => return Err(AppError::BadRequest("invalid raw archive side".into())),
        };
        let column = if side == "request" {
            "request_object"
        } else {
            "response_object"
        };
        // The terminal writer for this request may already hold its PG row.
        // Wait outside the pool; do not pin the terminal behind a cold checkout
        // either. If it won the turn during checkout, return the unused slot
        // before waiting again. No SQL transaction or object I/O spans the wait.
        let (_turn, checkout) = if let Some(turn) = turn
            && matches!(self.backend, DatabaseBackend::PostgreSql)
        {
            loop {
                if turn.try_lock().is_err() {
                    #[cfg(test)]
                    Self::wait_raw_archive_gate_for_test(request_id).await;
                    drop(turn.lock().await);
                }
                let connection =
                    Box::pin(self.acquire_request_connection("write_transaction")).await?;
                if let Ok(guard) = turn.try_lock() {
                    break (Some(guard), Some(self.completed_read(connection)));
                }
                // No statement was sent. A bare drop would detach the PG
                // socket as if an executing query had been cancelled.
                connection.finish();
            }
        } else {
            (None, None)
        };
        let mut transaction = self.begin_write_transaction_with(checkout).await?;
        if let Some(owner) = owner {
            // Gateway settlement can hold the request before waking the outbox.
            // Yield both locks to the existing retry path instead of waiting in
            // reverse order. SQLite already serializes writers at BEGIN IMMEDIATE.
            let lock = match self.backend {
                DatabaseBackend::PostgreSql => " FOR UPDATE OF r, o SKIP LOCKED",
                DatabaseBackend::Sqlite => "",
            };
            let fence = |lock: &str| {
                sqlx::query(sqlx::AssertSqlSafe(format!(
                    "SELECT r.{column} AS locator FROM request_records r
                     JOIN conversation_projection_outbox o ON o.request_id=r.id AND o.tenant_id=r.tenant_id
                     WHERE r.id=$1 AND r.tenant_id=$2 AND o.projected_at IS NULL
                       AND COALESCE(o.terminal_lease_owner,o.lease_owner)=$3
                       AND COALESCE(o.terminal_lease_expires_at,o.lease_expires_at)>$4
                       AND (CAST($5 AS TEXT) IS NULL OR o.key_id=$5){}{lock}",
                    partition.qualified()
                )))
                .persistent(matches!(self.backend, DatabaseBackend::Sqlite))
                .bind(request_id.to_string())
                .bind(tenant_id.to_string())
                .bind(owner.to_string())
                .bind(unix_millis())
                .bind(legacy.as_ref().map(|proof| proof.key_id.as_str()))
            };
            let fenced = fence(lock).fetch_optional(&mut *transaction).await?;
            let Some(row) = fenced else {
                if !matches!(self.backend, DatabaseBackend::PostgreSql) {
                    return Ok(RawBinding::Rejected);
                }
                // SKIP LOCKED can leave a partial join lock. Drop it before
                // distinguishing contention from an expired/replaced claim.
                transaction.rollback().await?;
                if let Some(row) = fence("").fetch_optional(&self.pool).await? {
                    let locator: Option<String> = row.try_get("locator")?;
                    let already_bound = locator.as_ref() == Some(&effective.object_locator);
                    let unchanged = match &legacy {
                        Some(proof) => locator.as_ref() == Some(&proof.staging.hold.old_locator),
                        None => locator.as_deref().is_none_or(|old| {
                            old.is_empty() || old == format!("gap://{request_id}/{side}")
                        }),
                    };
                    if already_bound || unchanged {
                        return Ok(RawBinding::Busy { already_bound });
                    }
                }
                return Ok(RawBinding::Rejected);
            };
            // A live worker lease excludes this row from the wake-up UPDATE.
            // Recheck the pointer under lock even on the second publication pass.
            if legacy.is_none()
                && row.try_get::<Option<String>, _>("locator")?.as_ref()
                    == Some(&effective.object_locator)
            {
                transaction.commit().await?;
                return Ok(RawBinding::Bound);
            }
        }
        let partition = partition.predicate();
        if let Some(proof) = legacy.as_ref() {
            // Gateway registration locks the request before inserting the
            // attempt. Yield to it rather than racing the same unique key.
            // SQLite already owns the write lock through BEGIN IMMEDIATE.
            if matches!(self.backend, DatabaseBackend::PostgreSql)
                && matches!(
                    proof.staging.origin,
                    StagingOrigin::PublishedBareRequest { .. }
                )
                && sqlx::query(sqlx::AssertSqlSafe(format!(
                    "SELECT id FROM request_records WHERE id=$1 AND tenant_id=$2 AND key_id=$3
                     AND created_at=$4 AND request_object=$5{partition} FOR UPDATE SKIP LOCKED",
                )))
                .persistent(matches!(self.backend, DatabaseBackend::Sqlite))
                .bind(request_id.to_string())
                .bind(tenant_id.to_string())
                .bind(&proof.key_id)
                .bind(proof.created_at)
                .bind(&proof.staging.hold.old_locator)
                .fetch_optional(&mut *transaction)
                .await?
                .is_none()
            {
                return Ok(RawBinding::Rejected);
            }
            if !Self::hold_verified_legacy_staging(&mut transaction, request_id, &proof.staging)
                .await?
            {
                transaction.rollback().await?;
                return Ok(RawBinding::Rejected);
            }
        }
        let changed = sqlx::query(sqlx::AssertSqlSafe(format!("{statement}{partition}")))
            .persistent(matches!(self.backend, DatabaseBackend::Sqlite))
            .bind(&effective.object_locator)
            .bind(request_id.to_string())
            .bind(tenant_id.to_string())
            .bind(
                legacy
                    .as_ref()
                    .map(|proof| proof.staging.hold.old_locator.as_str()),
            )
            .bind(legacy.as_ref().map(|proof| proof.created_at))
            .bind(legacy.as_ref().map(|proof| proof.key_id.as_str()))
            .bind(if legacy.is_some() { 1_i64 } else { 0_i64 })
            .execute(&mut *transaction)
            .await?;
        let bound = if changed.rows_affected() == 0 && legacy.is_none() {
            // A retry waiting for the other side must not fire the native and
            // event history triggers again. Preserve the old row lock through
            // commit (SQLite already holds BEGIN IMMEDIATE) and the owner fence.
            let lock = if matches!(self.backend, DatabaseBackend::PostgreSql) {
                " FOR UPDATE"
            } else {
                ""
            };
            let matching = sqlx::query(sqlx::AssertSqlSafe(format!(
                "SELECT id FROM request_records WHERE id=$1 AND tenant_id=$2 AND {column}=$3{partition}{lock}"
            )))
            .persistent(matches!(self.backend, DatabaseBackend::Sqlite))
            .bind(request_id.to_string())
            .bind(tenant_id.to_string())
            .bind(&effective.object_locator)
            .fetch_all(&mut *transaction)
            .await?;
            matching.len() == 1
        } else {
            changed.rows_affected() == 1
        };
        if !bound {
            transaction.rollback().await?;
            return Ok(RawBinding::Rejected);
        }
        super::requests::conversations::wake_session_body_archive_in_transaction(
            &mut transaction,
            request_id,
        )
        .await?;
        // Missing spool metadata alone does not prove first publication.
        // Only take over an explicitly pending request-side obligation.
        if let Some(proof) = legacy.as_ref()
            && matches!(
                proof.staging.origin,
                StagingOrigin::PublishedBareRequest { .. }
            )
        {
            self.publish_request_source_event(
                &mut transaction,
                (tenant_id, &proof.key_id, request_id),
                proof.created_at,
                None,
                super::history_immutable_outbox::ArchiveEventTransition::Bound,
                unix_millis(),
            )
            .await?;
        }
        transaction.commit().await?;
        Ok(RawBinding::Bound)
    }

    /// Rebind only the reviewed request after independently checking both
    /// original and replacement bytes. Keep the old attempt durably held.
    pub async fn bind_exact_request_archive_copy(
        &self,
        exact: &ExactRequestArchiveCopy,
    ) -> Result<bool, AppError> {
        if !exact.valid_locations() {
            return Ok(false);
        }

        let archive = self.body_archive()?;
        let id = exact.request_id.to_string();
        let tenant = exact.tenant_id.to_string();
        let key = exact.key_id.to_string();
        let Some(staging) = self
            .inspect_legacy_staging(exact.request_id, "request", &exact.old_locator, None)
            .await?
        else {
            return Ok(false);
        };
        if !staging.validates_owner(exact.request_id)? {
            return Ok(false);
        }
        // Both streams verify against the reviewed copy. Finish both in this
        // task and preserve the legacy source's mismatch/error precedence.
        let (source_verified, root_readable) = tokio::join!(
            archive.verified_legacy_source(&exact.old_locator, &exact.request),
            self.exact_request_archive_root_is_readable(exact),
        );
        if !source_verified? || !root_readable? {
            return Ok(false);
        }

        // The permanently published root is immutable. Keep remote I/O outside
        // the SQL transaction; fence the reviewed lease, staging and pointers
        // again before committing their transition.
        let mut tx = self.begin_write_transaction().await?;
        // A legacy request-only copy needs no durable lease: the row lock
        // covers both writes and is released by commit or rollback.
        let claimed = if let Some(review) = exact.terminal_review(&exact.old_locator) {
            self.lock_reviewed_terminal_body(&mut tx, review, unix_millis())
                .await?
        } else if let (Some(owner), None) = (exact.lease_owner, &exact.semantic_snapshot_sha256) {
            sqlx::query(
                "UPDATE conversation_projection_outbox SET attempts=attempts
            WHERE request_id=$1 AND tenant_id=$2 AND key_id=$3 AND projected_at IS NULL
              AND COALESCE(terminal_lease_owner,lease_owner)=$4
              AND COALESCE(terminal_lease_expires_at,lease_expires_at)>$5",
            )
            .bind(&id)
            .bind(&tenant)
            .bind(&key)
            .bind(owner.to_string())
            .bind(unix_millis())
            .execute(&mut *tx)
            .await?
            .rows_affected()
                == 1
        } else {
            false
        };
        if !claimed
            || !Self::hold_verified_legacy_staging(&mut tx, exact.request_id, &staging).await?
        {
            tx.rollback().await?;
            return Ok(false);
        }
        let changed = sqlx::query(
            "UPDATE request_records SET request_object=$1
            WHERE id=$2 AND tenant_id=$3 AND key_id=$4 AND created_at=$5 AND request_object=$6
              AND response_object IS NOT DISTINCT FROM $7 AND completed_at IS NOT NULL
              AND ($8=0 OR (status_code BETWEEN 200 AND 299 AND error_code IS NULL))
              AND EXISTS (SELECT 1 FROM request_record_locators l
                WHERE l.id=$2 AND l.tenant_id=$3 AND l.key_id=$4 AND l.created_at=$5)",
        )
        .bind(&exact.request.object_locator)
        .bind(&id)
        .bind(&tenant)
        .bind(&key)
        .bind(exact.created_at)
        .bind(&exact.old_locator)
        .bind(&exact.response_gap)
        .bind(i64::from(exact.lease_owner.is_none()))
        .execute(&mut *tx)
        .await?
        .rows_affected()
            == 1;
        if !changed {
            tx.rollback().await?;
            return Ok(false);
        }
        super::history_immutable_outbox::capture_native_in_transaction(&mut tx, &id).await?;
        tx.commit().await?;
        Ok(true)
    }

    pub(crate) async fn exact_request_archive_root_is_readable(
        &self,
        exact: &ExactRequestArchiveCopy,
    ) -> Result<bool, AppError> {
        let archive = self.body_archive()?;
        let root = archive
            .raw_capture_reference(exact.tenant_id, exact.request_id, "request")
            .await?;
        if root.as_ref() != Some(&exact.request) {
            return Ok(false);
        }
        archive
            .verify_tenant_content(exact.tenant_id, &exact.request)
            .await?;
        Ok(true)
    }

    pub(crate) async fn exact_request_archive_copy_is_bound(
        &self,
        exact: &ExactRequestArchiveCopy,
    ) -> Result<bool, AppError> {
        let id = exact.request_id.to_string();
        let tenant = exact.tenant_id.to_string();
        let key = exact.key_id.to_string();
        let marker = sqlx::query_scalar::<_, String>(
            "SELECT a.historical_retirement FROM request_record_locators l
            JOIN request_records r ON r.id=l.id AND r.tenant_id=l.tenant_id
              AND r.key_id=l.key_id AND r.created_at=l.created_at
            JOIN archive_staging_attempts a ON a.owner_kind='proxy_request'
              AND a.owner_id=l.id AND a.attempt_id=l.id AND a.purpose='request'
            WHERE l.id=$1 AND l.tenant_id=$2 AND l.key_id=$3 AND l.created_at=$4
              AND r.request_object=$5 AND r.response_object IS NOT DISTINCT FROM $6
              AND a.backend_identity IS NULL AND a.historical_retirement IS NOT NULL
              AND (a.state='cleanup_pending' OR (a.state='cleaned' AND a.historical_retirement LIKE 'verified:%'))",
        )
        .bind(&id)
        .bind(&tenant)
        .bind(&key)
        .bind(exact.created_at)
        .bind(&exact.request.object_locator)
        .bind(&exact.response_gap)
        .fetch_optional(&self.pool)
        .await?;
        let Some(marker) = marker else {
            return Ok(false);
        };
        Self::request_copy_marker_matches(exact, &marker)
    }

    pub(super) fn request_copy_marker_matches(
        exact: &ExactRequestArchiveCopy,
        marker: &str,
    ) -> Result<bool, AppError> {
        let ack = Self::request_copy_marker_ack(marker);
        Ok(marker
            == exact.receipt(
                ack.as_ref()
                    .map(|a| (a.revision, a.hash.as_str(), &a.target)),
            )?)
    }

    fn request_copy_marker_ack(marker: &str) -> Option<super::archive_staging::RequestCopyAck> {
        serde_json::from_str::<HistoricalStagingHold>(marker.strip_prefix("verified:")?)
            .ok()?
            .request_copy_v1
            .filter(|ack| {
                ack.revision > 0
                    && ack.hash.len() == 64
                    && ack.hash.bytes().all(|b| b.is_ascii_hexdigit())
                    && ack.exact.expected_history_target.is_some()
            })
    }

    /// Only the independently read native head authorizes a request-only hold.
    /// The pending session and the response locator are never updated here.
    pub(crate) async fn confirm_request_copy_readback(
        &self,
        exact: &ExactRequestArchiveCopy,
        reader: &crate::request_history::ClickHouse,
    ) -> Result<Option<String>, AppError> {
        let Some((revision, hash)) = sqlx::query_as::<_,(i64,String)>(
            "SELECT head_revision, acknowledged_hash FROM request_history_identities
             WHERE source='native' AND request_id=$1 AND tenant_id=$2 AND key_id=$3 AND created_at=$4
               AND head_revision=acknowledged_revision AND head_revision>0 AND acknowledged_hash IS NOT NULL")
            .bind(exact.request_id.to_string()).bind(exact.tenant_id.to_string()).bind(exact.key_id.to_string())
            .bind(exact.created_at).fetch_optional(&self.pool).await? else { return Ok(None) };
        let Some(expected) = &exact.expected_history_target else {
            return Ok(None);
        };
        if !self
            .request_copy_readable(exact, reader, revision, &hash, RequestCopyCheck::Recovery)
            .await?
        {
            return Ok(None);
        }
        let mut tx = self.begin_write_transaction().await?;
        let Some(target) = self.lock_request_copy_authority(&mut tx, expected).await? else {
            return Ok(None);
        };
        if !self
            .request_copy_ack_current(&mut tx, exact, revision, &hash)
            .await?
        {
            return Ok(None);
        }
        let key = crate::archive_staging::ArchiveStagingKey::from_database(
            "proxy_request",
            &exact.request_id.to_string(),
            "request",
            &exact.request_id.to_string(),
        )?;
        if super::archive_staging::archive_staging_reference(&mut tx, key, &exact.old_locator, true)
            .await?
            .is_some()
        {
            return Ok(None);
        }
        let marker = exact.receipt(Some((revision, &hash, &target)))?;
        let id = exact.request_id.to_string();
        // The reaper takes the attempt lock before checking history. Never wait
        // for it while holding the authority and native head in reverse order.
        let lock = if matches!(self.backend, DatabaseBackend::PostgreSql) {
            " FOR UPDATE SKIP LOCKED"
        } else {
            ""
        };
        let select = format!(
            "SELECT historical_retirement,state FROM archive_staging_attempts
             WHERE owner_kind='proxy_request' AND owner_id=$1 AND attempt_id=$1 AND purpose='request'
               AND backend_identity IS NULL AND bound_locator IS NULL
               AND historical_retirement IS NOT NULL AND state IN ('cleanup_pending','cleaned'){lock}"
        );
        let Some((previous, state)) =
            sqlx::query_as::<_, (String, String)>(sqlx::AssertSqlSafe(select))
                .bind(&id)
                .fetch_optional(&mut *tx)
                .await?
        else {
            return Ok(None);
        };
        if previous == marker {
            tx.commit().await?;
            return Ok(Some(marker));
        }
        let refresh = previous != exact.receipt(None)?;
        if refresh {
            let Some(ack) = Self::request_copy_marker_ack(&previous) else {
                return Ok(None);
            };
            if ack.revision >= revision
                || ack.target != target
                || previous != exact.receipt(Some((ack.revision, &ack.hash, &target)))?
            {
                return Ok(None);
            }
            // A completed attempt is immutable. Report its actual receipt, not
            // a synthetic authorization for a later revision.
            if state == "cleaned" {
                tx.commit().await?;
                return Ok(Some(previous));
            }
        }
        let now = super::archive_staging::archive_database_now(&mut tx, self.backend).await?;
        // Refreshing the same roots does not shorten the two-empty grace
        // period. Fence expired tokens using the same DB clock as the reaper.
        let changed = sqlx::query(
            "UPDATE archive_staging_attempts SET historical_retirement=$1,updated_at=$2,
               next_cleanup_at=CASE WHEN $5=1 THEN next_cleanup_at ELSE $2 END,
               lease_owner=NULL,lease_token=NULL,lease_expires_at=NULL
             WHERE owner_kind='proxy_request' AND owner_id=$3 AND attempt_id=$3 AND purpose='request'
               AND backend_identity IS NULL AND bound_locator IS NULL AND state='cleanup_pending'
               AND ((lease_owner IS NULL AND lease_token IS NULL AND lease_expires_at IS NULL)
                 OR ($5=1 AND lease_expires_at <= $2))
               AND historical_retirement=$4 AND ($5=1 OR empty_observed_at IS NULL)")
            .bind(&marker).bind(now).bind(&id).bind(&previous).bind(i64::from(refresh))
            .execute(&mut *tx).await?.rows_affected();
        tx.commit().await?;
        Ok((changed == 1).then_some(marker))
    }

    /// Point-in-time evidence only. Do not call confirm_request_copy_readback:
    /// it can make a hold eligible for automatic cleanup.
    pub(crate) async fn verify_request_copy_read_only(
        &self,
        exact: &ExactRequestArchiveCopy,
        reader: &crate::request_history::ClickHouse,
        revision: i64,
    ) -> Result<bool, AppError> {
        if !matches!(self.backend, DatabaseBackend::PostgreSql)
            || revision <= 0
            || exact.expected_history_target.is_none()
            || exact
                .terminal_review(&exact.request.object_locator)
                .is_none()
        {
            return Ok(false);
        }
        // Recheck the same acknowledged head and projection across remote I/O.
        // xmin is only a local change detector; the shared reader below checks
        // the actual snapshot, body bytes, partial session and response gap.
        let snapshot = async || {
            sqlx::query_as::<_, (String, String, String)>(
                "SELECT h.acknowledged_hash, c.xmin::text, o.xmin::text
                 FROM request_history_identities h
                 JOIN conversation_projection_outbox c ON c.request_id=h.request_id
                   AND c.tenant_id=h.tenant_id AND c.key_id=h.key_id
                 JOIN conversation_observations o ON o.request_id=c.request_id AND o.key_id=c.key_id
                 WHERE h.source='native' AND h.request_id=$1 AND h.tenant_id=$2
                   AND h.key_id=$3 AND h.created_at=$4 AND h.head_revision=$5
                   AND h.acknowledged_revision=$5 AND h.acknowledged_hash IS NOT NULL
                   AND current_setting('transaction_read_only')='on'",
            )
            .bind(exact.request_id.to_string())
            .bind(exact.tenant_id.to_string())
            .bind(exact.key_id.to_string())
            .bind(exact.created_at)
            .bind(revision)
            .fetch_optional(&self.pool)
            .await
        };
        let Some(before) = snapshot().await? else {
            return Ok(false);
        };
        Ok(self.exact_request_archive_copy_is_bound(exact).await?
            && self
                .request_copy_readable(
                    exact,
                    reader,
                    revision,
                    &before.0,
                    RequestCopyCheck::ReadOnly,
                )
                .await?
            && self.exact_request_archive_copy_is_bound(exact).await?
            && snapshot().await? == Some(before))
    }

    async fn request_copy_readable(
        &self,
        exact: &ExactRequestArchiveCopy,
        reader: &crate::request_history::ClickHouse,
        revision: i64,
        hash: &str,
        check: RequestCopyCheck,
    ) -> Result<bool, AppError> {
        let Some(expected) = &exact.expected_history_target else {
            return Ok(false);
        };
        let target_matches = match check {
            RequestCopyCheck::ReadOnly => &reader.target_identity().await? == expected,
            RequestCopyCheck::Recovery => {
                self.reviewed_history_target_matches(reader, expected)
                    .await?
            }
        };
        if !target_matches {
            return Ok(false);
        }
        let identity = crate::request_history::HistoryIdentity {
            source: "native".into(),
            request_id: exact.request_id,
            tenant_id: exact.tenant_id,
            key_id: exact.key_id,
            created_at: exact.created_at,
        };
        let Some(snapshot) = reader
            .read_retirement_statistics(&identity, revision, hash)
            .await?
        else {
            return Ok(false);
        };
        Ok(crate::worker::reviewed_archive_matches(
            &snapshot.read_model["archive"],
            &exact.request.object_locator,
            exact.response_gap.as_deref(),
        ) && self.exact_request_archive_root_is_readable(exact).await?
            && self.read_request_copy_projection(exact, check).await?)
    }

    pub(crate) async fn reviewed_staging_root_is_readable(
        &self,
        proof: &crate::archive_staging::ArchiveStagingUnreferencedLease,
    ) -> Result<bool, AppError> {
        let Some(encoded) = proof
            .historical_marker
            .as_deref()
            .and_then(|s| s.strip_prefix("verified:"))
        else {
            return Ok(true);
        };
        let hold: HistoricalStagingHold = serde_json::from_str(encoded)
            .map_err(|_| AppError::storage("historical_retirement_hold_invalid"))?;
        match (hold.session_v1, hold.request_copy_v1) {
            (Some(_), Some(_)) => return Ok(false),
            (None, None) => return Ok(true),
            (Some(ack), None) => {
                if !self.reviewed_session_roots_readable(&ack).await? {
                    return Ok(false);
                }
            }
            (None, Some(ack)) => {
                let Some(reader) = crate::request_history::ClickHouse::reader_from_env(
                    self.http_clients
                        .handle(crate::http_settings::HttpPurpose::General),
                )?
                else {
                    return Ok(false);
                };
                if !self
                    .request_copy_readable(
                        &ack.exact,
                        &reader,
                        ack.revision,
                        &ack.hash,
                        RequestCopyCheck::Recovery,
                    )
                    .await?
                {
                    return Ok(false);
                }
            }
        }
        // The persisted hold is cleanup_pending, never writing or bindable.
        // Re-fence the lease and all DB authorities after remote reads.
        Ok(
            matches!(self.prove_archive_staging_unreferenced(proof.lease.clone()).await?,
            crate::archive_staging::ArchiveStagingReferenceProof::Unreferenced(current)
                if current.historical_marker == proof.historical_marker),
        )
    }

    pub(super) async fn request_copy_ack_current(
        &self,
        tx: &mut Transaction<'_, Any>,
        exact: &ExactRequestArchiveCopy,
        revision: i64,
        hash: &str,
    ) -> Result<bool, AppError> {
        if revision <= 0
            || hash.is_empty()
            || exact
                .terminal_review(&exact.request.object_locator)
                .is_none()
            || !self.lock_projected_request_copy(tx, exact).await?
        {
            return Ok(false);
        }
        let lock = if matches!(self.backend, DatabaseBackend::PostgreSql) {
            " FOR UPDATE OF r,h SKIP LOCKED"
        } else {
            ""
        };
        let query = format!("SELECT 1 FROM request_history_identities h JOIN request_records r
            ON r.id=h.request_id AND r.tenant_id=h.tenant_id AND r.key_id=h.key_id AND r.created_at=h.created_at
            WHERE h.source='native' AND h.request_id=$1 AND h.tenant_id=$2 AND h.key_id=$3 AND h.created_at=$4
              AND h.head_revision=$5 AND h.acknowledged_revision=$5 AND h.acknowledged_hash=$6
              AND r.request_object=$7 AND r.response_object IS NOT DISTINCT FROM $8
              AND r.completed_at IS NOT NULL AND r.status_code BETWEEN 200 AND 299 AND r.error_code IS NULL
              AND EXISTS (SELECT 1 FROM request_record_locators l WHERE l.id=r.id AND l.key_id=r.key_id
                AND l.tenant_id=r.tenant_id AND l.created_at=r.created_at) {lock}");
        Ok(sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(query))
            .bind(exact.request_id.to_string())
            .bind(exact.tenant_id.to_string())
            .bind(exact.key_id.to_string())
            .bind(exact.created_at)
            .bind(revision)
            .bind(hash)
            .bind(&exact.request.object_locator)
            .bind(&exact.response_gap)
            .fetch_optional(&mut **tx)
            .await?
            .is_some())
    }

    // The gateway receipt binds a staging pointer to logical bytes. A historical
    // repair can publish those bytes directly to CAS without recreating staging.
    pub(super) async fn terminal_bound_source<'e>(
        executor: impl sqlx::Executor<'e, Database = Any>,
        claim: &PendingProxySettlementClaim,
        locator: &str,
    ) -> Result<Option<(i64, String)>, AppError> {
        if crate::gateway_body::request_spool::source_request_id(locator) != Some(claim.request_id)
        {
            return Ok(None);
        }
        Ok(sqlx::query_as(
            "SELECT body_byte_count, body_blake3 FROM request_archive_spools
             WHERE request_id=$1 AND tenant_id=$2 AND reservation_id=$3
               AND state='bound' AND bound_locator=$4 AND cipher_bytes=0 AND chunk_count=0
               AND lease_owner IS NULL AND lease_token IS NULL AND lease_expires_at IS NULL
               AND body_byte_count>=0 AND length(body_blake3)=64",
        )
        .bind(claim.request_id.to_string())
        .bind(claim.tenant_id.to_string())
        .bind(claim.reservation_id.to_string())
        .bind(locator)
        .fetch_optional(executor)
        .await?)
    }

    /// Probe only the current locator observed under the operational receipt's
    /// identity. This is source evidence, not authorization to retire raw data.
    pub(crate) async fn terminal_original_exists(
        &self,
        archive: &ArchiveStore,
        claim: &PendingProxySettlementClaim,
        locator: &str,
    ) -> Result<bool, AppError> {
        let request = claim.request_id;
        let tenant = claim.tenant_id;
        let recovered =
            if let Some(owner) = crate::gateway_body::request_spool::source_request_id(locator) {
                if owner != request {
                    return Ok(false);
                }
                if archive.source_object_exists(locator).await? {
                    return Ok(true);
                }
                // Only a definite miss may use the exact late binding; never try
                // another bucket's staging key on an unknown read outcome.
                let Some(receipt) = Self::terminal_bound_source(&self.pool, claim, locator).await?
                else {
                    return Ok(false);
                };
                Some(receipt)
            } else if crate::archive::is_tenant_cas_location(tenant, locator) {
                None
            } else if (locator.starts_with("staging/")
                || locator.starts_with(crate::archive_staging::LEGACY_STAGING_PREFIX))
                && let Some(stage) = self
                    .inspect_legacy_staging(request, "request", locator, None)
                    .await?
                && stage.validates_owner(request)?
            {
                return archive.source_object_exists(locator).await;
            } else {
                return Ok(false);
            };
        let Some(root) = archive
            .raw_capture_reference(tenant, request, "request")
            .await?
        else {
            return Ok(false);
        };
        let matches = match recovered {
            Some((length, digest)) => {
                u64::try_from(length).ok() == Some(root.size_bytes) && digest == root.blake3_digest
            }
            None => root.object_locator == locator,
        };
        if !matches {
            return Ok(false);
        }
        archive.verify_tenant_content(tenant, &root).await?;
        Ok(true)
    }

    async fn inspect_legacy_staging(
        &self,
        request_id: Uuid,
        side: &str,
        old: &str,
        replacement: Option<(Uuid, &crate::archive::CasArchiveObject)>,
    ) -> Result<Option<VerifiedLegacyStaging>, AppError> {
        let bare = is_bare_legacy_request(request_id, side, old);
        let receipt = sqlx::query("SELECT attempt_id, backend_identity, updated_at FROM archive_staging_attempts WHERE owner_kind='proxy_request' AND owner_id=$1 AND purpose=$2 AND (($4=0 AND bound_locator=$3 AND state='bound') OR ($4=1 AND attempt_id=$1 AND backend_identity IS NULL AND state='cleanup_pending')) AND historical_retirement IS NULL AND empty_observed_at IS NULL AND lease_owner IS NULL AND lease_token IS NULL AND lease_expires_at IS NULL")
            .bind(request_id.to_string()).bind(side).bind(old).bind(i64::from(bare))
            .fetch_optional(&self.pool).await?;
        if receipt.is_none()
            && side == "request"
            && let Some((tenant, object)) = replacement
        {
            return qualified_source::inspect(self, request_id, tenant, old, object).await;
        }
        receipt
            .map(|row| {
                Ok(VerifiedLegacyStaging {
                    hold: HistoricalStagingHold {
                        old_locator: old.to_owned(),
                        attempt_id: row.try_get("attempt_id")?,
                        backend_identity: row.try_get("backend_identity")?,
                        purpose: side.to_owned(),
                        bare,
                        request_copy_v1: None,
                        session_v1: None,
                    },
                    origin: StagingOrigin::Recorded {
                        updated_at: row.try_get("updated_at")?,
                    },
                })
            })
            .transpose()
    }

    pub(in crate::db) async fn verify_exact_secondary_staging(
        &self,
        exact: &crate::db::ExactSecondaryBodyClaim,
        objects: &[crate::archive::CasArchiveObject; 2],
    ) -> Result<Vec<VerifiedLegacyStaging>, AppError> {
        let archive = self.body_archive()?;
        let mut holds = Vec::new();
        for (side, old, new) in [
            ("request", &exact.request.object_locator, &objects[0]),
            ("response", &exact.response.object_locator, &objects[1]),
        ] {
            if old == &new.object_locator
                || crate::archive::is_tenant_cas_location(exact.tenant_id, old)
            {
                continue;
            }
            let Some(staging) = self
                .inspect_legacy_staging(exact.request_id, side, old, Some((exact.tenant_id, new)))
                .await?
            else {
                return Err(AppError::storage("exact_session_body_staging_unprotected"));
            };
            if !staging.validates_owner(exact.request_id)?
                || !archive.verified_legacy_source(old, new).await?
            {
                return Err(AppError::storage("exact_session_body_staging_unprotected"));
            }
            holds.push(staging);
        }
        Ok(holds)
    }

    pub(in crate::db) async fn hold_verified_legacy_staging(
        transaction: &mut Transaction<'_, Any>,
        request_id: Uuid,
        proof: &VerifiedLegacyStaging,
    ) -> Result<bool, AppError> {
        let hold = &proof.hold;
        let marker = proof.marker()?;
        let updated_at = match &proof.origin {
            StagingOrigin::Recorded { updated_at } => *updated_at,
            StagingOrigin::QualifiedSource(source) => {
                return source.hold(transaction, request_id, hold, &marker).await;
            }
            StagingOrigin::PublishedBareRequest { digest } => {
                // Never take over a concurrent writer, retired attempt or
                // active spool. The surrounding transaction also compares
                // the original SQL pointer and rolls back on any mismatch.
                return Ok(sqlx::query(
                    "INSERT INTO archive_staging_attempts
                    (attempt_id,owner_kind,owner_id,purpose,intent_digest,state,writer_owner,writer_token,next_cleanup_at,created_at,updated_at,historical_retirement)
                    SELECT $1,'proxy_request',$1,'request',$2,'cleanup_pending','projection-recovery',$1,$3,$3,$3,$4
                    WHERE NOT EXISTS (SELECT 1 FROM request_archive_spools WHERE request_id=$1)
                    ON CONFLICT(attempt_id) DO NOTHING",
                )
                .bind(request_id.to_string())
                .bind(digest)
                .bind(unix_millis())
                .bind(marker)
                .execute(&mut **transaction).await?.rows_affected() == 1);
            }
        };
        let updated = sqlx::query("UPDATE archive_staging_attempts SET historical_retirement=$1 WHERE attempt_id=$2 AND owner_kind='proxy_request' AND owner_id=$3 AND purpose=$4 AND ((state='bound' AND bound_locator=$5 AND $7=0) OR (state='cleanup_pending' AND $7=1 AND attempt_id=owner_id AND backend_identity IS NULL)) AND backend_identity IS NOT DISTINCT FROM $8 AND updated_at=$6 AND historical_retirement IS NULL AND empty_observed_at IS NULL AND lease_owner IS NULL AND lease_token IS NULL AND lease_expires_at IS NULL")
            .bind(marker)
            .bind(&hold.attempt_id)
            .bind(request_id.to_string())
            .bind(&hold.purpose)
            .bind(&hold.old_locator)
            .bind(updated_at)
            .bind(i64::from(hold.bare))
            .bind(&hold.backend_identity)
            .execute(&mut **transaction)
            .await?;
        Ok(updated.rows_affected() == 1)
    }

    pub(crate) async fn conversation_object_context(
        &self,
        request_id: Uuid,
    ) -> Result<(Uuid, crate::conversation::ConversationHints, bool), AppError> {
        let row = sqlx::query(
            "SELECT o.tenant_id, o.hints_json, (SELECT CAST(CASE WHEN r.completed_at IS NOT NULL AND r.status_code BETWEEN 200 AND 299 AND r.error_code IS NULL THEN 1 ELSE 0 END AS BIGINT) FROM request_records r WHERE r.id = o.request_id LIMIT 1) AS complete FROM conversation_projection_outbox o WHERE o.request_id = $1",
        )
        .bind(request_id.to_string())
        .fetch_optional(&self.pool)
        .await?
        .ok_or(AppError::NotFound)?;
        let hints: String = row.try_get("hints_json")?;
        Ok((
            parse_uuid(row.try_get("tenant_id")?)?,
            serde_json::from_str(&hints)
                .map_err(|_| AppError::storage("conversation_hints_invalid"))?,
            row.try_get::<Option<i64>, _>("complete")? == Some(1),
        ))
    }

    pub fn with_archive(mut self, archive: ArchiveStore) -> Self {
        self.archive = Some(archive.into());
        self
    }

    pub(crate) fn body_archive(&self) -> Result<&ArchiveStore, AppError> {
        self.archive
            .as_deref()
            .ok_or_else(|| AppError::storage("conversation_archive_not_configured"))
    }

    pub(crate) async fn store_body_reference(
        &self,
        tenant_id: Uuid,
        document: String,
    ) -> Result<String, AppError> {
        let chars = document.chars().count() as u64;
        let object = self
            .body_archive()?
            .put_tenant_content(tenant_id, Bytes::from(document))
            .await?;
        serde_json::to_string(&ConversationBodyReference {
            conversation_body_v1: object,
            chars,
        })
        .map_err(|_| AppError::internal("conversation_body_reference_encode"))
    }

    pub(crate) async fn read_body_reference(
        &self,
        tenant_id: Uuid,
        encoded: &str,
    ) -> Result<String, AppError> {
        let reference: ConversationBodyReference = serde_json::from_str(encoded)
            .map_err(|_| AppError::storage("conversation_object_migration_required"))?;
        let (document, chars) = self
            .body_archive()?
            .read_tenant_text_range(
                tenant_id,
                &reference.conversation_body_v1,
                0..reference.chars,
            )
            .await?;
        if chars != reference.chars {
            return Err(AppError::storage(
                "conversation_body_character_count_mismatch",
            ));
        }
        Ok(document)
    }

    pub(crate) async fn read_body_reference_range(
        &self,
        tenant_id: Uuid,
        encoded: &str,
        offset: i64,
        limit: i64,
    ) -> Result<(String, i64), AppError> {
        let reference: ConversationBodyReference = serde_json::from_str(encoded)
            .map_err(|_| AppError::storage("conversation_object_migration_required"))?;
        let start = u64::try_from(offset)
            .map_err(|_| AppError::BadRequest("invalid text offset".into()))?;
        let end = start
            .checked_add(
                u64::try_from(limit)
                    .map_err(|_| AppError::BadRequest("invalid text limit".into()))?,
            )
            .ok_or_else(|| AppError::BadRequest("text range overflow".into()))?;
        let (text, chars) = self
            .body_archive()?
            .read_tenant_text_range(tenant_id, &reference.conversation_body_v1, start..end)
            .await?;
        if chars != reference.chars {
            return Err(AppError::storage(
                "conversation_body_character_count_mismatch",
            ));
        }
        Ok((
            text,
            i64::try_from(chars)
                .map_err(|_| AppError::storage("conversation_body_character_count_invalid"))?,
        ))
    }

    pub(crate) async fn archive_atom_bodies<
        Atom: std::borrow::Borrow<crate::conversation::SemanticAtom>,
    >(
        &self,
        tenant_id: Uuid,
        atoms: impl IntoIterator<Item = Atom>,
    ) -> Result<Vec<crate::conversation::SemanticAtom>, AppError> {
        let mut references = Vec::new();
        for owned_atom in atoms {
            let atom = owned_atom.borrow();
            let document = serde_json::to_string(&atom.content)
                .map_err(|_| AppError::internal("conversation_body_encode"))?;
            let reference = self.store_body_reference(tenant_id, document).await?;
            references.push(crate::conversation::SemanticAtom {
                role: atom.role.clone(),
                kind: atom.kind.clone(),
                content: serde_json::from_str(&reference)
                    .map_err(|_| AppError::internal("conversation_body_reference_decode"))?,
                content_hash: atom.content_hash.clone(),
                instance_hash: atom.instance_hash.clone(),
            });
        }
        Ok(references)
    }
}

pub(super) fn body_reference_chars(encoded: &str) -> Result<i64, AppError> {
    let reference: ConversationBodyReference = serde_json::from_str(encoded)
        .map_err(|_| AppError::storage("conversation_object_migration_required"))?;
    i64::try_from(reference.chars)
        .map_err(|_| AppError::storage("conversation_body_character_count_invalid"))
}

pub(super) fn text_slice(text: &str, offset: i64, limit: i64) -> Result<(String, i64), AppError> {
    let start = usize::try_from(offset)
        .map_err(|_| AppError::BadRequest("invalid conversation text offset".into()))?;
    let maximum = usize::try_from(limit)
        .map_err(|_| AppError::BadRequest("invalid conversation text limit".into()))?;
    let total = i64::try_from(text.chars().count())
        .map_err(|_| AppError::storage("conversation_text_length_invalid"))?;
    Ok((text.chars().skip(start).take(maximum).collect(), total))
}

// CAS and raw-v1 references require their durable publication roots. Only old
// object paths may use the source locator already authorized by this read.
fn legacy_bound_object(state: crate::model::RequestArchiveState, locator: Option<&str>) -> bool {
    state == crate::model::RequestArchiveState::Bound
        && locator.is_some_and(|path| {
            !path.is_empty()
                && !path.starts_with("tenants/")
                && !path.starts_with("objects/blake3/")
                && !crate::archive::has_backend_qualified_locator_prefix(path)
                && path.bytes().all(|byte| {
                    byte.is_ascii_alphanumeric() || matches!(byte, b'/' | b'.' | b'_' | b'-')
                })
                && !path
                    .split('/')
                    .any(|segment| segment.is_empty() || segment == "." || segment == "..")
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn raw_capture_wakes_archive_before_financial_completion() {
        let directory = tempfile::tempdir().unwrap();
        let database_url = format!(
            "sqlite://{}?mode=rwc",
            directory.path().join("raw-wake.db").display()
        );
        let state = crate::AppState::initialize(crate::config::Config::for_test(database_url))
            .await
            .unwrap();
        let pool = &state.db.pool;
        let identity = crate::db::ArchiveSpoolIdentity {
            request_id: Uuid::now_v7(),
            tenant_id: Uuid::now_v7(),
            reservation_id: Uuid::now_v7(),
        };
        sqlx::query("INSERT INTO request_records (id, tenant_id, key_id, created_at, protocol, model, input_tokens, output_tokens, cost_micros, request_object, response_object, reservation_id) VALUES ($1, $2, $3, 1, 'openai', 'test', 0, 0, 0, 'gap://' || $1 || '/request', 'gap://' || $1 || '/response', $4)")
            .bind(identity.request_id.to_string()).bind(identity.tenant_id.to_string()).bind(Uuid::now_v7().to_string()).bind(identity.reservation_id.to_string()).execute(pool).await.unwrap();
        sqlx::query("INSERT INTO conversation_projection_outbox (request_id, tenant_id, key_id, principal_id, observed_at, request_json, hints_json, lease_expires_at) VALUES ($1, $2, $3, $4, 1, '{}', $5, 9223372036854775807)")
            .bind(identity.request_id.to_string()).bind(identity.tenant_id.to_string()).bind(Uuid::now_v7().to_string()).bind(Uuid::now_v7().to_string()).bind(serde_json::to_string(&crate::conversation::ConversationHints::default()).unwrap()).execute(pool).await.unwrap();
        let object = state
            .archive
            .put_tenant_content(
                identity.tenant_id,
                Bytes::from_static(br#"{"original":"body"}"#),
            )
            .await
            .unwrap();
        for side in ["response", "request"] {
            state
                .archive
                .publish_raw_capture(identity.tenant_id, identity.request_id, side, &object)
                .await
                .unwrap();
            assert!(
                state
                    .db
                    .bind_raw_capture(identity.tenant_id, identity.request_id, side, &object)
                    .await
                    .unwrap()
            );
            if side == "response" {
                let owner = Uuid::now_v7();
                sqlx::query("UPDATE conversation_projection_outbox SET lease_owner = $1, lease_expires_at = 9223372036854775807 WHERE request_id = $2")
                    .bind(owner.to_string()).bind(identity.request_id.to_string()).execute(pool).await.unwrap();
                assert!(
                    !crate::worker::archive_session_body(&state, owner, identity.request_id)
                        .await
                        .unwrap()
                );
                let row = sqlx::query("SELECT projected_at, semantic_snapshot_json FROM conversation_projection_outbox WHERE request_id = $1")
                    .bind(identity.request_id.to_string()).fetch_one(pool).await.unwrap();
                assert_eq!(row.get::<Option<i64>, _>("projected_at"), None);
                assert_eq!(row.get::<Option<String>, _>("semantic_snapshot_json"), None);
            }
        }
        let row = sqlx::query("SELECT r.completed_at, r.response_object, o.lease_expires_at FROM request_records r JOIN conversation_projection_outbox o ON o.request_id = r.id WHERE r.id = $1").bind(identity.request_id.to_string()).fetch_one(pool).await.unwrap();
        assert_eq!(row.get::<Option<i64>, _>("completed_at"), None);
        assert_eq!(
            row.get::<String, _>("response_object"),
            object.object_locator
        );
        assert_eq!(row.get::<Option<i64>, _>("lease_expires_at"), None);
    }

    #[tokio::test]
    async fn training_export_crosses_former_turn_limit_and_rejects_missing_ancestors() {
        let directory = tempfile::tempdir().unwrap();
        let database_url = format!(
            "sqlite://{}?mode=rwc",
            directory.path().join("long-training.db").display()
        );
        let (archive, take_gets) = ArchiveStore::counting_body_reads_for_test();
        let database = Database::connect(&database_url)
            .await
            .unwrap()
            .with_archive(archive);
        database.migrate().await.unwrap();
        let tenant = Uuid::now_v7();
        let tenant_string = tenant.to_string();
        let document = r#"{"role":"user","parts":[{"type":"text","text":"完整对话"}]}"#;
        let reference = database
            .store_body_reference(tenant, document.into())
            .await
            .unwrap();
        sqlx::query("INSERT INTO semantic_atoms (tenant_id, content_hash, instance_hash, role, kind, content_json, created_at) VALUES ($1, 'atom', 'instance', 'user', 'message', $2, 1)")
            .bind(&tenant_string).bind(reference).execute(&database.pool).await.unwrap();
        const TURNS: usize = 4101;
        for start in (1..=TURNS).step_by(100) {
            let mut insert = sqlx::QueryBuilder::<sqlx::Any>::new(
                "INSERT INTO context_nodes (tenant_id, node_hash, parent_hash, atom_hash, depth, created_at) ",
            );
            insert.push_values(start..=(start + 99).min(TURNS), |mut row, depth| {
                row.push_bind(tenant_string.clone())
                    .push_bind(format!("node-{depth}"))
                    .push_bind((depth > 1).then(|| format!("node-{}", depth - 1)))
                    .push_bind("atom")
                    .push_bind(depth as i64)
                    .push_bind(1_i64);
            });
            insert.build().execute(&database.pool).await.unwrap();
        }
        let leaf = format!("node-{TURNS}");
        take_gets();
        let turns = database
            .export_training_dialogue(tenant, &leaf)
            .await
            .unwrap();
        assert_eq!(turns.len(), TURNS);
        assert_eq!(take_gets(), 1);
        assert!(turns.iter().all(|turn| turn.parts[0]["text"] == "完整对话"));
        let second = database
            .store_body_reference(
                tenant,
                r#"{"role":"assistant","parts":[{"kind":"text","text":"answer"}]}"#.into(),
            )
            .await
            .unwrap();
        sqlx::query("INSERT INTO semantic_atoms (tenant_id, content_hash, instance_hash, role, kind, content_json, created_at) VALUES ($1, 'second', 'second', 'assistant', 'turn', $2, 1)")
            .bind(&tenant_string).bind(second).execute(&database.pool).await.unwrap();
        sqlx::query("UPDATE context_nodes SET atom_hash='second' WHERE tenant_id=$1 AND depth IN (2,33,4099)")
            .bind(&tenant_string).execute(&database.pool).await.unwrap();
        take_gets();
        let mixed = database
            .export_training_dialogue(tenant, &leaf)
            .await
            .unwrap();
        assert_eq!(mixed.len(), TURNS);
        assert_eq!(take_gets(), 2);
        for (index, turn) in mixed.iter().enumerate() {
            let expected = if [1, 32, 4098].contains(&index) {
                "answer"
            } else {
                "完整对话"
            };
            assert_eq!(turn.parts[0]["text"], expected);
        }
        assert!(
            database
                .export_training_dialogue(Uuid::now_v7(), &leaf)
                .await
                .is_err()
        );
        sqlx::query("DELETE FROM context_nodes WHERE tenant_id = $1 AND node_hash = 'node-2048'")
            .bind(tenant_string)
            .execute(&database.pool)
            .await
            .unwrap();
        assert!(
            database
                .export_training_dialogue(tenant, &leaf)
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn reference_only_writer_reader_round_trip_and_fail_closed_legacy() {
        let database = Database::connect("sqlite::memory:").await.unwrap();
        let tenant = Uuid::now_v7();
        let document = r#"{"role":"tool","content":"工具 result"}"#.to_owned();
        let encoded = database
            .store_body_reference(tenant, document.clone())
            .await
            .unwrap();
        assert!(!encoded.contains("result"));
        assert_eq!(
            database
                .read_body_reference(tenant, &encoded)
                .await
                .unwrap(),
            document
        );
        assert_eq!(
            body_reference_chars(&encoded).unwrap(),
            document.chars().count() as i64
        );
        assert!(
            database
                .read_body_reference(Uuid::now_v7(), &encoded)
                .await
                .is_err()
        );
        assert!(
            database
                .read_body_reference(tenant, &document)
                .await
                .is_err()
        );
        assert_eq!(text_slice("甲乙丙丁", 1, 2).unwrap(), ("乙丙".into(), 4));
    }
}
