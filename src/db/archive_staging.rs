//! Durable archive-staging state machine.
//!
//! PostgreSQL workers claim rows with `FOR UPDATE SKIP LOCKED`. SQLite uses WAL
//! plus `BEGIN IMMEDIATE` and remains a lightweight test/development backend.

use sqlx::{Any, AnyConnection, Row, Transaction, any::AnyRow};
use uuid::Uuid;

use crate::archive::{ArchiveStagingObjectStore, StagingCleanupScope};
use crate::archive_staging::{
    ARCHIVE_STAGING_CLAIM_BATCH, ARCHIVE_STAGING_CLEANUP_LEASE_MILLIS,
    ARCHIVE_STAGING_EMPTY_STABILITY_MILLIS, ARCHIVE_STAGING_STALE_DELETE_GRACE_MILLIS,
    ARCHIVE_STAGING_WRITE_LEASE_MILLIS, ArchiveStagingAttempt, ArchiveStagingCleanupErrorCode,
    ArchiveStagingCleanupLease, ArchiveStagingEmptyResult, ArchiveStagingIntentDigest,
    ArchiveStagingKey, ArchiveStagingLeaseOwner, ArchiveStagingOwner, ArchiveStagingReferenceProof,
    ArchiveStagingState, ArchiveStagingUnreferencedLease, ArchiveStagingWriteLease,
    BeginArchiveStagingInput, BeginArchiveStagingResult, cleanup_backoff_with_jitter,
    locator_matches_prefix, validate_bound_locator,
};
use crate::model::GenerationStagedAssets;

use super::{
    AppError, Database, DatabaseBackend, DatabaseReadinessPhase, DatabaseReadinessProgress,
    DatabaseReadinessStage,
};

pub(super) const ARCHIVE_SHAPE: &str = "SELECT attempt_id, owner_kind, purpose, state, lease_token, next_cleanup_at, backend_identity FROM archive_staging_attempts LIMIT 0";

pub(super) fn require_archive_marker(applied: bool) -> Result<(), sqlx::Error> {
    if !applied {
        return Err(sqlx::Error::Protocol(
            "archive staging schema migration v35 is not applied".into(),
        ));
    }
    Ok(())
}

impl Database {
    #[cfg(test)]
    pub(crate) async fn prepare_staged_session_body_archive(
        &self,
        lease_owner: Uuid,
        request_id: Uuid,
        mut body: crate::conversation::SessionBody,
        staging: &[ArchiveStagingWriteLease],
    ) -> Result<bool, AppError> {
        if staging.is_empty() {
            let (atoms, nodes, media) = body.into_archive_parts();
            return self
                .prepare_session_body_archive(lease_owner, request_id, atoms, &nodes, &media)
                .await;
        }
        let mut transaction = self.begin_write_transaction().await?;
        let now = archive_database_now(&mut transaction, self.backend).await?;
        let lock = match self.backend {
            DatabaseBackend::PostgreSql => " FOR UPDATE",
            DatabaseBackend::Sqlite => "",
        };
        let tenant_id: Option<String> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT tenant_id FROM conversation_projection_outbox WHERE request_id = $1 AND projected_at IS NULL AND COALESCE(terminal_lease_owner, lease_owner) = $2 AND COALESCE(terminal_lease_expires_at, lease_expires_at) >= $3{lock}"
        )))
        .bind(request_id.to_string())
        .bind(lease_owner.to_string())
        .bind(now)
        .fetch_optional(&mut *transaction)
        .await?;
        let Some(tenant_id) = tenant_id else {
            return Ok(false);
        };
        if matches!(self.backend, DatabaseBackend::PostgreSql) {
            sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 734627102948340))")
                .bind(format!("conversation-media:{tenant_id}"))
                .execute(&mut *transaction)
                .await?;
        }
        for lease in staging {
            if lease.key.owner != ArchiveStagingOwner::ProxyRequest(request_id)
                || lease.key.purpose != crate::archive_staging::ArchiveStagingPurpose::Media
                || !bind_archive_staging_attempt_in_transaction(
                    &mut transaction,
                    self.backend,
                    lease,
                    &lease.key.canonical_prefix(),
                )
                .await?
            {
                return Ok(false);
            }
        }
        let mut canonical: std::collections::HashMap<String, String> =
            std::collections::HashMap::new();
        for turn in &mut body.turns {
            for part in &mut turn.parts {
                let (Some(hash), Some(locator)) = (&part.content_blake3, &part.object_locator)
                else {
                    continue;
                };
                if part
                    .media_type
                    .as_deref()
                    .is_some_and(|media_type| media_type.is_empty() || media_type.len() > 128)
                    || part
                        .byte_length
                        .is_none_or(|length| i64::try_from(length).is_err())
                {
                    return Err(AppError::BadRequest(
                        "invalid session media reference".into(),
                    ));
                }
                if !staging.iter().any(|lease| {
                    crate::archive_staging::conversation_media_locator(lease.key, hash)
                        .is_ok_and(|expected| expected == *locator)
                }) {
                    return Err(AppError::Conflict(
                        "session media staging locator mismatch".into(),
                    ));
                }
                let canonical_locator = match canonical.entry(hash.clone()) {
                    std::collections::hash_map::Entry::Occupied(entry) => entry.get().clone(),
                    std::collections::hash_map::Entry::Vacant(entry) => {
                        let existing: Option<String> = sqlx::query_scalar(
                            "SELECT object_locator FROM conversation_media_parts WHERE tenant_id = $1 AND content_blake3 = $2 ORDER BY object_locator LIMIT 1",
                        )
                        .bind(&tenant_id)
                        .bind(hash)
                        .fetch_optional(&mut *transaction)
                        .await?;
                        entry
                            .insert(existing.unwrap_or_else(|| locator.clone()))
                            .clone()
                    }
                };
                part.object_locator = Some(canonical_locator);
            }
        }
        let (atoms, nodes, media) = body.into_archive_parts();
        let atoms = self
            .archive_atom_bodies(super::parse_uuid(tenant_id)?, &atoms)
            .await?;
        if self
            .prepare_session_body_archive_in_transaction(
                &mut transaction,
                lease_owner,
                request_id,
                &atoms,
                &nodes,
                &media,
                None,
                None,
            )
            .await?
            .is_none()
        {
            return Ok(false);
        }
        for lease in staging {
            if !release_bound_archive_staging_attempt_in_transaction(
                &mut transaction,
                self.backend,
                lease.key,
                &lease.key.canonical_prefix(),
            )
            .await?
            {
                return Err(AppError::Conflict(
                    "session media staging release was fenced".into(),
                ));
            }
        }
        transaction.commit().await?;
        Ok(true)
    }

    /// Creates a writing attempt or returns the exact idempotent replay.
    ///
    /// `lease_token` must be persisted by the caller before retrying. Reusing an
    /// attempt UUID with a different token or semantic digest is a conflict.
    pub async fn begin_archive_staging_attempt(
        &self,
        input: BeginArchiveStagingInput,
    ) -> Result<BeginArchiveStagingResult, AppError> {
        // Select only a fresh attempt's backend. An idempotent retry below uses
        // the already persisted key even after a rollout changes write defaults.
        let selected_key = match &self.archive {
            Some(archive) => archive.select_staging_key(input.key)?,
            None => input.key,
        };
        let mut transaction = self.begin_write_transaction().await?;
        let now = archive_database_now(&mut transaction, self.backend).await?;
        let expires_at =
            now.checked_add(ARCHIVE_STAGING_WRITE_LEASE_MILLIS)
                .ok_or(AppError::internal(
                    "archive_staging_begin_archive_staging_attempt_1",
                ))?;
        let inserted = sqlx::query(
            "INSERT INTO archive_staging_attempts (attempt_id, owner_kind, owner_id, purpose, intent_digest, state, writer_owner, writer_token, lease_owner, lease_token, lease_expires_at, created_at, updated_at, backend_identity) VALUES ($1, $2, $3, $4, $5, 'writing', $6, $7, $8, $9, $10, $11, $12, $13) ON CONFLICT(attempt_id) DO NOTHING",
        )
        .bind(input.key.attempt_id.to_string())
        .bind(input.key.owner.kind())
        .bind(input.key.owner.id().to_string())
        .bind(input.key.purpose.as_str())
        .bind(input.intent_digest.as_str())
        .bind(input.lease_owner.as_str())
        .bind(input.lease_token.to_string())
        .bind(input.lease_owner.as_str())
        .bind(input.lease_token.to_string())
        .bind(expires_at)
        .bind(now)
        .bind(now)
        .bind(selected_key.backend_identity_text())
        .execute(&mut *transaction)
        .await?;
        let lease = ArchiveStagingWriteLease {
            key: selected_key,
            owner: input.lease_owner.clone(),
            token: input.lease_token,
            expires_at,
        };
        if inserted.rows_affected() == 1 {
            transaction.commit().await?;
            return Ok(BeginArchiveStagingResult::Created(lease));
        }

        let row = lock_attempt(&mut transaction, self.backend, input.key.attempt_id)
            .await?
            .ok_or(AppError::internal(
                "archive_staging_begin_archive_staging_attempt_2",
            ))?;
        let stored = archive_attempt_from_row(&row)?;
        let stored_writer_owner: String = row.try_get("writer_owner")?;
        let stored_writer_token: String = row.try_get("writer_token")?;
        let stored_lease_expires_at: Option<i64> = row.try_get("lease_expires_at")?;
        let requested_token = input.lease_token.to_string();
        let exact_identity = stored.key.owner == input.key.owner
            && stored.key.purpose == input.key.purpose
            && stored.key.attempt_id == input.key.attempt_id
            && (input.key.backend_identity.is_none()
                || stored.key.backend_identity == input.key.backend_identity)
            && stored.intent_digest == input.intent_digest
            && stored_writer_owner == input.lease_owner.as_str()
            && stored_writer_token == requested_token;
        if !exact_identity {
            transaction.rollback().await?;
            return Err(AppError::Conflict(
                "archive staging attempt identity already exists".into(),
            ));
        }
        if stored.state == ArchiveStagingState::Writing
            && stored_lease_expires_at.is_some_and(|expiry| expiry > now)
        {
            let replay = ArchiveStagingWriteLease {
                key: stored.key,
                expires_at: stored_lease_expires_at.ok_or(AppError::internal(
                    "archive_staging_begin_archive_staging_attempt_3",
                ))?,
                ..lease
            };
            transaction.commit().await?;
            return Ok(BeginArchiveStagingResult::Replayed(replay));
        }
        transaction.commit().await?;
        Ok(BeginArchiveStagingResult::Existing(stored))
    }

    /// Extends a live writing lease. Expiry is a hard fence and is never revived.
    pub async fn heartbeat_archive_staging_write(
        &self,
        lease: &mut ArchiveStagingWriteLease,
    ) -> Result<bool, AppError> {
        let mut transaction = self.begin_write_transaction().await?;
        let now = archive_database_now(&mut transaction, self.backend).await?;
        let expires_at =
            now.checked_add(ARCHIVE_STAGING_WRITE_LEASE_MILLIS)
                .ok_or(AppError::internal(
                    "archive_staging_heartbeat_archive_staging_write_1",
                ))?;
        let updated = sqlx::query(
            "UPDATE archive_staging_attempts SET lease_expires_at = $1, updated_at = $2 WHERE attempt_id = $3 AND state = 'writing' AND lease_owner = $4 AND lease_token = $5 AND lease_expires_at > $6",
        )
        .bind(expires_at)
        .bind(now)
        .bind(lease.key.attempt_id.to_string())
        .bind(lease.owner.as_str())
        .bind(lease.token.to_string())
        .bind(now)
        .execute(&mut *transaction)
        .await?;
        transaction.commit().await?;
        if updated.rows_affected() == 1 {
            lease.expires_at = expires_at;
            Ok(true)
        } else {
            Ok(false)
        }
    }

    /// Atomically marks the prefix as referenced. Lifecycle code which commits
    /// an application locator should call the transaction variant below in the
    /// same transaction as that locator write.
    pub async fn bind_archive_staging_attempt(
        &self,
        lease: &ArchiveStagingWriteLease,
        locator: &str,
    ) -> Result<bool, AppError> {
        let mut transaction = self.begin_write_transaction().await?;
        let bound = bind_archive_staging_attempt_in_transaction(
            &mut transaction,
            self.backend,
            lease,
            locator,
        )
        .await?;
        transaction.commit().await?;
        Ok(bound)
    }

    /// Releases a previously bound prefix after the owning locator/manifest is
    /// removed. Lifecycle code must use the transaction variant so the owner
    /// reference disappears atomically with this transition.
    pub async fn release_bound_archive_staging_attempt(
        &self,
        key: ArchiveStagingKey,
        locator: &str,
    ) -> Result<bool, AppError> {
        let mut transaction = self.begin_write_transaction().await?;
        let released = release_bound_archive_staging_attempt_in_transaction(
            &mut transaction,
            self.backend,
            key,
            locator,
        )
        .await?;
        transaction.commit().await?;
        Ok(released)
    }

    /// Relinquishes a live writer and schedules cleanup. An expired writer must
    /// be promoted by the stale-attempt reaper instead of reviving its token.
    pub async fn abandon_archive_staging_attempt(
        &self,
        lease: &ArchiveStagingWriteLease,
    ) -> Result<bool, AppError> {
        let mut transaction = self.begin_write_transaction().await?;
        let now = archive_database_now(&mut transaction, self.backend).await?;
        let updated = sqlx::query(
            "UPDATE archive_staging_attempts SET state = 'cleanup_pending', lease_owner = NULL, lease_token = NULL, lease_expires_at = NULL, next_cleanup_at = $1, updated_at = $2 WHERE attempt_id = $3 AND state = 'writing' AND lease_owner = $4 AND lease_token = $5 AND lease_expires_at > $6",
        )
        .bind(now)
        .bind(now)
        .bind(lease.key.attempt_id.to_string())
        .bind(lease.owner.as_str())
        .bind(lease.token.to_string())
        .bind(now)
        .execute(&mut *transaction)
        .await?;
        transaction.commit().await?;
        Ok(updated.rows_affected() == 1)
    }

    /// Promotes at most a bounded batch of expired writers. PostgreSQL locks
    /// candidates with `SKIP LOCKED`; SQLite serializes competing writers when
    /// the immediate transaction begins.
    pub async fn promote_stale_archive_staging_attempts(&self) -> Result<u64, AppError> {
        let mut transaction = self.begin_write_transaction().await?;
        let now = archive_database_now(&mut transaction, self.backend).await?;
        let next_cleanup_at = now
            .checked_add(ARCHIVE_STAGING_STALE_DELETE_GRACE_MILLIS)
            .ok_or(AppError::internal(
                "archive_staging_promote_stale_archive_staging_attempts_1",
            ))?;
        let query = match self.backend {
            DatabaseBackend::PostgreSql => {
                "SELECT attempt_id FROM archive_staging_attempts WHERE state = 'writing' AND lease_expires_at <= $1 ORDER BY lease_expires_at, attempt_id FOR UPDATE SKIP LOCKED LIMIT $2"
            }
            DatabaseBackend::Sqlite => {
                "SELECT attempt_id FROM archive_staging_attempts WHERE state = 'writing' AND lease_expires_at <= $1 ORDER BY lease_expires_at, attempt_id LIMIT $2"
            }
        };
        let candidates: Vec<String> = sqlx::query_scalar(query)
            .bind(now)
            .bind(ARCHIVE_STAGING_CLAIM_BATCH)
            .fetch_all(&mut *transaction)
            .await?;
        let mut promoted = 0_u64;
        for attempt_id in candidates {
            promoted = promoted.saturating_add(
                sqlx::query(
                    "UPDATE archive_staging_attempts SET state = 'cleanup_pending', lease_owner = NULL, lease_token = NULL, lease_expires_at = NULL, next_cleanup_at = $1, updated_at = $2 WHERE attempt_id = $3 AND state = 'writing' AND lease_expires_at <= $4",
                )
                .bind(next_cleanup_at)
                .bind(now)
                .bind(attempt_id)
                .bind(now)
                .execute(&mut *transaction)
                .await?
                .rows_affected(),
            );
        }
        transaction.commit().await?;
        Ok(promoted)
    }

    /// Claims one cleanup candidate. Different PostgreSQL replicas receive
    /// disjoint rows; an expired cleanup token is fenced before it can mutate.
    pub async fn claim_archive_staging_cleanup(
        &self,
        owner: ArchiveStagingLeaseOwner,
    ) -> Result<Option<ArchiveStagingCleanupLease>, AppError> {
        let scope = self
            .archive
            .as_ref()
            .map(|archive| archive.staging_cleanup_scope())
            .unwrap_or_default();
        Ok(self
            .claim_archive_staging_cleanup_batch(owner, 1, scope)
            .await?
            .pop())
    }

    /// Claim only as many leases as can start immediately. SQLite serializes
    /// writers; do not spend another item's lease waiting on its store I/O.
    pub(crate) async fn claim_archive_staging_cleanup_batch(
        &self,
        owner: ArchiveStagingLeaseOwner,
        remaining: usize,
        scope: StagingCleanupScope<'_>,
    ) -> Result<Vec<ArchiveStagingCleanupLease>, AppError> {
        let width = match self.backend {
            DatabaseBackend::Sqlite => 1,
            // Reference checks share the worker pool with other roles.
            DatabaseBackend::PostgreSql => self
                .auxiliary_pool_max_connections()
                .min(self.pool.options().get_max_connections().saturating_sub(1))
                .max(1) as usize,
        };
        self.claim_archive_staging_cleanup_scoped(owner, None, remaining.min(width), scope)
            .await
    }

    pub(crate) async fn claim_reviewed_staging_cleanup(
        &self,
        owner: ArchiveStagingLeaseOwner,
        key: ArchiveStagingKey,
        marker: &str,
        scope: StagingCleanupScope<'_>,
    ) -> Result<Option<ArchiveStagingCleanupLease>, AppError> {
        if !marker.starts_with("verified:") || !scope.allows(key) {
            return Ok(None);
        }
        Ok(self
            .claim_archive_staging_cleanup_scoped(owner, Some((key, marker)), 1, scope)
            .await?
            .pop())
    }

    async fn claim_archive_staging_cleanup_scoped(
        &self,
        owner: ArchiveStagingLeaseOwner,
        exact: Option<(ArchiveStagingKey, &str)>,
        limit: usize,
        scope: StagingCleanupScope<'_>,
    ) -> Result<Vec<ArchiveStagingCleanupLease>, AppError> {
        let mut transaction = self.begin_write_transaction().await?;
        let now = archive_database_now(&mut transaction, self.backend).await?;
        let lock = match self.backend {
            DatabaseBackend::PostgreSql => " FOR UPDATE SKIP LOCKED",
            DatabaseBackend::Sqlite => "",
        };
        let rows = if let Some((key, marker)) = exact {
            let statement = format!("SELECT * FROM archive_staging_attempts WHERE attempt_id=$3 AND historical_retirement=$4
                AND backend_identity IS NOT DISTINCT FROM $5
                AND state='cleanup_pending' AND next_cleanup_at <= $1
                AND (lease_expires_at IS NULL OR lease_expires_at <= $2){lock}");
            let row = sqlx::query(sqlx::AssertSqlSafe(statement))
                .bind(now)
                .bind(now)
                .bind(key.attempt_id.to_string())
                .bind(marker)
                .bind(key.backend_identity_text())
                .fetch_optional(&mut *transaction)
                .await?;
            if let Some(row) = &row
                && archive_staging_key_from_row(row)? != key
            {
                return Ok(Vec::new());
            }
            row.into_iter().collect()
        } else {
            // Frozen and unknown bindings must not consume a page, lock or lease.
            let [durable, cache, historical] = scope.qualified;
            // A parameterized OR hides the partial index from PostgreSQL's
            // generic planner. Keep the physical binding check in both plans.
            let bindings = if scope.legacy_frozen {
                "backend_identity IS NOT NULL AND backend_identity IN ($4,$5,$6)"
            } else {
                "(backend_identity IS NULL OR backend_identity IN ($4,$5,$6))"
            };
            let query = format!(
                "SELECT * FROM archive_staging_attempts WHERE state = 'cleanup_pending'
                AND (historical_retirement IS NULL OR historical_retirement LIKE 'verified:%')
                AND next_cleanup_at <= $1 AND (lease_expires_at IS NULL OR lease_expires_at <= $2)
                AND {bindings}
                ORDER BY next_cleanup_at, lease_expires_at, attempt_id{lock} LIMIT $3"
            );
            sqlx::query(sqlx::AssertSqlSafe(query))
                .bind(now)
                .bind(now)
                .bind(limit as i64)
                .bind(durable)
                .bind(cache)
                .bind(historical)
                .fetch_all(&mut *transaction)
                .await?
        };
        let mut leases = Vec::with_capacity(rows.len());
        let expires_at = now
            .checked_add(ARCHIVE_STAGING_CLEANUP_LEASE_MILLIS)
            .ok_or(AppError::internal(
                "archive_staging_claim_archive_staging_cleanup_1",
            ))?;
        for row in rows {
            let token = Uuid::now_v7();
            let attempt_id: String = row.try_get("attempt_id")?;
            let updated = sqlx::query(
                "UPDATE archive_staging_attempts SET lease_owner = $1, lease_token = $2, \
                 lease_expires_at = $3, updated_at = $4 WHERE attempt_id = $5 \
                 AND state = 'cleanup_pending' AND (lease_expires_at IS NULL OR lease_expires_at <= $6)",
            )
            .bind(owner.as_str())
            .bind(token.to_string())
            .bind(expires_at)
            .bind(now)
            .bind(&attempt_id)
            .bind(now)
            .execute(&mut *transaction)
            .await?;
            if updated.rows_affected() != 1 {
                transaction.rollback().await?;
                return Err(AppError::internal(
                    "archive_staging_claim_archive_staging_cleanup_2",
                ));
            }
            let mut attempt = archive_attempt_from_row(&row)?;
            attempt.updated_at = now;
            leases.push(ArchiveStagingCleanupLease {
                attempt,
                owner: owner.clone(),
                token,
                expires_at,
            });
        }
        transaction.commit().await?;
        Ok(leases)
    }

    pub async fn heartbeat_archive_staging_cleanup(
        &self,
        lease: &mut ArchiveStagingCleanupLease,
    ) -> Result<bool, AppError> {
        let mut transaction = self.begin_write_transaction().await?;
        let now = archive_database_now(&mut transaction, self.backend).await?;
        let expires_at = now
            .checked_add(ARCHIVE_STAGING_CLEANUP_LEASE_MILLIS)
            .ok_or(AppError::internal(
                "archive_staging_heartbeat_archive_staging_cleanup_1",
            ))?;
        let updated = sqlx::query(
            "UPDATE archive_staging_attempts SET lease_expires_at = $1, updated_at = $2 WHERE attempt_id = $3 AND state = 'cleanup_pending' AND lease_owner = $4 AND lease_token = $5 AND lease_expires_at > $6",
        )
        .bind(expires_at)
        .bind(now)
        .bind(lease.attempt.key.attempt_id.to_string())
        .bind(lease.owner.as_str())
        .bind(lease.token.to_string())
        .bind(now)
        .execute(&mut *transaction)
        .await?;
        transaction.commit().await?;
        if updated.rows_affected() == 1 {
            lease.expires_at = expires_at;
            lease.attempt.updated_at = now;
            Ok(true)
        } else {
            Ok(false)
        }
    }

    pub(crate) async fn historical_staging_retirement_held(
        &self,
        key: ArchiveStagingKey,
    ) -> Result<bool, AppError> {
        let marker: Option<String> = sqlx::query_scalar(
            "SELECT historical_retirement FROM archive_staging_attempts WHERE attempt_id=$1 AND owner_kind=$2 AND owner_id=$3 AND purpose=$4 AND backend_identity IS NOT DISTINCT FROM $5",
        )
        .bind(key.attempt_id.to_string())
        .bind(key.owner.kind())
        .bind(key.owner.id().to_string())
        .bind(key.purpose.as_str())
        .bind(key.backend_identity_text())
        .fetch_optional(&self.pool)
        .await?
        .flatten();
        match marker.as_deref() {
            None => Ok(false),
            Some(marker) => match marker.strip_prefix("verified:") {
                None => Ok(true),
                Some(encoded) => verified_historical_staging_locator(key, encoded).map(|_| false),
            },
        }
    }

    /// Proves that no normalized application locator references this exact
    /// prefix (or a descendant segment). A discovered reference keeps the row
    /// cleanup-pending with a fixed error and backoff; it is never guessed into
    /// `bound`, and the worker must not touch object storage.
    pub async fn prove_archive_staging_unreferenced(
        &self,
        lease: ArchiveStagingCleanupLease,
    ) -> Result<ArchiveStagingReferenceProof, AppError> {
        let mut transaction = self.begin_write_transaction().await?;
        let now = archive_database_now(&mut transaction, self.backend).await?;
        let locked =
            lock_and_verify_cleanup_lease(&mut transaction, self.backend, &lease, now).await?;
        let prefix = lease.canonical_prefix();
        let historical: Option<String> = locked.try_get("historical_retirement")?;
        let hold = historical
            .as_deref()
            .and_then(|marker| marker.strip_prefix("verified:"))
            .map(|encoded| verified_historical_staging_locator(lease.attempt.key, encoded))
            .transpose()?;
        let request_copy = hold.as_ref().and_then(|hold| hold.request_copy_v1.as_ref());
        let stale = if let Some(ack) = hold.as_ref().and_then(|hold| hold.session_v1.as_ref()) {
            !self
                .reviewed_session_ack_current(&mut transaction, ack)
                .await?
        } else if let Some(ack) = request_copy {
            let expected = ack
                .exact
                .expected_history_target
                .as_ref()
                .ok_or_else(|| AppError::storage("historical_retirement_target_invalid"))?;
            self.lock_request_copy_authority(&mut transaction, expected)
                .await?
                .as_ref()
                != Some(&ack.target)
                || !self
                    .request_copy_ack_current(&mut transaction, &ack.exact, ack.revision, &ack.hash)
                    .await?
        } else {
            false
        };
        let historical_locator = hold.as_ref().map(|hold| hold.old_locator.clone());
        let referenced = if stale || (historical.is_some() && historical_locator.is_none()) {
            Some(prefix.clone())
        } else {
            archive_staging_reference(
                &mut transaction,
                lease.attempt.key,
                historical_locator.as_deref().unwrap_or(&prefix),
                request_copy.is_some(),
            )
            .await?
        };
        if let Some(locator) = referenced {
            let old_failures: i64 = locked.try_get("cleanup_failures")?;
            let failures = old_failures.saturating_add(1).min(63);
            let failure_count = u32::try_from(failures).map_err(|_| {
                AppError::internal("archive_staging_prove_archive_staging_unreferenced_1")
            })?;
            let next_cleanup_at = now
                .checked_add(cleanup_backoff_with_jitter(
                    lease.attempt.key.attempt_id,
                    failure_count,
                ))
                .ok_or(AppError::internal(
                    "archive_staging_prove_archive_staging_unreferenced_1",
                ))?;
            let protected = sqlx::query(
                "UPDATE archive_staging_attempts SET lease_owner = NULL, lease_token = NULL, lease_expires_at = NULL, empty_observed_at = NULL, cleanup_failures = $1, next_cleanup_at = $2, last_error_code = 'reference_present', updated_at = $3 WHERE attempt_id = $4 AND state = 'cleanup_pending' AND lease_owner = $5 AND lease_token = $6 AND lease_expires_at > $7",
            )
            .bind(failures)
            .bind(next_cleanup_at)
            .bind(now)
            .bind(lease.attempt.key.attempt_id.to_string())
            .bind(lease.owner.as_str())
            .bind(lease.token.to_string())
            .bind(now)
            .execute(&mut *transaction)
            .await?;
            if protected.rows_affected() != 1 {
                transaction.rollback().await?;
                return Err(AppError::Conflict(
                    "archive staging cleanup lease was fenced".into(),
                ));
            }
            transaction.commit().await?;
            return Ok(ArchiveStagingReferenceProof::Protected { locator });
        }
        transaction.commit().await?;
        Ok(ArchiveStagingReferenceProof::Unreferenced(Box::new(
            ArchiveStagingUnreferencedLease {
                lease,
                proved_at: now,
                historical_marker: historical,
                historical_locator,
            },
        )))
    }

    /// Records an empty listing. The first observation releases the lease and
    /// schedules a stable-window retry; only a separately claimed and freshly
    /// proven second observation can move the attempt to `cleaned`.
    pub async fn record_archive_staging_empty(
        &self,
        proof: ArchiveStagingUnreferencedLease,
    ) -> Result<ArchiveStagingEmptyResult, AppError> {
        let mut transaction = self.begin_write_transaction().await?;
        let now = archive_database_now(&mut transaction, self.backend).await?;
        let row = lock_and_verify_cleanup_lease(&mut transaction, self.backend, &proof.lease, now)
            .await?;
        let current_marker: Option<String> = row.try_get("historical_retirement")?;
        if proof.proved_at > now
            || proof.proved_at < proof.lease.attempt.updated_at
            || current_marker != proof.historical_marker
        {
            transaction.rollback().await?;
            return Err(AppError::Conflict(
                "archive staging reference proof is stale".into(),
            ));
        }
        let first_observed_at: Option<i64> = row.try_get("empty_observed_at")?;
        if let Some(first_observed_at) = first_observed_at {
            let confirm_after = first_observed_at
                .checked_add(ARCHIVE_STAGING_EMPTY_STABILITY_MILLIS)
                .ok_or(AppError::internal(
                    "archive_staging_record_archive_staging_empty_1",
                ))?;
            if now < confirm_after {
                transaction.rollback().await?;
                return Err(AppError::Conflict(
                    "archive staging empty confirmation is not stable yet".into(),
                ));
            }
            let cleaned = sqlx::query(
                "UPDATE archive_staging_attempts SET state = 'cleaned', lease_owner = NULL, lease_token = NULL, lease_expires_at = NULL, next_cleanup_at = NULL, last_error_code = NULL, cleaned_at = $1, updated_at = $2 WHERE attempt_id = $3 AND state = 'cleanup_pending' AND lease_owner = $4 AND lease_token = $5 AND lease_expires_at > $6 AND empty_observed_at = $7",
            )
            .bind(now)
            .bind(now)
            .bind(proof.lease.attempt.key.attempt_id.to_string())
            .bind(proof.lease.owner.as_str())
            .bind(proof.lease.token.to_string())
            .bind(now)
            .bind(first_observed_at)
            .execute(&mut *transaction)
            .await?;
            if cleaned.rows_affected() != 1 {
                transaction.rollback().await?;
                return Err(AppError::Conflict(
                    "archive staging cleanup lease was fenced".into(),
                ));
            }
            transaction.commit().await?;
            return Ok(ArchiveStagingEmptyResult::Cleaned);
        }

        let confirm_after = now
            .checked_add(ARCHIVE_STAGING_EMPTY_STABILITY_MILLIS)
            .ok_or(AppError::internal(
                "archive_staging_record_archive_staging_empty_2",
            ))?;
        let observed = sqlx::query(
            "UPDATE archive_staging_attempts SET lease_owner = NULL, lease_token = NULL, lease_expires_at = NULL, empty_observed_at = $1, next_cleanup_at = $2, last_error_code = NULL, updated_at = $3 WHERE attempt_id = $4 AND state = 'cleanup_pending' AND lease_owner = $5 AND lease_token = $6 AND lease_expires_at > $7 AND empty_observed_at IS NULL",
        )
        .bind(now)
        .bind(confirm_after)
        .bind(now)
        .bind(proof.lease.attempt.key.attempt_id.to_string())
        .bind(proof.lease.owner.as_str())
        .bind(proof.lease.token.to_string())
        .bind(now)
        .execute(&mut *transaction)
        .await?;
        if observed.rows_affected() != 1 {
            transaction.rollback().await?;
            return Err(AppError::Conflict(
                "archive staging cleanup lease was fenced".into(),
            ));
        }
        transaction.commit().await?;
        Ok(ArchiveStagingEmptyResult::FirstObservation { confirm_after })
    }

    /// Releases a failed cleanup with a fixed low-cardinality code and bounded
    /// exponential backoff. Any earlier empty observation is invalidated.
    pub async fn record_archive_staging_cleanup_failure(
        &self,
        lease: &ArchiveStagingCleanupLease,
        code: ArchiveStagingCleanupErrorCode,
    ) -> Result<i64, AppError> {
        let mut transaction = self.begin_write_transaction().await?;
        let now = archive_database_now(&mut transaction, self.backend).await?;
        let row = lock_and_verify_cleanup_lease(&mut transaction, self.backend, lease, now).await?;
        let old_failures: i64 = row.try_get("cleanup_failures")?;
        let failures = old_failures.saturating_add(1).min(63);
        let failure_count = u32::try_from(failures).map_err(|_| {
            AppError::internal("archive_staging_record_archive_staging_cleanup_failure_1")
        })?;
        let next_cleanup_at = now
            .checked_add(cleanup_backoff_with_jitter(
                lease.attempt.key.attempt_id,
                failure_count,
            ))
            .ok_or(AppError::internal(
                "archive_staging_record_archive_staging_cleanup_failure_1",
            ))?;
        let updated = sqlx::query(
            "UPDATE archive_staging_attempts SET lease_owner = NULL, lease_token = NULL, lease_expires_at = NULL, empty_observed_at = NULL, cleanup_failures = $1, next_cleanup_at = $2, last_error_code = $3, updated_at = $4 WHERE attempt_id = $5 AND state = 'cleanup_pending' AND lease_owner = $6 AND lease_token = $7 AND lease_expires_at > $8",
        )
        .bind(failures)
        .bind(next_cleanup_at)
        .bind(code.as_str())
        .bind(now)
        .bind(lease.attempt.key.attempt_id.to_string())
        .bind(lease.owner.as_str())
        .bind(lease.token.to_string())
        .bind(now)
        .execute(&mut *transaction)
        .await?;
        if updated.rows_affected() != 1 {
            transaction.rollback().await?;
            return Err(AppError::Conflict(
                "archive staging cleanup lease was fenced".into(),
            ));
        }
        transaction.commit().await?;
        Ok(next_cleanup_at)
    }

    pub async fn archive_staging_attempt(
        &self,
        attempt_id: Uuid,
    ) -> Result<Option<ArchiveStagingAttempt>, AppError> {
        let row = sqlx::query("SELECT * FROM archive_staging_attempts WHERE attempt_id = $1")
            .bind(attempt_id.to_string())
            .fetch_optional(&self.pool)
            .await?;
        row.map(|row| archive_attempt_from_row(&row)).transpose()
    }

    pub(crate) async fn archive_staging_readiness_check(
        &self,
        connection: &mut AnyConnection,
        progress: &DatabaseReadinessProgress,
    ) -> Result<(), sqlx::Error> {
        let migration: Option<i64> = {
            progress
                .enter(
                    DatabaseReadinessStage::ArchiveMarker,
                    DatabaseReadinessPhase::Query,
                )
                .await;
            sqlx::query_scalar("SELECT version FROM schema_migrations WHERE version = 35")
                .fetch_optional(&mut *connection)
                .await?
        };
        require_archive_marker(migration == Some(35))?;
        progress
            .enter(
                DatabaseReadinessStage::ArchiveShape,
                DatabaseReadinessPhase::Query,
            )
            .await;
        sqlx::query(ARCHIVE_SHAPE)
            .fetch_optional(&mut *connection)
            .await?;
        Ok(())
    }
}

pub(super) async fn bind_archive_staging_attempt_in_transaction(
    transaction: &mut Transaction<'_, Any>,
    backend: DatabaseBackend,
    lease: &ArchiveStagingWriteLease,
    locator: &str,
) -> Result<bool, AppError> {
    validate_bound_locator(lease.key, locator)?;
    let Some(existing) = lock_attempt(transaction, backend, lease.key.attempt_id).await? else {
        return Ok(false);
    };
    if archive_staging_key_from_row(&existing)? != lease.key {
        return Ok(false);
    }
    let now = archive_database_now(transaction, backend).await?;
    let updated = sqlx::query(
        "UPDATE archive_staging_attempts SET state = 'bound', lease_owner = NULL, lease_token = NULL, lease_expires_at = NULL, bound_locator = $1, bound_at = $2, updated_at = $3 WHERE attempt_id = $4 AND state = 'writing' AND lease_owner = $5 AND lease_token = $6 AND lease_expires_at > $7",
    )
    .bind(locator)
    .bind(now)
    .bind(now)
    .bind(lease.key.attempt_id.to_string())
    .bind(lease.owner.as_str())
    .bind(lease.token.to_string())
    .bind(now)
    .execute(&mut **transaction)
    .await?;
    if updated.rows_affected() == 1 {
        return Ok(true);
    }
    let existing = lock_attempt(transaction, backend, lease.key.attempt_id).await?;
    let Some(existing) = existing else {
        return Ok(false);
    };
    Ok(archive_staging_key_from_row(&existing)? == lease.key
        && existing.try_get::<String, _>("state")? == "bound"
        && existing
            .try_get::<Option<String>, _>("bound_locator")?
            .as_deref()
            == Some(locator))
}

/// Schedules deletion of the exact staging attempt after a separately
/// verified immutable CAS object has been published. The caller must update
/// the application locator in this same transaction.
pub(super) async fn publish_archive_staging_cas_in_transaction(
    transaction: &mut Transaction<'_, Any>,
    backend: DatabaseBackend,
    lease: &ArchiveStagingWriteLease,
) -> Result<bool, AppError> {
    let Some(existing) = lock_attempt(transaction, backend, lease.key.attempt_id).await? else {
        return Ok(false);
    };
    if archive_staging_key_from_row(&existing)? != lease.key {
        return Ok(false);
    }
    let now = archive_database_now(transaction, backend).await?;
    let updated = sqlx::query(
        "UPDATE archive_staging_attempts SET state = 'cleanup_pending', lease_owner = NULL, lease_token = NULL, lease_expires_at = NULL, bound_locator = NULL, bound_at = $1, next_cleanup_at = $2, empty_observed_at = NULL, last_error_code = NULL, updated_at = $3 WHERE attempt_id = $4 AND state = 'writing' AND lease_owner = $5 AND lease_token = $6 AND lease_expires_at > $7",
    )
    .bind(now)
    .bind(now)
    .bind(now)
    .bind(lease.key.attempt_id.to_string())
    .bind(lease.owner.as_str())
    .bind(lease.token.to_string())
    .bind(now)
    .execute(&mut **transaction)
    .await?;
    if updated.rows_affected() == 1 {
        return Ok(true);
    }
    let existing = lock_attempt(transaction, backend, lease.key.attempt_id).await?;
    let Some(existing) = existing else {
        return Ok(false);
    };
    Ok(archive_staging_key_from_row(&existing)? == lease.key
        && existing.try_get::<String, _>("state")? == "cleanup_pending"
        && existing.try_get::<Option<i64>, _>("bound_at")?.is_some()
        && existing.try_get::<String, _>("writer_owner")? == lease.owner.as_str()
        && existing.try_get::<String, _>("writer_token")? == lease.token.to_string())
}

pub(super) async fn release_bound_archive_staging_attempt_in_transaction(
    transaction: &mut Transaction<'_, Any>,
    backend: DatabaseBackend,
    key: ArchiveStagingKey,
    locator: &str,
) -> Result<bool, AppError> {
    validate_bound_locator(key, locator)?;
    let now = archive_database_now(transaction, backend).await?;
    let updated = sqlx::query(
        "UPDATE archive_staging_attempts SET state = 'cleanup_pending', bound_locator = NULL, next_cleanup_at = $1, empty_observed_at = NULL, last_error_code = NULL, updated_at = $2 WHERE attempt_id = $3 AND state = 'bound' AND bound_locator = $4 AND historical_retirement IS NULL",
    )
    .bind(now)
    .bind(now)
    .bind(key.attempt_id.to_string())
    .bind(locator)
    .execute(&mut **transaction)
    .await?;
    if updated.rows_affected() == 1 {
        return Ok(true);
    }
    let existing = lock_attempt(transaction, backend, key.attempt_id).await?;
    let Some(existing) = existing else {
        return Ok(false);
    };
    let state: String = existing.try_get("state")?;
    Ok(archive_staging_key_from_row(&existing)? == key
        && matches!(state.as_str(), "cleanup_pending" | "cleaned")
        && existing.try_get::<Option<i64>, _>("bound_at")?.is_some())
}

/// A deferred historical staging attempt is not claimable by the ordinary
/// reaper until the matching post-publication verification transaction.
#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct HistoricalStagingHold {
    pub(super) old_locator: String,
    pub(super) attempt_id: String,
    pub(super) backend_identity: Option<String>,
    pub(super) purpose: String,
    pub(super) bare: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) request_copy_v1: Option<RequestCopyAck>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) session_v1: Option<super::semantic_archive_binding::HistoricalRetirementReadback>,
}

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct RequestCopyAck {
    pub(super) exact: super::ExactRequestArchiveCopy,
    pub(super) revision: i64,
    pub(super) hash: String,
    pub(super) target: super::semantic_archive_binding::RequestCopyAuthority,
}

fn verified_historical_staging_locator(
    key: ArchiveStagingKey,
    encoded: &str,
) -> Result<HistoricalStagingHold, AppError> {
    let hold: HistoricalStagingHold = serde_json::from_str(encoded)
        .map_err(|_| AppError::storage("historical_retirement_hold_invalid"))?;
    if key.owner.kind() != "proxy_request"
        || hold.attempt_id != key.attempt_id.to_string()
        || hold.purpose != key.purpose.as_str()
        || hold.backend_identity != key.backend_identity_text()
        || hold.session_v1.as_ref().is_some_and(|ack| {
            hold.request_copy_v1.is_some() || ack.history.request_id != key.owner.id()
        })
        || hold.request_copy_v1.as_ref().is_some_and(|ack| {
            !hold.bare
                || hold.purpose != "request"
                || hold.backend_identity.is_some()
                || key.owner.id() != ack.exact.request_id
                || key.attempt_id != ack.exact.request_id
                || ack.exact.old_locator != hold.old_locator
        })
        || crate::archive::CarrierObjectOwner::is_exact_carrier_locator(key, &hold.old_locator)
    {
        return Err(AppError::storage("historical_retirement_hold_invalid"));
    }
    validate_bound_locator(key, &hold.old_locator)?;
    Ok(hold)
}

pub(super) async fn archive_staging_reference(
    transaction: &mut Transaction<'_, Any>,
    key: ArchiveStagingKey,
    prefix: &str,
    verified_request_copy: bool,
) -> Result<Option<String>, AppError> {
    let owner_id = key.owner.id().to_string();
    let segment_prefix = format!("{prefix}/");

    match key.owner {
        ArchiveStagingOwner::ProxyRequest(_) | ArchiveStagingOwner::SynchronousRequest(_) => {
            if let Some(row) = sqlx::query(
                "SELECT request_object, response_object FROM request_records WHERE id = $1 LIMIT 1",
            )
            .bind(&owner_id)
            .fetch_optional(&mut **transaction)
            .await?
            {
                let request: String = row.try_get("request_object")?;
                if locator_matches_prefix(&request, prefix) {
                    return Ok(Some(request));
                }
                let response: Option<String> = row.try_get("response_object")?;
                if let Some(response) = response
                    && locator_matches_prefix(&response, prefix)
                {
                    return Ok(Some(response));
                }
                if request_response_archive_pending(key)
                    && !verified_request_copy
                    && !conversation_archive_committed(transaction, &owner_id).await?
                {
                    return Ok(Some(prefix.to_owned()));
                }
            } else if request_response_archive_pending(key) {
                return Ok(Some(prefix.to_owned()));
            }
        }
        ArchiveStagingOwner::GenerationJob(_) => {
            let row = sqlx::query(
                "SELECT request_object, staged_assets_json FROM generation_jobs WHERE id = $1",
            )
            .bind(&owner_id)
            .fetch_optional(&mut **transaction)
            .await?;
            if let Some(row) = row {
                let request: String = row.try_get("request_object")?;
                if locator_matches_prefix(&request, prefix) {
                    return Ok(Some(request));
                }
                if let Some(manifest) = row.try_get::<Option<String>, _>("staged_assets_json")? {
                    let manifest: GenerationStagedAssets = serde_json::from_str(&manifest)
                        .map_err(|_| {
                            AppError::internal("archive_staging_archive_staging_reference_1")
                        })?;
                    if manifest.attempt_nonce == key.attempt_id {
                        return Ok(Some(prefix.to_owned()));
                    }
                    if let Some(asset) = manifest
                        .assets
                        .into_iter()
                        .find(|asset| locator_matches_prefix(&asset.object_locator, prefix))
                    {
                        return Ok(Some(asset.object_locator));
                    }
                }
            }
        }
    }

    let asset_reference_query = match key.owner {
        ArchiveStagingOwner::ProxyRequest(_) | ArchiveStagingOwner::SynchronousRequest(_) => {
            "SELECT object_locator FROM generation_assets WHERE request_id = $1 AND (object_locator = $2 OR SUBSTR(object_locator, 1, LENGTH($2) + 1) = $3) LIMIT 1"
        }
        ArchiveStagingOwner::GenerationJob(_) => {
            "SELECT object_locator FROM generation_assets WHERE job_id = $1 AND (object_locator = $2 OR SUBSTR(object_locator, 1, LENGTH($2) + 1) = $3) LIMIT 1"
        }
    };
    if let Some(locator) = sqlx::query_scalar(asset_reference_query)
        .bind(&owner_id)
        .bind(prefix)
        .bind(&segment_prefix)
        .fetch_optional(&mut **transaction)
        .await?
    {
        return Ok(Some(locator));
    }

    if matches!(key.owner, ArchiveStagingOwner::SynchronousRequest(_)) {
        let response: Option<String> = sqlx::query_scalar(
            "SELECT response_object FROM synchronous_image_idempotency WHERE request_id = $1 AND response_object IS NOT NULL AND (response_object = $2 OR SUBSTR(response_object, 1, LENGTH($2) + 1) = $3) LIMIT 1",
        )
        .bind(&owner_id)
        .bind(prefix)
        .bind(&segment_prefix)
        .fetch_optional(&mut **transaction)
        .await?;
        if let Some(response) = response {
            return Ok(Some(response));
        }
    }

    if let Some(locator) =
        conversation_media_reference(transaction, prefix, &segment_prefix).await?
    {
        return Ok(Some(locator));
    }

    Ok(None)
}

/// 原始请求 JSON 与响应对象在该请求的会话正文归档提交，且对应的
/// `request_object` / `response_object` 已清空之前，仍然被引用。
/// 会话正文归档提交不会放开媒体对象，也不会放开 `generation_assets`。
fn request_response_archive_pending(key: ArchiveStagingKey) -> bool {
    matches!(key.owner, ArchiveStagingOwner::ProxyRequest(_))
        && matches!(
            key.purpose,
            crate::archive_staging::ArchiveStagingPurpose::Request
                | crate::archive_staging::ArchiveStagingPurpose::Response
        )
}

/// Only the existing durable coverage acknowledgement can release raw staging.
/// A projected skip or an outstanding coverage publication is not that ACK.
pub(super) async fn conversation_archive_committed(
    transaction: &mut Transaction<'_, Any>,
    request_id: &str,
) -> Result<bool, AppError> {
    let row = sqlx::query(
        "SELECT p.tenant_id, SUBSTR(p.semantic_snapshot_json,1,8192) AS semantic_snapshot_json, o.leaf_node_hash, p.projected_at FROM conversation_projection_outbox p
         JOIN conversation_observations o ON o.request_id = p.request_id AND o.key_id = p.key_id
         JOIN conversation_clusters c ON c.id = o.cluster_id AND c.tenant_id = p.tenant_id
         WHERE p.request_id = $1 AND p.projected_at IS NOT NULL
           AND p.statistics_outcome = 'session_body' AND LENGTH(p.semantic_snapshot_json) <= 8192
           AND (p.lease_owner IS NULL OR p.lease_owner = 'semantic-raw-retire-v1')
           AND o.leaf_node_hash IS NOT NULL AND LENGTH(o.leaf_node_hash) > 0 LIMIT 1",
    )
    .bind(request_id)
    .fetch_optional(&mut **transaction)
    .await?;
    let Some(row) = row else { return Ok(false) };
    let tenant: String = row.try_get("tenant_id")?;
    let snapshot: Option<String> = row.try_get("semantic_snapshot_json")?;
    let leaf: String = row.try_get("leaf_node_hash")?;
    let projected_at: i64 = row.try_get("projected_at")?;
    let Some(snapshot) =
        snapshot.and_then(|snapshot| serde_json::from_str::<serde_json::Value>(&snapshot).ok())
    else {
        return Ok(false);
    };
    let publication = snapshot
        .get("semantic_coverage_pending")
        .cloned()
        .and_then(|publication| {
            serde_json::from_value::<crate::archive::SemanticPublication>(publication).ok()
        });
    // Only receipt-confirmation CAS writes this proof, bound to the immutable
    // publication and the current authorized SQL observation. No object I/O.
    Ok(publication.is_some_and(|publication| {
        publication.format_version == 2
            && publication.revision > 0
            && publication.archive_format_version > 0
            && Some(publication.tenant_id) == Uuid::parse_str(&tenant).ok()
            && Some(publication.request_id) == Uuid::parse_str(request_id).ok()
            && snapshot["semantic_coverage_ack"]["publication"]
                == snapshot["semantic_coverage_pending"]
            && snapshot["semantic_coverage_ack"]["leaf_node_hash"].as_str() == Some(leaf.as_str())
            && snapshot["semantic_coverage_ack"]["projected_at"].as_i64() == Some(projected_at)
    }))
}

/// 媒体对象在任一 CNPG part 仍保存其 locator 或 blake3 时继续保留。
/// 会话正文归档是否提交不参与这次判断。相同哈希只有一个对象，最后一条引用留下。
/// `generation_assets` 仍走原来的引用检查，不并入媒体对象。
async fn conversation_media_reference(
    transaction: &mut Transaction<'_, Any>,
    prefix: &str,
    segment_prefix: &str,
) -> Result<Option<String>, AppError> {
    let locator: Option<String> = sqlx::query_scalar(
        "SELECT object_locator FROM conversation_media_parts \
         WHERE object_locator = $1 \
            OR SUBSTR(object_locator, 1, LENGTH($1) + 1) = $2 \
            OR $1 LIKE ('%/' || content_blake3) \
         LIMIT 1",
    )
    .bind(prefix)
    .bind(segment_prefix)
    .fetch_optional(&mut **transaction)
    .await?;
    Ok(locator)
}

async fn lock_attempt(
    transaction: &mut Transaction<'_, Any>,
    backend: DatabaseBackend,
    attempt_id: Uuid,
) -> Result<Option<AnyRow>, AppError> {
    let query = match backend {
        DatabaseBackend::PostgreSql => {
            "SELECT * FROM archive_staging_attempts WHERE attempt_id = $1 FOR UPDATE"
        }
        DatabaseBackend::Sqlite => "SELECT * FROM archive_staging_attempts WHERE attempt_id = $1",
    };
    Ok(sqlx::query(query)
        .bind(attempt_id.to_string())
        .fetch_optional(&mut **transaction)
        .await?)
}

async fn lock_and_verify_cleanup_lease(
    transaction: &mut Transaction<'_, Any>,
    backend: DatabaseBackend,
    lease: &ArchiveStagingCleanupLease,
    now: i64,
) -> Result<AnyRow, AppError> {
    let row = lock_attempt(transaction, backend, lease.attempt.key.attempt_id)
        .await?
        .ok_or(AppError::NotFound)?;
    let state: String = row.try_get("state")?;
    let owner: Option<String> = row.try_get("lease_owner")?;
    let token: Option<String> = row.try_get("lease_token")?;
    let expires_at: Option<i64> = row.try_get("lease_expires_at")?;
    if state != "cleanup_pending"
        || owner.as_deref() != Some(lease.owner.as_str())
        || token.as_deref() != Some(lease.token.to_string().as_str())
        || expires_at.is_none_or(|expiry| expiry <= now)
    {
        return Err(AppError::Conflict(
            "archive staging cleanup lease was fenced".into(),
        ));
    }
    let stored_key = archive_staging_key_from_row(&row)?;
    if stored_key != lease.attempt.key {
        return Err(AppError::internal(
            "archive_staging_lock_and_verify_cleanup_lease_1",
        ));
    }
    Ok(row)
}

fn archive_attempt_from_row(row: &AnyRow) -> Result<ArchiveStagingAttempt, AppError> {
    let cleanup_failures: i64 = row.try_get("cleanup_failures")?;
    Ok(ArchiveStagingAttempt {
        key: archive_staging_key_from_row(row)?,
        intent_digest: ArchiveStagingIntentDigest::new(row.try_get::<String, _>("intent_digest")?)
            .map_err(|_| AppError::internal("archive_staging_archive_attempt_from_row_1"))?,
        state: ArchiveStagingState::parse(&row.try_get::<String, _>("state")?)?,
        bound_locator: row.try_get("bound_locator")?,
        bound_at: row.try_get("bound_at")?,
        empty_observed_at: row.try_get("empty_observed_at")?,
        cleanup_failures: u32::try_from(cleanup_failures)
            .map_err(|_| AppError::internal("archive_staging_archive_attempt_from_row_2"))?,
        next_cleanup_at: row.try_get("next_cleanup_at")?,
        created_at: row.try_get("created_at")?,
        updated_at: row.try_get("updated_at")?,
        cleaned_at: row.try_get("cleaned_at")?,
    })
}

fn archive_staging_key_from_row(row: &AnyRow) -> Result<ArchiveStagingKey, AppError> {
    ArchiveStagingKey::from_database(
        &row.try_get::<String, _>("owner_kind")?,
        &row.try_get::<String, _>("owner_id")?,
        &row.try_get::<String, _>("purpose")?,
        &row.try_get::<String, _>("attempt_id")?,
    )?
    .with_backend_identity(
        row.try_get::<Option<String>, _>("backend_identity")?
            .as_deref(),
    )
}

pub(super) async fn archive_database_now(
    transaction: &mut Transaction<'_, Any>,
    backend: DatabaseBackend,
) -> Result<i64, AppError> {
    let query = match backend {
        DatabaseBackend::PostgreSql => {
            "SELECT CAST(FLOOR(EXTRACT(EPOCH FROM clock_timestamp()) * 1000) AS BIGINT)"
        }
        DatabaseBackend::Sqlite => {
            "SELECT CAST((julianday('now') - 2440587.5) * 86400000 AS INTEGER)"
        }
    };
    let now: i64 = sqlx::query_scalar(query)
        .fetch_one(&mut **transaction)
        .await?;
    if now < 0 {
        return Err(AppError::internal("archive_staging_archive_database_now_1"));
    }
    Ok(now)
}

#[cfg(test)]
mod media_tests;

#[cfg(test)]
mod backend_tests;
