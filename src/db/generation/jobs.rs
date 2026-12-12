use super::super::*;
use super::terminal::publish_generation_terminal_effects;
use crate::archive_staging::{
    ArchiveStagingOwner, ArchiveStagingPurpose, ArchiveStagingWriteLease, locator_matches_prefix,
};

mod finish;

use finish::{generation_assets_match, insert_generation_assets_in_transaction};

const GENERATION_REQUEST_METADATA: &str =
    "metadata-only-json:{\"kind\":\"generation\",\"media_archived\":false}";

pub struct CreateGenerationJobInput {
    pub job_id: Uuid,
    pub key: AuthenticatedKey,
    pub upstream_account_id: Uuid,
    pub reservation: UsageReservation,
    pub public_model: String,
    pub upstream_model: String,
    pub driver: String,
    pub request_object: String,
    pub estimated_units: i64,
    pub billing_unit: String,
    pub micros_per_unit: i64,
}

pub struct StartGenerationJobInput {
    pub routing_snapshot: Option<serde_json::Value>,
    pub job_id: Uuid,
    pub key: AuthenticatedKey,
    pub model_route_id: Uuid,
    pub upstream_account_id: Uuid,
    pub reservation_price: ModelPrice,
    pub public_model: String,
    pub upstream_model: String,
    pub driver: String,
    pub request_hash: String,
    pub estimated_units: i64,
    pub billing_unit: String,
    pub micros_per_unit: i64,
}

#[derive(Clone, Debug)]
pub enum CreateGenerationJobResult {
    Created(GenerationJobView),
    Replayed(GenerationJobView),
}

#[derive(Clone, Debug)]
pub enum AttachGenerationJobResult {
    Attached(Box<GenerationJobView>),
    /// The archive is durable and admission succeeded, but the database could
    /// not prove whether its preparing->queued commit was acknowledged. The
    /// API must return the known job identity as accepted and must not refund;
    /// exact recovery or the preparation reaper resolves the durable state.
    Indeterminate,
}

pub struct FinishGenerationJobInput<'a> {
    pub job_id: Uuid,
    pub worker_id: &'a str,
    pub status: &'a str,
    pub billed_units: i64,
    pub error_code: Option<&'a str>,
    pub assets: &'a [ArchivedGenerationAsset],
    pub staged_assets: Option<&'a GenerationStagedAssets>,
}

impl Database {
    async fn publish_or_defer_generation_event(
        &self,
        tx: &mut Transaction<'_, Any>,
        job_id: Uuid,
        prepared: Option<crate::db::history_immutable_outbox::PreparedEventCapture>,
        now: i64,
    ) -> Result<u64, AppError> {
        use crate::db::history_immutable_outbox::{FrozenGenerationEvents, PreparedEventCapture};
        let Some(prepared) = prepared else {
            return Ok(0);
        };
        if !self.should_defer_terminal_events() {
            let pending: i64 = if self.can_drain_deferred_terminal_events() {
                sqlx::query_scalar("SELECT CAST(COUNT(*) AS BIGINT) FROM generation_jobs WHERE id=$1 AND request_event_envelope_json IS NOT NULL")
                    .bind(job_id.to_string()).fetch_one(&mut **tx).await?
            } else {
                0
            };
            if pending == 0 {
                return PreparedEventCapture::publish(tx, Some(prepared), now).await;
            }
        }
        // The caller has just inserted or changed this job in the same
        // transaction. The consumer takes the same row before reading the batch.
        let id = job_id.to_string();
        let row = sqlx::query("SELECT tenant_id, key_id, request_event_envelope_json FROM generation_jobs WHERE id=$1")
            .bind(&id).fetch_one(&mut **tx).await?;
        let tenant: String = row.try_get("tenant_id")?;
        let key: String = row.try_get("key_id")?;
        let previous: Option<String> = row.try_get("request_event_envelope_json")?;
        let envelope =
            FrozenGenerationEvents::append(tx, previous.as_deref(), prepared, (&tenant, &key, &id))
                .await?;
        let written =
            sqlx::query("UPDATE generation_jobs SET request_event_envelope_json=$1 WHERE id=$2")
                .bind(envelope)
                .bind(&id)
                .execute(&mut **tx)
                .await?;
        if written.rows_affected() != 1 {
            return Err(AppError::storage("history_generation_event_enqueue"));
        }
        Ok(1)
    }
}

impl Database {
    pub async fn create_generation_job(
        &self,
        input: CreateGenerationJobInput,
    ) -> Result<GenerationJobView, AppError> {
        match self.create_generation_job_idempotent(input, None).await? {
            CreateGenerationJobResult::Created(job) => Ok(job),
            CreateGenerationJobResult::Replayed(_) => {
                Err(AppError::internal("jobs_create_generation_job_1"))
            }
        }
    }

    pub async fn generation_job_by_idempotency(
        &self,
        key_id: Uuid,
        idempotency: &GenerationJobIdempotency,
    ) -> Result<Option<GenerationJobView>, AppError> {
        validate_generation_job_idempotency(idempotency)?;
        let row = sqlx::query(
            "SELECT id, created_at, updated_at, completed_at, public_model, driver, billing_unit_snapshot, status, upstream_job_id, estimated_units, billed_units, cost_micros, error_code, result_json, request_hash, lease_expires_at FROM generation_jobs WHERE key_id = $1 AND client_idempotency_key = $2",
        )
        .bind(key_id.to_string())
        .bind(&idempotency.key)
        .fetch_optional(&self.pool)
        .await?;
        let Some(row) = row else {
            return Ok(None);
        };
        let existing_hash: Option<String> = row.try_get("request_hash")?;
        if existing_hash.as_deref() != Some(idempotency.request_hash.as_str()) {
            return Err(AppError::BadRequest(
                "Idempotency-Key was already used for a different generation request".into(),
            ));
        }
        let status: String = row.try_get("status")?;
        let lease_expires_at: Option<i64> = row.try_get("lease_expires_at")?;
        if status == "preparing"
            && lease_expires_at.is_some_and(|expires_at| expires_at <= unix_millis())
        {
            // The request owner died after admission but before CAS attach.
            // Let start_generation_job acquire the idempotency lock and take
            // over the expired preparation without reserving again.
            return Ok(None);
        }
        Ok(Some(generation_job_view(row)?))
    }

    /// Atomically admits an asynchronous generation request.
    ///
    /// The idempotency namespace is locked before inspecting an existing job,
    /// so a replay or payload mismatch returns before touching quota, rate, or
    /// concurrency state. The reservation, preparing job, and started event
    /// then commit together; a late insert/trigger failure rolls all of them
    /// back. Only the returned owner may upload and attach the request CAS.
    pub async fn start_generation_job(
        &self,
        input: StartGenerationJobInput,
        idempotency: Option<&GenerationJobIdempotency>,
    ) -> Result<CreateGenerationJobResult, AppError> {
        let routing_snapshot =
            super::synchronous::serialize_media_routing_snapshot(input.routing_snapshot.as_ref())?;
        if input.model_route_id.is_nil() {
            return Err(AppError::BadRequest(
                "generation model route snapshot is required".into(),
            ));
        }
        if input.estimated_units < 0
            || (input.estimated_units == 0
                && !(input.billing_unit == "million_tokens"
                    && input.key.policy.enforcement_mode == EnforcementMode::MeteredUnlimited))
        {
            return Err(AppError::BadRequest(
                "generation requires a positive estimate or metered-unlimited native tokens".into(),
            ));
        }
        if !is_sha256_hex(&input.request_hash) {
            return Err(AppError::BadRequest(
                "generation request hash must be a SHA-256 digest".into(),
            ));
        }
        if let Some(idempotency) = idempotency {
            validate_generation_job_idempotency(idempotency)?;
            if idempotency.request_hash != input.request_hash {
                return Err(AppError::BadRequest(
                    "generation request hash does not match its Idempotency-Key claim".into(),
                ));
            }
        }
        let now = unix_millis();
        let preparation_expires_at = now.saturating_add(GENERATION_PREPARATION_LEASE_MILLIS);
        let mut transaction = self.begin_write_transaction().await?;

        if let Some(idempotency) = idempotency {
            match self.backend {
                DatabaseBackend::PostgreSql => {
                    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, $2))")
                        .bind(format!("{}:{}", input.key.key_id, idempotency.key))
                        .bind(GENERATION_JOB_IDEMPOTENCY_LOCK_SEED)
                        .execute(&mut *transaction)
                        .await?;
                }
                DatabaseBackend::Sqlite => {
                    // SQLite has no row-level advisory locks. A no-op write on
                    // the stable key row obtains its database write lock before
                    // the replay check, matching the entitlement/rotation CAS.
                    let locked =
                        sqlx::query("UPDATE key_records SET updated_at = updated_at WHERE id = $1")
                            .bind(input.key.key_id.to_string())
                            .execute(&mut *transaction)
                            .await?;
                    if locked.rows_affected() != 1 {
                        transaction.rollback().await?;
                        return Err(AppError::NotFound);
                    }
                }
            }

            if let Some(row) = sqlx::query(
                "SELECT id, created_at, updated_at, completed_at, public_model, driver, billing_unit_snapshot, status, upstream_job_id, estimated_units, billed_units, cost_micros, error_code, result_json, request_hash, lease_expires_at FROM generation_jobs WHERE key_id = $1 AND client_idempotency_key = $2",
            )
            .bind(input.key.key_id.to_string())
            .bind(&idempotency.key)
            .fetch_optional(&mut *transaction)
            .await?
            {
                let existing_hash: Option<String> = row.try_get("request_hash")?;
                if existing_hash.as_deref() != Some(idempotency.request_hash.as_str()) {
                    transaction.rollback().await?;
                    return Err(AppError::BadRequest(
                        "Idempotency-Key was already used for a different generation request"
                            .into(),
                    ));
                }
                let status: String = row.try_get("status")?;
                let lease_expires_at: Option<i64> = row.try_get("lease_expires_at")?;
                let replayed = generation_job_view(row)?;
                if status == "preparing"
                    && lease_expires_at.is_some_and(|expires_at| expires_at <= now)
                {
                    let claimed = sqlx::query(
                        "UPDATE generation_jobs SET lease_expires_at = $1, updated_at = $2 WHERE id = $3 AND key_id = $4 AND status = 'preparing' AND lease_expires_at <= $5",
                    )
                    .bind(preparation_expires_at)
                    .bind(now)
                    .bind(replayed.job_id.to_string())
                    .bind(input.key.key_id.to_string())
                    .bind(now)
                    .execute(&mut *transaction)
                    .await?;
                    if claimed.rows_affected() == 1 {
                        super::cleanup_archive_staging_purpose_in_transaction(
                            &mut transaction,
                            ArchiveStagingOwner::GenerationJob(replayed.job_id),
                            ArchiveStagingPurpose::Request,
                        )
                        .await?;
                        transaction.commit().await?;
                        return Ok(CreateGenerationJobResult::Created(replayed));
                    }
                }
                transaction.commit().await?;
                return Ok(CreateGenerationJobResult::Replayed(replayed));
            }
        }

        let reservation = reserve_usage_in_transaction(
            &mut transaction,
            &input.key,
            &input.reservation_price,
            0,
            input.estimated_units,
            now,
        )
        .await?;
        let inserted = sqlx::query(
            "INSERT INTO generation_jobs (id, tenant_id, key_id, model_route_id, upstream_account_id, reservation_id, public_model, upstream_model, driver, status, request_object, estimated_units, billing_unit_snapshot, micros_per_unit_snapshot, client_idempotency_key, request_hash, next_attempt_at, lease_expires_at, created_at, updated_at, routing_snapshot) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, 'preparing', '', $10, $11, $12, $13, $14, $15, $16, $17, $18, $19) ON CONFLICT(key_id, client_idempotency_key) DO NOTHING",
        )
        .bind(input.job_id.to_string())
        .bind(input.key.tenant_id.to_string())
        .bind(input.key.key_id.to_string())
        .bind(input.model_route_id.to_string())
        .bind(input.upstream_account_id.to_string())
        .bind(reservation.id.to_string())
        .bind(&input.public_model)
        .bind(&input.upstream_model)
        .bind(&input.driver)
        .bind(input.estimated_units)
        .bind(&input.billing_unit)
        .bind(input.micros_per_unit)
        .bind(idempotency.map(|value| value.key.as_str()))
        .bind(&input.request_hash)
        .bind(now)
        .bind(preparation_expires_at)
        .bind(now)
        .bind(now)
        .bind(routing_snapshot)
        .execute(&mut *transaction)
        .await?;
        if inserted.rows_affected() == 0 {
            // A writer not using the advisory CAS may still win the unique
            // index race. Roll back the reservation before reading its result.
            transaction.rollback().await?;
            return self
                .generation_job_by_idempotency(
                    input.key.key_id,
                    idempotency.ok_or(AppError::internal("jobs_site_1"))?,
                )
                .await?
                .map(CreateGenerationJobResult::Replayed)
                .ok_or(AppError::internal("jobs_site_2"));
        }

        let tenant_id = input.key.tenant_id.to_string();
        let key_id = input.key.key_id.to_string();
        let request_id = input.job_id.to_string();
        super::super::history_immutable_outbox::capture_generation_in_transaction(
            &mut transaction,
            &request_id,
        )
        .await?;
        let draft_cursor = crate::db::RequestEventCursor {
            event_id: Uuid::nil().to_string(),
            event_at: now,
        };
        let draft_row = sqlx::query(
            r#"SELECT CAST($1 AS TEXT) AS event_id, CAST($2 AS TEXT) AS tenant_id, CAST($3 AS TEXT) AS key_id, CAST($4 AS TEXT) AS request_id, CAST($5 AS BIGINT) AS event_at, CAST('started' AS TEXT) AS event_kind, CAST('generation' AS TEXT) AS protocol, CAST($6 AS TEXT) AS model, CAST(NULL AS BIGINT) AS status_code, CAST(NULL AS BIGINT) AS duration_ms, CAST(0 AS BIGINT) AS input_tokens, CAST(0 AS BIGINT) AS output_tokens, CAST(0 AS BIGINT) AS cost_micros, CAST(NULL AS TEXT) AS error_code"#,
        )
        .bind(&draft_cursor.event_id)
        .bind(&tenant_id)
        .bind(&key_id)
        .bind(&request_id)
        .bind(draft_cursor.event_at)
        .bind(&input.public_model)
        .fetch_optional(&mut *transaction)
        .await?;
        let prepared = match draft_row.as_ref() {
            Some(row) => Some(
                crate::db::history_immutable_outbox::EventDraft::from_row(row)?
                    .prepare(&mut transaction)
                    .await?,
            ),
            None => None,
        };
        self.publish_or_defer_generation_event(&mut transaction, input.job_id, prepared, now)
            .await?;

        transaction.commit().await?;
        Ok(CreateGenerationJobResult::Created(GenerationJobView {
            job_id: input.job_id,
            created_at: now,
            updated_at: now,
            completed_at: None,
            model: input.public_model,
            driver: input.driver,
            billing_unit: input.billing_unit,
            status: "preparing".to_owned(),
            upstream_job_id: None,
            estimated_units: input.estimated_units,
            billed_units: None,
            cost: "0".to_owned(),
            error_code: None,
            result: None,
            assets: Vec::new(),
        }))
    }

    /// Promotes the preparation owner to the worker-visible queue after its
    /// content-addressed request object is durable.
    pub async fn attach_generation_job_request(
        &self,
        key_id: Uuid,
        job_id: Uuid,
        request_hash: &str,
        request_object: &str,
    ) -> Result<AttachGenerationJobResult, AppError> {
        if !is_sha256_hex(request_hash) || !is_content_object_location(request_object) {
            return Err(AppError::BadRequest(
                "generation request archive metadata is invalid".into(),
            ));
        }
        let mut indeterminate = false;
        for retry_delay in [0_u64, 25, 100, 250] {
            if retry_delay > 0 {
                tokio::time::sleep(Duration::from_millis(retry_delay)).await;
            }
            let now = unix_millis();
            let promoted = sqlx::query(
                "UPDATE generation_jobs SET request_object = $1, status = 'queued', next_attempt_at = $2, updated_at = $3, lease_expires_at = NULL WHERE id = $4 AND key_id = $5 AND status = 'preparing' AND request_object = '' AND request_hash = $6 AND lease_expires_at > $7",
            )
            .bind(request_object)
            .bind(now)
            .bind(now)
            .bind(job_id.to_string())
            .bind(key_id.to_string())
            .bind(request_hash)
            .bind(now)
            .execute(&self.pool)
            .await;
            match promoted {
                Ok(promoted) if promoted.rows_affected() == 1 => {
                    // The autocommit is acknowledged and the job is definitely
                    // queued. A transient follow-up view read must never turn
                    // that accepted job into an HTTP 500 that invites a
                    // no-idempotency duplicate.
                    for read_delay in [0_u64, 25, 100, 250] {
                        if read_delay > 0 {
                            tokio::time::sleep(Duration::from_millis(read_delay)).await;
                        }
                        if let Ok(job) = self.generation_job(key_id, job_id).await {
                            return Ok(AttachGenerationJobResult::Attached(Box::new(job)));
                        }
                    }
                    return Ok(AttachGenerationJobResult::Indeterminate);
                }
                Ok(_) => {
                    match self
                        .generation_job_after_request_attach(
                            key_id,
                            job_id,
                            request_hash,
                            request_object,
                        )
                        .await
                    {
                        Ok(Some(job)) => {
                            return Ok(AttachGenerationJobResult::Attached(Box::new(job)));
                        }
                        Ok(None) if !indeterminate => {
                            return Err(AppError::Conflict(
                                "generation request archive owner changed before queueing".into(),
                            ));
                        }
                        Ok(None) | Err(_) => {
                            indeterminate = true;
                            continue;
                        }
                    }
                }
                Err(error) if is_indeterminate_database_error(&error) => {
                    indeterminate = true;
                    match self
                        .generation_job_after_request_attach(
                            key_id,
                            job_id,
                            request_hash,
                            request_object,
                        )
                        .await
                    {
                        Ok(Some(job)) => {
                            return Ok(AttachGenerationJobResult::Attached(Box::new(job)));
                        }
                        Ok(None) => continue,
                        Err(_) => continue,
                    }
                }
                Err(error) => return Err(error.into()),
            }
        }
        if indeterminate {
            // Returning the already admitted job identity is safer than a 500:
            // a caller without Idempotency-Key must not create a second job
            // after an attach commit whose acknowledgement was lost.
            Ok(AttachGenerationJobResult::Indeterminate)
        } else {
            Err(AppError::internal("jobs_attach_generation_job_request_1"))
        }
    }

    /// Queues a prepared job and binds its unique request object in one
    /// transaction. Exact retries recover a commit whose acknowledgement was
    /// lost; a stale writer token can never publish a locator.
    pub async fn attach_generation_job_request_staged(
        &self,
        key_id: Uuid,
        job_id: Uuid,
        request_hash: &str,
        request_object: &str,
        staging_lease: &ArchiveStagingWriteLease,
    ) -> Result<AttachGenerationJobResult, AppError> {
        if !is_sha256_hex(request_hash)
            || staging_lease.key.owner != ArchiveStagingOwner::GenerationJob(job_id)
            || staging_lease.key.purpose != ArchiveStagingPurpose::Request
            || !locator_matches_prefix(request_object, &staging_lease.key.canonical_prefix())
        {
            return Err(AppError::BadRequest(
                "generation request staging metadata is invalid".into(),
            ));
        }
        let mut indeterminate = false;
        for retry_delay in [0_u64, 25, 100, 250] {
            if retry_delay > 0 {
                tokio::time::sleep(Duration::from_millis(retry_delay)).await;
            }
            let now = unix_millis();
            let mut transaction = match self.pool.begin().await {
                Ok(transaction) => transaction,
                Err(error) if is_indeterminate_database_error(&error) => {
                    indeterminate = true;
                    continue;
                }
                Err(error) => return Err(error.into()),
            };
            let promoted = sqlx::query(
                "UPDATE generation_jobs SET request_object = $1, status = 'queued', next_attempt_at = $2, updated_at = $3, lease_expires_at = NULL WHERE id = $4 AND key_id = $5 AND status = 'preparing' AND request_object = '' AND request_hash = $6 AND lease_expires_at > $7",
            )
            .bind(request_object)
            .bind(now)
            .bind(now)
            .bind(job_id.to_string())
            .bind(key_id.to_string())
            .bind(request_hash)
            .bind(now)
            .execute(&mut *transaction)
            .await;
            let promoted = match promoted {
                Ok(promoted) => promoted,
                Err(error) if is_indeterminate_database_error(&error) => {
                    indeterminate = true;
                    continue;
                }
                Err(error) => return Err(error.into()),
            };
            if promoted.rows_affected() == 0 {
                let exact: Option<i64> = sqlx::query_scalar(
                    "SELECT 1 FROM generation_jobs WHERE id = $1 AND key_id = $2 AND request_hash = $3 AND request_object = $4 AND status <> 'preparing'",
                )
                .bind(job_id.to_string())
                .bind(key_id.to_string())
                .bind(request_hash)
                .bind(request_object)
                .fetch_optional(&mut *transaction)
                .await?;
                if exact.is_none() {
                    transaction.rollback().await?;
                    if indeterminate {
                        continue;
                    }
                    return Err(AppError::Conflict(
                        "generation request archive owner changed before queueing".into(),
                    ));
                }
            }
            let bound = super::super::archive_staging::bind_archive_staging_attempt_in_transaction(
                &mut transaction,
                self.backend,
                staging_lease,
                request_object,
            )
            .await?;
            if !bound {
                transaction.rollback().await?;
                return Err(AppError::Conflict(
                    "generation request staging writer was fenced".into(),
                ));
            }
            match transaction.commit().await {
                Ok(()) => {
                    for read_delay in [0_u64, 25, 100, 250] {
                        if read_delay > 0 {
                            tokio::time::sleep(Duration::from_millis(read_delay)).await;
                        }
                        if let Ok(job) = self.generation_job(key_id, job_id).await {
                            return Ok(AttachGenerationJobResult::Attached(Box::new(job)));
                        }
                    }
                    return Ok(AttachGenerationJobResult::Indeterminate);
                }
                Err(error) if is_indeterminate_database_error(&error) => {
                    indeterminate = true;
                }
                Err(error) => return Err(error.into()),
            }
        }
        if indeterminate {
            Ok(AttachGenerationJobResult::Indeterminate)
        } else {
            Err(AppError::internal(
                "jobs_attach_generation_job_request_staged_1",
            ))
        }
    }

    async fn generation_job_after_request_attach(
        &self,
        key_id: Uuid,
        job_id: Uuid,
        request_hash: &str,
        request_object: &str,
    ) -> Result<Option<GenerationJobView>, AppError> {
        let row = sqlx::query(
            "SELECT status, request_hash, request_object FROM generation_jobs WHERE id = $1 AND key_id = $2",
        )
        .bind(job_id.to_string())
        .bind(key_id.to_string())
        .fetch_optional(&self.pool)
        .await?;
        let Some(row) = row else {
            return Ok(None);
        };
        let status: String = row.try_get("status")?;
        let stored_hash: Option<String> = row.try_get("request_hash")?;
        let stored_object: String = row.try_get("request_object")?;
        if status != "preparing"
            && stored_hash.as_deref() == Some(request_hash)
            && stored_object == request_object
        {
            return self.generation_job(key_id, job_id).await.map(Some);
        }
        Ok(None)
    }

    pub async fn fail_generation_job_preparation(
        &self,
        key_id: Uuid,
        job_id: Uuid,
        error_code: &str,
    ) -> Result<GenerationJobView, AppError> {
        validate_generation_preparation_error(error_code)?;
        let now = unix_millis();
        let mut transaction = self.begin_write_transaction().await?;
        lock_request_stats_projection_writer_in_transaction(&mut transaction).await?;
        let locked = sqlx::query(
            "UPDATE generation_jobs SET updated_at = updated_at WHERE id = $1 AND key_id = $2 AND status = 'preparing'",
        )
        .bind(job_id.to_string())
        .bind(key_id.to_string())
        .execute(&mut *transaction)
        .await?;
        if locked.rows_affected() != 1 {
            transaction.rollback().await?;
            return Err(AppError::Conflict(
                "generation request archive owner changed before failure settlement".into(),
            ));
        }
        let prepared =
            fail_preparing_generation_in_transaction(&mut transaction, job_id, error_code, now)
                .await?;
        super::cleanup_archive_staging_purpose_in_transaction(
            &mut transaction,
            ArchiveStagingOwner::GenerationJob(job_id),
            ArchiveStagingPurpose::Request,
        )
        .await?;
        self.publish_or_defer_generation_event(&mut transaction, job_id, prepared, now)
            .await?;
        transaction.commit().await?;
        self.generation_job(key_id, job_id).await
    }

    /// Refunds preparation owners that died after admission but before their
    /// request CAS was attached. RPM remains charged for the admitted attempt.
    pub async fn expire_preparing_generation_jobs(&self, limit: i64) -> Result<u64, AppError> {
        let now = unix_millis();
        let mut transaction = self.begin_write_transaction().await?;
        lock_request_stats_projection_writer_in_transaction(&mut transaction).await?;
        let select = match self.backend {
            DatabaseBackend::PostgreSql => {
                "SELECT id FROM generation_jobs WHERE status = 'preparing' AND lease_expires_at <= $1 ORDER BY lease_expires_at, id FOR UPDATE SKIP LOCKED LIMIT $2"
            }
            DatabaseBackend::Sqlite => {
                "SELECT id FROM generation_jobs WHERE status = 'preparing' AND lease_expires_at <= $1 ORDER BY lease_expires_at, id LIMIT $2"
            }
        };
        let rows = sqlx::query(select)
            .bind(now)
            .bind(limit)
            .fetch_all(&mut *transaction)
            .await?;
        let mut expired = 0_u64;
        let mut prepared_events = Vec::new();
        for row in rows {
            let job_id = parse_uuid(row.try_get("id")?)?;
            if let Some(prepared) = fail_preparing_generation_in_transaction(
                &mut transaction,
                job_id,
                "generation_archive_expired",
                now,
            )
            .await?
            {
                super::cleanup_archive_staging_purpose_in_transaction(
                    &mut transaction,
                    ArchiveStagingOwner::GenerationJob(job_id),
                    ArchiveStagingPurpose::Request,
                )
                .await?;
                prepared_events.push((job_id, prepared));
                expired += 1;
            }
        }
        for (job_id, prepared) in prepared_events {
            self.publish_or_defer_generation_event(&mut transaction, job_id, Some(prepared), now)
                .await?;
        }
        transaction.commit().await?;
        Ok(expired)
    }

    pub async fn create_generation_job_idempotent(
        &self,
        input: CreateGenerationJobInput,
        idempotency: Option<&GenerationJobIdempotency>,
    ) -> Result<CreateGenerationJobResult, AppError> {
        if let Some(idempotency) = idempotency {
            validate_generation_job_idempotency(idempotency)?;
        }
        let now = unix_millis();
        let mut transaction = self.begin_write_transaction().await?;
        let inserted = sqlx::query(
            "INSERT INTO generation_jobs (id, tenant_id, key_id, upstream_account_id, reservation_id, public_model, upstream_model, driver, status, request_object, estimated_units, billing_unit_snapshot, micros_per_unit_snapshot, client_idempotency_key, request_hash, next_attempt_at, created_at, updated_at) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 'queued', $9, $10, $11, $12, $13, $14, $15, $16, $17) ON CONFLICT(key_id, client_idempotency_key) DO NOTHING",
        )
        .bind(input.job_id.to_string())
        .bind(input.key.tenant_id.to_string())
        .bind(input.key.key_id.to_string())
        .bind(input.upstream_account_id.to_string())
        .bind(input.reservation.id.to_string())
        .bind(&input.public_model)
        .bind(&input.upstream_model)
        .bind(&input.driver)
        .bind(input.request_object)
        .bind(input.estimated_units)
        .bind(&input.billing_unit)
        .bind(input.micros_per_unit)
        .bind(idempotency.map(|value| value.key.as_str()))
        .bind(idempotency.map(|value| value.request_hash.as_str()))
        .bind(now)
        .bind(now)
        .bind(now)
        .execute(&mut *transaction)
        .await?;
        if inserted.rows_affected() == 0 {
            let row = sqlx::query(
                "SELECT id, created_at, updated_at, completed_at, public_model, driver, billing_unit_snapshot, status, upstream_job_id, estimated_units, billed_units, cost_micros, error_code, result_json, request_hash, reservation_id FROM generation_jobs WHERE key_id = $1 AND client_idempotency_key = $2",
            )
            .bind(input.key.key_id.to_string())
            .bind(idempotency.map(|value| value.key.as_str()))
            .fetch_one(&mut *transaction)
            .await?;
            let existing_hash: Option<String> = row.try_get("request_hash")?;
            let existing_reservation_id = parse_uuid(row.try_get("reservation_id")?)?;
            let replayed = generation_job_view(row)?;
            transaction.commit().await?;

            if existing_reservation_id != input.reservation.id {
                self.settle_usage(&input.reservation, 0, 0).await?;
            }
            if existing_hash.as_deref() != idempotency.map(|value| value.request_hash.as_str()) {
                return Err(AppError::BadRequest(
                    "Idempotency-Key was already used for a different generation request".into(),
                ));
            }
            return Ok(CreateGenerationJobResult::Replayed(replayed));
        }
        let tenant_id = input.key.tenant_id.to_string();
        let key_id = input.key.key_id.to_string();
        let request_id = input.job_id.to_string();
        super::super::history_immutable_outbox::capture_generation_in_transaction(
            &mut transaction,
            &request_id,
        )
        .await?;
        let draft_cursor = crate::db::RequestEventCursor {
            event_id: Uuid::nil().to_string(),
            event_at: now,
        };
        let draft_row = sqlx::query(
            r#"SELECT CAST($1 AS TEXT) AS event_id, CAST($2 AS TEXT) AS tenant_id, CAST($3 AS TEXT) AS key_id, CAST($4 AS TEXT) AS request_id, CAST($5 AS BIGINT) AS event_at, CAST('started' AS TEXT) AS event_kind, CAST('generation' AS TEXT) AS protocol, CAST($6 AS TEXT) AS model, CAST(NULL AS BIGINT) AS status_code, CAST(NULL AS BIGINT) AS duration_ms, CAST(0 AS BIGINT) AS input_tokens, CAST(0 AS BIGINT) AS output_tokens, CAST(0 AS BIGINT) AS cost_micros, CAST(NULL AS TEXT) AS error_code"#,
        )
        .bind(&draft_cursor.event_id)
        .bind(&tenant_id)
        .bind(&key_id)
        .bind(&request_id)
        .bind(draft_cursor.event_at)
        .bind(&input.public_model)
        .fetch_optional(&mut *transaction)
        .await?;
        let prepared = match draft_row.as_ref() {
            Some(row) => Some(
                crate::db::history_immutable_outbox::EventDraft::from_row(row)?
                    .prepare(&mut transaction)
                    .await?,
            ),
            None => None,
        };
        self.publish_or_defer_generation_event(&mut transaction, input.job_id, prepared, now)
            .await?;

        transaction.commit().await?;
        Ok(CreateGenerationJobResult::Created(GenerationJobView {
            job_id: input.job_id,
            created_at: now,
            updated_at: now,
            completed_at: None,
            model: input.public_model,
            driver: input.driver,
            billing_unit: input.billing_unit,
            status: "queued".to_owned(),
            upstream_job_id: None,
            estimated_units: input.estimated_units,
            billed_units: None,
            cost: "0".to_owned(),
            error_code: None,
            result: None,
            assets: Vec::new(),
        }))
    }

    pub async fn list_generation_jobs(
        &self,
        key_id: Uuid,
        limit: i64,
    ) -> Result<Vec<GenerationJobView>, AppError> {
        let rows = sqlx::query(
            "SELECT id, created_at, updated_at, completed_at, public_model, driver, billing_unit_snapshot, status, upstream_job_id, estimated_units, billed_units, cost_micros, error_code, result_json FROM generation_jobs WHERE key_id = $1 ORDER BY created_at DESC, id DESC LIMIT $2",
        )
        .bind(key_id.to_string())
        .bind(limit)
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter().map(generation_job_view).collect()
    }

    pub async fn generation_job(
        &self,
        key_id: Uuid,
        job_id: Uuid,
    ) -> Result<GenerationJobView, AppError> {
        let row = sqlx::query(
            "SELECT id, created_at, updated_at, completed_at, public_model, driver, billing_unit_snapshot, status, upstream_job_id, estimated_units, billed_units, cost_micros, error_code, result_json FROM generation_jobs WHERE id = $1 AND key_id = $2",
        )
        .bind(job_id.to_string())
        .bind(key_id.to_string())
        .fetch_optional(&self.pool)
        .await?
        .ok_or(AppError::NotFound)?;
        generation_job_view(row)
    }

    pub async fn generation_asset_for_key(
        &self,
        key_id: Uuid,
        job_id: Uuid,
        asset_id: Uuid,
        key_material: &[u8],
    ) -> Result<GenerationAssetDownload, AppError> {
        let row = sqlx::query(
            "SELECT a.id, a.asset_index, a.object_locator, a.mime_type, a.size_bytes, a.filename FROM generation_assets a JOIN generation_jobs j ON j.id = a.job_id WHERE a.id = $1 AND a.job_id = $2 AND j.key_id = $3",
        )
        .bind(asset_id.to_string())
        .bind(job_id.to_string())
        .bind(key_id.to_string())
        .fetch_optional(&self.pool)
        .await?;
        if let Some(row) = row {
            return generation_asset_download(row);
        }
        let row =
            sqlx::query("SELECT result_json FROM generation_jobs WHERE id = $1 AND key_id = $2")
                .bind(job_id.to_string())
                .bind(key_id.to_string())
                .fetch_optional(&self.pool)
                .await?
                .ok_or(AppError::NotFound)?;
        provider_generation_asset_download(row, job_id, asset_id, key_material)
    }

    pub async fn generation_asset_for_tenant(
        &self,
        tenant_external_id: &str,
        job_id: Uuid,
        asset_id: Uuid,
        key_material: &[u8],
    ) -> Result<GenerationAssetDownload, AppError> {
        let row = sqlx::query(
            "SELECT a.id, a.asset_index, a.object_locator, a.mime_type, a.size_bytes, a.filename FROM generation_assets a JOIN generation_jobs j ON j.id = a.job_id JOIN tenants t ON t.id = j.tenant_id WHERE a.id = $1 AND a.job_id = $2 AND t.external_id = $3",
        )
        .bind(asset_id.to_string())
        .bind(job_id.to_string())
        .bind(tenant_external_id)
        .fetch_optional(&self.pool)
        .await?;
        if let Some(row) = row {
            return generation_asset_download(row);
        }
        let row = sqlx::query(
            "SELECT j.result_json FROM generation_jobs j JOIN tenants t ON t.id = j.tenant_id WHERE j.id = $1 AND t.external_id = $2",
        )
        .bind(job_id.to_string())
        .bind(tenant_external_id)
        .fetch_optional(&self.pool)
        .await?
        .ok_or(AppError::NotFound)?;
        provider_generation_asset_download(row, job_id, asset_id, key_material)
    }

    pub async fn generation_asset_global(
        &self,
        job_id: Uuid,
        asset_id: Uuid,
        key_material: &[u8],
    ) -> Result<GenerationAssetDownload, AppError> {
        let row = sqlx::query(
            "SELECT a.id, a.asset_index, a.object_locator, a.mime_type, a.size_bytes, a.filename FROM generation_assets a JOIN generation_jobs j ON j.id = a.job_id WHERE a.id = $1 AND a.job_id = $2",
        )
        .bind(asset_id.to_string())
        .bind(job_id.to_string())
        .fetch_optional(&self.pool)
        .await?;
        if let Some(row) = row {
            return generation_asset_download(row);
        }
        let row = sqlx::query("SELECT result_json FROM generation_jobs WHERE id = $1")
            .bind(job_id.to_string())
            .fetch_optional(&self.pool)
            .await?
            .ok_or(AppError::NotFound)?;
        provider_generation_asset_download(row, job_id, asset_id, key_material)
    }

    /// Atomically cancels a queued job, or fences a running job for the
    /// driver-specific cancellation worker. A running reservation is not
    /// refunded until that worker proves the upstream cancellation succeeded.
    pub async fn cancel_generation_job(
        &self,
        key_id: Uuid,
        job_id: Uuid,
    ) -> Result<GenerationJobView, AppError> {
        let now = unix_millis();
        let mut transaction = self.begin_write_transaction().await?;
        lock_request_stats_projection_writer_in_transaction(&mut transaction).await?;
        let select = match self.backend {
            DatabaseBackend::PostgreSql => {
                "SELECT j.status, j.lease_owner, j.lease_expires_at, j.staged_assets_json, j.created_at, j.tenant_id, j.public_model, r.id AS reservation_id, r.account_id, r.enforcement_mode, r.reserved_micros, r.reserved_tokens, r.rate_window_start, r.status AS reservation_status, r.actual_micros FROM generation_jobs j JOIN usage_reservations r ON r.id = j.reservation_id WHERE j.id = $1 AND j.key_id = $2 FOR UPDATE"
            }
            DatabaseBackend::Sqlite => {
                "SELECT j.status, j.lease_owner, j.lease_expires_at, j.staged_assets_json, j.created_at, j.tenant_id, j.public_model, r.id AS reservation_id, r.account_id, r.enforcement_mode, r.reserved_micros, r.reserved_tokens, r.rate_window_start, r.status AS reservation_status, r.actual_micros FROM generation_jobs j JOIN usage_reservations r ON r.id = j.reservation_id WHERE j.id = $1 AND j.key_id = $2"
            }
        };
        let row = sqlx::query(select)
            .bind(job_id.to_string())
            .bind(key_id.to_string())
            .fetch_optional(&mut *transaction)
            .await?
            .ok_or(AppError::NotFound)?;
        let status: String = row.try_get("status")?;
        if status == "cancelled" {
            publish_generation_terminal_effects(&mut transaction, &job_id.to_string(), now).await?;
            super::super::history_immutable_outbox::capture_generation_in_transaction(
                &mut transaction,
                &job_id.to_string(),
            )
            .await?;
            transaction.commit().await?;
            return self.generation_job(key_id, job_id).await;
        }
        if status == "cancelling" {
            transaction.commit().await?;
            return self.generation_job(key_id, job_id).await;
        }
        if status == "running" {
            let staged_assets: Option<String> = row.try_get("staged_assets_json")?;
            if staged_assets.is_some() {
                return Err(AppError::BadRequest(
                    "generation result is already being finalized".into(),
                ));
            }
            let requested = sqlx::query(
                "UPDATE generation_jobs SET status = 'cancelling', next_attempt_at = $1, lease_owner = NULL, lease_expires_at = NULL, error_code = NULL, updated_at = $2 WHERE id = $3 AND key_id = $4 AND status = 'running' AND staged_assets_json IS NULL",
            )
            .bind(now)
            .bind(now)
            .bind(job_id.to_string())
            .bind(key_id.to_string())
            .execute(&mut *transaction)
            .await?;
            if requested.rows_affected() != 1 {
                return Err(AppError::Conflict(
                    "generation state changed while cancellation was requested".into(),
                ));
            }
            transaction.commit().await?;
            return self.generation_job(key_id, job_id).await;
        }
        if status != "queued" {
            return Err(AppError::BadRequest(
                "generation job cannot be cancelled in its current state".into(),
            ));
        }
        let lease_owner: Option<String> = row.try_get("lease_owner")?;
        let lease_expires_at: Option<i64> = row.try_get("lease_expires_at")?;
        if lease_owner.is_some() && lease_expires_at.is_some_and(|expires_at| expires_at >= now) {
            return Err(AppError::BadRequest(
                "generation job is currently being submitted upstream".into(),
            ));
        }

        let reservation = UsageReservation {
            id: parse_uuid(row.try_get("reservation_id")?)?,
            account_id: parse_uuid(row.try_get("account_id")?)?,
            key_id,
            enforcement_mode: EnforcementMode::from_storage(
                row.try_get::<String, _>("enforcement_mode")?.as_str(),
            )
            .ok_or(AppError::internal("jobs_cancel_generation_job_1"))?,
            reserved_micros: row.try_get("reserved_micros")?,
            input_micros_per_million: 0,
            output_micros_per_million: 0,
            price_tiers: Vec::new(),
            rate_window_start: row.try_get("rate_window_start")?,
            reserved_tokens: row.try_get("reserved_tokens")?,
        };
        let reservation_status: String = row.try_get("reservation_status")?;
        let actual_micros: Option<i64> = row.try_get("actual_micros")?;
        let created_at: i64 = row.try_get("created_at")?;
        let tenant_id: String = row.try_get("tenant_id")?;
        let public_model: String = row.try_get("public_model")?;

        if reservation_status != "reserved" && actual_micros != Some(0) {
            return Err(AppError::BadRequest(
                "generation job usage has already been settled".into(),
            ));
        }
        if reservation_status == "reserved" {
            settle_token_usage_in_transaction(
                &mut transaction,
                &reservation,
                &TokenUsage::default(),
                now,
            )
            .await?;
        }

        let cancelled = sqlx::query(
            "UPDATE generation_jobs SET status = 'cancelled', billed_units = 0, cost_micros = 0, error_code = 'cancelled_by_user', completed_at = $1, updated_at = $2, lease_owner = NULL, lease_expires_at = NULL, request_object = $3 WHERE id = $4 AND key_id = $5 AND status = 'queued' AND (lease_expires_at IS NULL OR lease_expires_at < $6)",
        )
        .bind(now)
        .bind(now)
        .bind(GENERATION_REQUEST_METADATA)
        .bind(job_id.to_string())
        .bind(key_id.to_string())
        .bind(now)
        .execute(&mut *transaction)
        .await?;
        if cancelled.rows_affected() != 1 {
            return Err(AppError::BadRequest(
                "generation job is currently being submitted upstream".into(),
            ));
        }
        super::cleanup_archive_staging_purpose_in_transaction(
            &mut transaction,
            ArchiveStagingOwner::GenerationJob(job_id),
            ArchiveStagingPurpose::Request,
        )
        .await?;
        publish_generation_terminal_effects(&mut transaction, &job_id.to_string(), now).await?;
        let key_id_string = key_id.to_string();
        let request_id = job_id.to_string();
        super::super::history_immutable_outbox::capture_generation_in_transaction(
            &mut transaction,
            &request_id,
        )
        .await?;
        let draft_cursor = crate::db::RequestEventCursor {
            event_id: Uuid::nil().to_string(),
            event_at: now,
        };
        let draft_row = sqlx::query(
            r#"SELECT CAST($1 AS TEXT) AS event_id, CAST($2 AS TEXT) AS tenant_id, CAST($3 AS TEXT) AS key_id, CAST($4 AS TEXT) AS request_id, CAST($5 AS BIGINT) AS event_at, CAST('finished' AS TEXT) AS event_kind, CAST('generation' AS TEXT) AS protocol, CAST($6 AS TEXT) AS model, CAST(499 AS BIGINT) AS status_code, CAST($7 AS BIGINT) AS duration_ms, CAST(0 AS BIGINT) AS input_tokens, CAST(0 AS BIGINT) AS output_tokens, CAST(0 AS BIGINT) AS cost_micros, CAST('cancelled_by_user' AS TEXT) AS error_code"#,
        )
        .bind(&draft_cursor.event_id)
        .bind(&tenant_id)
        .bind(&key_id_string)
        .bind(&request_id)
        .bind(draft_cursor.event_at)
        .bind(public_model)
        .bind(now.saturating_sub(created_at))
        .fetch_optional(&mut *transaction)
        .await?;
        let prepared = match draft_row.as_ref() {
            Some(row) => Some(
                crate::db::history_immutable_outbox::EventDraft::from_row(row)?
                    .prepare(&mut transaction)
                    .await?,
            ),
            None => None,
        };
        self.publish_or_defer_generation_event(&mut transaction, job_id, prepared, now)
            .await?;

        transaction.commit().await?;
        self.generation_job(key_id, job_id).await
    }

    pub async fn claim_generation_job(
        &self,
        worker_id: &str,
    ) -> Result<Option<GenerationJobWork>, AppError> {
        let now = unix_millis();
        let mut transaction = self.begin_write_transaction().await?;
        let select = match self.backend {
            DatabaseBackend::PostgreSql => {
                "SELECT id FROM generation_jobs WHERE status IN ('queued', 'running', 'submitting', 'cancelling') AND (error_code IS NULL OR error_code <> 'shutdown_delivery_unknown') AND next_attempt_at <= $1 AND (lease_expires_at IS NULL OR lease_expires_at < $2) ORDER BY next_attempt_at, created_at, id FOR UPDATE SKIP LOCKED LIMIT 1"
            }
            DatabaseBackend::Sqlite => {
                "SELECT id FROM generation_jobs WHERE status IN ('queued', 'running', 'submitting', 'cancelling') AND (error_code IS NULL OR error_code <> 'shutdown_delivery_unknown') AND next_attempt_at <= $1 AND (lease_expires_at IS NULL OR lease_expires_at < $2) ORDER BY next_attempt_at, created_at, id LIMIT 1"
            }
        };
        let candidate = sqlx::query(select)
            .bind(now)
            .bind(now)
            .fetch_optional(&mut *transaction)
            .await?;
        let Some(candidate) = candidate else {
            transaction.commit().await?;
            return Ok(None);
        };
        let job_id: String = candidate.try_get("id")?;
        let claimed = sqlx::query(
            "UPDATE generation_jobs SET lease_owner = $1, lease_expires_at = $2, attempt_count = attempt_count + 1, updated_at = $3 WHERE id = $4 AND status IN ('queued', 'running', 'submitting', 'cancelling') AND (error_code IS NULL OR error_code <> 'shutdown_delivery_unknown') AND (lease_expires_at IS NULL OR lease_expires_at < $5)",
        )
        .bind(worker_id)
        .bind(now.saturating_add(60_000))
        .bind(now)
        .bind(&job_id)
        .bind(now)
        .execute(&mut *transaction)
        .await?;
        if claimed.rows_affected() == 0 {
            transaction.commit().await?;
            return Ok(None);
        }
        let row = sqlx::query(
            "SELECT j.id, j.routing_snapshot, j.created_at, j.reconciliation_deadline_at, j.tenant_id, j.key_id, j.model_route_id, j.upstream_account_id, j.public_model, j.upstream_model, j.driver, j.status, j.request_object, j.upstream_job_id, j.submission_nonce, j.staged_assets_json, j.billing_unit_snapshot, j.estimated_units, j.attempt_count, j.failure_count, r.id AS reservation_id, r.account_id, r.enforcement_mode, r.reserved_micros, r.reserved_tokens, r.rate_window_start, j.micros_per_unit_snapshot FROM generation_jobs j JOIN usage_reservations r ON r.id = j.reservation_id WHERE j.id = $1",
        )
        .bind(&job_id)
        .fetch_one(&mut *transaction)
        .await?;
        transaction.commit().await?;
        let micros_per_unit: i64 = row.try_get("micros_per_unit_snapshot")?;
        let billing_unit: String = row.try_get("billing_unit_snapshot")?;
        let key_id = parse_uuid(row.try_get("key_id")?)?;
        let submission_nonce = row
            .try_get::<Option<String>, _>("submission_nonce")?
            .map(parse_uuid)
            .transpose()?;
        let staged_assets = row
            .try_get::<Option<String>, _>("staged_assets_json")?
            .map(|value| {
                serde_json::from_str(&value)
                    .map_err(|_| AppError::internal("jobs_claim_generation_job_1"))
            })
            .transpose()?;
        Ok(Some(GenerationJobWork {
            routing_snapshot: row
                .try_get::<Option<String>, _>("routing_snapshot")?
                .map(|value| {
                    serde_json::from_str(&value)
                        .map_err(|_| AppError::internal("jobs_claim_generation_job_2"))
                })
                .transpose()?,
            job_id: parse_uuid(row.try_get("id")?)?,
            created_at: row.try_get("created_at")?,
            reconciliation_deadline_at: row.try_get("reconciliation_deadline_at")?,
            tenant_id: parse_uuid(row.try_get("tenant_id")?)?,
            key_id,
            model_route_id: row
                .try_get::<Option<String>, _>("model_route_id")?
                .map(parse_uuid)
                .transpose()?,
            upstream_account_id: parse_uuid(row.try_get("upstream_account_id")?)?,
            reservation: UsageReservation {
                id: parse_uuid(row.try_get("reservation_id")?)?,
                account_id: parse_uuid(row.try_get("account_id")?)?,
                key_id,
                enforcement_mode: EnforcementMode::from_storage(
                    row.try_get::<String, _>("enforcement_mode")?.as_str(),
                )
                .ok_or(AppError::internal("jobs_claim_generation_job_1"))?,
                reserved_micros: row.try_get("reserved_micros")?,
                input_micros_per_million: 0,
                output_micros_per_million: if matches!(
                    billing_unit.as_str(),
                    "megapixel" | "million_tokens"
                ) {
                    micros_per_unit
                } else {
                    micros_per_unit
                        .checked_mul(1_000_000)
                        .ok_or(AppError::internal("jobs_claim_generation_job_2"))?
                },
                price_tiers: Vec::new(),
                rate_window_start: row.try_get("rate_window_start")?,
                reserved_tokens: row.try_get("reserved_tokens")?,
            },
            public_model: row.try_get("public_model")?,
            upstream_model: row.try_get("upstream_model")?,
            driver: row.try_get("driver")?,
            status: row.try_get("status")?,
            request_object: row.try_get("request_object")?,
            upstream_job_id: row.try_get("upstream_job_id")?,
            submission_nonce,
            staged_assets,
            billing_unit,
            estimated_units: row.try_get("estimated_units")?,
            attempt_count: row.try_get("attempt_count")?,
            failure_count: row.try_get("failure_count")?,
        }))
    }

    /// Loads the exact upstream candidate frozen at generation admission.
    ///
    /// Route membership, priority, enablement, and model mappings are
    /// deliberately not consulted here: changing them must affect only new
    /// admissions. The account itself must still be active and have a current,
    /// non-revoked credential, which makes disabled/deleted accounts and broken
    /// rotations fail closed without silently selecting another candidate.
    pub async fn load_generation_upstream_snapshot(
        &self,
        job: &GenerationJobWork,
        key_material: &[u8],
    ) -> Result<Option<ResolvedUpstream>, AppError> {
        let row = sqlx::query(
            "SELECT a.id AS account_id, a.updated_at AS transport_revision,
                    a.credential_generation, a.driver, a.config_json,
                    c.credential_ciphertext
             FROM upstream_accounts a
             JOIN upstream_credentials c
               ON c.upstream_account_id = a.id
              AND c.generation = a.credential_generation
              AND c.revoked_at IS NULL
             WHERE a.id = $1 AND a.tenant_id = $2 AND a.status = 'active'",
        )
        .bind(job.upstream_account_id.to_string())
        .bind(job.tenant_id.to_string())
        .fetch_optional(&self.pool)
        .await?;
        let Some(row) = row else {
            return Ok(None);
        };
        let current_driver: String = row.try_get("driver")?;
        if current_driver != job.driver {
            return Ok(None);
        }
        let config_json: String = row.try_get("config_json")?;
        let persisted_config: serde_json::Value = serde_json::from_str(&config_json)
            .map_err(|_| AppError::internal("jobs_load_generation_upstream_snapshot_1"))?;
        let ciphertext: String = row.try_get("credential_ciphertext")?;
        let credential = open_credential(&ciphertext, key_material)?;
        let config = credential.hydrate_provider_adapter_config(persisted_config)?;
        let base_url = validate_config(&config)?;
        Ok(Some(ResolvedUpstream {
            route_id: job.model_route_id.unwrap_or_else(Uuid::nil),
            account_id: parse_uuid(row.try_get("account_id")?)?,
            transport_revision: row.try_get("transport_revision")?,
            credential_generation: row.try_get("credential_generation")?,
            driver: job.driver.clone(),
            base_url,
            config,
            upstream_model: job.upstream_model.clone(),
            credential,
        }))
    }

    /// Loads the exact account selected for an already-settled provider asset.
    /// This never reruns routing or generation and is used only to proxy bytes
    /// from the retained provider reference to an authorized caller.
    pub async fn load_generation_asset_upstream(
        &self,
        job_id: Uuid,
        key_material: &[u8],
    ) -> Result<Option<ResolvedUpstream>, AppError> {
        let row = sqlx::query(
            "SELECT j.model_route_id, j.upstream_account_id, j.upstream_model,
                    j.driver AS job_driver, a.updated_at AS transport_revision,
                    a.credential_generation, a.driver, a.config_json,
                    c.credential_ciphertext
             FROM generation_jobs j
             JOIN upstream_accounts a
               ON a.id = j.upstream_account_id
              AND a.tenant_id = j.tenant_id
              AND a.status = 'active'
             JOIN upstream_credentials c
               ON c.upstream_account_id = a.id
              AND c.generation = a.credential_generation
              AND c.revoked_at IS NULL
             WHERE j.id = $1",
        )
        .bind(job_id.to_string())
        .fetch_optional(&self.pool)
        .await?;
        let Some(row) = row else {
            return Ok(None);
        };
        let driver: String = row.try_get("job_driver")?;
        if row.try_get::<String, _>("driver")? != driver {
            return Ok(None);
        }
        let persisted_config: serde_json::Value =
            serde_json::from_str(&row.try_get::<String, _>("config_json")?)
                .map_err(|_| AppError::internal("jobs_load_generation_asset_upstream_1"))?;
        let credential = open_credential(
            &row.try_get::<String, _>("credential_ciphertext")?,
            key_material,
        )?;
        let config = credential.hydrate_provider_adapter_config(persisted_config)?;
        let base_url = validate_config(&config)?;
        let route_id = row
            .try_get::<Option<String>, _>("model_route_id")?
            .map(parse_uuid)
            .transpose()?
            .unwrap_or_else(Uuid::nil);
        Ok(Some(ResolvedUpstream {
            route_id,
            account_id: parse_uuid(row.try_get("upstream_account_id")?)?,
            transport_revision: row.try_get("transport_revision")?,
            credential_generation: row.try_get("credential_generation")?,
            driver,
            base_url,
            config,
            upstream_model: row.try_get("upstream_model")?,
            credential,
        }))
    }

    pub async fn mark_generation_submitting(
        &self,
        job_id: Uuid,
        worker_id: &str,
        submission_nonce: Uuid,
    ) -> Result<(), AppError> {
        generation_update_claimed(
            sqlx::query(
                "UPDATE generation_jobs SET status = 'submitting', submission_nonce = $1, updated_at = $2 WHERE id = $3 AND lease_owner = $4 AND status = 'queued' AND upstream_job_id IS NULL",
            )
            .bind(submission_nonce.to_string())
            .bind(unix_millis())
            .bind(job_id.to_string())
            .bind(worker_id)
            .execute(&self.pool)
            .await?,
        )
    }

    /// Arm before a provider POST, not while shutting down. The
    /// existing submission_nonce, attempt_count, updated_at, and submitting
    /// status identify the fenced attempt without retaining provider secrets.
    /// An abandoned guard is never automatically reclaimed, even after expiry;
    /// only explicit operator/provider reconciliation may resolve it.
    pub async fn arm_generation_shutdown_quarantine(
        &self,
        job_id: Uuid,
        worker_id: &str,
        submission_nonce: Uuid,
    ) -> Result<(), AppError> {
        generation_update_claimed(
            sqlx::query("UPDATE generation_jobs SET error_code = 'shutdown_delivery_unknown', updated_at = $1 WHERE id = $2 AND lease_owner = $3 AND status = 'submitting' AND submission_nonce = $4 AND upstream_job_id IS NULL AND lease_expires_at >= $1")
                .bind(unix_millis())
                .bind(job_id.to_string())
                .bind(worker_id)
                .bind(submission_nonce.to_string())
                .execute(&self.pool)
                .await?,
        )
    }

    pub async fn mark_generation_submitted(
        &self,
        job_id: Uuid,
        worker_id: &str,
        submission_nonce: Uuid,
        upstream_job_id: &str,
    ) -> Result<(), AppError> {
        generation_update_claimed(
            sqlx::query("UPDATE generation_jobs SET status = 'running', upstream_job_id = $1, submission_nonce = NULL, failure_count = 0, error_code = NULL, next_attempt_at = $2, lease_owner = NULL, lease_expires_at = NULL, updated_at = $3 WHERE id = $4 AND lease_owner = $5 AND status = 'submitting' AND submission_nonce = $6")
                .bind(upstream_job_id)
                .bind(unix_millis().saturating_add(2_000))
                .bind(unix_millis())
                .bind(job_id.to_string())
                .bind(worker_id)
                .bind(submission_nonce.to_string())
                .execute(&self.pool)
                .await?,
        )
    }

    /// Release only the lease, never the durable unknown-delivery guard or its
    /// reservation. Return true when generic attempt failure handling must stop.
    pub async fn retain_generation_delivery_unknown(
        &self,
        job_id: Uuid,
        worker_id: &str,
    ) -> Result<bool, AppError> {
        let updated = sqlx::query("UPDATE generation_jobs SET lease_owner = NULL, lease_expires_at = NULL, updated_at = $1 WHERE id = $2 AND lease_owner = $3 AND status = 'submitting' AND upstream_job_id IS NULL AND error_code = 'shutdown_delivery_unknown'")
            .bind(unix_millis())
            .bind(job_id.to_string())
            .bind(worker_id)
            .execute(&self.pool)
            .await?;
        Ok(updated.rows_affected() == 1)
    }

    pub async fn save_generation_staged_assets(
        &self,
        job_id: Uuid,
        worker_id: &str,
        staged: &GenerationStagedAssets,
    ) -> Result<(), AppError> {
        let staged_json = serde_json::to_string(staged)
            .map_err(|_| AppError::internal("jobs_save_generation_staged_assets_1"))?;
        generation_update_claimed(
            sqlx::query(
                "UPDATE generation_jobs SET staged_assets_json = $1, updated_at = $2 WHERE id = $3 AND lease_owner = $4 AND status = 'running' AND upstream_job_id IS NOT NULL AND staged_assets_json IS NULL",
            )
            .bind(staged_json)
            .bind(unix_millis())
            .bind(job_id.to_string())
            .bind(worker_id)
            .execute(&self.pool)
            .await?,
        )
    }

    /// Publishes the recovery manifest, its normalized asset rows, and the
    /// staging binding atomically. `Ok(false)` is a durable terminal-loser
    /// outcome: the unused attempt was moved to cleanup-pending in this same
    /// transaction.
    pub async fn save_generation_staged_assets_staged(
        &self,
        job_id: Uuid,
        worker_id: &str,
        staged: &GenerationStagedAssets,
        staging_lease: &ArchiveStagingWriteLease,
    ) -> Result<bool, AppError> {
        let prefix = staging_lease.key.canonical_prefix();
        if staging_lease.key.owner != ArchiveStagingOwner::GenerationJob(job_id)
            || staging_lease.key.purpose != ArchiveStagingPurpose::Assets
            || staged.attempt_nonce != staging_lease.key.attempt_id
            || staged.assets.is_empty()
            || staged
                .assets
                .iter()
                .any(|asset| !locator_matches_prefix(&asset.object_locator, &prefix))
        {
            return Err(AppError::BadRequest(
                "generation staged asset binding is invalid".into(),
            ));
        }
        let now = unix_millis();
        let staged_json = serde_json::to_string(staged)
            .map_err(|_| AppError::internal("jobs_save_generation_staged_assets_staged_1"))?;
        let mut transaction = self.pool.begin().await?;
        let saved = sqlx::query(
            "UPDATE generation_jobs SET staged_assets_json = $1, updated_at = $2 WHERE id = $3 AND lease_owner = $4 AND status = 'running' AND upstream_job_id IS NOT NULL AND staged_assets_json IS NULL",
        )
        .bind(&staged_json)
        .bind(now)
        .bind(job_id.to_string())
        .bind(worker_id)
        .execute(&mut *transaction)
        .await?;
        if saved.rows_affected() == 0 {
            let exact_manifest: Option<String> = sqlx::query_scalar(
                "SELECT staged_assets_json FROM generation_jobs WHERE id = $1 AND staged_assets_json IS NOT NULL",
            )
            .bind(job_id.to_string())
            .fetch_optional(&mut *transaction)
            .await?;
            let exact = exact_manifest.as_deref() == Some(staged_json.as_str())
                && generation_assets_match(&mut transaction, job_id, &staged.assets).await?;
            if !exact {
                super::cleanup_archive_staging_attempt_in_transaction(
                    &mut transaction,
                    staging_lease.key,
                )
                .await?;
                transaction.commit().await?;
                return Ok(false);
            }
        } else {
            insert_generation_assets_in_transaction(&mut transaction, job_id, &staged.assets, now)
                .await?;
        }
        let bound = super::super::archive_staging::bind_archive_staging_attempt_in_transaction(
            &mut transaction,
            self.backend,
            staging_lease,
            &prefix,
        )
        .await?;
        if !bound {
            transaction.rollback().await?;
            return Err(AppError::Conflict(
                "generation asset staging writer was fenced".into(),
            ));
        }
        transaction.commit().await?;
        Ok(true)
    }

    pub async fn reschedule_generation_job(
        &self,
        job_id: Uuid,
        worker_id: &str,
        delay_ms: i64,
        error_code: Option<&str>,
    ) -> Result<(), AppError> {
        let now = unix_millis();
        generation_update_claimed(
            sqlx::query("UPDATE generation_jobs SET next_attempt_at = $1, error_code = $2, failure_count = CASE WHEN $3 IS NULL THEN 0 ELSE failure_count + 1 END, lease_owner = NULL, lease_expires_at = NULL, updated_at = $4 WHERE id = $5 AND lease_owner = $6 AND (error_code IS NULL OR error_code <> 'shutdown_delivery_unknown')")
                .bind(now.saturating_add(delay_ms.max(500)))
                .bind(error_code)
                .bind(error_code)
                .bind(now)
                .bind(job_id.to_string())
                .bind(worker_id)
                .execute(&self.pool)
                .await?,
        )
    }

    pub async fn renew_generation_lease(
        &self,
        job_id: Uuid,
        worker_id: &str,
    ) -> Result<(), AppError> {
        let now = unix_millis();
        generation_update_claimed(
            sqlx::query(
                "UPDATE generation_jobs SET lease_expires_at = $1, updated_at = $2 WHERE id = $3 AND lease_owner = $4 AND status IN ('queued', 'running', 'submitting', 'cancelling')",
            )
            .bind(now.saturating_add(60_000))
            .bind(now)
            .bind(job_id.to_string())
            .bind(worker_id)
            .execute(&self.pool)
            .await?,
        )
    }
}
fn validate_generation_preparation_error(error_code: &str) -> Result<(), AppError> {
    if matches!(
        error_code,
        "generation_archive_failed"
            | "generation_archive_attach_failed"
            | "generation_archive_expired"
    ) {
        Ok(())
    } else {
        Err(AppError::BadRequest(
            "invalid generation preparation error code".into(),
        ))
    }
}

fn is_content_object_location(location: &str) -> bool {
    let Some((prefix, digest)) = location.rsplit_once('/') else {
        return false;
    };
    let Some(shard) = prefix.strip_prefix("objects/blake3/") else {
        return false;
    };
    shard.len() == 2
        && digest.len() == 64
        && digest.bytes().all(|byte| byte.is_ascii_hexdigit())
        && digest.starts_with(shard)
}

fn is_indeterminate_database_error(error: &sqlx::Error) -> bool {
    // A server Database error is a definitive rejected statement/transaction.
    // Transport, protocol, pool and worker failures may occur after PostgreSQL
    // or SQLite applied an autocommit statement but before its ACK arrived.
    !matches!(error, sqlx::Error::Database(_))
}

async fn fail_preparing_generation_in_transaction(
    tx: &mut Transaction<'_, Any>,
    job_id: Uuid,
    error_code: &str,
    now: i64,
) -> Result<Option<crate::db::history_immutable_outbox::PreparedEventCapture>, AppError> {
    validate_generation_preparation_error(error_code)?;
    let row = sqlx::query(
        "SELECT j.status, j.created_at, j.tenant_id, j.key_id, j.public_model, r.id AS reservation_id, r.account_id, r.enforcement_mode, r.reserved_micros, r.reserved_tokens, r.rate_window_start, r.status AS reservation_status, r.actual_micros FROM generation_jobs j JOIN usage_reservations r ON r.id = j.reservation_id WHERE j.id = $1",
    )
    .bind(job_id.to_string())
    .fetch_optional(&mut **tx)
    .await?;
    let Some(row) = row else {
        return Ok(None);
    };
    if row.try_get::<String, _>("status")? != "preparing" {
        return Ok(None);
    }
    let reservation_status: String = row.try_get("reservation_status")?;
    let actual_micros: Option<i64> = row.try_get("actual_micros")?;
    let key_id = parse_uuid(row.try_get("key_id")?)?;
    let reservation = UsageReservation {
        id: parse_uuid(row.try_get("reservation_id")?)?,
        account_id: parse_uuid(row.try_get("account_id")?)?,
        key_id,
        enforcement_mode: EnforcementMode::from_storage(
            row.try_get::<String, _>("enforcement_mode")?.as_str(),
        )
        .ok_or(AppError::internal(
            "jobs_fail_preparing_generation_in_transaction_1",
        ))?,
        reserved_micros: row.try_get("reserved_micros")?,
        input_micros_per_million: 0,
        output_micros_per_million: 0,
        price_tiers: Vec::new(),
        rate_window_start: row.try_get("rate_window_start")?,
        reserved_tokens: row.try_get("reserved_tokens")?,
    };
    if reservation_status == "reserved" {
        settle_token_usage_in_transaction(tx, &reservation, &TokenUsage::default(), now).await?;
    } else if actual_micros != Some(0) {
        return Err(AppError::internal(
            "jobs_fail_preparing_generation_in_transaction_2",
        ));
    }
    let failed = sqlx::query(
        "UPDATE generation_jobs SET status = 'failed', billed_units = 0, cost_micros = 0, error_code = $1, completed_at = $2, updated_at = $3, lease_owner = NULL, lease_expires_at = NULL, request_object = $4 WHERE id = $5 AND status = 'preparing'",
    )
    .bind(error_code)
    .bind(now)
    .bind(now)
    .bind(GENERATION_REQUEST_METADATA)
    .bind(job_id.to_string())
    .execute(&mut **tx)
    .await?;
    if failed.rows_affected() != 1 {
        return Err(AppError::Conflict(
            "generation request archive owner changed during failure settlement".into(),
        ));
    }
    let request_id = job_id.to_string();
    publish_generation_terminal_effects(tx, &request_id, now).await?;
    super::super::history_immutable_outbox::capture_generation_in_transaction(tx, &request_id)
        .await?;
    let tenant_id: String = row.try_get("tenant_id")?;
    let key_id = key_id.to_string();
    let draft_cursor = crate::db::RequestEventCursor {
        event_id: Uuid::nil().to_string(),
        event_at: now,
    };
    let draft_row = sqlx::query(
        r#"SELECT CAST($1 AS TEXT) AS event_id, CAST($2 AS TEXT) AS tenant_id, CAST($3 AS TEXT) AS key_id, CAST($4 AS TEXT) AS request_id, CAST($5 AS BIGINT) AS event_at, CAST('finished' AS TEXT) AS event_kind, CAST('generation' AS TEXT) AS protocol, CAST($6 AS TEXT) AS model, CAST(502 AS BIGINT) AS status_code, CAST($7 AS BIGINT) AS duration_ms, CAST(0 AS BIGINT) AS input_tokens, CAST(0 AS BIGINT) AS output_tokens, CAST(0 AS BIGINT) AS cost_micros, CAST($8 AS TEXT) AS error_code"#,
    )
    .bind(&draft_cursor.event_id)
    .bind(&tenant_id)
    .bind(&key_id)
    .bind(&request_id)
    .bind(draft_cursor.event_at)
    .bind(row.try_get::<String, _>("public_model")?)
    .bind(now.saturating_sub(row.try_get("created_at")?))
    .bind(error_code)
    .fetch_optional(&mut **tx)
    .await?;
    let prepared = match draft_row.as_ref() {
        Some(row) => Some(
            crate::db::history_immutable_outbox::EventDraft::from_row(row)?
                .prepare(tx)
                .await?,
        ),
        None => None,
    };
    Ok(prepared)
}

pub(super) fn generation_job_view(row: AnyRow) -> Result<GenerationJobView, AppError> {
    let result_json: Option<String> = row.try_get("result_json")?;
    let mut result = result_json
        .map(|value| {
            serde_json::from_str::<serde_json::Value>(&value)
                .map_err(|_| AppError::internal("jobs_generation_job_view_1"))
        })
        .transpose()?;
    if let Some(result) = result.as_mut().and_then(serde_json::Value::as_object_mut) {
        result.remove("provider_reference");
    }
    let assets = result
        .as_ref()
        .and_then(|value| value.get("assets"))
        .cloned()
        .map(serde_json::from_value::<Vec<GenerationAssetView>>)
        .transpose()
        .map_err(|_| AppError::internal("jobs_generation_job_view_2"))?
        .unwrap_or_default();
    Ok(GenerationJobView {
        job_id: parse_uuid(row.try_get("id")?)?,
        created_at: row.try_get("created_at")?,
        updated_at: row.try_get("updated_at")?,
        completed_at: row.try_get("completed_at")?,
        model: row.try_get("public_model")?,
        driver: row.try_get("driver")?,
        billing_unit: row.try_get("billing_unit_snapshot")?,
        status: row.try_get("status")?,
        upstream_job_id: row.try_get("upstream_job_id")?,
        estimated_units: row.try_get("estimated_units")?,
        billed_units: row.try_get("billed_units")?,
        cost: micros_to_decimal_string(row.try_get("cost_micros")?),
        error_code: row.try_get("error_code")?,
        result,
        assets,
    })
}

fn provider_generation_asset_download(
    row: AnyRow,
    job_id: Uuid,
    asset_id: Uuid,
    _key_material: &[u8],
) -> Result<GenerationAssetDownload, AppError> {
    let result_json: Option<String> = row.try_get("result_json")?;
    let reference = result_json
        .as_deref()
        .and_then(|value| serde_json::from_str::<serde_json::Value>(value).ok())
        .and_then(|value| {
            value
                .get("provider_reference")
                .and_then(Value::as_str)
                .map(str::to_owned)
        })
        .ok_or(AppError::NotFound)?;
    let assets = crate::generation::open_provider_asset_reference(&reference)?;
    let asset = assets
        .into_iter()
        .find(|asset| asset.asset_id == asset_id)
        .ok_or(AppError::NotFound)?;
    Ok(GenerationAssetDownload {
        view: GenerationAssetView {
            asset_id: asset.asset_id,
            index: asset.index,
            mime_type: asset.mime_type,
            size_bytes: 0,
            filename: asset.filename,
        },
        source: GenerationAssetSource::Provider {
            owner: GenerationAssetProviderOwner::Job(job_id),
            url: asset.url,
            expires_at: asset.expires_at,
        },
    })
}

fn generation_update_claimed(result: AnyQueryResult) -> Result<(), AppError> {
    if result.rows_affected() == 1 {
        Ok(())
    } else {
        Err(AppError::NotFound)
    }
}
