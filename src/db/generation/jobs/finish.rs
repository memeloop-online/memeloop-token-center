use std::future::{Future, ready};

use super::*;

impl Database {
    pub async fn finish_generation_job(
        &self,
        input: FinishGenerationJobInput<'_>,
    ) -> Result<i64, AppError> {
        self.finish_generation_job_inner(input, None, None, ready(()))
            .await
    }

    pub async fn finish_generation_job_with_provider_assets(
        &self,
        input: FinishGenerationJobInput<'_>,
        provider_assets: &[ProviderGenerationAsset],
        key_material: &[u8],
    ) -> Result<i64, AppError> {
        self.finish_generation_job_inner(
            input,
            Some(provider_assets),
            Some(key_material),
            ready(()),
        )
        .await
    }

    /// Persist terminal cost evidence before result validation or delivery can
    /// fail. The task, lease and immutable customer price belong to this job;
    /// a different receipt cannot replace the first one on retry/restart.
    pub(crate) async fn record_generation_provider_receipt(
        &self,
        job_id: Uuid,
        worker_id: &str,
        receipt: &crate::model::GenerationProviderReceipt,
    ) -> Result<(), AppError> {
        if !matches!(receipt.status.as_str(), "SUCCESS" | "FAILURE")
            || receipt.total_tokens.is_some_and(|v| v < 0)
            || receipt.quota.is_some_and(|v| v < 0)
            || receipt.supplier_usd_micros != receipt.quota.and_then(|v| v.checked_mul(2))
            || receipt
                .provider_model_name
                .as_ref()
                .is_some_and(|v| v.is_empty() || v.len() > 500)
        {
            return Err(AppError::BadRequest(
                "invalid generation supplier receipt".into(),
            ));
        }
        let mut tx = self.begin_write_transaction().await?;
        let select = match self.backend {
            DatabaseBackend::PostgreSql => {
                "SELECT upstream_job_id, lease_owner, status, billing_unit_snapshot, micros_per_unit_snapshot, result_json FROM generation_jobs WHERE id = $1 FOR UPDATE"
            }
            DatabaseBackend::Sqlite => {
                "SELECT upstream_job_id, lease_owner, status, billing_unit_snapshot, micros_per_unit_snapshot, result_json FROM generation_jobs WHERE id = $1"
            }
        };
        let row = sqlx::query(select)
            .bind(job_id.to_string())
            .fetch_optional(&mut *tx)
            .await?
            .ok_or(AppError::NotFound)?;
        if row
            .try_get::<Option<String>, _>("upstream_job_id")?
            .as_deref()
            != Some(receipt.task_id.as_str())
            || row.try_get::<String, _>("billing_unit_snapshot")? != "million_tokens"
        {
            return Err(AppError::Conflict(
                "supplier receipt does not match generation task".into(),
            ));
        }
        let expected = serde_json::json!({
            "provider_usage": receipt,
            "customer_price": {
                "billing_unit": "million_tokens", "usage_unit": "token",
                "micros_per_unit": row.try_get::<i64, _>("micros_per_unit_snapshot")?
            }
        });
        let existing = row
            .try_get::<Option<String>, _>("result_json")?
            .map(|v| serde_json::from_str::<serde_json::Value>(&v))
            .transpose()
            .map_err(|_| AppError::internal("generation_receipt_json"))?;
        if let Some(existing) = existing {
            if existing.get("provider_usage") != expected.get("provider_usage")
                || existing.get("customer_price") != expected.get("customer_price")
            {
                return Err(AppError::Conflict(
                    "generation supplier receipt is immutable".into(),
                ));
            }
        } else {
            if row.try_get::<Option<String>, _>("lease_owner")?.as_deref() != Some(worker_id)
                || !matches!(
                    row.try_get::<String, _>("status")?.as_str(),
                    "running" | "cancelling"
                )
            {
                return Err(AppError::NotFound);
            }
            sqlx::query("UPDATE generation_jobs SET result_json = $1 WHERE id = $2")
                .bind(expected.to_string())
                .bind(job_id.to_string())
                .execute(&mut *tx)
                .await?;
        }
        tx.commit().await?;
        Ok(())
    }

    #[cfg(test)]
    pub(crate) async fn finish_generation_job_before_write_for_test<F>(
        &self,
        input: FinishGenerationJobInput<'_>,
        before_write: F,
    ) -> Result<i64, AppError>
    where
        F: Future<Output = ()>,
    {
        self.finish_generation_job_inner(input, None, None, before_write)
            .await
    }

    async fn finish_generation_job_inner<F>(
        &self,
        input: FinishGenerationJobInput<'_>,
        provider_assets: Option<&[ProviderGenerationAsset]>,
        provider_key_material: Option<&[u8]>,
        before_write: F,
    ) -> Result<i64, AppError>
    where
        F: Future<Output = ()>,
    {
        if !matches!(input.status, "succeeded" | "failed" | "cancelled") {
            return Err(AppError::BadRequest(
                "invalid terminal generation status".into(),
            ));
        }
        if input.status == "succeeded" {
            let provider_delivery = provider_assets.is_some();
            if input.billed_units <= 0
                || input.error_code.is_some()
                || (!provider_delivery && input.assets.is_empty())
                || (provider_delivery
                    && (!input.assets.is_empty()
                        || input.staged_assets.is_some()
                        || provider_assets.is_some_and(|assets| assets.is_empty())))
            {
                return Err(AppError::BadRequest(
                    "a successful generation requires billed units and one delivery source".into(),
                ));
            }
            if input.assets.iter().any(|asset| {
                asset.index < 0
                    || asset.object_locator.trim().is_empty()
                    || asset.mime_type.trim().is_empty()
                    || asset.size_bytes <= 0
                    || asset.filename.trim().is_empty()
            }) {
                return Err(AppError::BadRequest(
                    "a successful generation contains an invalid archived asset".into(),
                ));
            }
            if input.assets.iter().enumerate().any(|(index, asset)| {
                input.assets[index + 1..]
                    .iter()
                    .any(|other| other.asset_id == asset.asset_id || other.index == asset.index)
            }) {
                return Err(AppError::BadRequest(
                    "a successful generation contains duplicate archived assets".into(),
                ));
            }
            if input.staged_assets.is_some_and(|staged| {
                staged.billed_units != input.billed_units || staged.assets != input.assets
            }) {
                return Err(AppError::BadRequest(
                    "a successful generation must match its staged asset manifest".into(),
                ));
            }
            if provider_assets.is_some_and(|assets| {
                assets.iter().any(|asset| {
                    asset.index < 0
                        || asset.url.trim().is_empty()
                        || asset.url.len() > 16 * 1024
                        || asset.mime_type.trim().is_empty()
                        || asset.mime_type.len() > 255
                        || asset.filename.trim().is_empty()
                        || asset.filename.len() > 255
                        || asset.expires_at.is_some_and(|expires_at| expires_at <= 0)
                }) || assets.iter().enumerate().any(|(index, asset)| {
                    assets[index + 1..]
                        .iter()
                        .any(|other| other.asset_id == asset.asset_id || other.index == asset.index)
                })
            }) {
                return Err(AppError::BadRequest(
                    "a successful generation contains an invalid provider asset reference".into(),
                ));
            }
        } else {
            let allowed_billed_failure = input.error_code
                == Some("upstream_usage_exceeds_contract")
                && input.billed_units > 0;
            if (!allowed_billed_failure && input.billed_units != 0)
                || !input.assets.is_empty()
                || !input
                    .error_code
                    .is_some_and(is_allowed_generation_error_code)
            {
                return Err(AppError::BadRequest(
                    "a failed generation requires a fixed error code and valid billing units"
                        .into(),
                ));
            }
        }
        let now = unix_millis();
        let mut transaction = self.begin_write_transaction().await?;
        lock_request_stats_projection_writer_in_transaction(&mut transaction).await?;
        let select = match self.backend {
            DatabaseBackend::PostgreSql => {
                "SELECT j.status, j.lease_owner, j.tenant_id, j.key_id, j.driver, j.created_at, j.estimated_units, j.billed_units, j.cost_micros, j.result_json, j.error_code, j.staged_assets_json, j.reservation_id, j.billing_unit_snapshot, j.micros_per_unit_snapshot, r.account_id, r.enforcement_mode, r.reserved_micros, r.reserved_tokens, r.rate_window_start, r.status AS reservation_status, r.actual_micros FROM generation_jobs j JOIN usage_reservations r ON r.id = j.reservation_id WHERE j.id = $1 FOR UPDATE"
            }
            DatabaseBackend::Sqlite => {
                "SELECT j.status, j.lease_owner, j.tenant_id, j.key_id, j.driver, j.created_at, j.estimated_units, j.billed_units, j.cost_micros, j.result_json, j.error_code, j.staged_assets_json, j.reservation_id, j.billing_unit_snapshot, j.micros_per_unit_snapshot, r.account_id, r.enforcement_mode, r.reserved_micros, r.reserved_tokens, r.rate_window_start, r.status AS reservation_status, r.actual_micros FROM generation_jobs j JOIN usage_reservations r ON r.id = j.reservation_id WHERE j.id = $1"
            }
        };
        let job = sqlx::query(select)
            .bind(input.job_id.to_string())
            .fetch_optional(&mut *transaction)
            .await?
            .ok_or(AppError::NotFound)?;
        let current_status: String = job.try_get("status")?;
        let persisted_staged_assets = job
            .try_get::<Option<String>, _>("staged_assets_json")?
            .map(|value| serde_json::from_str::<GenerationStagedAssets>(&value))
            .transpose()
            .map_err(|_| AppError::internal("finish_site_1"))?;
        let driver: String = job.try_get("driver")?;
        let estimated_units: i64 = job.try_get("estimated_units")?;
        let billing_unit: String = job.try_get("billing_unit_snapshot")?;
        let unbounded_tokens = billing_unit == "million_tokens"
            && estimated_units == 0
            && job.try_get::<String, _>("enforcement_mode")? == "metered_unlimited";
        if input.billed_units > estimated_units && !unbounded_tokens {
            return Err(AppError::BadRequest(
                "generation billed units exceed the reserved estimate".into(),
            ));
        }
        let delivered_asset_count =
            provider_assets.map_or(input.assets.len(), |assets| assets.len());
        if input.status == "succeeded"
            && match driver.as_str() {
                "volcengine-seedance" => {
                    delivered_asset_count != 1
                        || (provider_assets.is_none()
                            && !input.assets[0].mime_type.starts_with("video/"))
                }
                "comfyui" => !(1..=16).contains(&delivered_asset_count),
                "http-json" => {
                    delivered_asset_count != 1
                        || (provider_assets.is_none()
                            && !input.assets[0].mime_type.starts_with("video/"))
                }
                _ => true,
            }
        {
            return Err(AppError::BadRequest(
                "generation driver returned an invalid number of archived assets".into(),
            ));
        }

        let key_id = parse_uuid(job.try_get("key_id")?)?;
        let micros_per_unit: i64 = job.try_get("micros_per_unit_snapshot")?;
        let billing_unit: String = job.try_get("billing_unit_snapshot")?;
        let reservation = UsageReservation {
            id: parse_uuid(job.try_get("reservation_id")?)?,
            account_id: parse_uuid(job.try_get("account_id")?)?,
            key_id,
            enforcement_mode: EnforcementMode::from_storage(
                job.try_get::<String, _>("enforcement_mode")?.as_str(),
            )
            .ok_or(AppError::internal("finish_site_1"))?,
            reserved_micros: job.try_get("reserved_micros")?,
            input_micros_per_million: 0,
            output_micros_per_million: if matches!(
                billing_unit.as_str(),
                "megapixel" | "million_tokens"
            ) {
                micros_per_unit
            } else {
                micros_per_unit
                    .checked_mul(1_000_000)
                    .ok_or(AppError::internal("finish_site_2"))?
            },
            price_tiers: Vec::new(),
            rate_window_start: job.try_get("rate_window_start")?,
            reserved_tokens: job.try_get("reserved_tokens")?,
        };
        let usage = TokenUsage {
            output_tokens: input.billed_units,
            ..TokenUsage::default()
        };
        let expected_cost_micros = price_token_usage(&reservation, &usage)?;
        let mut result = if input.status == "succeeded" {
            Some(safe_generation_result(
                input.job_id,
                &driver,
                input.billed_units,
                input.assets,
                provider_assets,
                provider_key_material,
            )?)
        } else {
            None
        };
        // Keep supplier evidence even when customer policy refunds a failed
        // job (including unavailable assets and malformed terminal payloads).
        let persisted_result = job
            .try_get::<Option<String>, _>("result_json")?
            .map(|v| serde_json::from_str::<serde_json::Value>(&v))
            .transpose()
            .map_err(|_| AppError::internal("generation_receipt_json"))?;
        if billing_unit == "million_tokens"
            && input.status == "succeeded"
            && persisted_result.as_ref().is_none_or(|value| {
                value
                    .pointer("/provider_usage/total_tokens")
                    .and_then(serde_json::Value::as_i64)
                    != Some(input.billed_units)
                    || value
                        .pointer("/provider_usage/status")
                        .and_then(serde_json::Value::as_str)
                        != Some("SUCCESS")
            })
        {
            return Err(AppError::Conflict(
                "token settlement requires matching supplier usage".into(),
            ));
        }
        if let Some(persisted) = persisted_result
            .as_ref()
            .filter(|v| v.get("provider_usage").is_some())
        {
            let result = result.get_or_insert_with(|| serde_json::json!({}));
            for field in ["provider_usage", "customer_price"] {
                result[field] = persisted[field].clone();
            }
        }
        let result_json = result
            .as_ref()
            .map(serde_json::to_string)
            .transpose()
            .map_err(|_| AppError::internal("finish_site_2"))?;

        if matches!(
            current_status.as_str(),
            "succeeded" | "failed" | "cancelled"
        ) {
            let existing_billed_units: Option<i64> = job.try_get("billed_units")?;
            let existing_cost_micros: i64 = job.try_get("cost_micros")?;
            let existing_result_json: Option<String> = job.try_get("result_json")?;
            let existing_result = existing_result_json
                .as_deref()
                .map(serde_json::from_str)
                .transpose()
                .map_err(|_| AppError::internal("finish_site_3"))?;
            let existing_error_code: Option<String> = job.try_get("error_code")?;
            let reservation_status: String = job.try_get("reservation_status")?;
            let actual_micros: Option<i64> = job.try_get("actual_micros")?;
            let staged_replay_matches = if input.status == "succeeded" {
                persisted_staged_assets.as_ref() == input.staged_assets
            } else {
                persisted_staged_assets.is_none()
            };
            let exact_result = match provider_assets {
                Some(provider_assets) => provider_generation_result_matches(
                    existing_result.as_ref(),
                    result.as_ref(),
                    input.job_id,
                    provider_assets,
                    provider_key_material.ok_or(AppError::internal("finish_site_3"))?,
                )?,
                None => existing_result == result,
            };
            let exact_terminal = current_status == input.status
                && existing_billed_units == Some(input.billed_units)
                && existing_cost_micros == expected_cost_micros
                && exact_result
                && existing_error_code.as_deref() == input.error_code
                && staged_replay_matches
                && reservation_status == "settled"
                && actual_micros == Some(existing_cost_micros);
            if !exact_terminal
                || !generation_assets_match(&mut transaction, input.job_id, input.assets).await?
            {
                return Err(AppError::Conflict(
                    "generation job already has a different terminal result".into(),
                ));
            }
            super::super::super::billing::publish_generation_settlement_in_transaction(
                &mut transaction,
                input.job_id,
            )
            .await?;
            transaction.commit().await?;
            return Ok(existing_cost_micros);
        }
        if !matches!(
            current_status.as_str(),
            "queued" | "running" | "submitting" | "cancelling"
        ) {
            return Err(AppError::internal("finish_site_4"));
        }
        let lease_owner: Option<String> = job.try_get("lease_owner")?;
        if lease_owner.as_deref() != Some(input.worker_id) {
            return Err(AppError::NotFound);
        }
        if persisted_staged_assets.as_ref() != input.staged_assets {
            return Err(AppError::NotFound);
        }

        before_write.await;
        let cost_micros =
            settle_token_usage_in_transaction(&mut transaction, &reservation, &usage, now).await?;
        if cost_micros != expected_cost_micros {
            return Err(AppError::Conflict(
                "generation reservation was settled for a different amount".into(),
            ));
        }
        let expected_staged_assets_json = input
            .staged_assets
            .map(serde_json::to_string)
            .transpose()
            .map_err(|_| AppError::internal("finish_site_5"))?;
        let updated = sqlx::query("UPDATE generation_jobs SET status = $1, billed_units = $2, cost_micros = $3, result_json = $4, error_code = $5, completed_at = $6, updated_at = $7, lease_owner = NULL, lease_expires_at = NULL, staged_assets_json = CASE WHEN $1 = 'succeeded' THEN staged_assets_json ELSE NULL END WHERE id = $8 AND lease_owner = $9 AND status IN ('queued', 'running', 'submitting', 'cancelling') AND ((staged_assets_json IS NULL AND $10 IS NULL) OR staged_assets_json = $10)")
            .bind(input.status)
            .bind(input.billed_units)
            .bind(cost_micros)
            .bind(result_json)
            .bind(input.error_code)
            .bind(now)
            .bind(now)
            .bind(input.job_id.to_string())
            .bind(input.worker_id)
            .bind(expected_staged_assets_json)
            .execute(&mut *transaction)
            .await?;
        if updated.rows_affected() != 1 {
            return Err(AppError::NotFound);
        }
        let metadata_only = sqlx::query(
            "UPDATE generation_jobs SET request_object = $1 WHERE id = $2 AND status = $3",
        )
        .bind(super::GENERATION_REQUEST_METADATA)
        .bind(input.job_id.to_string())
        .bind(input.status)
        .execute(&mut *transaction)
        .await?;
        if metadata_only.rows_affected() != 1 {
            return Err(AppError::internal("finish_site_4"));
        }
        if input.status == "succeeded" {
            insert_generation_assets_in_transaction(
                &mut transaction,
                input.job_id,
                input.assets,
                now,
            )
            .await?;
            if provider_assets.is_some() {
                super::super::cleanup_archive_staging_purpose_in_transaction(
                    &mut transaction,
                    ArchiveStagingOwner::GenerationJob(input.job_id),
                    ArchiveStagingPurpose::Assets,
                )
                .await?;
            }
        } else {
            sqlx::query("DELETE FROM generation_assets WHERE job_id = $1")
                .bind(input.job_id.to_string())
                .execute(&mut *transaction)
                .await?;
            if let Some(staged) = input.staged_assets {
                let key = crate::archive_staging::ArchiveStagingKey::new(
                    ArchiveStagingOwner::GenerationJob(input.job_id),
                    ArchiveStagingPurpose::Assets,
                    staged.attempt_nonce,
                )?;
                super::super::cleanup_archive_staging_attempt_in_transaction(&mut transaction, key)
                    .await?;
            } else {
                super::super::cleanup_archive_staging_purpose_in_transaction(
                    &mut transaction,
                    ArchiveStagingOwner::GenerationJob(input.job_id),
                    ArchiveStagingPurpose::Assets,
                )
                .await?;
            }
        }
        super::super::cleanup_archive_staging_purpose_in_transaction(
            &mut transaction,
            ArchiveStagingOwner::GenerationJob(input.job_id),
            ArchiveStagingPurpose::Request,
        )
        .await?;
        publish_generation_terminal_effects(&mut transaction, &input.job_id.to_string(), now)
            .await?;
        let _tenant_id: String = job.try_get("tenant_id")?;
        let _key_id = key_id.to_string();
        let request_id = input.job_id.to_string();
        super::super::super::history_immutable_outbox::capture_generation_in_transaction(
            &mut transaction,
            &request_id,
        )
        .await?;
        let draft_cursor = crate::db::RequestEventCursor {
            event_id: Uuid::nil().to_string(),
            event_at: now,
        };
        let draft_row = sqlx::query(
            r#"SELECT CAST($1 AS TEXT) AS event_id, CAST(tenant_id AS TEXT) AS tenant_id, CAST(key_id AS TEXT) AS key_id, CAST(id AS TEXT) AS request_id, CAST($2 AS BIGINT) AS event_at, CAST('finished' AS TEXT) AS event_kind, CAST('generation' AS TEXT) AS protocol, CAST(public_model AS TEXT) AS model, CAST(CASE WHEN status = 'succeeded' THEN 200 WHEN status = 'cancelled' THEN 499 ELSE 502 END AS BIGINT) AS status_code, CAST($3 - created_at AS BIGINT) AS duration_ms, CAST(0 AS BIGINT) AS input_tokens, CAST(0 AS BIGINT) AS output_tokens, CAST(cost_micros AS BIGINT) AS cost_micros, CAST(error_code AS TEXT) AS error_code FROM generation_jobs WHERE id = $4"#,
        )
        .bind(&draft_cursor.event_id)
        .bind(draft_cursor.event_at)
        .bind(now)
        .bind(&request_id)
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
        let inserted = crate::db::history_immutable_outbox::PreparedEventCapture::publish(
            &mut transaction,
            prepared,
            now,
        )
        .await?;
        if inserted != 1 {
            return Err(AppError::internal("finish_site_5"));
        }

        transaction.commit().await?;
        Ok(cost_micros)
    }
}

fn is_allowed_generation_error_code(error_code: &str) -> bool {
    matches!(
        error_code,
        "retry_exhausted"
            | "generation_timeout"
            | "generation_rejected"
            | "submission_outcome_unknown"
            | "generation_staging_lost"
            | "generation_asset_bytes_exceeded"
            | "generation_asset_unavailable"
            | "upstream_usage_exceeds_contract"
            | "seedance_generation_failed"
            | "seedance_missing_asset"
            | "seedance_invalid_asset"
            | "comfyui_failed"
            | "comfyui_execution_error"
            | "comfyui_missing_assets"
            | "comfyui_asset_limit_exceeded"
            | "siliconflow_video_failed"
            | "siliconflow_video_missing_asset"
            | "siliconflow_video_asset_limit_exceeded"
            | "siliconflow_video_invalid_asset"
            | "wasu_wan_generation_failed"
            | "tkmarket_video_generation_failed"
            | "tkmarket_video_invalid_terminal"
            | "wasu_wan_invalid_usage"
            | "wasu_wan_missing_asset"
            | "wasu_wan_invalid_asset"
            | "cancelled_by_user"
    )
}

fn safe_generation_result(
    _job_id: Uuid,
    driver: &str,
    billed_units: i64,
    assets: &[ArchivedGenerationAsset],
    provider_assets: Option<&[ProviderGenerationAsset]>,
    _provider_key_material: Option<&[u8]>,
) -> Result<serde_json::Value, AppError> {
    let provider = match driver {
        "volcengine-seedance" => {
            serde_json::json!({"status": "succeeded", "duration": billed_units})
        }
        "comfyui" => serde_json::json!({"status": "success"}),
        "http-json" => serde_json::json!({"status": "Succeed"}),
        _ => serde_json::json!({"status": "succeeded"}),
    };
    let assets = assets
        .iter()
        .map(|asset| GenerationAssetView {
            asset_id: asset.asset_id,
            index: asset.index,
            mime_type: asset.mime_type.clone(),
            size_bytes: asset.size_bytes,
            filename: asset.filename.clone(),
        })
        .collect::<Vec<_>>();
    match provider_assets {
        Some(provider_assets) => {
            let assets = provider_assets
                .iter()
                .map(|asset| GenerationAssetView {
                    asset_id: asset.asset_id,
                    index: asset.index,
                    mime_type: asset.mime_type.clone(),
                    size_bytes: 0,
                    filename: asset.filename.clone(),
                })
                .collect::<Vec<_>>();
            let asset_expirations = provider_assets
                .iter()
                .map(|asset| {
                    serde_json::json!({
                        "asset_id": asset.asset_id,
                        "expires_at": asset.expires_at
                    })
                })
                .collect::<Vec<_>>();
            let provider_reference =
                crate::generation::seal_provider_asset_reference(provider_assets)?;
            Ok(serde_json::json!({
                "provider": provider,
                "assets": assets,
                "asset_expirations": asset_expirations,
                "provider_reference": provider_reference,
                "media_archived": false
            }))
        }
        None => Ok(serde_json::json!({"provider": provider, "assets": assets})),
    }
}

fn provider_generation_result_matches(
    existing: Option<&serde_json::Value>,
    expected: Option<&serde_json::Value>,
    _job_id: Uuid,
    provider_assets: &[ProviderGenerationAsset],
    _key_material: &[u8],
) -> Result<bool, AppError> {
    let (Some(mut existing), Some(mut expected)) = (existing.cloned(), expected.cloned()) else {
        return Ok(false);
    };
    let existing_reference = existing
        .as_object_mut()
        .and_then(|value| value.remove("provider_reference"))
        .and_then(|value| value.as_str().map(str::to_owned))
        .ok_or(AppError::internal(
            "finish_provider_generation_result_matches_1",
        ))?;
    expected
        .as_object_mut()
        .and_then(|value| value.remove("provider_reference"))
        .ok_or(AppError::internal(
            "finish_provider_generation_result_matches_2",
        ))?;
    let existing_assets = crate::generation::open_provider_asset_reference(&existing_reference)?;
    Ok(existing == expected && existing_assets == provider_assets)
}

pub(super) async fn insert_generation_assets_in_transaction(
    transaction: &mut Transaction<'_, Any>,
    job_id: Uuid,
    assets: &[ArchivedGenerationAsset],
    now: i64,
) -> Result<(), AppError> {
    for asset in assets {
        let inserted = sqlx::query(
            "INSERT INTO generation_assets (id, job_id, asset_index, object_locator, mime_type, size_bytes, filename, created_at) VALUES ($1, $2, $3, $4, $5, $6, $7, $8) ON CONFLICT(job_id, asset_index) DO NOTHING",
        )
        .bind(asset.asset_id.to_string())
        .bind(job_id.to_string())
        .bind(asset.index)
        .bind(&asset.object_locator)
        .bind(&asset.mime_type)
        .bind(asset.size_bytes)
        .bind(&asset.filename)
        .bind(now)
        .execute(&mut **transaction)
        .await?;
        if inserted.rows_affected() == 0
            && !generation_asset_matches(transaction, job_id, asset).await?
        {
            return Err(AppError::Conflict(
                "generation staged asset replay does not match archived metadata".into(),
            ));
        }
    }
    Ok(())
}

async fn generation_asset_matches(
    transaction: &mut Transaction<'_, Any>,
    job_id: Uuid,
    expected: &ArchivedGenerationAsset,
) -> Result<bool, AppError> {
    let row = sqlx::query(
        "SELECT id, object_locator, mime_type, size_bytes, filename FROM generation_assets WHERE job_id = $1 AND asset_index = $2",
    )
    .bind(job_id.to_string())
    .bind(expected.index)
    .fetch_optional(&mut **transaction)
    .await?;
    let Some(row) = row else {
        return Ok(false);
    };
    Ok(
        row.try_get::<String, _>("id")? == expected.asset_id.to_string()
            && row.try_get::<String, _>("object_locator")? == expected.object_locator
            && row.try_get::<String, _>("mime_type")? == expected.mime_type
            && row.try_get::<i64, _>("size_bytes")? == expected.size_bytes
            && row.try_get::<String, _>("filename")? == expected.filename,
    )
}

pub(super) async fn generation_assets_match(
    transaction: &mut Transaction<'_, Any>,
    job_id: Uuid,
    expected: &[ArchivedGenerationAsset],
) -> Result<bool, AppError> {
    let rows = sqlx::query(
        "SELECT id, asset_index, object_locator, mime_type, size_bytes, filename FROM generation_assets WHERE job_id = $1 ORDER BY asset_index, id",
    )
    .bind(job_id.to_string())
    .fetch_all(&mut **transaction)
    .await?;
    if rows.len() != expected.len() {
        return Ok(false);
    }
    let mut expected = expected.iter().collect::<Vec<_>>();
    expected.sort_by_key(|asset| (asset.index, asset.asset_id));
    for (row, expected) in rows.iter().zip(expected) {
        let id: String = row.try_get("id")?;
        let index: i64 = row.try_get("asset_index")?;
        let object_locator: String = row.try_get("object_locator")?;
        let mime_type: String = row.try_get("mime_type")?;
        let size_bytes: i64 = row.try_get("size_bytes")?;
        let filename: String = row.try_get("filename")?;
        if id != expected.asset_id.to_string()
            || index != expected.index
            || object_locator != expected.object_locator
            || mime_type != expected.mime_type
            || size_bytes != expected.size_bytes
            || filename != expected.filename
        {
            return Ok(false);
        }
    }
    Ok(true)
}
