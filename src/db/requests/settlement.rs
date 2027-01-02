use super::super::*;
use crate::model::MeteredUsageReservation;

#[cfg(test)]
mod optional_limits;
#[cfg(test)]
mod orphan_scan_tests;
#[cfg(test)]
mod usage_normalization_tests;

/// Scan positions advance over inspected rows, including rows that are not orphans.
#[derive(Clone, Default)]
pub(crate) struct OrphanReservationScan {
    request_after: Option<(String, String)>,
    reservation_after: Option<(i64, String)>,
    reservation_cutoff: Option<i64>,
    settled_request_after: Option<(i64, String, String, String)>,
    settled_request_cutoff: Option<i64>,
    expired_after: Option<(i64, String)>,
    expired_until: Option<i64>,
    expired_done: bool,
    request_done: bool,
    reserved_done: bool,
    settled_done: bool,
}

impl OrphanReservationScan {
    pub(crate) fn has_more(&self) -> bool {
        !(self.request_done && self.reserved_done && self.settled_done && self.expired_done)
    }
}

impl Database {
    pub async fn delete_expired_rate_windows(&self, limit: i64) -> Result<u64, AppError> {
        let cutoff = unix_millis().saturating_sub(2 * 24 * 60 * 60 * 1_000);
        let rows = sqlx::query(
            "DELETE FROM rate_limit_windows WHERE (key_id, window_start) IN (SELECT key_id, window_start FROM rate_limit_windows WHERE window_start < $1 ORDER BY window_start ASC, key_id ASC LIMIT $2)",
        )
        .bind(cutoff)
        .bind(limit)
        .execute(&self.pool)
        .await?
        .rows_affected();
        Ok(rows)
    }

    pub async fn delete_expired_budget_rollups(&self, limit: i64) -> Result<u64, AppError> {
        let cutoff_day = unix_millis().saturating_sub(7 * 86_400_000) / 86_400_000;
        let cutoff_at = cutoff_day.saturating_mul(86_400_000);
        let mut tx = self.begin_write_transaction().await?;
        let events = sqlx::query(
            "DELETE FROM key_budget_usage_events WHERE usage_entry_id IN (SELECT usage_entry_id FROM key_budget_usage_events WHERE settled_at < $1 ORDER BY settled_at ASC, usage_entry_id ASC LIMIT $2)",
        )
        .bind(cutoff_at)
        .bind(limit)
        .execute(&mut *tx)
        .await?;
        let daily = sqlx::query(
            "DELETE FROM key_budget_daily_rollups WHERE (key_id, day_bucket) IN (SELECT key_id, day_bucket FROM key_budget_daily_rollups WHERE day_bucket < $1 ORDER BY day_bucket ASC, key_id ASC LIMIT $2)",
        )
        .bind(cutoff_day)
        .bind(limit)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(events.rows_affected().saturating_add(daily.rows_affected()))
    }

    pub async fn reserve_usage(
        &self,
        key: &AuthenticatedKey,
        price: &ModelPrice,
        input_token_ceiling: i64,
        output_token_ceiling: i64,
    ) -> Result<UsageReservation, AppError> {
        let mut tx = self.begin_write_transaction().await?;
        let reservation = reserve_usage_in_transaction(
            &mut tx,
            key,
            price,
            input_token_ceiling,
            output_token_ceiling,
            unix_millis(),
        )
        .await?;
        tx.commit().await?;
        Ok(reservation)
    }

    pub async fn settle_usage(
        &self,
        reservation: &UsageReservation,
        input_tokens: i64,
        output_tokens: i64,
    ) -> Result<i64, AppError> {
        self.settle_token_usage(
            reservation,
            &TokenUsage {
                input_tokens,
                output_tokens,
                ..TokenUsage::default()
            },
        )
        .await
    }

    pub async fn settle_token_usage(
        &self,
        reservation: &UsageReservation,
        usage: &TokenUsage,
    ) -> Result<i64, AppError> {
        let mut tx = self.begin_write_transaction().await?;
        // Match claim/finalization lock order. A concurrent registration must
        // not race a legacy split writer into silently settling with no receipt.
        sqlx::query(
            "UPDATE request_records SET completed_at = completed_at WHERE reservation_id = $1",
        )
        .bind(reservation.id.to_string())
        .execute(&mut *tx)
        .await?;
        if sqlx::query("SELECT 1 FROM pending_proxy_settlements WHERE reservation_id = $1")
            .bind(reservation.id.to_string())
            .fetch_optional(&mut *tx)
            .await?
            .is_some()
        {
            return Err(AppError::Conflict(
                "pending settlement requires its authoritative receipt".into(),
            ));
        }
        let actual_micros =
            settle_token_usage_in_transaction(&mut tx, reservation, usage, unix_millis()).await?;
        tx.commit().await?;
        Ok(actual_micros)
    }

    pub async fn release_orphaned_reservations(&self, limit: i64) -> Result<u64, AppError> {
        self.release_orphaned_reservations_page(limit, &mut OrphanReservationScan::default())
            .await
    }

    pub(crate) async fn release_orphaned_reservations_page(
        &self,
        limit: i64,
        scan: &mut OrphanReservationScan,
    ) -> Result<u64, AppError> {
        let mut connection = self.pool.acquire().await?;
        let now = self.request_owner_now(&mut connection).await?;
        connection.finish();
        let cutoff = now.saturating_sub(30 * 60 * 1_000);
        // A process can die after the durable send fence and before recording
        // its unknown result, including requests without an idempotency key.
        // Preserve reservation and archive evidence; never infer no-send from
        // the absence of a terminal response.
        // Select a bounded index page before any correlated eligibility
        // checks. LIMIT on the old anti-join only bounded its output, not work.
        if !scan.has_more() {
            *scan = OrphanReservationScan::default();
        }
        let request_page = match &scan.request_after {
            _ if scan.request_done => Vec::new(),
            Some((tenant, id)) => sqlx::query("SELECT id, created_at, tenant_id FROM request_records WHERE submission_started_at IS NOT NULL AND completed_at IS NULL AND (tenant_id, id) > ($1, $2) ORDER BY tenant_id, id LIMIT $3")
                .bind(tenant).bind(id).bind(limit).fetch_all(&self.pool).await?,
            None => sqlx::query("SELECT id, created_at, tenant_id FROM request_records WHERE submission_started_at IS NOT NULL AND completed_at IS NULL ORDER BY tenant_id, id LIMIT $1")
                .bind(limit).fetch_all(&self.pool).await?,
        };
        if request_page.is_empty() {
            scan.request_done = true;
            scan.request_after = None;
        }
        for candidate in request_page {
            let id: String = candidate.try_get("id")?;
            let created: i64 = candidate.try_get("created_at")?;
            sqlx::query("UPDATE request_records SET submission_uncertain_at = $1, error_code = 'image_submission_uncertain' WHERE id = $2 AND created_at = $3 AND created_at < $4 AND completed_at IS NULL AND submission_started_at IS NOT NULL AND submission_uncertain_at IS NULL AND NOT EXISTS (SELECT 1 FROM synchronous_image_idempotency s WHERE s.request_id = request_records.id AND s.key_id = request_records.key_id AND s.status = 'pending' AND s.lease_expires_at > $1)")
                .bind(now).bind(&id).bind(created).bind(cutoff).execute(&self.pool).await?;
            scan.request_after = Some((candidate.try_get("tenant_id")?, id));
        }
        // Each lane gets an index-bounded page on every tick. Completed settled
        // history must never consume the reserved lane's candidate budget.
        let reserved_cutoff = *scan.reservation_cutoff.get_or_insert(cutoff);
        let reserved_page = match &scan.reservation_after {
            _ if scan.reserved_done => Vec::new(),
            Some((created, id)) => sqlx::query("SELECT id, created_at FROM usage_reservations WHERE status = 'reserved' AND created_at < $1 AND (created_at, id) > ($2, $3) ORDER BY created_at, id LIMIT $4")
                .bind(reserved_cutoff).bind(created).bind(id).bind(limit).fetch_all(&self.pool).await?,
            None => sqlx::query("SELECT id, created_at FROM usage_reservations WHERE status = 'reserved' AND created_at < $1 ORDER BY created_at, id LIMIT $2")
                .bind(reserved_cutoff).bind(limit).fetch_all(&self.pool).await?,
        };
        if reserved_page.is_empty() {
            scan.reserved_done = true;
            scan.reservation_after = None;
            scan.reservation_cutoff = None;
        }
        let mut candidates = Vec::new();
        for row in reserved_page {
            let id: String = row.try_get("id")?;
            let created: i64 = row.try_get("created_at")?;
            scan.reservation_after = Some((created, id.clone()));
            candidates.push((id, created));
        }
        let settled_cutoff = *scan.settled_request_cutoff.get_or_insert(cutoff);
        // Limit the request index scan first. A missing or ineligible reservation
        // still consumes a page slot and advances the request cursor.
        macro_rules! settled_page_sql {
            ($seek:literal, $limit:literal) => {
                concat!(
                    "SELECT p.created_at, p.tenant_id, p.key_id, p.id,
                            r.id AS settled_id, r.created_at AS settled_created_at
                     FROM (
                         SELECT created_at, tenant_id, key_id, id, reservation_id
                         FROM request_records
                         WHERE completed_at IS NULL AND submission_started_at IS NULL
                           AND created_at < $1 ",
                    $seek,
                    " ORDER BY created_at, tenant_id, key_id, id LIMIT ",
                    $limit,
                    ") p LEFT JOIN usage_reservations r
                         ON r.id = p.reservation_id AND r.status = 'settled' AND r.created_at < $1
                     ORDER BY p.created_at, p.tenant_id, p.key_id, p.id"
                )
            };
        }
        let settled_page = match &scan.settled_request_after {
            _ if scan.settled_done => Vec::new(),
            Some((created, tenant, key, id)) => {
                sqlx::query(settled_page_sql!(
                    "AND (created_at, tenant_id, key_id, id) > ($2, $3, $4, $5)",
                    "$6"
                ))
                .bind(settled_cutoff)
                .bind(created)
                .bind(tenant)
                .bind(key)
                .bind(id)
                .bind(limit)
                .fetch_all(&self.pool)
                .await?
            }
            None => {
                sqlx::query(settled_page_sql!("", "$2"))
                    .bind(settled_cutoff)
                    .bind(limit)
                    .fetch_all(&self.pool)
                    .await?
            }
        };
        if settled_page.is_empty() {
            scan.settled_done = true;
            scan.settled_request_after = None;
            scan.settled_request_cutoff = None;
        }
        for row in settled_page {
            scan.settled_request_after = Some((
                row.try_get("created_at")?,
                row.try_get("tenant_id")?,
                row.try_get("key_id")?,
                row.try_get("id")?,
            ));
            if let Some(id) = row.try_get::<Option<String>, _>("settled_id")? {
                candidates.push((id, row.try_get("settled_created_at")?));
            }
        }
        // A caller can disappear during admission COMMIT, before its cancellation
        // guard is armed. Page the live-owner index before checking dispatch.
        // Keep the ordinary 30-minute grace for requests without a lease.
        if !scan.expired_done {
            let until = *scan.expired_until.get_or_insert(now);
            let (expires, id) = scan
                .expired_after
                .as_ref()
                .map_or((i64::MIN, ""), |(t, id)| (*t, id.as_str()));
            let page = sqlx::query(
                "SELECT q.id, q.proxy_owner_expires_at, u.id AS reserved_id, u.created_at
                 FROM (SELECT id, key_id, reservation_id, proxy_owner_expires_at,
                              proxy_owner_token, in_flight_stage, submission_started_at
                       FROM request_records WHERE completed_at IS NULL
                         AND proxy_owner_expires_at IS NOT NULL AND proxy_owner_expires_at <= $1
                         AND (proxy_owner_expires_at, id) > ($2, $3)
                       ORDER BY proxy_owner_expires_at, id LIMIT $4) q
                 LEFT JOIN usage_reservations u ON u.id=q.reservation_id AND u.key_id=q.key_id
                   AND u.status='reserved' AND u.created_at >= $5 AND u.reserved_units=0
                   AND q.proxy_owner_token IS NOT NULL AND q.in_flight_stage IS NULL
                   AND q.submission_started_at IS NULL
                   AND NOT EXISTS (SELECT 1 FROM pending_proxy_settlements p WHERE p.request_id=q.id)
                 ORDER BY q.proxy_owner_expires_at, q.id",
            )
            .bind(until)
            .bind(expires)
            .bind(id)
            .bind(limit)
            .bind(cutoff)
            .fetch_all(&self.pool)
            .await?;
            scan.expired_done = page.is_empty();
            for row in page {
                scan.expired_after =
                    Some((row.try_get("proxy_owner_expires_at")?, row.try_get("id")?));
                if let Some(id) = row.try_get::<Option<String>, _>("reserved_id")? {
                    candidates.push((id, row.try_get("created_at")?));
                }
            }
        }
        let mut released = 0_u64;
        for (candidate_id, candidate_created) in candidates {
            let rows = sqlx::query(
            "SELECT r.id, r.account_id, r.key_id, r.enforcement_mode, r.reserved_micros, r.reserved_tokens, r.reserved_units, r.billing_unit, r.micros_per_unit, r.rate_window_start, q.id AS request_id, q.created_at AS request_created_at, q.tenant_id AS request_tenant_id, q.error_code AS pending_error_code, q.input_tokens AS pending_input_tokens, q.output_tokens AS pending_output_tokens, q.service_tier AS pending_service_tier FROM usage_reservations r LEFT JOIN request_records q ON q.reservation_id = r.id WHERE (r.status = 'reserved' OR (r.status = 'settled' AND q.id IS NOT NULL))
              AND (r.created_at < $1 OR (r.status='reserved' AND r.reserved_units=0 AND q.key_id=r.key_id
                   AND q.proxy_owner_token IS NOT NULL AND q.proxy_owner_expires_at <= $2
                   AND q.in_flight_stage IS NULL
                   AND NOT EXISTS (SELECT 1 FROM pending_proxy_settlements p WHERE p.request_id=q.id)))
              AND r.id = $3 AND r.created_at = $4 AND q.completed_at IS NULL AND q.submission_started_at IS NULL AND (q.proxy_owner_expires_at IS NULL OR q.proxy_owner_expires_at <= $2) AND NOT EXISTS (SELECT 1 FROM pending_proxy_settlements p WHERE p.reservation_id = r.id AND p.state = 'pending') AND NOT EXISTS (SELECT 1 FROM generation_jobs g WHERE g.reservation_id = r.id) AND NOT EXISTS (SELECT 1 FROM synchronous_image_idempotency s WHERE s.reservation_id = r.id AND s.status = 'pending' AND s.lease_expires_at > $2)",
        )
        .bind(cutoff)
        .bind(now)
        .bind(&candidate_id)
        .bind(candidate_created)
        .fetch_all(&self.pool)
        .await?;
            for row in rows {
                let request_id = row
                    .try_get::<Option<String>, _>("request_id")?
                    .map(parse_uuid)
                    .transpose()?;
                let request_created_at = row.try_get::<Option<i64>, _>("request_created_at")?;
                let request_tenant_id = row
                    .try_get::<Option<String>, _>("request_tenant_id")?
                    .map(parse_uuid)
                    .transpose()?;
                let reservation = UsageReservation {
                    id: parse_uuid(row.try_get("id")?)?,
                    account_id: parse_uuid(row.try_get("account_id")?)?,
                    key_id: parse_uuid(row.try_get("key_id")?)?,
                    enforcement_mode: EnforcementMode::from_storage(
                        row.try_get::<String, _>("enforcement_mode")?.as_str(),
                    )
                    .ok_or(AppError::internal(
                        "settlement_release_orphaned_reservations_1",
                    ))?,
                    reserved_micros: row.try_get("reserved_micros")?,
                    input_micros_per_million: 0,
                    output_micros_per_million: 0,
                    price_tiers: Vec::new(),
                    rate_window_start: row.try_get("rate_window_start")?,
                    reserved_tokens: row.try_get("reserved_tokens")?,
                };
                let reserved_units: i64 = row.try_get("reserved_units")?;
                let billing_unit: String = row.try_get("billing_unit")?;
                let micros_per_unit: i64 = row.try_get("micros_per_unit")?;
                let metered_reservation = (reserved_units > 0).then(|| MeteredUsageReservation {
                    reservation: reservation.clone(),
                    unit_ceiling: reserved_units,
                    billing_unit,
                    micros_per_unit,
                });
                if let Some(request_id) = request_id {
                    let tenant_id = request_tenant_id.ok_or(AppError::internal(
                        "settlement_release_orphaned_reservations_2",
                    ))?;
                    let response_object = format!("gap://{request_id}/response");
                    let delivery_started = row
                        .try_get::<Option<String>, _>("pending_error_code")?
                        .as_deref()
                        == Some("delivery_started");
                    let input_token_ceiling = if delivery_started {
                        row.try_get::<Option<i64>, _>("pending_input_tokens")?
                            .ok_or(AppError::internal(
                                "settlement_release_orphaned_reservations_3",
                            ))?
                    } else {
                        reservation.reserved_tokens
                    };
                    let output_token_ceiling = if delivery_started {
                        row.try_get::<Option<i64>, _>("pending_output_tokens")?
                            .ok_or(AppError::internal(
                                "settlement_release_orphaned_reservations_4",
                            ))?
                    } else {
                        0
                    };
                    let requested_service_tier = delivery_started
                        .then(|| row.try_get::<Option<String>, _>("pending_service_tier"))
                        .transpose()?
                        .flatten();
                    let duration_ms = request_created_at
                        .map(|created_at| now.saturating_sub(created_at))
                        .unwrap_or_default();
                    let result = if let Some(metered_reservation) = metered_reservation.as_ref() {
                        self.finish_metered_synchronous_request(FinishMeteredSynchronousRequest {
                            request_id,
                            tenant_id,
                            reservation: metered_reservation,
                            unit_ceiling: metered_reservation.unit_ceiling,
                            billed_units: 0,
                            generation_duration_ms: None,
                            status_code: 504,
                            duration_ms,
                            error_code: Some("request_expired"),
                            response_object: &response_object,
                        })
                        .await
                    } else {
                        self.finish_orphaned_proxy_request(FinishProxyRequest {
                            terminal_cause: None,
                            usage_basis: Some(crate::model::RequestUsageBasis::NotObserved),
                            first_output_ms: None,
                            generation_duration_ms: None,
                            request_id,
                            tenant_id,
                            reservation: &reservation,
                            input_token_ceiling,
                            output_token_ceiling,
                            requested_service_tier: requested_service_tier.as_deref(),
                            status_code: 504,
                            duration_ms,
                            usage: TokenUsage::default(),
                            error_code: Some("request_expired"),
                            response_object: &response_object,
                            routing_session_id: None,
                            routing_terminal_observed_at: None,
                            conversation: None,
                        })
                        .await
                    };
                    let result = match result {
                        Ok(result) => result,
                        Err(AppError::Conflict(_)) => continue,
                        Err(error) => return Err(error),
                    };
                    if matches!(result, FinishProxyRequestResult::Finished { .. }) {
                        released = released.saturating_add(1);
                    }
                } else {
                    self.settle_usage(&reservation, 0, 0).await?;
                    released = released.saturating_add(1);
                }
            }
        }
        Ok(released)
    }
}

fn validate_token_usage(usage: &TokenUsage) -> Result<(), AppError> {
    let values = [
        usage.input_tokens,
        usage.cached_input_tokens,
        usage.cache_write_tokens,
        usage.output_tokens,
    ];
    if values
        .into_iter()
        .any(|tokens| !(0..=1_000_000_000).contains(&tokens))
    {
        return Err(AppError::BadRequest(
            "upstream token usage is outside the supported range".into(),
        ));
    }
    if let Some(tier) = usage.service_tier.as_deref() {
        validate_service_tier(tier)?;
    }
    Ok(())
}

pub fn normalize_proxy_usage(
    usage: &TokenUsage,
    input_token_ceiling: i64,
    output_token_ceiling: i64,
    requested_service_tier: Option<&str>,
) -> Result<TokenUsage, AppError> {
    normalize_proxy_usage_with_output_limit(
        usage,
        input_token_ceiling,
        Some(output_token_ceiling),
        requested_service_tier,
    )
}

pub(crate) fn normalize_proxy_usage_with_output_limit(
    usage: &TokenUsage,
    input_token_ceiling: i64,
    output_token_limit: Option<i64>,
    requested_service_tier: Option<&str>,
) -> Result<TokenUsage, AppError> {
    let observe_usage = |reason: &'static str, rejected: bool| {
        let safe_tier = |tier: Option<&str>| match tier {
            None => "absent",
            Some("default") => "default",
            Some("auto") => "auto",
            Some("priority") => "priority",
            Some("flex") => "flex",
            Some("scale") => "scale",
            Some("batch") => "batch",
            Some("standard_only") => "standard_only",
            Some(_) => "invalid",
        };
        tracing::warn!(
            reason,
            request_id = crate::api::current_proxy_request_id()
                .map(|id| id.to_string())
                .as_deref()
                .unwrap_or("absent"),
            reported_input_tokens = usage.input_tokens,
            reported_cached_input_tokens = usage.cached_input_tokens,
            reported_cache_write_tokens = usage.cache_write_tokens,
            reported_output_tokens = usage.output_tokens,
            admitted_input_tokens = input_token_ceiling,
            admitted_output_token_limit = output_token_limit.unwrap_or_default(),
            has_output_token_limit = output_token_limit.is_some(),
            requested_service_tier = safe_tier(requested_service_tier),
            reported_service_tier = safe_tier(usage.service_tier.as_deref()),
            rejected,
            message = if rejected {
                "provider usage normalization rejected"
            } else {
                "provider reported output above the requested token limit"
            }
        );
    };
    let observe_rejection = |reason| observe_usage(reason, true);
    validate_token_usage(usage).map_err(|_| {
        observe_rejection(
            if [
                usage.input_tokens,
                usage.cached_input_tokens,
                usage.cache_write_tokens,
                usage.output_tokens,
            ]
            .into_iter()
            .any(|tokens| !(0..=1_000_000_000).contains(&tokens))
            {
                "token_count_out_of_range"
            } else {
                "invalid_reported_service_tier"
            },
        );
        AppError::upstream("upstream_returned_invalid_token_usage")
    })?;
    if input_token_ceiling < 0 || output_token_limit.is_some_and(|limit| limit < 0) {
        observe_rejection("invalid_admission_bound");
        return Err(AppError::internal(
            "settlement_normalize_proxy_usage_with_output_limit_1",
        ));
    }
    usage
        .input_tokens
        .checked_add(usage.cached_input_tokens)
        .and_then(|tokens| tokens.checked_add(usage.cache_write_tokens))
        .ok_or_else(|| {
            observe_rejection("input_arithmetic_overflow");
            AppError::upstream("upstream_returned_invalid_token_usage")
        })?;
    // Admission estimates input from the wire body. Provider-added tool and
    // image context can exceed that estimate; settlement prices actual usage.
    // A requested generation limit is not proof that the provider's reported
    // usage is invalid. Providers can overshoot a small limit (the Kimi probe
    // reports 19 for a requested 16). Keep the actual billable usage and the
    // diagnostic; do not turn a successful response into a health failure.
    if output_token_limit.is_some_and(|limit| usage.output_tokens > limit) {
        observe_usage("explicit_output_limit_exceeded", false);
    }

    if let Some(requested) = requested_service_tier {
        validate_service_tier(requested).map_err(|_| {
            observe_rejection("invalid_requested_service_tier");
            AppError::internal("settlement_normalize_proxy_usage_with_output_limit_1")
        })?;
    }
    let reported = usage.service_tier.as_deref();
    let tier_matches = match requested_service_tier {
        // The Responses contract defaults an omitted tier to `auto`, and a
        // compatible upstream may report that alias even when the caller's
        // admitted and priced contract is the standard/default tier. Keep the
        // narrow alias compatible without accepting a different paid tier.
        None | Some("default") => {
            reported.is_none() || matches!(reported, Some("default" | "auto"))
        }
        Some("auto") => true,
        Some("standard_only") => {
            reported.is_none() || matches!(reported, Some("default" | "standard_only"))
        }
        Some(requested) => reported.is_none() || reported == Some(requested),
    };
    if !tier_matches {
        observe_rejection("service_tier_mismatch");
        return Err(AppError::upstream_with(
            "upstream_unavailable",
            crate::error::ErrorFacts::new()
                .stage("settlement_normalize_proxy_usage_with_output_limit"),
        ));
    }
    let mut normalized = usage.clone();
    if normalized.service_tier.is_none()
        || reported == Some("auto") && matches!(requested_service_tier, None | Some("default"))
    {
        normalized.service_tier = requested_service_tier.map(str::to_owned);
    }
    Ok(normalized)
}

pub(crate) async fn lock_key_budget_state(
    tx: &mut Transaction<'_, Any>,
    key_id: Uuid,
    now: i64,
) -> Result<(i64, i64), AppError> {
    let key_id = key_id.to_string();
    let row = if tx.as_mut().backend_name() == "PostgreSQL" {
        sqlx::query(
            "SELECT settled_lifetime_micros, reserved_micros FROM key_budget_state WHERE key_id = $1 FOR NO KEY UPDATE",
        )
        .bind(&key_id)
        .fetch_optional(&mut **tx)
        .await?
    } else {
        sqlx::query(
            "UPDATE key_budget_state SET updated_at = $1 WHERE key_id = $2 RETURNING settled_lifetime_micros, reserved_micros",
        )
        .bind(now)
        .bind(&key_id)
        .fetch_optional(&mut **tx)
        .await?
    };
    // Key creation and the budget-rollup migration establish this row as one
    // invariant. Fail closed if it is absent. A speculative INSERT on every
    // request makes PostgreSQL wait on a concurrent updater merely to prove
    // the existing unique-index entry conflicts.
    let row = row.ok_or(AppError::NotFound)?;
    Ok((
        row.try_get("settled_lifetime_micros")?,
        row.try_get("reserved_micros")?,
    ))
}

fn retry_after_until(reset_at: i64, now: i64) -> u64 {
    u64::try_from(reset_at.saturating_sub(now).saturating_add(999) / 1_000)
        .unwrap_or(1)
        .max(1)
}

pub(crate) fn reservation_ceiling_amounts(
    price: &ModelPrice,
    input_token_ceiling: i64,
    output_token_ceiling: i64,
) -> Result<(i64, i64), AppError> {
    if input_token_ceiling < 0 || output_token_ceiling < 0 {
        return Err(AppError::internal(
            "settlement_reservation_ceiling_amounts_1",
        ));
    }
    let maximum_input_price = price
        .tiers
        .iter()
        .flat_map(|tier| {
            [
                tier.input_micros_per_million,
                tier.cached_input_micros_per_million,
                tier.cache_write_micros_per_million,
            ]
        })
        .max()
        .unwrap_or(price.input_micros_per_million)
        .max(price.input_micros_per_million);
    let maximum_output_price = price
        .tiers
        .iter()
        .map(|tier| tier.output_micros_per_million)
        .max()
        .unwrap_or(price.output_micros_per_million)
        .max(price.output_micros_per_million);
    let reserved_micros = priced_tokens(input_token_ceiling, maximum_input_price)
        .checked_add(priced_tokens(output_token_ceiling, maximum_output_price))
        .ok_or(AppError::LimitExceeded {
            reason: LimitReason::BalanceExhausted,
            retry_after_seconds: None,
        })?;
    let reserved_tokens = input_token_ceiling
        .checked_add(output_token_ceiling)
        .ok_or(AppError::LimitExceeded {
            reason: LimitReason::TpmExhausted,
            retry_after_seconds: Some(60),
        })?;
    Ok((reserved_micros, reserved_tokens))
}

fn usage_contract_amounts(
    mode: EnforcementMode,
    price: &ModelPrice,
    input_token_ceiling: i64,
    output_token_ceiling: i64,
) -> Result<(i64, i64), AppError> {
    if mode.enforces_prepaid_limits() {
        return reservation_ceiling_amounts(price, input_token_ceiling, output_token_ceiling);
    }
    // Unlimited credentials retain a private delivery/price contract, not a
    // financial hold. Do not price hypothetical usage or apply prepaid budget
    // arithmetic; only validate the token contract needed by finalization.
    if input_token_ceiling < 0 || output_token_ceiling < 0 {
        return Err(AppError::internal("settlement_usage_contract_amounts_1"));
    }
    let tokens = input_token_ceiling
        .checked_add(output_token_ceiling)
        .ok_or_else(|| AppError::BadRequest("token ceiling exceeds the supported range".into()))?;
    Ok((0, tokens))
}

pub(crate) async fn reserve_usage_in_transaction(
    tx: &mut Transaction<'_, Any>,
    key: &AuthenticatedKey,
    price: &ModelPrice,
    input_token_ceiling: i64,
    output_token_ceiling: i64,
    now: i64,
) -> Result<UsageReservation, AppError> {
    reserve_usage_with_id_in_transaction(
        tx,
        key,
        price,
        input_token_ceiling,
        output_token_ceiling,
        now,
        Uuid::now_v7(),
    )
    .await
}

pub(crate) async fn reserve_usage_with_id_in_transaction(
    tx: &mut Transaction<'_, Any>,
    key: &AuthenticatedKey,
    price: &ModelPrice,
    input_token_ceiling: i64,
    output_token_ceiling: i64,
    now: i64,
    id: Uuid,
) -> Result<UsageReservation, AppError> {
    reserve_usage_with_snapshot_in_transaction(
        tx,
        key,
        price,
        input_token_ceiling,
        output_token_ceiling,
        now,
        id,
        serde_json::to_string(price)
            .map_err(|_| AppError::internal("settlement_reserve_usage_with_id_in_transaction_1"))?,
        None,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn reserve_usage_with_snapshot_in_transaction(
    tx: &mut Transaction<'_, Any>,
    key: &AuthenticatedKey,
    price: &ModelPrice,
    input_token_ceiling: i64,
    output_token_ceiling: i64,
    now: i64,
    id: Uuid,
    price_snapshot_json: String,
    duty: Option<super::started_duty::ProxyDuty<'_>>,
) -> Result<UsageReservation, AppError> {
    let (reserved_micros, reserved_tokens) = usage_contract_amounts(
        key.policy.enforcement_mode,
        price,
        input_token_ceiling,
        output_token_ceiling,
    )?;
    reserve_usage_contract_with_id_in_transaction(
        tx,
        key,
        ReservationContract {
            price_id: price.id,
            reserved_micros,
            reserved_tokens,
            enforce_tpm: true,
            reserved_units: 0,
            billing_unit: "",
            micros_per_unit: 0,
            price_snapshot_json,
            input_micros_per_million: price.input_micros_per_million,
            output_micros_per_million: price.output_micros_per_million,
            price_tiers: price.tiers.clone(),
            duty,
        },
        now,
        id,
    )
    .await
}

pub(crate) async fn reserve_metered_usage_with_id_in_transaction(
    tx: &mut Transaction<'_, Any>,
    key: &AuthenticatedKey,
    price: &GenerationPrice,
    unit_ceiling: i64,
    now: i64,
    id: Uuid,
) -> Result<MeteredUsageReservation, AppError> {
    if unit_ceiling <= 0 || price.billing_unit.trim().is_empty() || price.micros_per_unit < 0 {
        return Err(AppError::BadRequest(
            "metered request requires a positive unit ceiling and billing unit".into(),
        ));
    }
    let reserved_micros = if key.policy.enforcement_mode.enforces_prepaid_limits() {
        unit_ceiling
            .checked_mul(price.micros_per_unit)
            .ok_or(AppError::LimitExceeded {
                reason: LimitReason::BalanceExhausted,
                retry_after_seconds: None,
            })?
    } else {
        0
    };
    let reservation = reserve_usage_contract_with_id_in_transaction(
        tx,
        key,
        ReservationContract {
            price_id: price.id,
            reserved_micros,
            reserved_tokens: 0,
            enforce_tpm: false,
            reserved_units: unit_ceiling,
            billing_unit: &price.billing_unit,
            micros_per_unit: price.micros_per_unit,
            price_snapshot_json: serde_json::to_string(price).map_err(|_| {
                AppError::internal("settlement_reserve_metered_usage_with_id_in_transaction_1")
            })?,
            input_micros_per_million: 0,
            output_micros_per_million: 0,
            price_tiers: Vec::new(),
            duty: None,
        },
        now,
        id,
    )
    .await?;
    Ok(MeteredUsageReservation {
        reservation,
        unit_ceiling,
        billing_unit: price.billing_unit.clone(),
        micros_per_unit: price.micros_per_unit,
    })
}

struct ReservationContract<'a> {
    duty: Option<super::started_duty::ProxyDuty<'a>>,
    price_id: Uuid,
    reserved_micros: i64,
    reserved_tokens: i64,
    enforce_tpm: bool,
    reserved_units: i64,
    billing_unit: &'a str,
    micros_per_unit: i64,
    price_snapshot_json: String,
    input_micros_per_million: i64,
    output_micros_per_million: i64,
    price_tiers: Vec<ModelPriceTier>,
}

async fn reserve_usage_contract_with_id_in_transaction(
    tx: &mut Transaction<'_, Any>,
    key: &AuthenticatedKey,
    contract: ReservationContract<'_>,
    now: i64,
    id: Uuid,
) -> Result<UsageReservation, AppError> {
    let ReservationContract {
        duty,
        price_id,
        reserved_micros,
        reserved_tokens,
        enforce_tpm,
        reserved_units,
        billing_unit,
        micros_per_unit,
        price_snapshot_json,
        input_micros_per_million,
        output_micros_per_million,
        price_tiers,
    } = contract;
    let window_start = now / 60_000 * 60_000;
    if !key.policy.enforcement_mode.enforces_prepaid_limits() {
        const RESERVE: &str = "INSERT INTO usage_reservations (id, account_id, key_id, price_id, reserved_micros, reserved_tokens, reserved_units, billing_unit, micros_per_unit, rate_window_start, status, created_at, price_snapshot_json, enforcement_mode, tpm_window_applied) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, 'reserved', $11, $12, $13, 0)";
        static WITH_DUTY: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
            format!(
            "WITH started AS (
                INSERT INTO request_started_event_duties(request_id,created_at,tenant_id,key_id,reservation_id,protocol,model,request_object,legacy_marker,event_envelope_json)
                VALUES($14,$11,$15,$3,$1,$16,$17,$18,false,$19)
                ON CONFLICT(request_id) DO NOTHING RETURNING 1
             ) {RESERVE} RETURNING (SELECT COUNT(*) FROM started) AS duties"
        )
        });
        let query = sqlx::query(sqlx::AssertSqlSafe(if duty.is_some() {
            WITH_DUTY.as_str()
        } else {
            RESERVE
        }))
        .bind(id.to_string())
        .bind(key.account_id.to_string())
        .bind(key.key_id.to_string())
        .bind(price_id.to_string())
        .bind(reserved_micros)
        .bind(reserved_tokens)
        .bind(reserved_units)
        .bind(billing_unit)
        .bind(micros_per_unit)
        .bind(window_start)
        .bind(now)
        .bind(&price_snapshot_json)
        .bind(key.policy.enforcement_mode.as_str());
        if let Some(duty) = duty {
            let request = duty.request;
            let row = query
                .bind(request.request_id.to_string())
                .bind(request.tenant_id.to_string())
                .bind(&request.protocol)
                .bind(&request.model)
                .bind(&request.request_object)
                .bind(&duty.envelope)
                .fetch_one(&mut **tx)
                .await?;
            if row.try_get::<i64, _>("duties")? == 0 {
                super::started_duty::insert_envelope(tx, request, now, duty.envelope).await?;
            }
        } else {
            query.execute(&mut **tx).await?;
        }
        return Ok(UsageReservation {
            id,
            account_id: key.account_id,
            key_id: key.key_id,
            enforcement_mode: key.policy.enforcement_mode,
            reserved_micros,
            input_micros_per_million,
            output_micros_per_million,
            price_tiers,
            rate_window_start: window_start,
            reserved_tokens,
        });
    }
    let rpm_limit = key.policy.requests_per_minute.map(i64::from);
    let tpm_limit = key
        .policy
        .tokens_per_minute
        .filter(|_| enforce_tpm)
        .map(|limit| limit as i64);
    if tpm_limit.is_some_and(|limit| reserved_tokens > limit) {
        return Err(AppError::LimitExceeded {
            reason: LimitReason::TpmExhausted,
            retry_after_seconds: Some(retry_after_until(now / 60_000 * 60_000 + 60_000, now)),
        });
    }
    // The common admission path only needs the key lifetime counter and the
    // account balance. PostgreSQL can reserve both and publish the private
    // reservation row in one conditional statement, so there is no no-op key
    // UPDATE or multi-round-trip lock hold between concurrent admissions.
    if tx.as_mut().backend_name() == "PostgreSQL"
        && rpm_limit.is_none()
        && tpm_limit.is_none()
        && key.policy.max_concurrency.is_none()
        && key.policy.daily_budget.is_none()
        && key.policy.weekly_budget.is_none()
    {
        let lifetime_budget_micros = key
            .policy
            .lifetime_budget
            .as_deref()
            .map(|budget| {
                decimal_to_micros(Decimal::from_str_exact(budget).map_err(|_| {
                    AppError::internal("settlement_reserve_usage_contract_with_id_in_transaction_1")
                })?)
            })
            .transpose()?;
        let status = sqlx::query(
            r#"WITH key_updated AS (
                 UPDATE key_budget_state
                 SET reserved_micros = reserved_micros + $1, updated_at = $2
                 WHERE key_id = $3
                   AND (CAST($4 AS BIGINT) IS NULL
                     OR CAST(settled_lifetime_micros AS NUMERIC)
                       + CAST(reserved_micros AS NUMERIC) + $1 <= $4)
                 RETURNING key_id
               ), account_updated AS (
                 UPDATE credit_accounts
                 SET available_micros = available_micros - $1,
                     reserved_micros = reserved_micros + $1,
                     updated_at = $2
                 WHERE id = $6 AND currency = $15 AND available_micros >= $1
                   AND EXISTS (SELECT 1 FROM key_updated)
                 RETURNING id
               ), reservation_inserted AS (
                 INSERT INTO usage_reservations (
                     id, account_id, key_id, price_id, reserved_micros,
                     reserved_tokens, reserved_units, billing_unit, micros_per_unit,
                     rate_window_start, status, created_at, price_snapshot_json,
                     enforcement_mode, tpm_window_applied
                 )
                 SELECT $5, $6, $3, $7, $1, $8, $9, $10, $11, $12,
                        'reserved', $2, $13, $14, 0
                 FROM account_updated
                 RETURNING id
               )
               SELECT
                 (SELECT COUNT(*) FROM key_updated) AS key_updated,
                 (SELECT COUNT(*) FROM account_updated) AS account_updated,
                 (SELECT COUNT(*) FROM reservation_inserted) AS reservation_inserted"#,
        )
        .bind(reserved_micros)
        .bind(now)
        .bind(key.key_id.to_string())
        .bind(lifetime_budget_micros)
        .bind(id.to_string())
        .bind(key.account_id.to_string())
        .bind(price_id.to_string())
        .bind(reserved_tokens)
        .bind(reserved_units)
        .bind(billing_unit)
        .bind(micros_per_unit)
        .bind(window_start)
        .bind(&price_snapshot_json)
        .bind(key.policy.enforcement_mode.as_str())
        .bind(&key.currency)
        .fetch_one(&mut **tx)
        .await?;
        let key_updated: i64 = status.try_get("key_updated")?;
        let account_updated: i64 = status.try_get("account_updated")?;
        let reservation_inserted: i64 = status.try_get("reservation_inserted")?;
        if key_updated == 0 {
            let current = sqlx::query(
                "SELECT settled_lifetime_micros, reserved_micros FROM key_budget_state WHERE key_id = $1",
            )
            .bind(key.key_id.to_string())
            .fetch_optional(&mut **tx)
            .await?
            .ok_or(AppError::NotFound)?;
            let settled: i64 = current.try_get("settled_lifetime_micros")?;
            let active: i64 = current.try_get("reserved_micros")?;
            if lifetime_budget_micros.is_some_and(|budget| {
                i128::from(settled) + i128::from(active) + i128::from(reserved_micros)
                    > i128::from(budget)
            }) {
                return Err(AppError::LimitExceeded {
                    reason: LimitReason::LifetimeBudgetExhausted,
                    retry_after_seconds: None,
                });
            }
            return Err(AppError::internal(
                "settlement_reserve_usage_simple_key_update",
            ));
        }
        if account_updated == 0 {
            return Err(AppError::LimitExceeded {
                reason: LimitReason::BalanceExhausted,
                retry_after_seconds: None,
            });
        }
        if reservation_inserted != 1 {
            return Err(AppError::internal(
                "settlement_reserve_usage_simple_reservation_insert",
            ));
        }
        return Ok(UsageReservation {
            id,
            account_id: key.account_id,
            key_id: key.key_id,
            enforcement_mode: key.policy.enforcement_mode,
            reserved_micros,
            input_micros_per_million,
            output_micros_per_million,
            price_tiers,
            rate_window_start: window_start,
            reserved_tokens,
        });
    }
    let (settled_lifetime_micros, active_reserved) =
        lock_key_budget_state(tx, key.key_id, now).await?;

    let daily_settled = if key.policy.daily_budget.is_some() {
        key_budget_daily_settled(tx, key.key_id, now).await?
    } else {
        0
    };
    let (weekly_settled, week_end, weekly_held) = if key.policy.weekly_budget.is_some() {
        key_budget_weekly_settled(tx, key.key_id, now).await?
    } else {
        (0, None, None)
    };
    // Drain reservations from the closing week before the Worker renews it.
    if week_end.is_some_and(|end| end <= now) {
        return Err(AppError::LimitExceeded {
            reason: LimitReason::WeeklyBudgetExhausted,
            retry_after_seconds: Some(1),
        });
    }
    for (configured_budget, settled, reason, retry_after_seconds) in [
        (
            key.policy.daily_budget.as_deref(),
            daily_settled,
            LimitReason::DailyBudgetExhausted,
            Some(retry_after_until((now / 86_400_000 + 1) * 86_400_000, now)),
        ),
        (
            key.policy.weekly_budget.as_deref(),
            weekly_settled,
            LimitReason::WeeklyBudgetExhausted,
            week_end.map(|end| retry_after_until(end, now)),
        ),
        (
            key.policy.lifetime_budget.as_deref(),
            settled_lifetime_micros,
            LimitReason::LifetimeBudgetExhausted,
            None,
        ),
    ] {
        let Some(configured_budget) = configured_budget else {
            continue;
        };
        let budget_micros =
            decimal_to_micros(Decimal::from_str_exact(configured_budget).map_err(|_| {
                AppError::internal("settlement_reserve_usage_contract_with_id_in_transaction_1")
            })?)?;
        let held = if reason == LimitReason::WeeklyBudgetExhausted {
            weekly_held.unwrap_or(active_reserved)
        } else {
            active_reserved
        };
        if settled.saturating_add(held).saturating_add(reserved_micros) > budget_micros {
            let retry_after_seconds = if reason == LimitReason::WeeklyBudgetExhausted
                && week_end.is_none()
            {
                let cutoff = now.saturating_sub(7 * 86_400_000);
                let oldest: Option<i64> = sqlx::query(
                    "SELECT MIN(settled_at) AS oldest FROM key_budget_usage_events WHERE key_id = $1 AND settled_at >= $2",
                )
                .bind(key.key_id.to_string())
                .bind(cutoff)
                .fetch_one(&mut **tx)
                .await?
                .try_get("oldest")?;
                oldest
                    .map(|settled_at| {
                        retry_after_until(settled_at.saturating_add(7 * 86_400_000), now)
                    })
                    .or(Some(1))
            } else {
                retry_after_seconds
            };
            return Err(AppError::LimitExceeded {
                reason,
                retry_after_seconds,
            });
        }
    }

    if let Some(limit) = key.policy.max_concurrency {
        let active_requests: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM usage_reservations WHERE key_id = $1 AND status = 'reserved'",
        )
        .bind(key.key_id.to_string())
        .fetch_one(&mut **tx)
        .await?;
        if active_requests >= i64::from(limit) {
            return Err(AppError::LimitExceeded {
                reason: LimitReason::ConcurrencyExhausted,
                retry_after_seconds: Some(1),
            });
        }
    }

    let tpm_window_applied = tpm_limit.is_some();
    if rpm_limit.is_some() || tpm_window_applied {
        let window_requests = i64::from(rpm_limit.is_some());
        let window_tokens = if tpm_window_applied {
            reserved_tokens
        } else {
            0
        };
        let rate_result = sqlx::query(
            "INSERT INTO rate_limit_windows (key_id, window_start, requests, tokens) VALUES ($1, $2, $3, $4) ON CONFLICT(key_id, window_start) DO UPDATE SET requests = rate_limit_windows.requests + $3, tokens = rate_limit_windows.tokens + $4 WHERE (CAST($5 AS BIGINT) IS NULL OR rate_limit_windows.requests < $5) AND (CAST($6 AS BIGINT) IS NULL OR rate_limit_windows.tokens + $4 <= $6)",
        )
        .bind(key.key_id.to_string())
        .bind(window_start)
        .bind(window_requests)
        .bind(window_tokens)
        .bind(rpm_limit)
        .bind(tpm_limit)
        .execute(&mut **tx)
        .await?;
        if rate_result.rows_affected() == 0 {
            let requests: i64 = sqlx::query_scalar(
                "SELECT requests FROM rate_limit_windows WHERE key_id = $1 AND window_start = $2",
            )
            .bind(key.key_id.to_string())
            .bind(window_start)
            .fetch_one(&mut **tx)
            .await?;
            let reason = if rpm_limit.is_some_and(|limit| requests >= limit) {
                LimitReason::RpmExhausted
            } else {
                LimitReason::TpmExhausted
            };
            return Err(AppError::LimitExceeded {
                reason,
                retry_after_seconds: Some(retry_after_until(window_start + 60_000, now)),
            });
        }
    }

    if tx.as_mut().backend_name() == "PostgreSQL" {
        // The key row is already locked above. Update both shared counters in
        // one statement while preserving the key -> account lock order.
        let updated = sqlx::query(
            r#"WITH account_updated AS (
                 UPDATE credit_accounts
                 SET available_micros = available_micros - $1,
                     reserved_micros = reserved_micros + $1,
                     updated_at = $2
                 WHERE id = $4 AND currency = $5 AND available_micros >= $1
                 RETURNING id
               )
               UPDATE key_budget_state AS budget
               SET reserved_micros = budget.reserved_micros + $1, updated_at = $2
               FROM account_updated
               WHERE budget.key_id = $3
               RETURNING budget.key_id"#,
        )
        .bind(reserved_micros)
        .bind(now)
        .bind(key.key_id.to_string())
        .bind(key.account_id.to_string())
        .bind(&key.currency)
        .fetch_optional(&mut **tx)
        .await?;
        if updated.is_none() {
            return Err(AppError::LimitExceeded {
                reason: LimitReason::BalanceExhausted,
                retry_after_seconds: None,
            });
        }
    } else {
        let balance_result = sqlx::query(
            "UPDATE credit_accounts SET available_micros = available_micros - $1, reserved_micros = reserved_micros + $2, updated_at = $3 WHERE id = $4 AND currency = $5 AND available_micros >= $6",
        )
        .bind(reserved_micros)
        .bind(reserved_micros)
        .bind(now)
        .bind(key.account_id.to_string())
        .bind(&key.currency)
        .bind(reserved_micros)
        .execute(&mut **tx)
        .await?;
        if balance_result.rows_affected() == 0 {
            return Err(AppError::LimitExceeded {
                reason: LimitReason::BalanceExhausted,
                retry_after_seconds: None,
            });
        }
        sqlx::query(
            "UPDATE key_budget_state SET reserved_micros = reserved_micros + $1, updated_at = $2 WHERE key_id = $3",
        )
        .bind(reserved_micros)
        .bind(now)
        .bind(key.key_id.to_string())
        .execute(&mut **tx)
        .await?;
    }
    sqlx::query(
        "INSERT INTO usage_reservations (id, account_id, key_id, price_id, reserved_micros, reserved_tokens, reserved_units, billing_unit, micros_per_unit, rate_window_start, status, created_at, price_snapshot_json, enforcement_mode, tpm_window_applied) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, 'reserved', $11, $12, $13, $14)",
    )
    .bind(id.to_string())
    .bind(key.account_id.to_string())
    .bind(key.key_id.to_string())
    .bind(price_id.to_string())
    .bind(reserved_micros)
    .bind(reserved_tokens)
    .bind(reserved_units)
    .bind(billing_unit)
    .bind(micros_per_unit)
    .bind(window_start)
    .bind(now)
    .bind(&price_snapshot_json)
    .bind(key.policy.enforcement_mode.as_str())
    .bind(i64::from(tpm_window_applied))
    .execute(&mut **tx)
    .await?;
    Ok(UsageReservation {
        id,
        account_id: key.account_id,
        key_id: key.key_id,
        enforcement_mode: key.policy.enforcement_mode,
        reserved_micros,
        input_micros_per_million,
        output_micros_per_million,
        price_tiers,
        rate_window_start: window_start,
        reserved_tokens,
    })
}

pub(crate) async fn resize_usage_reservation_in_transaction(
    tx: &mut Transaction<'_, Any>,
    key: &AuthenticatedKey,
    price: &ModelPrice,
    reservation: &UsageReservation,
    input_token_ceiling: i64,
    output_token_ceiling: i64,
    now: i64,
) -> Result<UsageReservation, AppError> {
    // A policy edit must not turn an existing prepaid financial hold into an
    // unlimited contract (or retroactively debit an unlimited request).
    let mode = reservation.enforcement_mode;
    let (reserved_micros, reserved_tokens) =
        usage_contract_amounts(mode, price, input_token_ceiling, output_token_ceiling)?;
    // Settlement locks key -> account -> reservation. Never hold this
    // reservation while waiting for its key, or a concurrent settlement can
    // hold the key while waiting for us. Unchanged contracts and unlimited
    // reservations do not mutate the shared budget and need no key lock.
    let budget_state = if mode.enforces_prepaid_limits()
        && (reservation.reserved_micros != reserved_micros
            || reservation.reserved_tokens != reserved_tokens)
    {
        Some(lock_key_budget_state(tx, key.key_id, now).await?)
    } else {
        None
    };
    // Keep the reservation locked through snapshot replacement without
    // creating a throwaway PostgreSQL tuple. SQLite needs the writer lock.
    let lock_sql = if tx.as_mut().backend_name() == "PostgreSQL" {
        "SELECT reserved_micros, reserved_tokens, rate_window_start, enforcement_mode, tpm_window_applied
         FROM usage_reservations
         WHERE id = $1 AND account_id = $2 AND key_id = $3 AND status = 'reserved'
         FOR NO KEY UPDATE"
    } else {
        "UPDATE usage_reservations SET reserved_tokens = reserved_tokens
         WHERE id = $1 AND account_id = $2 AND key_id = $3 AND status = 'reserved'
         RETURNING reserved_micros, reserved_tokens, rate_window_start, enforcement_mode, tpm_window_applied"
    };
    let current = sqlx::query(lock_sql)
        .bind(reservation.id.to_string())
        .bind(reservation.account_id.to_string())
        .bind(reservation.key_id.to_string())
        .fetch_optional(&mut **tx)
        .await?
        .ok_or_else(|| AppError::Conflict("proxy reservation is no longer active".into()))?;
    let old_micros: i64 = current.try_get("reserved_micros")?;
    let old_tokens: i64 = current.try_get("reserved_tokens")?;
    let rate_window_start: i64 = current.try_get("rate_window_start")?;
    let tpm_window_applied = current.try_get::<i64, _>("tpm_window_applied")? != 0;
    if current.try_get::<String, _>("enforcement_mode")? != mode.as_str()
        || key.key_id != reservation.key_id
        || key.account_id != reservation.account_id
        || old_micros != reservation.reserved_micros
        || old_tokens != reservation.reserved_tokens
        || rate_window_start != reservation.rate_window_start
    {
        return Err(AppError::Conflict(
            "proxy reservation changed before candidate switch".into(),
        ));
    }
    if old_micros == reserved_micros && old_tokens == reserved_tokens {
        return replace_reservation_price_in_transaction(tx, reservation, price).await;
    }
    if !mode.enforces_prepaid_limits() {
        let updated = sqlx::query(
            "UPDATE usage_reservations SET reserved_micros = $1, reserved_tokens = $2
             WHERE id = $3 AND account_id = $4 AND key_id = $5 AND status = 'reserved'
               AND reserved_micros = $6 AND reserved_tokens = $7",
        )
        .bind(reserved_micros)
        .bind(reserved_tokens)
        .bind(reservation.id.to_string())
        .bind(reservation.account_id.to_string())
        .bind(reservation.key_id.to_string())
        .bind(old_micros)
        .bind(old_tokens)
        .execute(&mut **tx)
        .await?;
        if updated.rows_affected() != 1 {
            return Err(AppError::Conflict(
                "proxy reservation changed before candidate switch".into(),
            ));
        }
        let mut resized = reservation.clone();
        resized.reserved_micros = reserved_micros;
        resized.reserved_tokens = reserved_tokens;
        return replace_reservation_price_in_transaction(tx, &resized, price).await;
    }
    let tpm_limit = key.policy.tokens_per_minute.map(|limit| limit as i64);
    if tpm_window_applied && tpm_limit.is_some_and(|limit| reserved_tokens > limit) {
        return Err(AppError::LimitExceeded {
            reason: LimitReason::TpmExhausted,
            retry_after_seconds: Some(retry_after_until(rate_window_start + 60_000, now)),
        });
    }
    let (settled_lifetime_micros, active_reserved) = budget_state.ok_or(AppError::internal(
        "settlement_resize_usage_reservation_in_transaction_1",
    ))?;
    let adjusted_active_reserved = active_reserved
        .checked_sub(old_micros)
        .filter(|amount| *amount >= 0)
        .and_then(|amount| amount.checked_add(reserved_micros))
        .ok_or(AppError::internal(
            "settlement_resize_usage_reservation_in_transaction_2",
        ))?;
    let daily_settled = if key.policy.daily_budget.is_some() {
        key_budget_daily_settled(tx, key.key_id, now).await?
    } else {
        0
    };
    let (weekly_settled, week_end, weekly_held) = if key.policy.weekly_budget.is_some() {
        key_budget_weekly_settled(tx, key.key_id, now).await?
    } else {
        (0, None, None)
    };
    for (configured_budget, settled, reason, retry_after_seconds) in [
        (
            key.policy.daily_budget.as_deref(),
            daily_settled,
            LimitReason::DailyBudgetExhausted,
            Some(retry_after_until((now / 86_400_000 + 1) * 86_400_000, now)),
        ),
        (
            key.policy.weekly_budget.as_deref(),
            weekly_settled,
            LimitReason::WeeklyBudgetExhausted,
            Some(week_end.map_or(1, |end| retry_after_until(end, now))),
        ),
        (
            key.policy.lifetime_budget.as_deref(),
            settled_lifetime_micros,
            LimitReason::LifetimeBudgetExhausted,
            None,
        ),
    ] {
        let Some(configured_budget) = configured_budget else {
            continue;
        };
        let budget_micros = decimal_to_micros(
            Decimal::from_str_exact(configured_budget)
                .map_err(|_| AppError::internal("settlement_site_1"))?,
        )?;
        let adjusted = if reason == LimitReason::WeeklyBudgetExhausted {
            weekly_held
                .unwrap_or(active_reserved)
                .checked_sub(old_micros)
                .filter(|held| *held >= 0)
                .and_then(|held| held.checked_add(reserved_micros))
                .ok_or_else(|| AppError::Conflict("invalid weekly resize".into()))?
        } else {
            adjusted_active_reserved
        };
        if settled.saturating_add(adjusted) > budget_micros {
            return Err(AppError::LimitExceeded {
                reason,
                retry_after_seconds,
            });
        }
    }
    if tpm_window_applied {
        let token_delta = reserved_tokens
            .checked_sub(old_tokens)
            .ok_or(AppError::internal(
                "settlement_resize_usage_reservation_in_transaction_3",
            ))?;
        let rate_updated = sqlx::query(
            "UPDATE rate_limit_windows SET tokens = tokens + $1
             WHERE key_id = $2 AND window_start = $3
               AND tokens + $1 >= 0 AND (CAST($4 AS BIGINT) IS NULL OR tokens + $1 <= $4)",
        )
        .bind(token_delta)
        .bind(key.key_id.to_string())
        .bind(rate_window_start)
        .bind(tpm_limit)
        .execute(&mut **tx)
        .await?;
        if rate_updated.rows_affected() != 1 {
            return Err(AppError::LimitExceeded {
                reason: LimitReason::TpmExhausted,
                retry_after_seconds: Some(retry_after_until(rate_window_start + 60_000, now)),
            });
        }
    }
    let micros_delta = reserved_micros
        .checked_sub(old_micros)
        .ok_or(AppError::internal("settlement_site_1"))?;
    let balance_updated = sqlx::query(
        "UPDATE credit_accounts
         SET available_micros = available_micros - $1,
             reserved_micros = reserved_micros + $2, updated_at = $3
         WHERE id = $4 AND currency = $5
           AND available_micros >= $6 AND reserved_micros + $7 >= 0",
    )
    .bind(micros_delta)
    .bind(micros_delta)
    .bind(now)
    .bind(key.account_id.to_string())
    .bind(&key.currency)
    .bind(micros_delta.max(0))
    .bind(micros_delta)
    .execute(&mut **tx)
    .await?;
    if balance_updated.rows_affected() != 1 {
        return Err(AppError::LimitExceeded {
            reason: LimitReason::BalanceExhausted,
            retry_after_seconds: None,
        });
    }
    let budget_updated = sqlx::query(
        "UPDATE key_budget_state SET reserved_micros = reserved_micros + $1, updated_at = $2
         WHERE key_id = $3 AND reserved_micros + $4 >= 0",
    )
    .bind(micros_delta)
    .bind(now)
    .bind(key.key_id.to_string())
    .bind(micros_delta)
    .execute(&mut **tx)
    .await?;
    if budget_updated.rows_affected() != 1 {
        return Err(AppError::internal("settlement_site_2"));
    }
    let reservation_updated = sqlx::query(
        "UPDATE usage_reservations SET reserved_micros = $1, reserved_tokens = $2
         WHERE id = $3 AND account_id = $4 AND key_id = $5 AND status = 'reserved'
           AND reserved_micros = $6 AND reserved_tokens = $7",
    )
    .bind(reserved_micros)
    .bind(reserved_tokens)
    .bind(reservation.id.to_string())
    .bind(reservation.account_id.to_string())
    .bind(reservation.key_id.to_string())
    .bind(old_micros)
    .bind(old_tokens)
    .execute(&mut **tx)
    .await?;
    if reservation_updated.rows_affected() != 1 {
        return Err(AppError::Conflict(
            "proxy reservation changed before candidate switch".into(),
        ));
    }
    let mut resized = reservation.clone();
    resized.reserved_micros = reserved_micros;
    resized.reserved_tokens = reserved_tokens;
    replace_reservation_price_in_transaction(tx, &resized, price).await
}

async fn replace_reservation_price_in_transaction(
    transaction: &mut Transaction<'_, Any>,
    reservation: &UsageReservation,
    price: &ModelPrice,
) -> Result<UsageReservation, AppError> {
    let snapshot = serde_json::to_string(price)
        .map_err(|_| AppError::internal("settlement_replace_reservation_price_in_transaction_1"))?;
    let updated = sqlx::query("UPDATE usage_reservations SET price_id = $1, price_snapshot_json = $2 WHERE id = $3 AND account_id = $4 AND key_id = $5 AND status = 'reserved'")
        .bind(price.id.to_string()).bind(snapshot).bind(reservation.id.to_string())
        .bind(reservation.account_id.to_string()).bind(reservation.key_id.to_string())
        .execute(&mut **transaction).await?;
    if updated.rows_affected() != 1 {
        return Err(AppError::Conflict(
            "proxy reservation changed before price snapshot update".into(),
        ));
    }
    let mut resized = reservation.clone();
    resized.input_micros_per_million = price.input_micros_per_million;
    resized.output_micros_per_million = price.output_micros_per_million;
    resized.price_tiers = price.tiers.clone();
    Ok(resized)
}

pub(crate) async fn settle_token_usage_in_transaction(
    tx: &mut Transaction<'_, Any>,
    reservation: &UsageReservation,
    usage: &TokenUsage,
    now: i64,
) -> Result<i64, AppError> {
    settle_token_usage_with_explicit_charge(tx, reservation, usage, now, None, true).await
}

// The caller must already hold the stats gate before request/financial locks.
pub(super) async fn settle_token_usage_with_stats_gate_held(
    tx: &mut Transaction<'_, Any>,
    reservation: &UsageReservation,
    usage: &TokenUsage,
    now: i64,
) -> Result<i64, AppError> {
    settle_token_usage_with_explicit_charge(tx, reservation, usage, now, None, false).await
}

pub(crate) async fn settle_terminal_usage_in_transaction(
    tx: &mut Transaction<'_, Any>,
    reservation: &UsageReservation,
    usage: &TokenUsage,
    metered: Option<(&MeteredUsageReservation, i64)>,
    now: i64,
) -> Result<i64, AppError> {
    let actual_micros = match metered {
        Some((metered, units)) => {
            if units < 0 || units > metered.unit_ceiling {
                return Err(AppError::BadRequest(
                    "metered request usage exceeds its admitted unit ceiling".into(),
                ));
            }
            Some(
                units
                    .checked_mul(metered.micros_per_unit)
                    .ok_or(AppError::internal(
                        "settlement_settle_terminal_usage_in_transaction_1",
                    ))?,
            )
        }
        None => None,
    };
    settle_token_usage_with_explicit_charge(tx, reservation, usage, now, actual_micros, false).await
}

// The caller must already hold the stats gate before request/financial locks.
pub(super) async fn settle_metered_usage_with_stats_gate_held(
    tx: &mut Transaction<'_, Any>,
    reservation: &MeteredUsageReservation,
    billed_units: i64,
    now: i64,
) -> Result<i64, AppError> {
    if billed_units < 0 || billed_units > reservation.unit_ceiling {
        return Err(AppError::BadRequest(
            "metered request usage exceeds its admitted unit ceiling".into(),
        ));
    }
    let actual_micros = billed_units
        .checked_mul(reservation.micros_per_unit)
        .ok_or(AppError::internal(
            "settlement_settle_metered_usage_in_transaction_1",
        ))?;
    settle_token_usage_with_explicit_charge(
        tx,
        &reservation.reservation,
        &TokenUsage::default(),
        now,
        Some(actual_micros),
        false,
    )
    .await
}

pub(crate) async fn settle_confirmed_image_charge_in_transaction(
    tx: &mut Transaction<'_, Any>,
    reservation: &UsageReservation,
    now: i64,
    confirmed: i64,
) -> Result<i64, AppError> {
    if !(0..=9_007_199_254_740_991).contains(&confirmed) {
        return Err(AppError::BadRequest(
            "confirmed cost must be a nonnegative JavaScript-safe integer".into(),
        ));
    }
    lock_request_stats_writer_in_transaction(tx).await?;
    // Only this evidence-confirmed entry point adds stricter arithmetic guards;
    // retain native charging policy and its existing reservation cap unchanged.
    let (lifetime, _) = lock_key_budget_state(tx, reservation.key_id, now).await?;
    let overflow =
        || AppError::Conflict("confirmed charge would overflow an accounting total".into());
    lifetime.checked_add(confirmed).ok_or_else(overflow)?;
    let daily = key_budget_daily_settled(tx, reservation.key_id, now).await?;
    daily.checked_add(confirmed).ok_or_else(overflow)?;
    let account_id = reservation.account_id.to_string();
    let account = billing::lock_credit_account(tx, &account_id, None)
        .await?
        .ok_or(sqlx::Error::RowNotFound)?;
    billing::account_usage_snapshot(tx, &account_id)
        .await?
        .checked_add(confirmed)
        .ok_or_else(overflow)?;
    if reservation.enforcement_mode.enforces_prepaid_limits() {
        let released = reservation
            .reserved_micros
            .checked_sub(confirmed)
            .ok_or_else(overflow)?
            .max(0);
        let overage = confirmed
            .checked_sub(reservation.reserved_micros)
            .ok_or_else(overflow)?
            .max(0);
        account
            .try_get::<i64, _>("available_micros")?
            .checked_add(released)
            .and_then(|balance| balance.checked_sub(overage))
            .ok_or_else(overflow)?;
    }
    let charged = settle_token_usage_with_explicit_charge(
        tx,
        reservation,
        &TokenUsage::default(),
        now,
        Some(confirmed),
        true,
    )
    .await?;
    if charged != confirmed {
        return Err(AppError::Conflict(
            "confirmed charge exceeds the account's available balance or budget".into(),
        ));
    }
    Ok(charged)
}

async fn settle_token_usage_with_explicit_charge(
    tx: &mut Transaction<'_, Any>,
    reservation: &UsageReservation,
    usage: &TokenUsage,
    now: i64,
    forced_actual_micros: Option<i64>,
    lock_stats_writer: bool,
) -> Result<i64, AppError> {
    validate_token_usage(usage)?;
    let calculated_micros = match forced_actual_micros {
        Some(forced) if forced >= 0 => forced,
        Some(_) => {
            return Err(AppError::internal(
                "settlement_settle_token_usage_with_explicit_charge_1",
            ));
        }
        None => price_token_usage(reservation, usage)?,
    };
    if lock_stats_writer && reservation.enforcement_mode.enforces_prepaid_limits() {
        lock_request_stats_writer_in_transaction(tx).await?;
    }
    if !reservation.enforcement_mode.enforces_prepaid_limits() {
        let claimed = sqlx::query(
            "UPDATE usage_reservations SET actual_micros = $1, status = 'settled', settled_at = $2 WHERE id = $3 AND key_id = $4 AND account_id = $5 AND enforcement_mode = 'metered_unlimited' AND status = 'reserved'
             AND EXISTS (SELECT 1 FROM account_usage_state WHERE account_id = $5)",
        )
        .bind(calculated_micros)
        .bind(now)
        .bind(reservation.id.to_string())
        .bind(reservation.key_id.to_string())
        .bind(reservation.account_id.to_string())
        .execute(&mut **tx)
        .await?;
        if claimed.rows_affected() == 0 {
            let existing = sqlx::query(
                "SELECT status, actual_micros FROM usage_reservations WHERE id = $1 AND key_id = $2 AND account_id = $3 AND enforcement_mode = 'metered_unlimited' AND status IN ('reserved','settled')",
            )
            .bind(reservation.id.to_string())
            .bind(reservation.key_id.to_string())
            .bind(reservation.account_id.to_string())
            .fetch_optional(&mut **tx)
            .await?
            .ok_or(AppError::NotFound)?;
            if existing.try_get::<String, _>("status")? == "reserved" {
                return Err(AppError::Conflict("account usage state is missing".into()));
            }
            return Ok(existing.try_get("actual_micros")?);
        }

        let usage_ledger_entry_id = Uuid::now_v7();
        let idempotency_key = format!("metered-usage:{}", reservation.id);
        let usage_ledger = sqlx::query(
            "INSERT INTO ledger_entries (id, account_id, key_id, kind, amount_micros, currency, source, idempotency_key, created_at) SELECT $1, $2, $3, 'usage', $4, currency, $5, $6, $7 FROM credit_accounts WHERE id = $8 ON CONFLICT DO NOTHING",
        )
        .bind(usage_ledger_entry_id.to_string())
        .bind(reservation.account_id.to_string())
        .bind(reservation.key_id.to_string())
        .bind(-calculated_micros)
        .bind(reservation.id.to_string())
        .bind(&idempotency_key)
        .bind(now)
        .bind(reservation.account_id.to_string())
        .execute(&mut **tx)
        .await?;
        if usage_ledger.rows_affected() != 1 {
            let replay_matches: i64 = sqlx::query(
                "SELECT COUNT(*) AS matching FROM ledger_entries WHERE idempotency_key = $1 AND account_id = $2 AND key_id = $3 AND kind = 'usage' AND amount_micros = $4 AND source = $5",
            )
            .bind(&idempotency_key)
            .bind(reservation.account_id.to_string())
            .bind(reservation.key_id.to_string())
            .bind(-calculated_micros)
            .bind(reservation.id.to_string())
            .fetch_one(&mut **tx)
            .await?
            .try_get("matching")?;
            if replay_matches != 1 {
                return Err(AppError::Conflict(
                    "metered usage ledger ownership mismatch".into(),
                ));
            }
        }
        sqlx::query(
            "INSERT INTO metered_usage_projection_outbox (reservation_id, account_id, key_id, actual_micros, created_at) VALUES ($1, $2, $3, $4, $5) ON CONFLICT(reservation_id) DO NOTHING",
        )
        .bind(reservation.id.to_string())
        .bind(reservation.account_id.to_string())
        .bind(reservation.key_id.to_string())
        .bind(calculated_micros)
        .bind(now)
        .execute(&mut **tx)
        .await?;
        return Ok(calculated_micros);
    }
    let (settled_lifetime_micros, reserved_micros) =
        lock_key_budget_state(tx, reservation.key_id, now).await?;
    let account_id = reservation.account_id.to_string();
    let account = billing::lock_credit_account(tx, &account_id, None)
        .await?
        .ok_or(sqlx::Error::RowNotFound)?;
    let available_micros: i64 = account.try_get("available_micros")?;
    let policy_json: String =
        sqlx::query_scalar("SELECT policy_json FROM key_records WHERE id = $1 AND account_id = $2")
            .bind(reservation.key_id.to_string())
            .bind(&account_id)
            .fetch_one(&mut **tx)
            .await?;
    let policy: KeyPolicy = serde_json::from_str(&policy_json)
        .map_err(|_| AppError::internal("settlement_settle_token_usage_with_explicit_charge_1"))?;
    let mut maximum_charge = available_micros
        .max(0)
        .saturating_add(reservation.reserved_micros);
    let other_active_reserved = reserved_micros
        .saturating_sub(reservation.reserved_micros)
        .max(0);
    let daily_settled = if policy.daily_budget.is_some() {
        key_budget_daily_settled(tx, reservation.key_id, now).await?
    } else {
        0
    };
    let (weekly_settled, _, weekly_held) = if policy.weekly_budget.is_some() {
        key_budget_weekly_settled(tx, reservation.key_id, now).await?
    } else {
        (0, None, None)
    };
    let closed_week: Option<String> = if reservation.reserved_micros > 0
        && weekly_held.is_some_and(|current| current < reserved_micros)
    {
        sqlx::query_scalar(
            "SELECT c.id FROM usage_reservations r
            JOIN subscription_entitlements e ON e.account_id=r.account_id
              AND e.external_subscription_id=r.key_id AND e.provider='weekly-budget'
            JOIN entitlement_cycles c ON c.entitlement_id=e.id AND c.status='expired'
              AND r.created_at>=c.period_start AND r.created_at<c.period_end
            WHERE r.id=$1 AND r.status='reserved' AND r.key_id=$2 AND r.account_id=$3",
        )
        .bind(reservation.id.to_string())
        .bind(reservation.key_id.to_string())
        .bind(&account_id)
        .fetch_optional(&mut **tx)
        .await?
    } else {
        None
    };
    if closed_week.is_some() {
        maximum_charge = reservation.reserved_micros;
    }
    let weekly_other = weekly_held
        .unwrap_or(reserved_micros)
        .saturating_sub(reservation.reserved_micros)
        .max(0);
    for (configured_budget, settled, other_held) in [
        (
            policy.daily_budget.as_deref(),
            daily_settled,
            other_active_reserved,
        ),
        (
            policy
                .weekly_budget
                .as_deref()
                .filter(|_| closed_week.is_none()),
            weekly_settled,
            weekly_other,
        ),
        (
            policy.lifetime_budget.as_deref(),
            settled_lifetime_micros,
            other_active_reserved,
        ),
    ] {
        let Some(configured_budget) = configured_budget else {
            continue;
        };
        let budget_micros = decimal_to_micros(
            Decimal::from_str_exact(configured_budget)
                .map_err(|_| AppError::internal("settlement_site_2"))?,
        )?;
        maximum_charge = maximum_charge.min(
            budget_micros
                .saturating_sub(settled)
                .saturating_sub(other_held)
                .max(0),
        );
    }
    let actual_micros = calculated_micros.min(maximum_charge);
    if actual_micros != calculated_micros {
        tracing::warn!(
            reservation_id = %reservation.id,
            calculated_micros,
            charged_micros = actual_micros,
            uncollected_micros = calculated_micros.saturating_sub(actual_micros),
            reported_input_tokens = usage.input_tokens,
            reported_output_tokens = usage.output_tokens,
            "upstream usage charge capped by account balance or key budget"
        );
    }
    let released = reservation
        .reserved_micros
        .saturating_sub(actual_micros)
        .max(0);
    let overage = actual_micros
        .saturating_sub(reservation.reserved_micros)
        .max(0);
    let claimed = sqlx::query(
        "UPDATE usage_reservations SET actual_micros = $1, status = 'settled', settled_at = $2 WHERE id = $3 AND status = 'reserved' RETURNING tpm_window_applied",
    )
    .bind(actual_micros)
    .bind(now)
    .bind(reservation.id.to_string())
    .fetch_optional(&mut **tx)
    .await?;
    let Some(claimed) = claimed else {
        return sqlx::query(
            "SELECT actual_micros FROM usage_reservations WHERE id = $1 AND status = 'settled'",
        )
        .bind(reservation.id.to_string())
        .fetch_optional(&mut **tx)
        .await?
        .ok_or(AppError::NotFound)?
        .try_get("actual_micros")
        .map_err(AppError::from);
    };
    let budget_state = sqlx::query(
        "UPDATE key_budget_state SET settled_lifetime_micros = settled_lifetime_micros + $1, reserved_micros = reserved_micros - $2, updated_at = $3 WHERE key_id = $4 AND reserved_micros >= $5",
    )
    .bind(actual_micros)
    .bind(reservation.reserved_micros)
    .bind(now)
    .bind(reservation.key_id.to_string())
    .bind(reservation.reserved_micros)
    .execute(&mut **tx)
    .await?;
    if budget_state.rows_affected() != 1 {
        return Err(AppError::internal("settlement_site_3"));
    }
    sqlx::query(
        "INSERT INTO key_budget_daily_rollups (key_id, day_bucket, settled_micros) VALUES ($1, $2, $3) ON CONFLICT(key_id, day_bucket) DO UPDATE SET settled_micros = key_budget_daily_rollups.settled_micros + excluded.settled_micros",
    )
    .bind(reservation.key_id.to_string())
    .bind(now / 86_400_000)
    .bind(actual_micros)
    .execute(&mut **tx)
    .await?;
    sqlx::query(
        "UPDATE credit_accounts SET available_micros = available_micros + $1 - $2, reserved_micros = reserved_micros - $3, updated_at = $4 WHERE id = $5",
    )
    .bind(if closed_week.is_some() { 0 } else { released })
    .bind(overage)
    .bind(reservation.reserved_micros)
    .bind(now)
    .bind(reservation.account_id.to_string())
    .execute(&mut **tx)
    .await?;
    billing::increment_locked_account_usage(
        tx,
        &reservation.account_id.to_string(),
        actual_micros,
        now,
    )
    .await?;
    if claimed.try_get::<i64, _>("tpm_window_applied")? != 0 {
        let actual_tokens = usage.total_tokens();
        sqlx::query(
            "UPDATE rate_limit_windows SET tokens = CASE WHEN tokens - $1 + $2 < 0 THEN 0 ELSE tokens - $3 + $4 END WHERE key_id = $5 AND window_start = $6",
        )
        .bind(reservation.reserved_tokens)
        .bind(actual_tokens)
        .bind(reservation.reserved_tokens)
        .bind(actual_tokens)
        .bind(reservation.key_id.to_string())
        .bind(reservation.rate_window_start)
        .execute(&mut **tx)
        .await?;
    }
    let usage_ledger_entry_id = Uuid::now_v7();
    let usage_ledger = sqlx::query(
        "INSERT INTO ledger_entries (id, account_id, key_id, kind, amount_micros, currency, source, created_at) SELECT $1, $2, $3, 'usage', $4, currency, $5, $6 FROM credit_accounts WHERE id = $7",
    )
    .bind(usage_ledger_entry_id.to_string())
    .bind(reservation.account_id.to_string())
    .bind(reservation.key_id.to_string())
    .bind(-actual_micros)
    .bind(reservation.id.to_string())
    .bind(now)
    .bind(reservation.account_id.to_string())
    .execute(&mut **tx)
    .await?;
    if usage_ledger.rows_affected() != 1 {
        return Err(AppError::internal("settlement_site_4"));
    }
    sqlx::query(
        "INSERT INTO key_budget_usage_events (usage_entry_id, reservation_id, key_id, account_id, amount_micros, settled_at) VALUES ($1, $2, $3, $4, $5, $6)",
    )
    .bind(usage_ledger_entry_id.to_string())
    .bind(reservation.id.to_string())
    .bind(reservation.key_id.to_string())
    .bind(reservation.account_id.to_string())
    .bind(actual_micros)
    .bind(now)
    .execute(&mut **tx)
    .await?;
    if let Some(cycle) = closed_week {
        // The reserved amount remained funded in its original week. Retire
        // only the unused portion, atomically with the unique usage entry.
        let changed = sqlx::query(
            "UPDATE entitlement_cycles
            SET consumed_micros=consumed_micros+$1,funded_micros=funded_micros-$2,updated_at=$3
            WHERE id=$4 AND status='expired' AND funded_micros-consumed_micros >= $5",
        )
        .bind(actual_micros)
        .bind(released)
        .bind(now)
        .bind(&cycle)
        .bind(reservation.reserved_micros)
        .execute(&mut **tx)
        .await?;
        if changed.rows_affected() != 1 {
            return Err(AppError::Conflict(
                "closed week reservation mismatch".into(),
            ));
        }
        if released > 0 {
            sqlx::query("INSERT INTO ledger_entries
                (id,account_id,kind,amount_micros,currency,source,idempotency_key,entitlement_cycle_id,created_at)
                VALUES ($1,$2,'entitlement_adjustment',$3,$4,'weekly-budget',$5,$6,$7)")
                .bind(Uuid::now_v7().to_string()).bind(&account_id).bind(-released)
                .bind(account.try_get::<String,_>("currency")?)
                .bind(format!("weekly-expiry:{}",reservation.id)).bind(&cycle).bind(now)
                .execute(&mut **tx).await?;
        }
        if actual_micros > 0 {
            sqlx::query("INSERT INTO entitlement_usage_allocations
                (id,entitlement_cycle_id,usage_ledger_entry_id,amount_micros,created_at) VALUES ($1,$2,$3,$4,$5)")
                .bind(Uuid::now_v7().to_string()).bind(cycle).bind(usage_ledger_entry_id.to_string())
                .bind(actual_micros).bind(now).execute(&mut **tx).await?;
        }
        return Ok(actual_micros);
    }
    let mut entitlement_usage = actual_micros;
    if entitlement_usage > 0 {
        let cycles = sqlx::query(
            "SELECT c.id, c.funded_micros - c.consumed_micros AS remaining_micros FROM entitlement_cycles c JOIN subscription_entitlements e ON e.id = c.entitlement_id WHERE e.account_id = $1 AND e.status = 'active' AND e.current_cycle_id = c.id AND c.status = 'active' AND c.period_start <= $2 AND (c.period_end > $3 OR e.provider='weekly-budget') AND c.funded_micros > c.consumed_micros ORDER BY c.period_end ASC, c.id ASC",
        )
        .bind(reservation.account_id.to_string())
        .bind(now)
        .bind(now)
        .fetch_all(&mut **tx)
        .await?;
        for cycle in cycles {
            if entitlement_usage == 0 {
                break;
            }
            let cycle_id: String = cycle.try_get("id")?;
            let remaining_micros: i64 = cycle.try_get("remaining_micros")?;
            let allocated = entitlement_usage.min(remaining_micros.max(0));
            if allocated == 0 {
                continue;
            }
            sqlx::query(
                "UPDATE entitlement_cycles SET consumed_micros = consumed_micros + $1, updated_at = $2 WHERE id = $3 AND funded_micros - consumed_micros >= $4",
            )
            .bind(allocated)
            .bind(now)
            .bind(&cycle_id)
            .bind(allocated)
            .execute(&mut **tx)
            .await?;
            sqlx::query(
                "INSERT INTO entitlement_usage_allocations (id, entitlement_cycle_id, usage_ledger_entry_id, amount_micros, created_at) VALUES ($1, $2, $3, $4, $5)",
            )
            .bind(Uuid::now_v7().to_string())
            .bind(cycle_id)
            .bind(usage_ledger_entry_id.to_string())
            .bind(allocated)
            .bind(now)
            .execute(&mut **tx)
            .await?;
            entitlement_usage = entitlement_usage.saturating_sub(allocated);
        }
    }
    Ok(actual_micros)
}

async fn key_budget_daily_settled(
    tx: &mut Transaction<'_, Any>,
    key_id: Uuid,
    now: i64,
) -> Result<i64, AppError> {
    Ok(sqlx::query(
        "SELECT COALESCE((SELECT settled_micros FROM key_budget_daily_rollups WHERE key_id = $1 AND day_bucket = $2), 0) AS amount",
    )
    .bind(key_id.to_string())
    .bind(now / 86_400_000)
    .fetch_one(&mut **tx)
    .await?
    .try_get("amount")?)
}

async fn key_budget_weekly_settled(
    tx: &mut Transaction<'_, Any>,
    key_id: Uuid,
    now: i64,
) -> Result<(i64, Option<i64>, Option<i64>), AppError> {
    let cutoff = now.saturating_sub(7 * 86_400_000);
    let first_full_day = cutoff / 86_400_000 + 1;
    let first_full_day_at = first_full_day.saturating_mul(86_400_000);
    let row = sqlx::query(
        "WITH current_week AS (
            SELECT c.consumed_micros,c.period_end,
                   c.funded_micros-c.consumed_micros-a.available_micros AS held
            FROM subscription_entitlements e
            JOIN credit_accounts a ON a.id=e.account_id
            JOIN entitlement_cycles c ON c.id=e.current_cycle_id
            WHERE e.account_id=(SELECT account_id FROM key_records WHERE id=$1)
            AND e.external_subscription_id=$1 AND e.provider='weekly-budget' AND e.status='active'
         ) SELECT (SELECT period_end FROM current_week) AS period_end,
         (SELECT held FROM current_week) AS held,
         CAST(COALESCE((SELECT consumed_micros FROM current_week),
         COALESCE((SELECT SUM(settled_micros) FROM key_budget_daily_rollups WHERE key_id = $1 AND day_bucket >= $2), 0) + COALESCE((SELECT SUM(amount_micros) FROM key_budget_usage_events WHERE key_id = $3 AND settled_at >= $4 AND settled_at < $5), 0)) AS BIGINT) AS amount",
    )
    .bind(key_id.to_string())
    .bind(first_full_day)
    .bind(key_id.to_string())
    .bind(cutoff)
    .bind(first_full_day_at)
    .fetch_one(&mut **tx)
    .await?;
    let held: Option<i64> = row.try_get("held")?;
    if held.is_some_and(|value| value < 0) {
        return Err(AppError::Conflict("invalid weekly balance".into()));
    }
    Ok((row.try_get("amount")?, row.try_get("period_end")?, held))
}

pub(crate) fn price_token_usage(
    reservation: &UsageReservation,
    usage: &TokenUsage,
) -> Result<i64, AppError> {
    let fallback = ModelPriceTier {
        service_tier: "default".to_owned(),
        input_micros_per_million: reservation.input_micros_per_million,
        cached_input_micros_per_million: reservation.input_micros_per_million,
        cache_write_micros_per_million: reservation.input_micros_per_million,
        output_micros_per_million: reservation.output_micros_per_million,
        source: "legacy-snapshot".to_owned(),
    };
    let requested = usage.service_tier.as_deref().unwrap_or("default");
    let exact = reservation
        .price_tiers
        .iter()
        .find(|tier| tier.service_tier == requested);
    let conservative;
    let tier = if let Some(exact) = exact {
        exact
    } else if reservation.price_tiers.is_empty() {
        &fallback
    } else {
        conservative = ModelPriceTier {
            service_tier: requested.to_owned(),
            input_micros_per_million: reservation
                .price_tiers
                .iter()
                .map(|tier| tier.input_micros_per_million)
                .max()
                .unwrap_or(fallback.input_micros_per_million),
            cached_input_micros_per_million: reservation
                .price_tiers
                .iter()
                .map(|tier| tier.cached_input_micros_per_million)
                .max()
                .unwrap_or(fallback.cached_input_micros_per_million),
            cache_write_micros_per_million: reservation
                .price_tiers
                .iter()
                .map(|tier| tier.cache_write_micros_per_million)
                .max()
                .unwrap_or(fallback.cache_write_micros_per_million),
            output_micros_per_million: reservation
                .price_tiers
                .iter()
                .map(|tier| tier.output_micros_per_million)
                .max()
                .unwrap_or(fallback.output_micros_per_million),
            source: "conservative-snapshot".to_owned(),
        };
        &conservative
    };
    [
        priced_tokens(usage.input_tokens, tier.input_micros_per_million),
        priced_tokens(
            usage.cached_input_tokens,
            tier.cached_input_micros_per_million,
        ),
        priced_tokens(
            usage.cache_write_tokens,
            tier.cache_write_micros_per_million,
        ),
        priced_tokens(usage.output_tokens, tier.output_micros_per_million),
    ]
    .into_iter()
    .try_fold(0_i64, i64::checked_add)
    .ok_or(AppError::internal("settlement_price_token_usage_1"))
}
