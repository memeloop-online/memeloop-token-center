use std::collections::HashSet;

use super::*;

mod cost_only;
mod exact_scope;
pub use exact_scope::{
    FailedRequestCostBackfillExactManifest, FailedRequestCostBackfillExactReport,
    FailedRequestCostBackfillExpectedRequest,
};

pub const FAILED_REQUEST_COST_BACKFILL_MAX_BATCH_SIZE: i64 = 1_000;
pub const FAILED_REQUEST_COST_CORRECTION_VERSION: &str = "failed-request-projection-cost-v2";

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct FailedRequestCostBackfillCursor {
    pub created_at: i64,
    pub request_id: String,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FailedRequestCostBackfillInput {
    pub apply: bool,
    pub batch_size: i64,
    pub from_created_at: i64,
    pub to_created_at: i64,
    pub confirmed_legacy_null_request_ids: Vec<String>,
    pub after: Option<FailedRequestCostBackfillCursor>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct FailedRequestCostBackfillReport {
    pub correction_version: &'static str,
    pub applied: bool,
    pub candidate_rows: u64,
    pub changed_rows: u64,
    pub candidate_cost_micros: i64,
    pub changed_cost_micros: i64,
    pub candidate_corrected_cost_micros: i64,
    pub candidate_cost_delta_micros: i64,
    pub changed_cost_delta_micros: i64,
    pub candidate_cost_reduction_micros: i64,
    pub changed_cost_reduction_micros: i64,
    pub affected_request_daily_dimensions: u64,
    pub affected_usage_daily_dimensions: u64,
    pub affected_usage_analysis_hourly_dimensions: u64,
    pub affected_usage_analysis_daily_dimensions: u64,
    pub affected_session_projections: u64,
    pub request_daily_dimensions_rebuilt: u64,
    pub usage_daily_dimensions_rebuilt: u64,
    pub usage_analysis_hourly_dimensions_rebuilt: u64,
    pub usage_analysis_daily_dimensions_rebuilt: u64,
    pub session_projections_rebuilt: u64,
    pub has_more: bool,
    pub next_cursor: Option<FailedRequestCostBackfillCursor>,
    pub candidates: Vec<FailedRequestCostCorrectionPreview>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct FailedRequestCostCorrectionPreview {
    pub request_id: String,
    pub created_at: i64,
    pub status_code: i64,
    pub error_code: String,
    pub usage_basis: Option<String>,
    pub evidence_kind: String,
    pub original_cost_micros: i64,
    pub corrected_cost_micros: i64,
}

#[derive(Clone, Debug)]
struct Candidate {
    request_id: String,
    tenant_id: String,
    key_id: String,
    created_at: i64,
    model: String,
    protocol: String,
    status_class: String,
    error_code: String,
    upstream_account_id: String,
    model_route_id: String,
    service_tier: String,
    currency: String,
    session_id: String,
    cost_micros: i64,
    request_cost_micros: i64,
    corrected_cost_micros: i64,
    status_code: i64,
    usage_basis: Option<String>,
    evidence_kind: String,
    reservation_id: String,
    reservation_reserved_micros: i64,
    reservation_actual_micros: Option<i64>,
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
struct UsageDailyKey {
    key_id: String,
    day_bucket: i64,
    model: String,
    status_class: String,
    error_code: String,
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
struct RequestDailyKey {
    tenant_id: String,
    key_id: String,
    day_bucket: i64,
    model: String,
    protocol: String,
    status_class: String,
    error_code: String,
    upstream_account_id: String,
    model_route_id: String,
    service_tier: String,
    currency: String,
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
struct AnalysisKey {
    tenant_id: String,
    key_id: String,
    bucket: i64,
    source_kind: String,
    model: String,
    protocol: String,
    status_class: String,
    error_code: String,
    upstream_account_id: String,
    model_route_id: String,
    service_tier: String,
    currency: String,
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
struct SessionKey {
    tenant_id: String,
    key_id: String,
    session_id: String,
}

impl Database {
    /// Correct one explicitly requested, cursor-bounded batch of historical read models.
    ///
    /// Immutable request and settlement rows are eligibility sources only. The transaction writes
    /// request facts and replaces affected aggregate dimensions from facts; it never subtracts a
    /// historical delta or changes a ledger, reservation, account balance, or request ledger row.
    pub async fn backfill_failed_request_costs(
        &self,
        input: FailedRequestCostBackfillInput,
    ) -> Result<FailedRequestCostBackfillReport, AppError> {
        if !(1..=FAILED_REQUEST_COST_BACKFILL_MAX_BATCH_SIZE).contains(&input.batch_size) {
            return Err(AppError::BadRequest(format!(
                "batch size must be between 1 and {FAILED_REQUEST_COST_BACKFILL_MAX_BATCH_SIZE}"
            )));
        }
        if input.from_created_at < 0 || input.to_created_at <= input.from_created_at {
            return Err(AppError::BadRequest(
                "backfill requires a non-negative, non-empty created_at interval".into(),
            ));
        }
        if input.after.as_ref().is_some_and(|cursor| {
            cursor.created_at < input.from_created_at || cursor.created_at >= input.to_created_at
        }) {
            return Err(AppError::BadRequest(
                "backfill cursor falls outside the requested interval".into(),
            ));
        }
        if input.confirmed_legacy_null_request_ids.len()
            > FAILED_REQUEST_COST_BACKFILL_MAX_BATCH_SIZE as usize
            || input
                .confirmed_legacy_null_request_ids
                .iter()
                .any(|request_id| Uuid::parse_str(request_id).is_err())
        {
            return Err(AppError::BadRequest(
                "confirmed legacy NULL request ids must be valid UUIDs and batch bounded".into(),
            ));
        }
        if input
            .after
            .as_ref()
            .is_some_and(|cursor| cursor.request_id.is_empty())
        {
            return Err(AppError::BadRequest(
                "backfill cursor request id must not be empty".into(),
            ));
        }

        if !input.apply {
            let candidates = select_candidates_from_pool(
                &self.pool,
                input.from_created_at,
                input.to_created_at,
                &input.confirmed_legacy_null_request_ids,
                input.after.as_ref(),
                input.batch_size.saturating_add(1),
            )
            .await?;
            let (_, report) = prepare_batch(candidates, input.batch_size, false);
            return Ok(report);
        }

        let mut transaction = self.begin_write_transaction().await?;
        lock_request_stats_projection_rebuild_in_transaction(&mut transaction).await?;
        let candidates = select_candidates(
            &mut transaction,
            self.backend,
            input.from_created_at,
            input.to_created_at,
            &input.confirmed_legacy_null_request_ids,
            input.after.as_ref(),
            input.batch_size.saturating_add(1),
        )
        .await?;
        apply_candidates(
            transaction,
            candidates,
            input.batch_size,
            false,
            false,
            std::future::ready(()),
        )
        .await
    }
}

async fn apply_candidates<BeforeCommit: std::future::Future<Output = ()>>(
    mut transaction: Transaction<'_, Any>,
    candidates: Vec<Candidate>,
    batch_size: i64,
    exact: bool,
    cost_only: bool,
    before_commit: BeforeCommit,
) -> Result<FailedRequestCostBackfillReport, AppError> {
    let (candidates, mut report) = prepare_batch(candidates, batch_size, true);
    if candidates.is_empty() {
        transaction.rollback().await?;
        return Ok(report);
    }

    let applied_at = unix_millis();
    let mut changed = Vec::with_capacity(candidates.len());
    for candidate in candidates {
        let inserted = sqlx::query(
            r#"INSERT INTO request_cost_projection_corrections (
                       correction_version, request_id, request_created_at, evidence_kind,
                       observed_status_code, observed_error_code, observed_usage_basis,
                       reservation_id, reservation_reserved_micros, reservation_actual_micros,
                       original_request_cost_micros, original_fact_cost_micros,
                       corrected_fact_cost_micros, applied_at)
                   VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)
                   ON CONFLICT (correction_version, request_id) DO NOTHING"#,
        )
        .bind(FAILED_REQUEST_COST_CORRECTION_VERSION)
        .bind(&candidate.request_id)
        .bind(candidate.created_at)
        .bind(&candidate.evidence_kind)
        .bind(candidate.status_code)
        .bind(&candidate.error_code)
        .bind(&candidate.usage_basis)
        .bind(&candidate.reservation_id)
        .bind(candidate.reservation_reserved_micros)
        .bind(candidate.reservation_actual_micros)
        .bind(candidate.request_cost_micros)
        .bind(candidate.cost_micros)
        .bind(candidate.corrected_cost_micros)
        .bind(applied_at)
        .execute(&mut *transaction)
        .await?;
        if inserted.rows_affected() == 0 {
            if exact {
                return Err(AppError::Conflict(
                    "exact projection marker changed while correction was being applied".into(),
                ));
            }
            continue;
        }
        let updated = sqlx::query(
                "UPDATE request_stats_facts SET cost_micros = $1 WHERE request_id = $2 AND cost_micros = $3",
            )
            .bind(candidate.corrected_cost_micros)
            .bind(&candidate.request_id)
            .bind(candidate.cost_micros)
            .execute(&mut *transaction)
            .await?;
        if updated.rows_affected() != 1 {
            return Err(AppError::Conflict(
                "historical request cost changed while correction was being applied".into(),
            ));
        }
        report.changed_rows += 1;
        report.changed_cost_micros = report
            .changed_cost_micros
            .saturating_add(candidate.cost_micros);
        report.changed_cost_reduction_micros = report.changed_cost_reduction_micros.saturating_add(
            candidate
                .cost_micros
                .saturating_sub(candidate.corrected_cost_micros),
        );
        report.changed_cost_delta_micros = report.changed_cost_delta_micros.saturating_add(
            candidate
                .corrected_cost_micros
                .saturating_sub(candidate.cost_micros),
        );
        changed.push(candidate);
    }

    if cost_only {
        cost_only::subtract_costs(&mut transaction, &changed).await?;
        before_commit.await;
        transaction.commit().await?;
        return Ok(report);
    }

    let usage_daily_keys = changed
        .iter()
        .map(UsageDailyKey::from)
        .collect::<HashSet<_>>();
    for key in &usage_daily_keys {
        rebuild_usage_daily(&mut transaction, key).await?;
    }
    report.usage_daily_dimensions_rebuilt = usage_daily_keys.len() as u64;

    let request_daily_keys = changed
        .iter()
        .map(RequestDailyKey::from)
        .collect::<HashSet<_>>();
    for key in &request_daily_keys {
        rebuild_request_daily(&mut transaction, key).await?;
    }
    report.request_daily_dimensions_rebuilt = request_daily_keys.len() as u64;

    let hourly_keys = changed
        .iter()
        .map(|candidate| AnalysisKey::from_candidate(candidate, 3_600_000))
        .collect::<HashSet<_>>();
    for key in &hourly_keys {
        rebuild_analysis(
            &mut transaction,
            key,
            "usage_analysis_hourly",
            "hour_bucket",
            3_600_000,
        )
        .await?;
    }
    report.usage_analysis_hourly_dimensions_rebuilt = hourly_keys.len() as u64;

    let daily_keys = changed
        .iter()
        .map(|candidate| AnalysisKey::from_candidate(candidate, 86_400_000))
        .collect::<HashSet<_>>();
    for key in &daily_keys {
        rebuild_analysis(
            &mut transaction,
            key,
            "usage_analysis_daily",
            "day_bucket",
            86_400_000,
        )
        .await?;
    }
    report.usage_analysis_daily_dimensions_rebuilt = daily_keys.len() as u64;

    let session_keys = changed.iter().map(SessionKey::from).collect::<HashSet<_>>();
    for key in &session_keys {
        rebuild_request_session_projection_in_transaction(
            &mut transaction,
            &key.tenant_id,
            &key.key_id,
            &key.session_id,
        )
        .await?;
    }
    report.session_projections_rebuilt = session_keys.len() as u64;

    transaction.commit().await?;
    Ok(report)
}

fn prepare_batch(
    mut candidates: Vec<Candidate>,
    batch_size: i64,
    applied: bool,
) -> (Vec<Candidate>, FailedRequestCostBackfillReport) {
    let has_more = candidates.len() > batch_size as usize;
    if has_more {
        candidates.pop();
    }
    let next_cursor = candidates
        .last()
        .map(|candidate| FailedRequestCostBackfillCursor {
            created_at: candidate.created_at,
            request_id: candidate.request_id.clone(),
        });
    let candidate_cost_micros = candidates
        .iter()
        .fold(0_i64, |total, row| total.saturating_add(row.cost_micros));
    let candidate_corrected_cost_micros = candidates.iter().fold(0_i64, |total, row| {
        total.saturating_add(row.corrected_cost_micros)
    });
    let usage_daily_keys = candidates
        .iter()
        .map(UsageDailyKey::from)
        .collect::<HashSet<_>>();
    let request_daily_keys = candidates
        .iter()
        .map(RequestDailyKey::from)
        .collect::<HashSet<_>>();
    let hourly_keys = candidates
        .iter()
        .map(|candidate| AnalysisKey::from_candidate(candidate, 3_600_000))
        .collect::<HashSet<_>>();
    let daily_keys = candidates
        .iter()
        .map(|candidate| AnalysisKey::from_candidate(candidate, 86_400_000))
        .collect::<HashSet<_>>();
    let session_keys = candidates
        .iter()
        .map(SessionKey::from)
        .collect::<HashSet<_>>();
    let previews = candidates
        .iter()
        .map(|candidate| FailedRequestCostCorrectionPreview {
            request_id: candidate.request_id.clone(),
            created_at: candidate.created_at,
            status_code: candidate.status_code,
            error_code: candidate.error_code.clone(),
            usage_basis: candidate.usage_basis.clone(),
            evidence_kind: candidate.evidence_kind.clone(),
            original_cost_micros: candidate.cost_micros,
            corrected_cost_micros: candidate.corrected_cost_micros,
        })
        .collect();
    let report = FailedRequestCostBackfillReport {
        correction_version: FAILED_REQUEST_COST_CORRECTION_VERSION,
        applied,
        candidate_rows: candidates.len() as u64,
        changed_rows: 0,
        candidate_cost_micros,
        changed_cost_micros: 0,
        candidate_corrected_cost_micros,
        candidate_cost_delta_micros: candidate_corrected_cost_micros
            .saturating_sub(candidate_cost_micros),
        changed_cost_delta_micros: 0,
        candidate_cost_reduction_micros: candidate_cost_micros
            .saturating_sub(candidate_corrected_cost_micros),
        changed_cost_reduction_micros: 0,
        affected_request_daily_dimensions: request_daily_keys.len() as u64,
        affected_usage_daily_dimensions: usage_daily_keys.len() as u64,
        affected_usage_analysis_hourly_dimensions: hourly_keys.len() as u64,
        affected_usage_analysis_daily_dimensions: daily_keys.len() as u64,
        affected_session_projections: session_keys.len() as u64,
        request_daily_dimensions_rebuilt: 0,
        usage_daily_dimensions_rebuilt: 0,
        usage_analysis_hourly_dimensions_rebuilt: 0,
        usage_analysis_daily_dimensions_rebuilt: 0,
        session_projections_rebuilt: 0,
        has_more,
        next_cursor,
        candidates: previews,
    };
    (candidates, report)
}

fn candidate_statement(lock: &str, confirmed_legacy_null: bool) -> String {
    scoped_candidate_statement(lock, confirmed_legacy_null, "")
}

fn scoped_candidate_statement(lock: &str, confirmed_legacy_null: bool, scope: &str) -> String {
    let eligibility = if confirmed_legacy_null {
        r#"r.usage_basis IS NULL AND f.request_id = $7
            AND f.cost_micros <> 0
            AND f.cost_micros = r.cost_micros
            AND u.status = 'settled'
            AND u.actual_micros = r.cost_micros
            AND u.reserved_micros = r.cost_micros
            AND u.reserved_tokens = r.input_tokens + r.output_tokens"#
    } else {
        r#"(r.usage_basis = 'provider_reported'
             AND f.cost_micros <> r.cost_micros
             AND u.status = 'settled'
             AND u.actual_micros = r.cost_micros)
            OR
            (r.usage_basis IN ('not_observed', 'contract_ceiling')
             AND f.cost_micros <> 0
             AND f.cost_micros = r.cost_micros
             AND u.status = 'settled'
             AND u.actual_micros = r.cost_micros
             AND u.reserved_micros = r.cost_micros
             AND u.reserved_tokens = r.input_tokens + r.output_tokens)"#
    };
    format!(
        r#"SELECT f.request_id, f.tenant_id, f.key_id, f.created_at, f.model, f.protocol,
                  f.status_class, f.error_code, f.upstream_account_id, f.model_route_id,
                  f.service_tier, f.currency, f.session_id, f.cost_micros,
                  r.cost_micros AS request_cost_micros, r.status_code, r.usage_basis,
                  r.reservation_id, u.reserved_micros AS reservation_reserved_micros,
                  u.actual_micros AS reservation_actual_micros,
                  CASE WHEN r.usage_basis = 'provider_reported'
                       THEN 'provider_reported'
                       ELSE 'reservation_ceiling_without_usage' END AS evidence_kind,
                  CASE WHEN r.usage_basis = 'provider_reported'
                       THEN r.cost_micros ELSE 0 END AS corrected_cost_micros
             FROM request_stats_facts f
             JOIN request_records r ON r.id = f.request_id AND r.created_at = f.created_at
             JOIN usage_reservations u ON u.id = r.reservation_id
             LEFT JOIN request_cost_projection_corrections correction
               ON correction.correction_version = $5
              AND correction.request_id = f.request_id
            WHERE f.created_at >= $1 AND f.created_at < $2
              AND r.completed_at IS NOT NULL AND r.status_code IS NOT NULL
              AND ((r.status_code < 200 OR r.status_code >= 400)
                   OR COALESCE(r.error_code, '') <> '')
              AND correction.request_id IS NULL
              AND ({eligibility})
              {scope}
              AND (f.created_at > $3 OR (f.created_at = $3 AND f.request_id > $4))
            ORDER BY f.created_at ASC, f.request_id ASC
            LIMIT $6{lock}"#
    )
}

async fn select_candidates_from_pool(
    pool: &AnyPool,
    from_created_at: i64,
    to_created_at: i64,
    confirmed_legacy_null_request_ids: &[String],
    after: Option<&FailedRequestCostBackfillCursor>,
    limit: i64,
) -> Result<Vec<Candidate>, AppError> {
    let rows = sqlx::query(sqlx::AssertSqlSafe(candidate_statement("", false)))
        .bind(from_created_at)
        .bind(to_created_at)
        .bind(
            after
                .map(|cursor| cursor.created_at)
                .unwrap_or(from_created_at.saturating_sub(1)),
        )
        .bind(
            after
                .map(|cursor| cursor.request_id.as_str())
                .unwrap_or_default(),
        )
        .bind(FAILED_REQUEST_COST_CORRECTION_VERSION)
        .bind(limit)
        .fetch_all(pool)
        .await?;
    let mut candidates = candidates_from_rows(rows)?;
    for request_id in confirmed_legacy_null_request_ids {
        let rows = sqlx::query(sqlx::AssertSqlSafe(candidate_statement("", true)))
            .bind(from_created_at)
            .bind(to_created_at)
            .bind(
                after
                    .map(|cursor| cursor.created_at)
                    .unwrap_or(from_created_at.saturating_sub(1)),
            )
            .bind(
                after
                    .map(|cursor| cursor.request_id.as_str())
                    .unwrap_or_default(),
            )
            .bind(FAILED_REQUEST_COST_CORRECTION_VERSION)
            .bind(1_i64)
            .bind(request_id)
            .fetch_all(pool)
            .await?;
        candidates.extend(candidates_from_rows(rows)?);
    }
    sort_deduplicate_and_bound_candidates(&mut candidates, limit);
    Ok(candidates)
}

async fn select_candidates(
    tx: &mut Transaction<'_, Any>,
    backend: DatabaseBackend,
    from_created_at: i64,
    to_created_at: i64,
    confirmed_legacy_null_request_ids: &[String],
    after: Option<&FailedRequestCostBackfillCursor>,
    limit: i64,
) -> Result<Vec<Candidate>, AppError> {
    let lock = match backend {
        DatabaseBackend::PostgreSql => " FOR UPDATE OF f",
        DatabaseBackend::Sqlite => "",
    };
    let rows = sqlx::query(sqlx::AssertSqlSafe(candidate_statement(lock, false)))
        .bind(from_created_at)
        .bind(to_created_at)
        .bind(
            after
                .map(|cursor| cursor.created_at)
                .unwrap_or(from_created_at.saturating_sub(1)),
        )
        .bind(
            after
                .map(|cursor| cursor.request_id.as_str())
                .unwrap_or_default(),
        )
        .bind(FAILED_REQUEST_COST_CORRECTION_VERSION)
        .bind(limit)
        .fetch_all(&mut **tx)
        .await?;
    let mut candidates = candidates_from_rows(rows)?;
    for request_id in confirmed_legacy_null_request_ids {
        let rows = sqlx::query(sqlx::AssertSqlSafe(candidate_statement(lock, true)))
            .bind(from_created_at)
            .bind(to_created_at)
            .bind(
                after
                    .map(|cursor| cursor.created_at)
                    .unwrap_or(from_created_at.saturating_sub(1)),
            )
            .bind(
                after
                    .map(|cursor| cursor.request_id.as_str())
                    .unwrap_or_default(),
            )
            .bind(FAILED_REQUEST_COST_CORRECTION_VERSION)
            .bind(1_i64)
            .bind(request_id)
            .fetch_all(&mut **tx)
            .await?;
        candidates.extend(candidates_from_rows(rows)?);
    }
    sort_deduplicate_and_bound_candidates(&mut candidates, limit);
    Ok(candidates)
}

fn sort_deduplicate_and_bound_candidates(candidates: &mut Vec<Candidate>, limit: i64) {
    candidates.sort_by(|left, right| {
        left.created_at
            .cmp(&right.created_at)
            .then_with(|| left.request_id.cmp(&right.request_id))
    });
    candidates.dedup_by(|left, right| left.request_id == right.request_id);
    candidates.truncate(limit as usize);
}

fn candidates_from_rows(rows: Vec<sqlx::any::AnyRow>) -> Result<Vec<Candidate>, AppError> {
    rows.into_iter()
        .map(|row| {
            Ok(Candidate {
                request_id: row.try_get("request_id")?,
                tenant_id: row.try_get("tenant_id")?,
                key_id: row.try_get("key_id")?,
                created_at: row.try_get("created_at")?,
                model: row.try_get("model")?,
                protocol: row.try_get("protocol")?,
                status_class: row.try_get("status_class")?,
                error_code: row.try_get("error_code")?,
                upstream_account_id: row.try_get("upstream_account_id")?,
                model_route_id: row.try_get("model_route_id")?,
                service_tier: row.try_get("service_tier")?,
                currency: row.try_get("currency")?,
                session_id: row.try_get("session_id")?,
                cost_micros: row.try_get("cost_micros")?,
                request_cost_micros: row.try_get("request_cost_micros")?,
                corrected_cost_micros: row.try_get("corrected_cost_micros")?,
                status_code: row.try_get("status_code")?,
                usage_basis: row.try_get("usage_basis")?,
                evidence_kind: row.try_get("evidence_kind")?,
                reservation_id: row.try_get("reservation_id")?,
                reservation_reserved_micros: row.try_get("reservation_reserved_micros")?,
                reservation_actual_micros: row.try_get("reservation_actual_micros")?,
            })
        })
        .collect()
}

impl From<&Candidate> for UsageDailyKey {
    fn from(candidate: &Candidate) -> Self {
        Self {
            key_id: candidate.key_id.clone(),
            day_bucket: candidate.created_at / 86_400_000,
            model: candidate.model.clone(),
            status_class: candidate.status_class.clone(),
            error_code: candidate.error_code.clone(),
        }
    }
}

impl From<&Candidate> for RequestDailyKey {
    fn from(candidate: &Candidate) -> Self {
        Self {
            tenant_id: candidate.tenant_id.clone(),
            key_id: candidate.key_id.clone(),
            day_bucket: candidate.created_at / 86_400_000,
            model: candidate.model.clone(),
            protocol: candidate.protocol.clone(),
            status_class: candidate.status_class.clone(),
            error_code: candidate.error_code.clone(),
            upstream_account_id: candidate.upstream_account_id.clone(),
            model_route_id: candidate.model_route_id.clone(),
            service_tier: candidate.service_tier.clone(),
            currency: candidate.currency.clone(),
        }
    }
}

impl AnalysisKey {
    fn from_candidate(candidate: &Candidate, divisor: i64) -> Self {
        Self {
            tenant_id: candidate.tenant_id.clone(),
            key_id: candidate.key_id.clone(),
            bucket: candidate.created_at / divisor,
            source_kind: if candidate.protocol == "audio-transcription" {
                "generation".into()
            } else {
                "request".into()
            },
            model: candidate.model.clone(),
            protocol: canonical_protocol(&candidate.protocol).into(),
            status_class: candidate.status_class.clone(),
            error_code: candidate.error_code.clone(),
            upstream_account_id: candidate.upstream_account_id.clone(),
            model_route_id: candidate.model_route_id.clone(),
            service_tier: candidate.service_tier.clone(),
            currency: candidate.currency.clone(),
        }
    }
}

impl From<&Candidate> for SessionKey {
    fn from(candidate: &Candidate) -> Self {
        Self {
            tenant_id: candidate.tenant_id.clone(),
            key_id: candidate.key_id.clone(),
            session_id: candidate.session_id.clone(),
        }
    }
}

fn canonical_protocol(protocol: &str) -> &str {
    if protocol == "anthropic" || protocol.starts_with("anthropic-") {
        "anthropic"
    } else if protocol == "openai-image" {
        "openai-image"
    } else if protocol == "audio-transcription" {
        "audio-transcription"
    } else {
        "openai"
    }
}

fn bucket_time_bounds(bucket: i64, divisor: i64) -> (i64, i64) {
    let bucket = i128::from(bucket);
    let divisor = i128::from(divisor);
    let (start, end) = if bucket > 0 {
        (bucket * divisor, (bucket + 1) * divisor - 1)
    } else if bucket < 0 {
        ((bucket - 1) * divisor + 1, bucket * divisor)
    } else {
        (1 - divisor, divisor - 1)
    };
    let clamp = |value: i128| value.clamp(i128::from(i64::MIN), i128::from(i64::MAX)) as i64;
    (clamp(start), clamp(end))
}

const REBUILD_USAGE_DAILY_SQL: &str = r#"INSERT INTO usage_daily_aggregates (
               key_id, day_bucket, model, status_class, error_code, requests,
               input_tokens, output_tokens, cost_micros)
           SELECT key_id, created_at / 86400000, model, status_class, error_code,
                  COUNT(*),
                  SUM(CASE WHEN protocol = 'audio-transcription' THEN 0 ELSE input_tokens END),
                  SUM(CASE WHEN protocol = 'audio-transcription' THEN 0 ELSE output_tokens END),
                  SUM(cost_micros)
             FROM request_stats_facts
            WHERE key_id = $1 AND created_at BETWEEN $2 AND $6 AND model = $3
              AND status_class = $4 AND error_code = $5
            GROUP BY key_id, created_at / 86400000, model, status_class, error_code
           ON CONFLICT (key_id, day_bucket, model, status_class, error_code) DO UPDATE SET
               requests = excluded.requests,
               input_tokens = excluded.input_tokens,
               output_tokens = excluded.output_tokens,
               cost_micros = excluded.cost_micros"#;

async fn rebuild_usage_daily(
    tx: &mut Transaction<'_, Any>,
    key: &UsageDailyKey,
) -> Result<(), AppError> {
    let (from_created_at, through_created_at) = bucket_time_bounds(key.day_bucket, 86_400_000);
    sqlx::query(REBUILD_USAGE_DAILY_SQL)
        .bind(&key.key_id)
        .bind(from_created_at)
        .bind(&key.model)
        .bind(&key.status_class)
        .bind(&key.error_code)
        .bind(through_created_at)
        .execute(&mut **tx)
        .await?;
    Ok(())
}

async fn rebuild_request_daily(
    tx: &mut Transaction<'_, Any>,
    key: &RequestDailyKey,
) -> Result<(), AppError> {
    let (from_created_at, through_created_at) = bucket_time_bounds(key.day_bucket, 86_400_000);
    sqlx::query(
        r#"INSERT INTO request_daily_aggregates (
               tenant_id, key_id, day_bucket, model, protocol, status_class, error_code,
               upstream_account_id, model_route_id, service_tier, currency, requests,
               input_tokens, output_tokens, cached_input_tokens, cache_write_tokens,
               cache_known_read_tokens, cache_known_input_tokens, cache_eligible_requests, cache_unknown_requests, cache_reported_read_tokens, cache_reported_requests,
               duration_count, duration_sum_ms, cost_micros)
           SELECT tenant_id, key_id, created_at / 86400000, model, protocol, status_class,
                  error_code, upstream_account_id, model_route_id, service_tier, currency,
                  COUNT(*),
                  SUM(CASE WHEN protocol = 'audio-transcription' THEN 0 ELSE input_tokens END),
                  SUM(CASE WHEN protocol = 'audio-transcription' THEN 0 ELSE output_tokens END),
                  SUM(cached_input_tokens), SUM(cache_write_tokens),
                  SUM(CASE WHEN cache_known_read_tokens IS NOT NULL AND cache_known_input_tokens IS NOT NULL THEN cache_known_read_tokens ELSE 0 END), SUM(CASE WHEN cache_known_read_tokens IS NOT NULL AND cache_known_input_tokens IS NOT NULL THEN cache_known_input_tokens ELSE 0 END),
                  SUM(CASE WHEN cache_known_read_tokens IS NOT NULL AND cache_known_input_tokens IS NOT NULL THEN 1 ELSE 0 END),
                  SUM(CASE WHEN cache_known_read_tokens IS NOT NULL AND cache_known_input_tokens IS NOT NULL THEN 0 ELSE 1 END), SUM(COALESCE(cache_known_read_tokens, 0)), SUM(CASE WHEN cache_known_read_tokens IS NOT NULL THEN 1 ELSE 0 END), COUNT(*),
                  SUM(duration_ms), SUM(cost_micros)
             FROM request_stats_facts
            WHERE tenant_id = $1 AND key_id = $2 AND created_at BETWEEN $3 AND $12
              AND model = $4 AND protocol = $5 AND status_class = $6 AND error_code = $7
              AND upstream_account_id = $8 AND model_route_id = $9 AND service_tier = $10
              AND currency = $11
            GROUP BY tenant_id, key_id, created_at / 86400000, model, protocol,
                     status_class, error_code, upstream_account_id, model_route_id,
                     service_tier, currency
           ON CONFLICT (tenant_id, key_id, day_bucket, model, protocol, status_class,
                        error_code, upstream_account_id, model_route_id, service_tier, currency)
           DO UPDATE SET requests = excluded.requests,
               input_tokens = excluded.input_tokens,
               output_tokens = excluded.output_tokens,
               cached_input_tokens = excluded.cached_input_tokens,
               cache_write_tokens = excluded.cache_write_tokens,
               cache_known_read_tokens = excluded.cache_known_read_tokens,
               cache_known_input_tokens = excluded.cache_known_input_tokens,
               cache_eligible_requests = excluded.cache_eligible_requests,
               cache_unknown_requests = excluded.cache_unknown_requests,
               cache_reported_read_tokens = excluded.cache_reported_read_tokens,
               cache_reported_requests = excluded.cache_reported_requests,
               duration_count = excluded.duration_count,
               duration_sum_ms = excluded.duration_sum_ms,
               cost_micros = excluded.cost_micros"#,
    )
    .bind(&key.tenant_id)
    .bind(&key.key_id)
    .bind(from_created_at)
    .bind(&key.model)
    .bind(&key.protocol)
    .bind(&key.status_class)
    .bind(&key.error_code)
    .bind(&key.upstream_account_id)
    .bind(&key.model_route_id)
    .bind(&key.service_tier)
    .bind(&key.currency)
    .bind(through_created_at)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

async fn rebuild_analysis(
    tx: &mut Transaction<'_, Any>,
    key: &AnalysisKey,
    table: &str,
    bucket_column: &str,
    divisor: i64,
) -> Result<(), AppError> {
    let (from_created_at, through_created_at) = bucket_time_bounds(key.bucket, divisor);
    let statement = format!(
        r#"INSERT INTO {table} (
               tenant_id, key_id, {bucket_column}, source_kind, model, protocol, status_class,
               error_code, upstream_account_id, model_route_id, service_tier, currency, requests,
               input_tokens, output_tokens, cached_input_tokens, cache_write_tokens,
               generation_units, duration_count, duration_sum_ms, duration_bucket_0,
               duration_bucket_1, duration_bucket_2, duration_bucket_3, duration_bucket_4,
               duration_bucket_5, duration_bucket_6, duration_bucket_7, duration_bucket_8,
               duration_bucket_9, duration_bucket_10, duration_bucket_11, cost_micros)
           SELECT tenant_id, key_id, created_at / {divisor},
                  CASE WHEN protocol = 'audio-transcription' THEN 'generation' ELSE 'request' END,
                  model,
                  CASE WHEN protocol = 'anthropic' OR protocol LIKE 'anthropic-%' THEN 'anthropic'
                       WHEN protocol = 'openai-image' THEN 'openai-image'
                       WHEN protocol = 'audio-transcription' THEN 'audio-transcription'
                       ELSE 'openai' END,
                  status_class, error_code, upstream_account_id, model_route_id,
                  service_tier, currency, COUNT(*),
                  SUM(CASE WHEN input_tokens >= cached_input_tokens + cache_write_tokens
                           THEN input_tokens - cached_input_tokens - cache_write_tokens ELSE 0 END),
                  SUM(output_tokens), SUM(cached_input_tokens), SUM(cache_write_tokens),
                  SUM(generation_units), COUNT(*), SUM(duration_ms),
                  SUM(CASE WHEN duration_ms <= 10 THEN 1 ELSE 0 END),
                  SUM(CASE WHEN duration_ms > 10 AND duration_ms <= 50 THEN 1 ELSE 0 END),
                  SUM(CASE WHEN duration_ms > 50 AND duration_ms <= 100 THEN 1 ELSE 0 END),
                  SUM(CASE WHEN duration_ms > 100 AND duration_ms <= 250 THEN 1 ELSE 0 END),
                  SUM(CASE WHEN duration_ms > 250 AND duration_ms <= 500 THEN 1 ELSE 0 END),
                  SUM(CASE WHEN duration_ms > 500 AND duration_ms <= 1000 THEN 1 ELSE 0 END),
                  SUM(CASE WHEN duration_ms > 1000 AND duration_ms <= 2500 THEN 1 ELSE 0 END),
                  SUM(CASE WHEN duration_ms > 2500 AND duration_ms <= 5000 THEN 1 ELSE 0 END),
                  SUM(CASE WHEN duration_ms > 5000 AND duration_ms <= 10000 THEN 1 ELSE 0 END),
                  SUM(CASE WHEN duration_ms > 10000 AND duration_ms <= 30000 THEN 1 ELSE 0 END),
                  SUM(CASE WHEN duration_ms > 30000 AND duration_ms <= 60000 THEN 1 ELSE 0 END),
                  SUM(CASE WHEN duration_ms > 60000 THEN 1 ELSE 0 END),
                  SUM(cost_micros)
             FROM request_stats_facts
            WHERE tenant_id = $1 AND key_id = $2 AND created_at BETWEEN $3 AND $13
              AND (CASE WHEN protocol = 'audio-transcription' THEN 'generation' ELSE 'request' END) = $4
              AND model = $5
              AND (CASE WHEN protocol = 'anthropic' OR protocol LIKE 'anthropic-%' THEN 'anthropic'
                        WHEN protocol = 'openai-image' THEN 'openai-image'
                        WHEN protocol = 'audio-transcription' THEN 'audio-transcription'
                        ELSE 'openai' END) = $6
              AND status_class = $7 AND error_code = $8 AND upstream_account_id = $9
              AND model_route_id = $10 AND service_tier = $11 AND currency = $12
            GROUP BY tenant_id, key_id, created_at / {divisor},
                     CASE WHEN protocol = 'audio-transcription' THEN 'generation' ELSE 'request' END,
                     model,
                     CASE WHEN protocol = 'anthropic' OR protocol LIKE 'anthropic-%' THEN 'anthropic'
                          WHEN protocol = 'openai-image' THEN 'openai-image'
                          WHEN protocol = 'audio-transcription' THEN 'audio-transcription'
                          ELSE 'openai' END,
                     status_class, error_code, upstream_account_id, model_route_id,
                     service_tier, currency
           ON CONFLICT (tenant_id, key_id, {bucket_column}, source_kind, model, protocol,
                        status_class, error_code, upstream_account_id, model_route_id,
                        service_tier, currency)
           DO UPDATE SET requests = excluded.requests,
               input_tokens = excluded.input_tokens,
               output_tokens = excluded.output_tokens,
               cached_input_tokens = excluded.cached_input_tokens,
               cache_write_tokens = excluded.cache_write_tokens,
               generation_units = excluded.generation_units,
               duration_count = excluded.duration_count,
               duration_sum_ms = excluded.duration_sum_ms,
               duration_bucket_0 = excluded.duration_bucket_0,
               duration_bucket_1 = excluded.duration_bucket_1,
               duration_bucket_2 = excluded.duration_bucket_2,
               duration_bucket_3 = excluded.duration_bucket_3,
               duration_bucket_4 = excluded.duration_bucket_4,
               duration_bucket_5 = excluded.duration_bucket_5,
               duration_bucket_6 = excluded.duration_bucket_6,
               duration_bucket_7 = excluded.duration_bucket_7,
               duration_bucket_8 = excluded.duration_bucket_8,
               duration_bucket_9 = excluded.duration_bucket_9,
               duration_bucket_10 = excluded.duration_bucket_10,
               duration_bucket_11 = excluded.duration_bucket_11,
               cost_micros = excluded.cost_micros"#
    );
    sqlx::query(sqlx::AssertSqlSafe(statement))
        .bind(&key.tenant_id)
        .bind(&key.key_id)
        .bind(from_created_at)
        .bind(&key.source_kind)
        .bind(&key.model)
        .bind(&key.protocol)
        .bind(&key.status_class)
        .bind(&key.error_code)
        .bind(&key.upstream_account_id)
        .bind(&key.model_route_id)
        .bind(&key.service_tier)
        .bind(&key.currency)
        .bind(through_created_at)
        .execute(&mut **tx)
        .await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    mod cost_only_concurrency;

    use rust_decimal::Decimal;
    use url::Url;

    use super::*;
    use crate::model::{KeyPolicy, RequestUsageBasis};

    struct Fixture {
        _directory: Option<tempfile::TempDir>,
        database: Database,
        account_id: Uuid,
        key: AuthenticatedKey,
        model: String,
        price: ModelPrice,
    }

    #[test]
    fn bucket_bounds_preserve_truncated_division_at_signed_time_limits() {
        for divisor in [3_600_000, 86_400_000] {
            assert_eq!(bucket_time_bounds(0, divisor), (1 - divisor, divisor - 1));
            assert_eq!(bucket_time_bounds(1, divisor), (divisor, 2 * divisor - 1));
            assert_eq!(bucket_time_bounds(-1, divisor), (1 - 2 * divisor, -divisor));
            for created_at in [
                i64::MIN,
                i64::MIN + 1,
                -2 * divisor - 1,
                -2 * divisor,
                -divisor - 1,
                -divisor,
                -divisor + 1,
                -1,
                0,
                1,
                divisor - 1,
                divisor,
                divisor + 1,
                2 * divisor - 1,
                2 * divisor,
                i64::MAX - 1,
                i64::MAX,
            ] {
                let bucket = created_at / divisor;
                let (start, end) = bucket_time_bounds(bucket, divisor);
                assert!((start..=end).contains(&created_at));
                assert_eq!(start / divisor, bucket);
                assert_eq!(end / divisor, bucket);
                if let Some(previous) = start.checked_sub(1) {
                    assert_ne!(previous / divisor, bucket);
                }
                if let Some(next) = end.checked_add(1) {
                    assert_ne!(next / divisor, bucket);
                }
            }
        }
    }

    async fn exercise_usage_daily_index_plan(fixture: &Fixture) {
        let mut transaction = fixture.database.begin_write_transaction().await.unwrap();
        let explain = match fixture.database.backend {
            DatabaseBackend::Sqlite => "EXPLAIN QUERY PLAN",
            DatabaseBackend::PostgreSql => {
                sqlx::query("SET LOCAL enable_seqscan = off")
                    .execute(&mut *transaction)
                    .await
                    .unwrap();
                "EXPLAIN (COSTS OFF)"
            }
        };
        let (start, end) = bucket_time_bounds(20_714, 86_400_000);
        let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
            "{explain} {REBUILD_USAGE_DAILY_SQL}"
        )))
        .bind(fixture.key.key_id.to_string())
        .bind(start)
        .bind(&fixture.model)
        .bind("failure")
        .bind("bucket-boundary")
        .bind(end)
        .fetch_all(&mut *transaction)
        .await
        .unwrap();
        let plan = rows
            .iter()
            .map(|row| {
                row.try_get::<String, _>(match fixture.database.backend {
                    DatabaseBackend::Sqlite => "detail",
                    DatabaseBackend::PostgreSql => "QUERY PLAN",
                })
                .unwrap()
            })
            .collect::<Vec<_>>();
        assert!(
            plan.iter().any(|line| {
                line.contains("request_stats_facts_key_created_idx")
                    || (matches!(fixture.database.backend, DatabaseBackend::PostgreSql)
                        && line.contains("request_stats_facts_created_idx"))
            }),
            "{plan:?}"
        );
        let bounded = match fixture.database.backend {
            DatabaseBackend::Sqlite => plan
                .iter()
                .any(|line| line.contains("key_id=? AND created_at>? AND created_at<?")),
            DatabaseBackend::PostgreSql => plan.iter().any(|line| {
                line.contains("Index Cond:")
                    && line.contains("key_id =")
                    && line.contains("created_at >=")
                    && line.contains("created_at <=")
            }),
        };
        assert!(bounded, "{plan:?}");
        transaction.rollback().await.unwrap();
    }

    async fn exercise_bucket_rebuild_boundaries(fixture: &Fixture) {
        let mut timestamps = std::collections::BTreeSet::from([i64::MIN, -1, 0, 1, i64::MAX]);
        for divisor in [3_600_000, 86_400_000] {
            for bucket in [
                -2,
                -1,
                0,
                1,
                2,
                20_714,
                i64::MIN / divisor,
                i64::MAX / divisor,
            ] {
                let (start, end) = bucket_time_bounds(bucket, divisor);
                timestamps.extend([start, end]);
                timestamps.extend(start.checked_sub(1));
                timestamps.extend(end.checked_add(1));
            }
        }
        for (index, created_at) in timestamps.iter().enumerate() {
            sqlx::query(
                "INSERT INTO request_stats_facts (
                    request_id, tenant_id, key_id, created_at, model, protocol, status_class,
                    error_code, upstream_account_id, model_route_id, duration_ms,
                    input_tokens, output_tokens, currency, cost_micros)
                 VALUES ($1, $2, $3, $4, $5, 'openai', 'failure', 'bucket-boundary', '', '',
                         25, 10, 10, 'USD', $6)",
            )
            .bind(Uuid::now_v7().to_string())
            .bind(fixture.key.tenant_id.to_string())
            .bind(fixture.key.key_id.to_string())
            .bind(*created_at)
            .bind(&fixture.model)
            .bind(index as i64 + 1)
            .execute(&fixture.database.pool)
            .await
            .unwrap();
        }
        let mut transaction = fixture.database.begin_write_transaction().await.unwrap();
        for (divisor, table, bucket_column) in [
            (3_600_000, "usage_analysis_hourly", "hour_bucket"),
            (86_400_000, "usage_analysis_daily", "day_bucket"),
        ] {
            let buckets = timestamps
                .iter()
                .map(|created_at| created_at / divisor)
                .collect::<std::collections::BTreeSet<_>>();
            for bucket in buckets {
                let expected: (i64, i64) = sqlx::query_as(sqlx::AssertSqlSafe(format!(
                    "SELECT COUNT(*), CAST(SUM(cost_micros) AS BIGINT) FROM request_stats_facts
                     WHERE key_id = $1 AND created_at / {divisor} = $2
                       AND error_code = 'bucket-boundary'"
                )))
                .bind(fixture.key.key_id.to_string())
                .bind(bucket)
                .fetch_one(&mut *transaction)
                .await
                .unwrap();
                let analysis_key = AnalysisKey {
                    tenant_id: fixture.key.tenant_id.to_string(),
                    key_id: fixture.key.key_id.to_string(),
                    bucket,
                    source_kind: "request".into(),
                    model: fixture.model.clone(),
                    protocol: "openai".into(),
                    status_class: "failure".into(),
                    error_code: "bucket-boundary".into(),
                    upstream_account_id: String::new(),
                    model_route_id: String::new(),
                    service_tier: "default".into(),
                    currency: "USD".into(),
                };
                rebuild_analysis(
                    &mut transaction,
                    &analysis_key,
                    table,
                    bucket_column,
                    divisor,
                )
                .await
                .unwrap();
                let mut targets = vec![(table, bucket_column)];
                if divisor == 86_400_000 {
                    let usage_key = UsageDailyKey {
                        key_id: analysis_key.key_id.clone(),
                        day_bucket: bucket,
                        model: analysis_key.model.clone(),
                        status_class: analysis_key.status_class.clone(),
                        error_code: analysis_key.error_code.clone(),
                    };
                    let request_key = RequestDailyKey {
                        tenant_id: analysis_key.tenant_id.clone(),
                        key_id: analysis_key.key_id.clone(),
                        day_bucket: bucket,
                        model: analysis_key.model.clone(),
                        protocol: analysis_key.protocol.clone(),
                        status_class: analysis_key.status_class.clone(),
                        error_code: analysis_key.error_code.clone(),
                        upstream_account_id: analysis_key.upstream_account_id.clone(),
                        model_route_id: analysis_key.model_route_id.clone(),
                        service_tier: analysis_key.service_tier.clone(),
                        currency: analysis_key.currency.clone(),
                    };
                    rebuild_usage_daily(&mut transaction, &usage_key)
                        .await
                        .unwrap();
                    rebuild_request_daily(&mut transaction, &request_key)
                        .await
                        .unwrap();
                    targets.extend([
                        ("usage_daily_aggregates", "day_bucket"),
                        ("request_daily_aggregates", "day_bucket"),
                    ]);
                }
                for (target, target_bucket) in targets {
                    let actual: (i64, i64) = sqlx::query_as(sqlx::AssertSqlSafe(format!(
                        "SELECT requests, cost_micros FROM {target}
                         WHERE key_id = $1 AND {target_bucket} = $2
                           AND error_code = 'bucket-boundary'"
                    )))
                    .bind(&analysis_key.key_id)
                    .bind(bucket)
                    .fetch_one(&mut *transaction)
                    .await
                    .unwrap();
                    assert_eq!(actual, expected, "{target} bucket {bucket}");
                }
            }
        }
        transaction.rollback().await.unwrap();
    }

    async fn fixture(database_url: &str, directory: Option<tempfile::TempDir>) -> Fixture {
        let database = Database::connect(database_url).await.unwrap();
        database.migrate().await.unwrap();
        let unique = Uuid::now_v7();
        let pepper = b"failed cost backfill test pepper longer than thirty-two bytes";
        let issued = database
            .create_key(
                CreateKeyInput {
                    tenant_external_id: format!("failed-cost-backfill-{unique}"),
                    principal_external_id: "member".into(),
                    alias: format!("failed-cost-backfill-{unique}"),
                    currency: "USD".into(),
                    policy: KeyPolicy::default(),
                    initial_balance: Decimal::from(100),
                    idempotency_key: None,
                },
                pepper,
            )
            .await
            .unwrap();
        let key = database
            .authenticate_key(&issued.key, pepper)
            .await
            .unwrap();
        let model = format!("failed-cost-backfill-{unique}");
        let price = database
            .upsert_model_price(&model, "USD", Decimal::ONE, Decimal::ONE)
            .await
            .unwrap();
        Fixture {
            _directory: directory,
            database,
            account_id: issued.account_id,
            key,
            model,
            price,
        }
    }

    async fn seed_historical_case(
        fixture: &Fixture,
        status_code: i64,
        error_code: Option<&str>,
        historical_usage_basis: Option<RequestUsageBasis>,
    ) -> (Uuid, i64) {
        let request_id = Uuid::now_v7();
        let reservation = fixture
            .database
            .start_proxy_request(StartProxyRequest {
                request_id,
                key: &fixture.key,
                price: &fixture.price,
                input_token_ceiling: 10,
                output_token_ceiling: 10,
                protocol: "openai",
                model: &fixture.model,
                request_object: "gap://failed-cost-backfill/request",
                upstream_account_id: None,
                model_route_id: None,
            })
            .await
            .unwrap();
        let response_object = format!("gap://failed-cost-backfill/{request_id}/response");
        let result = fixture
            .database
            .finish_proxy_request(FinishProxyRequest {
                terminal_cause: None,
                usage_basis: Some(RequestUsageBasis::ProviderReported),
                first_output_ms: None,
                generation_duration_ms: None,
                request_id,
                tenant_id: fixture.key.tenant_id,
                reservation: &reservation,
                input_token_ceiling: 10,
                output_token_ceiling: 10,
                requested_service_tier: None,
                status_code,
                duration_ms: 25,
                usage: TokenUsage {
                    input_tokens: 10,
                    output_tokens: 10,
                    ..TokenUsage::default()
                },
                error_code,
                response_object: &response_object,
                routing_session_id: None,
                routing_terminal_observed_at: None,
                conversation: None,
            })
            .await
            .unwrap();
        let cost_micros = match result {
            FinishProxyRequestResult::Finished { cost_micros, .. }
            | FinishProxyRequestResult::AlreadyFinished { cost_micros, .. } => cost_micros,
        };
        assert!(cost_micros > 0);
        sqlx::query("UPDATE request_records SET usage_basis = $1 WHERE id = $2")
            .bind(historical_usage_basis.map(RequestUsageBasis::as_str))
            .bind(request_id.to_string())
            .execute(&fixture.database.pool)
            .await
            .unwrap();
        (request_id, cost_micros)
    }

    async fn immutable_snapshot(
        fixture: &Fixture,
    ) -> (Vec<(String, i64, Option<String>)>, i64, i64, i64, i64) {
        let rows = sqlx::query(
            "SELECT id, cost_micros, usage_basis FROM request_records WHERE key_id = $1 ORDER BY id",
        )
        .bind(fixture.key.key_id.to_string())
        .fetch_all(&fixture.database.pool)
        .await
        .unwrap();
        let requests = rows
            .into_iter()
            .map(|row| {
                (
                    row.try_get("id").unwrap(),
                    row.try_get("cost_micros").unwrap(),
                    row.try_get("usage_basis").unwrap(),
                )
            })
            .collect();
        let account = sqlx::query(
            "SELECT available_micros, reserved_micros FROM credit_accounts WHERE id = $1",
        )
        .bind(fixture.account_id.to_string())
        .fetch_one(&fixture.database.pool)
        .await
        .unwrap();
        let ledger_count: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM ledger_entries WHERE account_id = $1")
                .bind(fixture.account_id.to_string())
                .fetch_one(&fixture.database.pool)
                .await
                .unwrap();
        let reservation_cost: i64 = sqlx::query_scalar(
            "SELECT CAST(COALESCE(SUM(actual_micros), 0) AS BIGINT) FROM usage_reservations WHERE key_id = $1",
        )
        .bind(fixture.key.key_id.to_string())
        .fetch_one(&fixture.database.pool)
        .await
        .unwrap();
        (
            requests,
            account.try_get("available_micros").unwrap(),
            account.try_get("reserved_micros").unwrap(),
            ledger_count,
            reservation_cost,
        )
    }

    async fn aggregate_costs(fixture: &Fixture) -> Vec<i64> {
        let mut costs = Vec::new();
        for table in [
            "usage_daily_aggregates",
            "request_daily_aggregates",
            "usage_analysis_hourly",
            "usage_analysis_daily",
            "session_usage_totals",
            "session_usage_hourly",
            "session_usage_daily",
        ] {
            let statement = format!(
                "SELECT CAST(COALESCE(SUM(cost_micros), 0) AS BIGINT) FROM {table} WHERE key_id = $1"
            );
            costs.push(
                sqlx::query_scalar(sqlx::AssertSqlSafe(statement))
                    .bind(fixture.key.key_id.to_string())
                    .fetch_one(&fixture.database.pool)
                    .await
                    .unwrap(),
            );
        }
        costs
    }

    async fn exercise_backfill(fixture: &Fixture) {
        let mut corrected = Vec::new();
        for (status, error, usage_basis) in [
            (499, None, Some(RequestUsageBasis::NotObserved)),
            (503, None, Some(RequestUsageBasis::ContractCeiling)),
        ] {
            corrected.push(seed_historical_case(fixture, status, error, usage_basis).await);
        }
        let legacy_null =
            seed_historical_case(fixture, 200, Some("upstream_incomplete_response"), None).await;
        corrected.push(legacy_null);
        let confirmed_legacy_null_request_ids = vec![legacy_null.0.to_string()];
        let provider_estimated = seed_historical_case(
            fixture,
            502,
            None,
            Some(RequestUsageBasis::ProviderEstimated),
        )
        .await;
        let provider_reported = seed_historical_case(
            fixture,
            503,
            None,
            Some(RequestUsageBasis::ProviderReported),
        )
        .await;
        let success =
            seed_historical_case(fixture, 200, None, Some(RequestUsageBasis::NotObserved)).await;

        let immutable_before = immutable_snapshot(fixture).await;
        let aggregates_before = aggregate_costs(fixture).await;
        let unconfirmed = fixture
            .database
            .backfill_failed_request_costs(FailedRequestCostBackfillInput {
                apply: false,
                batch_size: 100,
                from_created_at: 0,
                to_created_at: i64::MAX,
                confirmed_legacy_null_request_ids: Vec::new(),
                after: None,
            })
            .await
            .unwrap();
        assert_eq!(unconfirmed.candidate_rows, 2);
        assert!(
            unconfirmed
                .candidates
                .iter()
                .all(|candidate| candidate.usage_basis.is_some())
        );
        let dry_run = fixture
            .database
            .backfill_failed_request_costs(FailedRequestCostBackfillInput {
                apply: false,
                batch_size: 100,
                from_created_at: 0,
                to_created_at: i64::MAX,
                confirmed_legacy_null_request_ids: confirmed_legacy_null_request_ids.clone(),
                after: None,
            })
            .await
            .unwrap();
        assert_eq!(dry_run.candidate_rows, 3);
        assert_eq!(dry_run.changed_rows, 0);
        assert!(!dry_run.applied);
        assert_eq!(dry_run.candidate_corrected_cost_micros, 0);
        assert_eq!(
            dry_run.candidate_cost_delta_micros,
            -dry_run.candidate_cost_micros
        );
        assert_eq!(
            dry_run.candidate_cost_reduction_micros,
            dry_run.candidate_cost_micros
        );
        assert_eq!(dry_run.candidates.len(), 3);
        assert_eq!(immutable_snapshot(fixture).await, immutable_before);
        assert_eq!(aggregate_costs(fixture).await, aggregates_before);

        let first = fixture
            .database
            .backfill_failed_request_costs(FailedRequestCostBackfillInput {
                apply: true,
                batch_size: 2,
                from_created_at: 0,
                to_created_at: i64::MAX,
                confirmed_legacy_null_request_ids: confirmed_legacy_null_request_ids.clone(),
                after: None,
            })
            .await
            .unwrap();
        assert_eq!(first.candidate_rows, 2);
        assert_eq!(first.changed_rows, 2);
        assert!(first.has_more);
        let second = fixture
            .database
            .backfill_failed_request_costs(FailedRequestCostBackfillInput {
                apply: true,
                batch_size: 2,
                from_created_at: 0,
                to_created_at: i64::MAX,
                confirmed_legacy_null_request_ids: confirmed_legacy_null_request_ids.clone(),
                after: first.next_cursor.clone(),
            })
            .await
            .unwrap();
        assert_eq!(second.candidate_rows, 1);
        assert_eq!(second.changed_rows, 1);
        assert!(!second.has_more);

        let replay = fixture
            .database
            .backfill_failed_request_costs(FailedRequestCostBackfillInput {
                apply: true,
                batch_size: 100,
                from_created_at: 0,
                to_created_at: i64::MAX,
                confirmed_legacy_null_request_ids,
                after: None,
            })
            .await
            .unwrap();
        assert_eq!(replay.candidate_rows, 0);
        assert_eq!(replay.changed_rows, 0);
        assert_eq!(immutable_snapshot(fixture).await, immutable_before);
        let correction_rows: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM request_cost_projection_corrections WHERE correction_version = $1",
        )
        .bind(FAILED_REQUEST_COST_CORRECTION_VERSION)
        .fetch_one(&fixture.database.pool)
        .await
        .unwrap();
        assert_eq!(correction_rows, 3);
        let zeroed_rows: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM request_cost_projection_corrections WHERE correction_version = $1 AND evidence_kind = 'reservation_ceiling_without_usage' AND corrected_fact_cost_micros = 0 AND original_fact_cost_micros = original_request_cost_micros",
        )
        .bind(FAILED_REQUEST_COST_CORRECTION_VERSION)
        .fetch_one(&fixture.database.pool)
        .await
        .unwrap();
        assert_eq!(zeroed_rows, 3);

        for (request_id, _) in &corrected {
            let cost: i64 = sqlx::query_scalar(
                "SELECT cost_micros FROM request_stats_facts WHERE request_id = $1",
            )
            .bind(request_id.to_string())
            .fetch_one(&fixture.database.pool)
            .await
            .unwrap();
            assert_eq!(cost, 0);
        }
        for (request_id, expected) in [provider_reported, provider_estimated, success] {
            let cost: i64 = sqlx::query_scalar(
                "SELECT cost_micros FROM request_stats_facts WHERE request_id = $1",
            )
            .bind(request_id.to_string())
            .fetch_one(&fixture.database.pool)
            .await
            .unwrap();
            assert_eq!(cost, expected);
        }
        let retained_cost = provider_reported
            .1
            .saturating_add(provider_estimated.1)
            .saturating_add(success.1);
        assert!(
            aggregate_costs(fixture)
                .await
                .into_iter()
                .all(|cost| cost == retained_cost)
        );
    }

    async fn exact_manifest_for(fixture: &Fixture) -> FailedRequestCostBackfillExactManifest {
        let mut requests = Vec::new();
        for (index, (status, error)) in [
            (499, Some("client_cancelled")),
            (499, Some("client_cancelled")),
            (502, Some("upstream_error")),
            (504, Some("upstream_timeout")),
            (502, None),
            (504, Some("")),
        ]
        .into_iter()
        .enumerate()
        {
            let (request_id, expected_cost_micros) = seed_historical_case(
                fixture,
                status,
                error,
                Some(RequestUsageBasis::ContractCeiling),
            )
            .await;
            let created_at: i64 =
                sqlx::query_scalar("SELECT created_at FROM request_records WHERE id = $1")
                    .bind(request_id.to_string())
                    .fetch_one(&fixture.database.pool)
                    .await
                    .unwrap();
            let mut row = serde_json::json!({
                "request_id": request_id.to_string(),
                "created_at": created_at,
                "expected_cost_micros": expected_cost_micros,
            });
            // The first row exercises the original three-field manifest through DB replay.
            if index != 0 {
                row["expected_status_code"] = serde_json::json!(status);
                row["expected_error_code"] = serde_json::json!(error);
            }
            requests.push(serde_json::from_value(row).unwrap());
        }
        FailedRequestCostBackfillExactManifest {
            tenant_id: fixture.key.tenant_id.to_string(),
            currency: "USD".into(),
            requests,
        }
    }

    // Capture every original field, including price snapshots, tokens and terminal evidence.
    async fn financial_rows(fixture: &Fixture) -> Vec<Vec<Vec<Option<String>>>> {
        let mut snapshot = Vec::new();
        for (table, scope, value) in [
            ("request_records", "key_id", fixture.key.key_id.to_string()),
            (
                "usage_reservations",
                "key_id",
                fixture.key.key_id.to_string(),
            ),
            (
                "ledger_entries",
                "account_id",
                fixture.account_id.to_string(),
            ),
            (
                "account_settlement_feed",
                "key_id",
                fixture.key.key_id.to_string(),
            ),
            ("credit_accounts", "id", fixture.account_id.to_string()),
            ("generation_jobs", "key_id", fixture.key.key_id.to_string()),
            ("key_budget_state", "key_id", fixture.key.key_id.to_string()),
            (
                "key_budget_daily_rollups",
                "key_id",
                fixture.key.key_id.to_string(),
            ),
            (
                "key_budget_usage_events",
                "key_id",
                fixture.key.key_id.to_string(),
            ),
            (
                "account_usage_state",
                "account_id",
                fixture.account_id.to_string(),
            ),
        ] {
            let columns: Vec<String> = sqlx::query_scalar(match fixture.database.backend {
                DatabaseBackend::Sqlite => "SELECT name FROM pragma_table_info($1) ORDER BY cid",
                DatabaseBackend::PostgreSql => "SELECT column_name::text FROM information_schema.columns WHERE table_schema = current_schema() AND table_name = $1 ORDER BY ordinal_position",
            }).bind(table).fetch_all(&fixture.database.pool).await.unwrap();
            assert!(!columns.is_empty());
            let selection = columns
                .iter()
                .map(|column| format!("CAST(\"{}\" AS TEXT)", column.replace('"', "\"\"")))
                .collect::<Vec<_>>()
                .join(", ");
            let statement =
                format!("SELECT {selection} FROM {table} WHERE {scope} = $1 ORDER BY 1");
            let rows = sqlx::query(sqlx::AssertSqlSafe(statement))
                .bind(value)
                .fetch_all(&fixture.database.pool)
                .await
                .unwrap();
            snapshot.push(
                rows.into_iter()
                    .map(|row| {
                        (0..columns.len())
                            .map(|index| row.try_get::<Option<String>, _>(index).unwrap())
                            .collect()
                    })
                    .collect(),
            );
        }
        snapshot
    }

    async fn exercise_exact_manifest(fixture: &Fixture) {
        let manifest = exact_manifest_for(fixture).await;
        let (outside_id, outside_cost) = seed_historical_case(
            fixture,
            499,
            Some("client_cancelled"),
            Some(RequestUsageBasis::ContractCeiling),
        )
        .await;
        let immutable_before = immutable_snapshot(fixture).await;
        let financial_before = financial_rows(fixture).await;
        let aggregates_before = aggregate_costs(fixture).await;
        let total = manifest
            .requests
            .iter()
            .map(|request| request.expected_cost_micros)
            .sum::<i64>();
        let preview = fixture
            .database
            .backfill_failed_request_costs_exact(manifest.clone(), false)
            .await
            .unwrap();
        assert_eq!(preview.manifest_rows, 6);
        assert_eq!(preview.already_projected_rows, 0);
        assert_eq!(preview.backfill.candidate_rows, 6);
        assert_eq!(preview.backfill.changed_rows, 0);
        assert_eq!(preview.backfill.candidate_cost_reduction_micros, total);
        assert!(!preview.backfill.has_more);
        assert_eq!(aggregate_costs(fixture).await, aggregates_before);

        let mut invalid = manifest.clone();
        invalid.requests[5].request_id = Uuid::now_v7().to_string();
        let mut wrong_cost = manifest.clone();
        wrong_cost.requests[5].expected_cost_micros += 1;
        let mut wrong_status = manifest.clone();
        wrong_status.requests[5].expected_status_code = 502;
        let mut wrong_error = manifest.clone();
        wrong_error.requests[5].expected_error_code = Some("wrong_error".into());
        let mut wrong_time = manifest.clone();
        wrong_time.requests[5].created_at += 1;
        let mut wrong_tenant = manifest.clone();
        wrong_tenant.tenant_id = Uuid::now_v7().to_string();
        let mut duplicate = manifest.clone();
        duplicate.requests[5] = duplicate.requests[0].clone();
        let mut empty = manifest.clone();
        empty.requests.clear();
        for invalid in [
            invalid,
            wrong_cost,
            wrong_status,
            wrong_error,
            wrong_time,
            wrong_tenant,
            duplicate,
            empty,
        ] {
            for apply in [false, true] {
                assert!(
                    fixture
                        .database
                        .backfill_failed_request_costs_exact(invalid.clone(), apply)
                        .await
                        .is_err()
                );
                assert_eq!(immutable_snapshot(fixture).await, immutable_before);
                assert_eq!(financial_rows(fixture).await, financial_before);
                assert_eq!(aggregate_costs(fixture).await, aggregates_before);
                let markers: i64 = sqlx::query_scalar(
                    "SELECT COUNT(*) FROM request_cost_projection_corrections correction JOIN request_stats_facts fact ON fact.request_id = correction.request_id WHERE fact.key_id = $1",
                ).bind(fixture.key.key_id.to_string()).fetch_one(&fixture.database.pool).await.unwrap();
                assert_eq!(markers, 0);
            }
        }
        let drift_id = &manifest.requests[5].request_id;
        // A valid mixed batch must reject every unsupported source or drifting evidence.
        for (table, field, bad_value, original_value) in [
            (
                "request_records",
                "usage_basis",
                Some("provider_reported"),
                Some("contract_ceiling"),
            ),
            (
                "request_records",
                "usage_basis",
                Some("provider_estimated"),
                Some("contract_ceiling"),
            ),
            (
                "request_records",
                "usage_basis",
                Some("not_observed"),
                Some("contract_ceiling"),
            ),
            (
                "request_records",
                "usage_basis",
                None,
                Some("contract_ceiling"),
            ),
            ("request_records", "status_code", Some("502"), Some("504")),
            ("request_records", "error_code", Some("drift"), Some("")),
            ("request_stats_facts", "error_code", Some("drift"), Some("")),
            (
                "request_stats_facts",
                "tenant_id",
                Some("00000000-0000-4000-8000-000000000099"),
                Some(manifest.tenant_id.as_str()),
            ),
            ("request_stats_facts", "currency", Some("EUR"), Some("USD")),
        ] {
            let id_field = if table == "request_records" {
                "id"
            } else {
                "request_id"
            };
            // Numeric status must use a numeric bind on PostgreSQL.
            let statement = format!(
                "UPDATE {table} SET {field} = {} WHERE {id_field} = $2",
                if field == "status_code" {
                    "CAST($1 AS BIGINT)"
                } else {
                    "$1"
                }
            );
            sqlx::query(sqlx::AssertSqlSafe(statement.clone()))
                .bind(bad_value)
                .bind(drift_id)
                .execute(&fixture.database.pool)
                .await
                .unwrap();
            for apply in [false, true] {
                assert!(
                    fixture
                        .database
                        .backfill_failed_request_costs_exact(manifest.clone(), apply)
                        .await
                        .is_err()
                );
                assert_eq!(aggregate_costs(fixture).await, aggregates_before);
                let markers: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM request_cost_projection_corrections WHERE request_id = $1")
                    .bind(&manifest.requests[0].request_id).fetch_one(&fixture.database.pool).await.unwrap();
                assert_eq!(markers, 0);
            }
            sqlx::query(sqlx::AssertSqlSafe(statement))
                .bind(original_value)
                .bind(drift_id)
                .execute(&fixture.database.pool)
                .await
                .unwrap();
        }
        assert_eq!(financial_rows(fixture).await, financial_before);

        if matches!(fixture.database.backend, DatabaseBackend::PostgreSql) {
            let (first, second) = tokio::join!(
                fixture
                    .database
                    .backfill_failed_request_costs_exact(manifest.clone(), true),
                fixture
                    .database
                    .backfill_failed_request_costs_exact(manifest.clone(), true),
            );
            let first = first.unwrap();
            let second = second.unwrap();
            assert_eq!(
                first.backfill.changed_rows + second.backfill.changed_rows,
                6
            );
            assert_eq!(
                first.already_projected_rows + second.already_projected_rows,
                6
            );
        } else {
            let applied = fixture
                .database
                .backfill_failed_request_costs_exact(manifest.clone(), true)
                .await
                .unwrap();
            assert_eq!(applied.backfill.changed_rows, 6);
            assert_eq!(applied.backfill.changed_cost_reduction_micros, total);
        }
        let aggregates_after = aggregate_costs(fixture).await;
        assert!(aggregates_after.iter().all(|cost| *cost == outside_cost));
        for apply in [false, true] {
            let replay = fixture
                .database
                .backfill_failed_request_costs_exact(manifest.clone(), apply)
                .await
                .unwrap();
            assert_eq!(replay.already_projected_rows, 6);
            assert_eq!(replay.backfill.candidate_rows, 0);
            assert_eq!(replay.backfill.changed_rows, 0);
            assert_eq!(replay.backfill.changed_cost_reduction_micros, 0);
            assert_eq!(immutable_snapshot(fixture).await, immutable_before);
            assert_eq!(financial_rows(fixture).await, financial_before);
            assert_eq!(aggregate_costs(fixture).await, aggregates_after);
        }
        // Replay uses the same status/error binding and refuses changed marker evidence.
        for (field, bad_value, original_value) in [
            ("observed_status_code", "502", "504"),
            ("observed_error_code", "drift", ""),
        ] {
            let statement = format!(
                "UPDATE request_cost_projection_corrections SET {field} = {} WHERE request_id = $2",
                if field == "observed_status_code" {
                    "CAST($1 AS BIGINT)"
                } else {
                    "$1"
                }
            );
            sqlx::query(sqlx::AssertSqlSafe(statement.clone()))
                .bind(bad_value)
                .bind(drift_id)
                .execute(&fixture.database.pool)
                .await
                .unwrap();
            for apply in [false, true] {
                assert!(
                    fixture
                        .database
                        .backfill_failed_request_costs_exact(manifest.clone(), apply)
                        .await
                        .is_err()
                );
                assert_eq!(financial_rows(fixture).await, financial_before);
                assert_eq!(aggregate_costs(fixture).await, aggregates_after);
            }
            sqlx::query(sqlx::AssertSqlSafe(statement))
                .bind(original_value)
                .bind(drift_id)
                .execute(&fixture.database.pool)
                .await
                .unwrap();
        }
        let outside_fact: i64 =
            sqlx::query_scalar("SELECT cost_micros FROM request_stats_facts WHERE request_id = $1")
                .bind(outside_id.to_string())
                .fetch_one(&fixture.database.pool)
                .await
                .unwrap();
        assert_eq!(outside_fact, outside_cost);
        sqlx::query("UPDATE request_cost_projection_corrections SET original_fact_cost_micros = original_fact_cost_micros + 1 WHERE request_id = $1")
            .bind(drift_id).execute(&fixture.database.pool).await.unwrap();
        assert!(
            fixture
                .database
                .backfill_failed_request_costs_exact(manifest, true)
                .await
                .is_err()
        );
        assert_eq!(financial_rows(fixture).await, financial_before);
        assert_eq!(aggregate_costs(fixture).await, aggregates_after);
    }

    #[tokio::test]
    async fn exact_manifest_sqlite_is_all_or_nothing_and_never_changes_financial_facts() {
        let directory = tempfile::tempdir().unwrap();
        let database_url = format!(
            "sqlite://{}?mode=rwc",
            directory.path().join("exact.db").display()
        );
        let fixture = fixture(&database_url, Some(directory)).await;
        exercise_exact_manifest(&fixture).await;
        exercise_cost_only_manifest(&fixture).await;
    }

    async fn statistics_non_cost_rows(fixture: &Fixture) -> Vec<Vec<Vec<Option<String>>>> {
        let mut snapshot = Vec::new();
        for table in cost_only::TABLES.into_iter().chain(["request_stats_facts"]) {
            let columns: Vec<String> = sqlx::query_scalar(match fixture.database.backend {
                DatabaseBackend::Sqlite => "SELECT name FROM pragma_table_info($1) WHERE name <> 'cost_micros' ORDER BY cid",
                DatabaseBackend::PostgreSql => "SELECT column_name::text FROM information_schema.columns WHERE table_schema = current_schema() AND table_name = $1 AND column_name <> 'cost_micros' ORDER BY ordinal_position",
            }).bind(table).fetch_all(&fixture.database.pool).await.unwrap();
            assert!(!columns.is_empty());
            let selection = columns
                .iter()
                .map(|column| format!("CAST(\"{}\" AS TEXT)", column.replace('"', "\"\"")))
                .collect::<Vec<_>>()
                .join(", ");
            let ordering = (1..=columns.len())
                .map(|index| index.to_string())
                .collect::<Vec<_>>()
                .join(", ");
            let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
                "SELECT {selection} FROM {table} WHERE key_id = $1 ORDER BY {ordering}"
            )))
            .bind(fixture.key.key_id.to_string())
            .fetch_all(&fixture.database.pool)
            .await
            .unwrap();
            snapshot.push(
                rows.into_iter()
                    .map(|row| {
                        (0..columns.len())
                            .map(|index| row.try_get::<Option<String>, _>(index).unwrap())
                            .collect()
                    })
                    .collect(),
            );
        }
        snapshot
    }

    async fn exercise_cost_only_manifest(fixture: &Fixture) {
        let manifest = exact_manifest_for(fixture).await;
        let financial_before = financial_rows(fixture).await;
        let non_cost_before = statistics_non_cost_rows(fixture).await;
        let costs_before = aggregate_costs(fixture).await;
        let reduction = manifest
            .requests
            .iter()
            .map(|row| row.expected_cost_micros)
            .sum::<i64>();
        let preview = fixture
            .database
            .backfill_failed_request_costs_exact_cost_only(manifest.clone(), false)
            .await
            .unwrap();
        assert_eq!(preview.projection_mode, "cost-only");
        assert_eq!(preview.backfill.candidate_rows, 6);
        assert_eq!(financial_rows(fixture).await, financial_before);
        let mut drift = manifest.clone();
        drift.requests[0].expected_cost_micros += 1;
        assert!(
            fixture
                .database
                .backfill_failed_request_costs_exact_cost_only(drift, true)
                .await
                .is_err()
        );
        for usage_basis in [None, Some("provider_reported"), Some("not_observed")] {
            sqlx::query("UPDATE request_records SET usage_basis = $1 WHERE id = $2")
                .bind(usage_basis)
                .bind(&manifest.requests[0].request_id)
                .execute(&fixture.database.pool)
                .await
                .unwrap();
            let rejected_financial = financial_rows(fixture).await;
            assert!(
                fixture
                    .database
                    .backfill_failed_request_costs_exact_cost_only(manifest.clone(), true)
                    .await
                    .is_err()
            );
            assert_eq!(financial_rows(fixture).await, rejected_financial);
            assert_eq!(aggregate_costs(fixture).await, costs_before);
        }
        sqlx::query("UPDATE request_records SET usage_basis = 'contract_ceiling' WHERE id = $1")
            .bind(&manifest.requests[0].request_id)
            .execute(&fixture.database.pool)
            .await
            .unwrap();
        sqlx::query("UPDATE usage_analysis_daily SET cost_micros = 0 WHERE key_id = $1")
            .bind(fixture.key.key_id.to_string())
            .execute(&fixture.database.pool)
            .await
            .unwrap();
        let insufficient_costs = aggregate_costs(fixture).await;
        let error = fixture
            .database
            .backfill_failed_request_costs_exact_cost_only(manifest.clone(), true)
            .await
            .unwrap_err();
        let AppError::Conflict(message) = error else {
            panic!("expected bounded aggregate conflict")
        };
        assert!(message.contains("stage=aggregate_cost_delta"));
        assert!(message.contains("dimension=usage_analysis_daily"));
        assert!(!message.contains(&fixture.model));
        assert!(!message.contains(&manifest.tenant_id));
        assert!(
            manifest
                .requests
                .iter()
                .all(|request| !message.contains(&request.request_id))
        );
        assert_eq!(aggregate_costs(fixture).await, insufficient_costs);
        assert_eq!(statistics_non_cost_rows(fixture).await, non_cost_before);
        assert_eq!(financial_rows(fixture).await, financial_before);
        let markers: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM request_cost_projection_corrections WHERE request_id = $1",
        )
        .bind(&manifest.requests[0].request_id)
        .fetch_one(&fixture.database.pool)
        .await
        .unwrap();
        assert_eq!(markers, 0);
        let mut transaction = fixture.database.begin_write_transaction().await.unwrap();
        let candidates = select_candidates(
            &mut transaction,
            fixture.database.backend,
            0,
            i64::MAX,
            &[],
            None,
            1000,
        )
        .await
        .unwrap();
        let keys = candidates
            .iter()
            .map(|candidate| AnalysisKey::from_candidate(candidate, 86_400_000))
            .collect::<HashSet<_>>();
        for key in &keys {
            rebuild_analysis(
                &mut transaction,
                key,
                "usage_analysis_daily",
                "day_bucket",
                86_400_000,
            )
            .await
            .unwrap();
        }
        transaction.commit().await.unwrap();
        assert_eq!(aggregate_costs(fixture).await, costs_before);
        let writer = if matches!(fixture.database.backend, DatabaseBackend::PostgreSql) {
            let mut transaction = fixture.database.begin_write_transaction().await.unwrap();
            lock_request_stats_projection_writer_in_transaction(&mut transaction)
                .await
                .unwrap();
            Some(transaction)
        } else {
            None
        };
        let applied = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            fixture
                .database
                .backfill_failed_request_costs_exact_cost_only(manifest.clone(), true),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(applied.backfill.changed_rows, 6);
        assert_eq!(applied.backfill.request_daily_dimensions_rebuilt, 0);
        if let Some(transaction) = writer {
            transaction.commit().await.unwrap();
        }
        assert_eq!(
            aggregate_costs(fixture).await,
            costs_before
                .iter()
                .map(|cost| cost - reduction)
                .collect::<Vec<_>>()
        );
        assert_eq!(financial_rows(fixture).await, financial_before);
        assert_eq!(statistics_non_cost_rows(fixture).await, non_cost_before);
        let costs_after = aggregate_costs(fixture).await;
        let replay = fixture
            .database
            .backfill_failed_request_costs_exact_cost_only(manifest, true)
            .await
            .unwrap();
        assert_eq!(replay.already_projected_rows, 6);
        assert_eq!(replay.backfill.changed_rows, 0);
        assert_eq!(aggregate_costs(fixture).await, costs_after);
        assert_eq!(financial_rows(fixture).await, financial_before);
    }

    async fn exercise_provider_reported_fact_repair(fixture: &Fixture) {
        let (request_id, actual_cost) = seed_historical_case(
            fixture,
            502,
            None,
            Some(RequestUsageBasis::ProviderReported),
        )
        .await;
        let incorrect_cost = actual_cost.saturating_add(7);
        sqlx::query("UPDATE request_stats_facts SET cost_micros = $1 WHERE request_id = $2")
            .bind(incorrect_cost)
            .bind(request_id.to_string())
            .execute(&fixture.database.pool)
            .await
            .unwrap();
        let (legacy_null_id, _) =
            seed_historical_case(fixture, 499, Some("client_disconnected"), None).await;
        let confirmed_legacy_null_request_ids = vec![legacy_null_id.to_string()];

        let preview = fixture
            .database
            .backfill_failed_request_costs(FailedRequestCostBackfillInput {
                apply: false,
                batch_size: 2,
                from_created_at: 0,
                to_created_at: i64::MAX,
                confirmed_legacy_null_request_ids: confirmed_legacy_null_request_ids.clone(),
                after: None,
            })
            .await
            .unwrap();
        assert_eq!(preview.candidate_rows, 2);
        assert!(preview.candidates.iter().any(|candidate| {
            candidate.request_id == request_id.to_string()
                && candidate.evidence_kind == "provider_reported"
                && candidate.corrected_cost_micros == actual_cost
        }));
        assert!(preview.candidates.iter().any(|candidate| {
            candidate.request_id == legacy_null_id.to_string()
                && candidate.evidence_kind == "reservation_ceiling_without_usage"
                && candidate.corrected_cost_micros == 0
        }));

        let applied = fixture
            .database
            .backfill_failed_request_costs(FailedRequestCostBackfillInput {
                apply: true,
                batch_size: 2,
                from_created_at: 0,
                to_created_at: i64::MAX,
                confirmed_legacy_null_request_ids,
                after: None,
            })
            .await
            .unwrap();
        assert_eq!(applied.changed_rows, 2);
        let corrected: i64 =
            sqlx::query_scalar("SELECT cost_micros FROM request_stats_facts WHERE request_id = $1")
                .bind(request_id.to_string())
                .fetch_one(&fixture.database.pool)
                .await
                .unwrap();
        assert_eq!(corrected, actual_cost);
        let zeroed_legacy: i64 =
            sqlx::query_scalar("SELECT cost_micros FROM request_stats_facts WHERE request_id = $1")
                .bind(legacy_null_id.to_string())
                .fetch_one(&fixture.database.pool)
                .await
                .unwrap();
        assert_eq!(zeroed_legacy, 0);
        assert!(
            aggregate_costs(fixture)
                .await
                .into_iter()
                .all(|cost| cost == actual_cost)
        );
        let audit = sqlx::query(
            "SELECT evidence_kind, observed_usage_basis, original_request_cost_micros, original_fact_cost_micros, corrected_fact_cost_micros FROM request_cost_projection_corrections WHERE correction_version = $1 AND request_id = $2",
        )
        .bind(FAILED_REQUEST_COST_CORRECTION_VERSION)
        .bind(request_id.to_string())
        .fetch_one(&fixture.database.pool)
        .await
        .unwrap();
        assert_eq!(
            audit.try_get::<String, _>("evidence_kind").unwrap(),
            "provider_reported"
        );
        assert_eq!(
            audit
                .try_get::<Option<String>, _>("observed_usage_basis")
                .unwrap()
                .as_deref(),
            Some("provider_reported")
        );
        assert_eq!(
            audit
                .try_get::<i64, _>("original_request_cost_micros")
                .unwrap(),
            actual_cost
        );
        assert_eq!(
            audit
                .try_get::<i64, _>("original_fact_cost_micros")
                .unwrap(),
            incorrect_cost
        );
        assert_eq!(
            audit
                .try_get::<i64, _>("corrected_fact_cost_micros")
                .unwrap(),
            actual_cost
        );
    }

    async fn wait_for_postgres_blocker(observer: &AnyPool, waiter_pid: i32, blocker_pid: i32) {
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            loop {
                let waiting: bool = sqlx::query_scalar(
                    "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE pid = $1 AND state = 'active' AND wait_event_type = 'Lock' AND $2 = ANY(pg_blocking_pids(pid)))",
                )
                .bind(waiter_pid)
                .bind(blocker_pid)
                .fetch_one(observer)
                .await
                .unwrap();
                if waiting {
                    return;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("backfill did not wait for the request statistics writer lock");
    }

    async fn exercise_postgres_projection_serialization(
        fixture: &Fixture,
        database_url: &str,
        observer: &AnyPool,
        cost_only: bool,
    ) {
        let (historical_id, historical_cost) = seed_historical_case(
            fixture,
            if cost_only { 499 } else { 503 },
            if cost_only {
                Some("client_cancelled")
            } else {
                None
            },
            Some(RequestUsageBasis::ContractCeiling),
        )
        .await;
        let manifest = if cost_only {
            let created_at: i64 =
                sqlx::query_scalar("SELECT created_at FROM request_records WHERE id = $1")
                    .bind(historical_id.to_string())
                    .fetch_one(&fixture.database.pool)
                    .await
                    .unwrap();
            Some(FailedRequestCostBackfillExactManifest {
                tenant_id: fixture.key.tenant_id.to_string(),
                currency: "USD".into(),
                requests: vec![FailedRequestCostBackfillExpectedRequest {
                    request_id: historical_id.to_string(),
                    created_at,
                    expected_cost_micros: historical_cost,
                    expected_status_code: 499,
                    expected_error_code: Some("client_cancelled".into()),
                }],
            })
        } else {
            None
        };
        let writer_request_id = Uuid::now_v7();
        let writer =
            crate::db::test_support::connect_verified_projection_worker(database_url, 1).await;
        let reservation = writer
            .start_proxy_request(StartProxyRequest {
                request_id: writer_request_id,
                key: &fixture.key,
                price: &fixture.price,
                input_token_ceiling: 10,
                output_token_ceiling: 10,
                protocol: "openai",
                model: &fixture.model,
                request_object: "gap://failed-cost-backfill/concurrent-writer/request",
                upstream_account_id: None,
                model_route_id: None,
            })
            .await
            .unwrap();
        let writer_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&writer.pool)
            .await
            .unwrap();

        let mut lock_bytes = [0_u8; 8];
        lock_bytes.copy_from_slice(&writer_request_id.as_bytes()[8..]);
        let pause_lock = i64::from_be_bytes(lock_bytes) & i64::MAX;
        let pause_function = format!(
            "CREATE FUNCTION mtc_pause_failed_cost_writer() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN PERFORM pg_advisory_xact_lock({pause_lock}); RETURN NEW; END $$"
        );
        sqlx::query(sqlx::AssertSqlSafe(pause_function))
            .execute(&fixture.database.pool)
            .await
            .unwrap();
        sqlx::query(if cost_only {
            "CREATE TRIGGER mtc_pause_failed_cost_writer AFTER UPDATE ON usage_daily_aggregates FOR EACH ROW WHEN (NEW.requests > OLD.requests) EXECUTE FUNCTION mtc_pause_failed_cost_writer()"
        } else {
            "CREATE TRIGGER mtc_pause_failed_cost_writer AFTER INSERT ON request_stats_facts FOR EACH ROW EXECUTE FUNCTION mtc_pause_failed_cost_writer()"
        })
        .execute(&fixture.database.pool)
        .await
        .unwrap();

        let gate =
            crate::db::test_support::connect_verified_projection_worker(database_url, 1).await;
        let mut gate_tx = gate.begin_write_transaction().await.unwrap();
        let gate_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *gate_tx)
            .await
            .unwrap();
        sqlx::query("SELECT pg_advisory_xact_lock($1)")
            .bind(pause_lock)
            .execute(&mut *gate_tx)
            .await
            .unwrap();

        let writer_tenant_id = fixture.key.tenant_id;
        let writer_task = tokio::spawn(async move {
            let response_object = "gap://failed-cost-backfill/concurrent-writer/response";
            writer
                .finish_proxy_request(FinishProxyRequest {
                    terminal_cause: None,
                    usage_basis: Some(RequestUsageBasis::ProviderReported),
                    first_output_ms: None,
                    generation_duration_ms: None,
                    request_id: writer_request_id,
                    tenant_id: writer_tenant_id,
                    reservation: &reservation,
                    input_token_ceiling: 10,
                    output_token_ceiling: 10,
                    requested_service_tier: None,
                    status_code: if cost_only { 499 } else { 503 },
                    duration_ms: 25,
                    usage: TokenUsage {
                        input_tokens: 7,
                        output_tokens: 3,
                        ..TokenUsage::default()
                    },
                    error_code: if cost_only {
                        Some("client_cancelled")
                    } else {
                        None
                    },
                    response_object,
                    routing_session_id: None,
                    routing_terminal_observed_at: None,
                    conversation: None,
                })
                .await
        });
        wait_for_postgres_blocker(observer, writer_pid, gate_pid).await;

        let backfill =
            crate::db::test_support::connect_verified_projection_worker(database_url, 1).await;
        let waiter_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&backfill.pool)
            .await
            .unwrap();
        let backfill_task = tokio::spawn(async move {
            if let Some(manifest) = manifest {
                return backfill
                    .backfill_failed_request_costs_exact_cost_only(manifest, true)
                    .await
                    .map(|report| report.backfill);
            }
            backfill
                .backfill_failed_request_costs(FailedRequestCostBackfillInput {
                    apply: true,
                    batch_size: 1,
                    from_created_at: 0,
                    to_created_at: i64::MAX,
                    confirmed_legacy_null_request_ids: Vec::new(),
                    after: None,
                })
                .await
        });
        wait_for_postgres_blocker(observer, waiter_pid, writer_pid).await;
        gate_tx.commit().await.unwrap();
        let writer_result = writer_task.await.unwrap().unwrap();
        let writer_cost = match writer_result {
            FinishProxyRequestResult::Finished { cost_micros, .. }
            | FinishProxyRequestResult::AlreadyFinished { cost_micros, .. } => cost_micros,
        };
        let report = backfill_task.await.unwrap().unwrap();
        assert_eq!(report.changed_rows, 1);
        assert!(
            aggregate_costs(fixture)
                .await
                .into_iter()
                .all(|cost| cost == writer_cost)
        );
        sqlx::query(if cost_only {
            "DROP TRIGGER mtc_pause_failed_cost_writer ON usage_daily_aggregates"
        } else {
            "DROP TRIGGER mtc_pause_failed_cost_writer ON request_stats_facts"
        })
        .execute(&fixture.database.pool)
        .await
        .unwrap();
        sqlx::query("DROP FUNCTION mtc_pause_failed_cost_writer()")
            .execute(&fixture.database.pool)
            .await
            .unwrap();

        seed_historical_case(fixture, 503, None, Some(RequestUsageBasis::ContractCeiling)).await;
        seed_historical_case(fixture, 503, None, Some(RequestUsageBasis::ContractCeiling)).await;
        let gate =
            crate::db::test_support::connect_verified_projection_worker(database_url, 1).await;
        let mut gate_tx = gate.begin_write_transaction().await.unwrap();
        let gate_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *gate_tx)
            .await
            .unwrap();
        lock_request_stats_projection_rebuild_in_transaction(&mut gate_tx)
            .await
            .unwrap();
        let first =
            crate::db::test_support::connect_verified_projection_worker(database_url, 1).await;
        let second =
            crate::db::test_support::connect_verified_projection_worker(database_url, 1).await;
        let first_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&first.pool)
            .await
            .unwrap();
        let second_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&second.pool)
            .await
            .unwrap();
        let barrier = std::sync::Arc::new(tokio::sync::Barrier::new(3));
        let first_barrier = barrier.clone();
        let first_task = tokio::spawn(async move {
            first_barrier.wait().await;
            first
                .backfill_failed_request_costs(FailedRequestCostBackfillInput {
                    apply: true,
                    batch_size: 1,
                    from_created_at: 0,
                    to_created_at: i64::MAX,
                    confirmed_legacy_null_request_ids: Vec::new(),
                    after: None,
                })
                .await
        });
        let second_barrier = barrier.clone();
        let second_task = tokio::spawn(async move {
            second_barrier.wait().await;
            second
                .backfill_failed_request_costs(FailedRequestCostBackfillInput {
                    apply: true,
                    batch_size: 1,
                    from_created_at: 0,
                    to_created_at: i64::MAX,
                    confirmed_legacy_null_request_ids: Vec::new(),
                    after: None,
                })
                .await
        });
        barrier.wait().await;
        wait_for_postgres_blocker(observer, first_pid, gate_pid).await;
        wait_for_postgres_blocker(observer, second_pid, gate_pid).await;
        gate_tx.commit().await.unwrap();
        let first_report = first_task.await.unwrap().unwrap();
        let second_report = second_task.await.unwrap().unwrap();
        assert_eq!(first_report.changed_rows + second_report.changed_rows, 2);
        assert!(
            aggregate_costs(fixture)
                .await
                .into_iter()
                .all(|cost| cost == writer_cost)
        );

        let stats_gate =
            crate::db::test_support::connect_verified_projection_worker(database_url, 1).await;
        let mut stats_gate_tx = stats_gate.begin_write_transaction().await.unwrap();
        let stats_gate_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *stats_gate_tx)
            .await
            .unwrap();
        lock_request_stats_projection_rebuild_in_transaction(&mut stats_gate_tx)
            .await
            .unwrap();

        let source_writer =
            crate::db::test_support::connect_verified_projection_worker(database_url, 1).await;
        let source_writer_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&source_writer.pool)
            .await
            .unwrap();
        let source_writer_task = tokio::spawn(async move {
            let mut transaction = source_writer.begin_write_transaction().await?;
            lock_request_stats_projection_writer_in_transaction(&mut transaction).await?;
            lock_request_records_projection_source_in_transaction(&mut transaction).await?;
            lock_generation_jobs_projection_source_in_transaction(&mut transaction).await?;
            transaction.commit().await?;
            Ok::<(), AppError>(())
        });
        wait_for_postgres_blocker(observer, source_writer_pid, stats_gate_pid).await;

        let prune =
            crate::db::test_support::connect_verified_projection_worker(database_url, 1).await;
        let prune_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&prune.pool)
            .await
            .unwrap();
        let prune_task = tokio::spawn(async move {
            let mut transaction = prune.begin_write_transaction().await?;
            lock_request_stats_projection_rebuild_in_transaction(&mut transaction).await?;
            sqlx::query("LOCK TABLE request_records, generation_jobs IN SHARE MODE")
                .execute(&mut *transaction)
                .await?;
            transaction.commit().await?;
            Ok::<(), AppError>(())
        });
        wait_for_postgres_blocker(observer, prune_pid, stats_gate_pid).await;
        stats_gate_tx.commit().await.unwrap();
        let (source_writer_result, prune_result) =
            tokio::time::timeout(std::time::Duration::from_secs(10), async {
                tokio::join!(source_writer_task, prune_task)
            })
            .await
            .expect("source writer and pruning lock order deadlocked");
        source_writer_result.unwrap().unwrap();
        prune_result.unwrap().unwrap();
    }

    #[tokio::test]
    async fn sqlite_backfill_is_bounded_resumable_idempotent_and_rebuilds_from_facts() {
        let directory = tempfile::tempdir().unwrap();
        let database_url = format!(
            "sqlite://{}?mode=rwc",
            directory.path().join("failed-cost-backfill.db").display()
        );
        let fixture = fixture(&database_url, Some(directory)).await;
        exercise_backfill(&fixture).await;
        exercise_usage_daily_index_plan(&fixture).await;
        exercise_bucket_rebuild_boundaries(&fixture).await;
    }

    #[tokio::test]
    async fn sqlite_backfill_uses_only_provider_reported_usage_for_nonzero_repairs() {
        let directory = tempfile::tempdir().unwrap();
        let database_url = format!(
            "sqlite://{}?mode=rwc",
            directory
                .path()
                .join("failed-cost-provider-evidence.db")
                .display()
        );
        let fixture = fixture(&database_url, Some(directory)).await;
        exercise_provider_reported_fact_repair(&fixture).await;
    }

    #[tokio::test]
    async fn sqlite_backfill_uses_half_open_ranges_and_rejects_out_of_range_cursors() {
        let directory = tempfile::tempdir().unwrap();
        let database_url = format!(
            "sqlite://{}?mode=rwc",
            directory.path().join("failed-cost-range.db").display()
        );
        let fixture = fixture(&database_url, Some(directory)).await;
        let (request_id, _) = seed_historical_case(
            &fixture,
            503,
            None,
            Some(RequestUsageBasis::ContractCeiling),
        )
        .await;
        let created_at: i64 =
            sqlx::query_scalar("SELECT created_at FROM request_records WHERE id = $1")
                .bind(request_id.to_string())
                .fetch_one(&fixture.database.pool)
                .await
                .unwrap();
        let included = fixture
            .database
            .backfill_failed_request_costs(FailedRequestCostBackfillInput {
                apply: false,
                batch_size: 1,
                from_created_at: created_at,
                to_created_at: created_at + 1,
                confirmed_legacy_null_request_ids: Vec::new(),
                after: None,
            })
            .await
            .unwrap();
        assert_eq!(included.candidate_rows, 1);
        let excluded = fixture
            .database
            .backfill_failed_request_costs(FailedRequestCostBackfillInput {
                apply: false,
                batch_size: 1,
                from_created_at: created_at + 1,
                to_created_at: created_at + 2,
                confirmed_legacy_null_request_ids: Vec::new(),
                after: None,
            })
            .await
            .unwrap();
        assert_eq!(excluded.candidate_rows, 0);
        assert!(
            fixture
                .database
                .backfill_failed_request_costs(FailedRequestCostBackfillInput {
                    apply: false,
                    batch_size: 1,
                    from_created_at: created_at,
                    to_created_at: created_at + 1,
                    confirmed_legacy_null_request_ids: Vec::new(),
                    after: Some(FailedRequestCostBackfillCursor {
                        created_at: created_at + 1,
                        request_id: request_id.to_string(),
                    }),
                })
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn sqlite_backfill_rolls_back_the_fact_and_retries_after_projection_failure() {
        let directory = tempfile::tempdir().unwrap();
        let database_url = format!(
            "sqlite://{}?mode=rwc",
            directory
                .path()
                .join("failed-cost-backfill-retry.db")
                .display()
        );
        let fixture = fixture(&database_url, Some(directory)).await;
        let (request_id, original_cost) = seed_historical_case(
            &fixture,
            503,
            None,
            Some(RequestUsageBasis::ContractCeiling),
        )
        .await;
        let immutable_before = immutable_snapshot(&fixture).await;
        let aggregates_before = aggregate_costs(&fixture).await;
        sqlx::query(
            "CREATE TRIGGER fail_cost_backfill_projection BEFORE UPDATE ON request_daily_aggregates BEGIN SELECT RAISE(ABORT, 'injected projection failure'); END",
        )
        .execute(&fixture.database.pool)
        .await
        .unwrap();

        assert!(
            fixture
                .database
                .backfill_failed_request_costs(FailedRequestCostBackfillInput {
                    apply: true,
                    batch_size: 1,
                    from_created_at: 0,
                    to_created_at: i64::MAX,
                    confirmed_legacy_null_request_ids: Vec::new(),
                    after: None,
                })
                .await
                .is_err()
        );
        let rolled_back_cost: i64 =
            sqlx::query_scalar("SELECT cost_micros FROM request_stats_facts WHERE request_id = $1")
                .bind(request_id.to_string())
                .fetch_one(&fixture.database.pool)
                .await
                .unwrap();
        assert_eq!(rolled_back_cost, original_cost);
        let rolled_back_audit: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM request_cost_projection_corrections WHERE request_id = $1",
        )
        .bind(request_id.to_string())
        .fetch_one(&fixture.database.pool)
        .await
        .unwrap();
        assert_eq!(rolled_back_audit, 0);
        assert_eq!(immutable_snapshot(&fixture).await, immutable_before);
        assert_eq!(aggregate_costs(&fixture).await, aggregates_before);

        sqlx::query("DROP TRIGGER fail_cost_backfill_projection")
            .execute(&fixture.database.pool)
            .await
            .unwrap();
        let retry = fixture
            .database
            .backfill_failed_request_costs(FailedRequestCostBackfillInput {
                apply: true,
                batch_size: 1,
                from_created_at: 0,
                to_created_at: i64::MAX,
                confirmed_legacy_null_request_ids: Vec::new(),
                after: None,
            })
            .await
            .unwrap();
        assert_eq!(retry.changed_rows, 1);
        let corrected_cost: i64 =
            sqlx::query_scalar("SELECT cost_micros FROM request_stats_facts WHERE request_id = $1")
                .bind(request_id.to_string())
                .fetch_one(&fixture.database.pool)
                .await
                .unwrap();
        assert_eq!(corrected_cost, 0);
    }

    #[tokio::test]
    async fn postgres_backfill_is_bounded_resumable_idempotent_and_rebuilds_from_facts() {
        let Ok(database_url) = std::env::var("MTC_TEST_POSTGRES_URL") else {
            eprintln!("MTC_TEST_POSTGRES_URL is unset; skipping failed cost backfill contract");
            return;
        };
        let database_fixture =
            crate::db::test_support::PostgresTestDatabase::create(&database_url).await;
        let database_url = database_fixture.url().to_owned();
        sqlx::any::install_default_drivers();
        let admin = AnyPool::connect(&database_url).await.unwrap();
        let schema = format!("failed_cost_backfill_{}", Uuid::now_v7().simple());
        sqlx::query(sqlx::AssertSqlSafe(format!("CREATE SCHEMA {schema}")))
            .execute(&admin)
            .await
            .unwrap();
        let mut isolated = Url::parse(&database_url).unwrap();
        isolated
            .query_pairs_mut()
            .append_pair("options", &format!("-c search_path={schema}"));
        let contract_fixture = fixture(isolated.as_str(), None).await;
        exercise_backfill(&contract_fixture).await;
        exercise_usage_daily_index_plan(&contract_fixture).await;
        exercise_bucket_rebuild_boundaries(&contract_fixture).await;
        let exact_schema = format!("exact_failed_cost_backfill_{}", Uuid::now_v7().simple());
        sqlx::query(sqlx::AssertSqlSafe(format!("CREATE SCHEMA {exact_schema}")))
            .execute(&admin)
            .await
            .unwrap();
        let mut exact_isolated = Url::parse(&database_url).unwrap();
        exact_isolated
            .query_pairs_mut()
            .append_pair("options", &format!("-c search_path={exact_schema}"));
        let exact_fixture = fixture(exact_isolated.as_str(), None).await;
        exercise_exact_manifest(&exact_fixture).await;
        exercise_cost_only_manifest(&exact_fixture).await;
        exact_fixture.database.close().await;
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "DROP SCHEMA {exact_schema} CASCADE"
        )))
        .execute(&admin)
        .await
        .unwrap();
        let provider_fixture = fixture(isolated.as_str(), None).await;
        exercise_provider_reported_fact_repair(&provider_fixture).await;
        let concurrency_fixture = fixture(isolated.as_str(), None).await;
        exercise_postgres_projection_serialization(
            &concurrency_fixture,
            isolated.as_str(),
            &admin,
            false,
        )
        .await;
        let cost_only_concurrency_fixture = fixture(isolated.as_str(), None).await;
        exercise_postgres_projection_serialization(
            &cost_only_concurrency_fixture,
            isolated.as_str(),
            &admin,
            true,
        )
        .await;
        contract_fixture.database.close().await;
        provider_fixture.database.close().await;
        concurrency_fixture.database.close().await;
        cost_only_concurrency_fixture.database.close().await;
        sqlx::query(sqlx::AssertSqlSafe(format!("DROP SCHEMA {schema} CASCADE")))
            .execute(&admin)
            .await
            .unwrap();
        cost_only_concurrency::exercise_postgres_contribution_matrix(&database_url, &admin).await;
        admin.close().await;
        database_fixture.cleanup().await;
    }
}
