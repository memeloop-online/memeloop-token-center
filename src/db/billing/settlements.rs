use super::super::*;
use crate::model::RequestUsageBasis;

impl Database {
    pub async fn list_account_settlements(
        &self,
        account_id: Uuid,
        limit: i64,
        after: Option<(i64, Uuid)>,
        exact: Option<(AccountSettlementKind, Uuid)>,
    ) -> Result<AccountSettlementPage, AppError> {
        if !(1..=500).contains(&limit) || (exact.is_some() && after.is_some()) {
            return Err(AppError::BadRequest("invalid settlement query".into()));
        }
        if let Some((sequence, id)) = after {
            let valid_cursor = sqlx::query(
                "SELECT settlement_id FROM account_settlement_feed WHERE account_id = $1 AND settlement_sequence = $2 AND settlement_id = $3",
            )
            .bind(account_id.to_string())
            .bind(sequence)
            .bind(id.to_string())
            .fetch_optional(&self.pool)
            .await?
            .is_some();
            if !valid_cursor {
                return Err(AppError::BadRequest(
                    "after cursor does not identify an account settlement".into(),
                ));
            }
        }
        let (after_sequence, after_id) = after
            .map(|(sequence, id)| (sequence, id.to_string()))
            .unwrap_or_else(|| (-1, "00000000-0000-0000-0000-000000000000".to_owned()));
        let (exact_kind, exact_request_id) = exact
            .map(|(kind, id)| (settlement_kind_name(kind), id.to_string()))
            .unwrap_or(("", String::new()));
        let fetch_limit = if exact.is_some() {
            2
        } else {
            limit.saturating_add(1)
        };
        let rows = sqlx::query(
            "SELECT settlement_id, settlement_sequence, request_id, request_kind, account_id, key_id, model, cost_micros, currency, settled_at, completed_at, input_tokens, cached_input_tokens, cache_write_tokens, output_tokens, usage_basis FROM account_settlement_feed WHERE account_id = $1 AND (settlement_sequence > $2 OR (settlement_sequence = $2 AND settlement_id > $3)) AND ($4 = '' OR (request_kind = $4 AND request_id = $5)) ORDER BY settlement_sequence ASC, settlement_id ASC LIMIT $6",
        )
        .bind(account_id.to_string())
        .bind(after_sequence)
        .bind(after_id)
        .bind(exact_kind)
        .bind(exact_request_id)
        .bind(fetch_limit)
        .fetch_all(&self.pool)
        .await?;
        if exact.is_some() && rows.len() > 1 {
            return Err(AppError::internal("settlements_list_account_settlements_1"));
        }
        let mut items = rows
            .iter()
            .map(account_settlement_from_row)
            .collect::<Result<Vec<_>, _>>()?;
        let has_more = exact.is_none() && items.len() > limit as usize;
        if has_more {
            items.truncate(limit as usize);
        }
        let next_cursor = has_more.then(|| {
            let last = items.last().expect("a page with more rows is non-empty");
            AccountSettlementCursor {
                after_sequence: last.settlement_sequence,
                after_id: last.settlement_id,
            }
        });
        Ok(AccountSettlementPage { items, next_cursor })
    }

    pub async fn list_settlement_correction_previews(
        &self,
        account_id: Uuid,
        from_created_at: i64,
        to_created_at: i64,
        limit: i64,
        after: Option<(i64, Uuid)>,
    ) -> Result<SettlementCorrectionPreviewPage, AppError> {
        if from_created_at < 0
            || to_created_at < 0
            || from_created_at > to_created_at
            || to_created_at.saturating_sub(from_created_at) > MAX_STATS_RANGE_MILLIS
            || !(1..=500).contains(&limit)
        {
            return Err(AppError::BadRequest(
                "invalid settlement correction preview query".into(),
            ));
        }
        if let Some((created_at, request_id)) = after {
            let valid_cursor = sqlx::query(
                "SELECT r.id FROM request_records r JOIN usage_reservations u ON u.id = r.reservation_id WHERE u.account_id = $1 AND r.id = $2 AND r.created_at = $3 AND r.created_at >= $4 AND r.created_at <= $5 AND r.status_code IS NOT NULL AND r.protocol <> 'audio-transcription' AND r.usage_basis = 'contract_ceiling'",
            )
            .bind(account_id.to_string())
            .bind(request_id.to_string())
            .bind(created_at)
            .bind(from_created_at)
            .bind(to_created_at)
            .fetch_optional(&self.pool)
            .await?
            .is_some();
            if !valid_cursor {
                return Err(AppError::BadRequest(
                    "after cursor does not identify a settlement correction candidate".into(),
                ));
            }
        }
        let (after_created_at, after_request_id) = after
            .map(|(created_at, request_id)| (created_at, request_id.to_string()))
            .unwrap_or_else(|| (-1, "00000000-0000-0000-0000-000000000000".to_owned()));
        let rows = sqlx::query(
            r#"SELECT r.id AS request_id, r.reservation_id, u.account_id, r.key_id,
                      r.protocol, r.model, r.status_code, r.error_code, r.created_at,
                      r.completed_at, r.currency, r.cost_micros, r.input_tokens,
                      r.cached_input_tokens, r.cache_write_tokens, r.output_tokens,
                      u.status AS reservation_status, u.actual_micros, u.reserved_tokens,
                      u.enforcement_mode,
                      COALESCE(spool.state,
                          CASE WHEN r.response_object IS NULL OR r.response_object LIKE 'gap://%'
                               THEN 'gap' ELSE 'bound' END) AS archive_state,
                      CAST(CASE WHEN COALESCE(spool.state, '') = 'bound'
                                  AND r.response_object IS NOT NULL
                                  AND r.response_object NOT LIKE 'gap://%'
                           THEN 1
                           WHEN spool.state IS NULL
                                  AND r.response_object IS NOT NULL
                                  AND r.response_object NOT LIKE 'gap://%'
                           THEN 1 ELSE 0 END AS BIGINT) AS response_available,
                      (SELECT COUNT(*) FROM ledger_entries ledger
                        WHERE ledger.account_id = u.account_id
                          AND ledger.key_id = u.key_id
                          AND ledger.kind = 'usage'
                          AND ledger.source = u.id) AS usage_ledger_count,
                      (SELECT MIN(ledger.id) FROM ledger_entries ledger
                        WHERE ledger.account_id = u.account_id
                          AND ledger.key_id = u.key_id
                          AND ledger.kind = 'usage'
                          AND ledger.source = u.id) AS usage_ledger_entry_id,
                      (SELECT MIN(ledger.amount_micros) FROM ledger_entries ledger
                        WHERE ledger.account_id = u.account_id
                          AND ledger.key_id = u.key_id
                          AND ledger.kind = 'usage'
                          AND ledger.source = u.id) AS usage_ledger_amount,
                      (SELECT MIN(ledger.currency) FROM ledger_entries ledger
                        WHERE ledger.account_id = u.account_id
                          AND ledger.key_id = u.key_id
                          AND ledger.kind = 'usage'
                          AND ledger.source = u.id) AS usage_ledger_currency,
                      feed.settlement_id AS feed_settlement_id,
                      feed.account_id AS feed_account_id, feed.key_id AS feed_key_id,
                      feed.cost_micros AS feed_cost_micros, feed.currency AS feed_currency,
                      feed.usage_basis AS feed_usage_basis
                 FROM request_records r
                 JOIN usage_reservations u ON u.id = r.reservation_id
                 LEFT JOIN response_archive_spools spool
                        ON spool.request_id = r.id
                       AND spool.tenant_id = r.tenant_id
                       AND spool.reservation_id = r.reservation_id
                 LEFT JOIN account_settlement_feed feed
                        ON feed.request_kind = 'text' AND feed.request_id = r.id
                WHERE u.account_id = $1
                  AND r.created_at >= $2 AND r.created_at <= $3
                  AND (r.created_at > $4 OR (r.created_at = $4 AND r.id > $5))
                  AND r.status_code IS NOT NULL
                  AND r.protocol <> 'audio-transcription'
                  AND r.usage_basis = 'contract_ceiling'
                ORDER BY r.created_at ASC, r.id ASC
                LIMIT $6"#,
        )
        .bind(account_id.to_string())
        .bind(from_created_at)
        .bind(to_created_at)
        .bind(after_created_at)
        .bind(after_request_id)
        .bind(limit.saturating_add(1))
        .fetch_all(&self.pool)
        .await?;
        let mut items = rows
            .iter()
            .map(settlement_correction_preview_from_row)
            .collect::<Result<Vec<_>, _>>()?;
        let has_more = items.len() > limit as usize;
        if has_more {
            items.truncate(limit as usize);
        }
        let next_cursor = has_more.then(|| {
            let last = items.last().expect("a page with more rows is non-empty");
            SettlementCorrectionPreviewCursor {
                after_created_at: last.created_at,
                after_request_id: last.request_id,
            }
        });
        Ok(SettlementCorrectionPreviewPage { items, next_cursor })
    }
}

fn settlement_correction_preview_from_row(
    row: &AnyRow,
) -> Result<SettlementCorrectionPreviewView, AppError> {
    let request_id = parse_uuid(row.try_get("request_id")?)?;
    let reservation_id = parse_uuid(row.try_get("reservation_id")?)?;
    let account_id = parse_uuid(row.try_get("account_id")?)?;
    let key_id = parse_uuid(row.try_get("key_id")?)?;
    let cost_micros: i64 = row.try_get("cost_micros")?;
    if cost_micros < 0 {
        return Err(AppError::internal(
            "settlements_settlement_correction_preview_from_row_1",
        ));
    }
    let input_tokens: i64 = row.try_get("input_tokens")?;
    let cached_input_tokens: i64 = row.try_get("cached_input_tokens")?;
    let cache_write_tokens: i64 = row.try_get("cache_write_tokens")?;
    let output_tokens: i64 = row.try_get("output_tokens")?;
    let reserved_tokens: i64 = row.try_get("reserved_tokens")?;
    let currency: String = row.try_get("currency")?;
    let usage_ledger_count: i64 = row.try_get("usage_ledger_count")?;
    let usage_ledger_entry_id = row
        .try_get::<Option<String>, _>("usage_ledger_entry_id")?
        .map(parse_uuid)
        .transpose()?;
    let usage_ledger_entry_id_string = usage_ledger_entry_id.map(|id| id.to_string());
    let account_id_string = account_id.to_string();
    let key_id_string = key_id.to_string();
    let usage_ledger_amount: Option<i64> = row.try_get("usage_ledger_amount")?;
    let usage_ledger_currency: Option<String> = row.try_get("usage_ledger_currency")?;
    let usage_ledger_unique = usage_ledger_count == 1;
    let usage_ledger_matches_cost = usage_ledger_unique
        && usage_ledger_amount.and_then(i64::checked_neg) == Some(cost_micros)
        && usage_ledger_currency.as_deref() == Some(currency.as_str());
    let reservation_settled = row.try_get::<String, _>("reservation_status")? == "settled";
    let reservation_actual_matches_cost =
        row.try_get::<Option<i64>, _>("actual_micros")? == Some(cost_micros);
    let token_counts_non_negative = input_tokens >= 0
        && cached_input_tokens >= 0
        && cache_write_tokens >= 0
        && output_tokens >= 0
        && reserved_tokens >= 0;
    let token_ceiling_matches_reservation = token_counts_non_negative
        && input_tokens.checked_add(output_tokens) == Some(reserved_tokens)
        && cached_input_tokens == 0
        && cache_write_tokens == 0;
    let enforcement_mode: String = row.try_get("enforcement_mode")?;
    let feed_settlement_id: Option<String> = row.try_get("feed_settlement_id")?;
    let settlement_feed = if enforcement_mode == "metered_unlimited" {
        if feed_settlement_id.is_none() {
            SettlementCorrectionFeedState::NotApplicableMetered
        } else {
            SettlementCorrectionFeedState::Mismatch
        }
    } else if feed_settlement_id.is_none() {
        SettlementCorrectionFeedState::Missing
    } else if usage_ledger_unique
        && feed_settlement_id.as_deref() == usage_ledger_entry_id_string.as_deref()
        && row
            .try_get::<Option<String>, _>("feed_account_id")?
            .as_deref()
            == Some(account_id_string.as_str())
        && row.try_get::<Option<String>, _>("feed_key_id")?.as_deref()
            == Some(key_id_string.as_str())
        && row.try_get::<Option<i64>, _>("feed_cost_micros")? == Some(cost_micros)
        && row
            .try_get::<Option<String>, _>("feed_currency")?
            .as_deref()
            == Some(currency.as_str())
        && row
            .try_get::<Option<String>, _>("feed_usage_basis")?
            .as_deref()
            == Some("contract_ceiling")
    {
        SettlementCorrectionFeedState::Matched
    } else {
        SettlementCorrectionFeedState::Mismatch
    };
    let review_state = if reservation_settled
        && reservation_actual_matches_cost
        && token_counts_non_negative
        && token_ceiling_matches_reservation
        && usage_ledger_unique
        && usage_ledger_matches_cost
        && matches!(
            settlement_feed,
            SettlementCorrectionFeedState::Matched
                | SettlementCorrectionFeedState::NotApplicableMetered
        ) {
        SettlementCorrectionReviewState::ReadyForEvidence
    } else {
        SettlementCorrectionReviewState::InvariantMismatch
    };
    let archive_state_value: String = row.try_get("archive_state")?;
    let archive_state = RequestArchiveState::from_storage(&archive_state_value).ok_or(
        AppError::internal("settlements_settlement_correction_preview_from_row_1"),
    )?;
    Ok(SettlementCorrectionPreviewView {
        request_id,
        reservation_id,
        usage_ledger_entry_id: usage_ledger_unique
            .then_some(usage_ledger_entry_id)
            .flatten(),
        account_id,
        key_id,
        protocol: row.try_get("protocol")?,
        model: row.try_get("model")?,
        status_code: row.try_get("status_code")?,
        error_code: row.try_get("error_code")?,
        created_at: row.try_get("created_at")?,
        completed_at: row.try_get("completed_at")?,
        currency: currency.clone(),
        original: SettlementCorrectionOriginalView {
            usage_basis: RequestUsageBasis::ContractCeiling,
            cost: micros_to_decimal_string(cost_micros),
            input_tokens,
            cached_input_tokens,
            cache_write_tokens,
            output_tokens,
        },
        evidence: SettlementCorrectionEvidenceView {
            archive_state,
            response_available: row.try_get::<i64, _>("response_available")? == 1,
            provider_usage: "not_evaluated".to_owned(),
        },
        invariants: SettlementCorrectionInvariantsView {
            reservation_settled,
            reservation_actual_matches_cost,
            token_counts_non_negative,
            token_ceiling_matches_reservation,
            usage_ledger_unique,
            usage_ledger_matches_cost,
            settlement_feed,
        },
        review_state,
        pending_correction: SettlementCorrectionPendingView {
            corrected_usage_basis: None,
            corrected_cost: None,
            maximum_possible_rebate: micros_to_decimal_string(cost_micros),
            required_confirmation: "provider_reported_usage_or_not_observed".to_owned(),
        },
    })
}

fn settlement_kind_name(kind: AccountSettlementKind) -> &'static str {
    match kind {
        AccountSettlementKind::Text => "text",
        AccountSettlementKind::Generation => "generation",
    }
}

pub(crate) async fn publish_text_settlement_in_transaction(
    tx: &mut Transaction<'_, Any>,
    request_id: Uuid,
    created_at: i64,
) -> Result<bool, AppError> {
    let statement = "SELECT r.id AS request_id, CASE WHEN r.protocol = 'audio-transcription' THEN 'generation' ELSE 'text' END AS request_kind, u.account_id, r.key_id, r.model, r.cost_micros, r.completed_at, CASE WHEN r.protocol = 'audio-transcription' THEN NULL ELSE r.input_tokens END AS input_tokens, CASE WHEN r.protocol = 'audio-transcription' THEN NULL ELSE r.cached_input_tokens END AS cached_input_tokens, CASE WHEN r.protocol = 'audio-transcription' THEN NULL ELSE r.cache_write_tokens END AS cache_write_tokens, CASE WHEN r.protocol = 'audio-transcription' THEN NULL ELSE r.output_tokens END AS output_tokens, CASE WHEN r.protocol = 'audio-transcription' THEN NULL ELSE r.usage_basis END AS usage_basis, u.enforcement_mode, l.id AS settlement_id, l.amount_micros, l.currency, l.created_at AS settled_at FROM request_records r JOIN usage_reservations u ON u.id = r.reservation_id LEFT JOIN ledger_entries l ON l.account_id = u.account_id AND l.key_id = u.key_id AND l.kind = 'usage' AND l.source = u.id WHERE r.id = $1 AND r.completed_at IS NOT NULL";
    let row = if tx.as_mut().backend_name() == "PostgreSQL" {
        // The terminal owner has already resolved this i64 from the locator.
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "{statement} AND r.created_at={created_at}"
        )))
        .persistent(false)
    } else {
        sqlx::query(statement)
    }
    .bind(request_id.to_string())
    .fetch_optional(&mut **tx)
    .await?;
    publish_settlement_row(tx, row).await
}

pub(crate) async fn publish_generation_settlement_in_transaction(
    tx: &mut Transaction<'_, Any>,
    request_id: Uuid,
) -> Result<bool, AppError> {
    let row = sqlx::query(
        "SELECT g.id AS request_id, 'generation' AS request_kind, u.account_id, g.key_id, g.public_model AS model, g.cost_micros, g.completed_at, CAST(NULL AS BIGINT) AS input_tokens, CAST(NULL AS BIGINT) AS cached_input_tokens, CAST(NULL AS BIGINT) AS cache_write_tokens, CAST(NULL AS BIGINT) AS output_tokens, CAST(NULL AS TEXT) AS usage_basis, u.enforcement_mode, l.id AS settlement_id, l.amount_micros, l.currency, l.created_at AS settled_at FROM generation_jobs g JOIN usage_reservations u ON u.id = g.reservation_id LEFT JOIN ledger_entries l ON l.account_id = u.account_id AND l.key_id = u.key_id AND l.kind = 'usage' AND l.source = u.id WHERE g.id = $1 AND g.completed_at IS NOT NULL",
    )
    .bind(request_id.to_string())
    .fetch_optional(&mut **tx)
    .await?;
    publish_settlement_row(tx, row).await
}

async fn publish_settlement_row(
    tx: &mut Transaction<'_, Any>,
    row: Option<AnyRow>,
) -> Result<bool, AppError> {
    let Some(row) = row else {
        return Ok(false);
    };
    let enforcement_mode =
        EnforcementMode::from_storage(row.try_get::<String, _>("enforcement_mode")?.as_str())
            .ok_or(AppError::internal("settlements_publish_settlement_row_1"))?;
    if enforcement_mode == EnforcementMode::MeteredUnlimited {
        return Ok(false);
    }
    let settlement_id: String = row
        .try_get::<Option<String>, _>("settlement_id")?
        .ok_or(AppError::internal("settlements_publish_settlement_row_2"))?;
    let amount_micros: i64 = row
        .try_get::<Option<i64>, _>("amount_micros")?
        .ok_or(AppError::internal("settlements_publish_settlement_row_3"))?;
    let cost_micros: i64 = row.try_get("cost_micros")?;
    if cost_micros < 0 || amount_micros.checked_neg() != Some(cost_micros) {
        return Err(AppError::internal("settlements_publish_settlement_row_4"));
    }
    let account_id: String = row.try_get("account_id")?;
    let request_id: String = row.try_get("request_id")?;
    let request_kind: String = row.try_get("request_kind")?;

    super::lock_credit_account(tx, &account_id, None)
        .await?
        .ok_or(AppError::internal("settlements_publish_settlement_row_5"))?;
    // A publisher we waited for may just have committed this exact request.
    // Check on a fresh snapshot before allocating a sequence number.
    let existing = sqlx::query(
        "SELECT settlement_id FROM account_settlement_feed WHERE request_kind = $1 AND request_id = $2",
    )
    .bind(&request_kind)
    .bind(&request_id)
    .fetch_optional(&mut **tx)
    .await?;
    if let Some(existing) = existing {
        return if existing.try_get::<String, _>("settlement_id")? == settlement_id {
            Ok(true)
        } else {
            Err(AppError::internal("settlements_publish_settlement_row_6"))
        };
    }
    let sequence: i64 = sqlx::query_scalar(
        "UPDATE credit_accounts SET settlement_sequence = settlement_sequence + 1 WHERE id = $1 RETURNING settlement_sequence",
    )
    .bind(&account_id)
    .fetch_one(&mut **tx)
    .await?;
    let inserted = sqlx::query(
        "INSERT INTO account_settlement_feed (settlement_id, account_id, settlement_sequence, request_id, request_kind, key_id, model, cost_micros, currency, settled_at, completed_at, input_tokens, cached_input_tokens, cache_write_tokens, output_tokens, usage_basis) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16)",
    )
    .bind(settlement_id)
    .bind(account_id)
    .bind(sequence)
    .bind(request_id)
    .bind(request_kind)
    .bind(row.try_get::<String, _>("key_id")?)
    .bind(row.try_get::<String, _>("model")?)
    .bind(cost_micros)
    .bind(
        row.try_get::<Option<String>, _>("currency")?
            .ok_or(AppError::internal("settlements_publish_settlement_row_7"))?,
    )
    .bind(
        row.try_get::<Option<i64>, _>("settled_at")?
            .ok_or(AppError::internal("settlements_publish_settlement_row_8"))?,
    )
    .bind(row.try_get::<i64, _>("completed_at")?)
    .bind(row.try_get::<Option<i64>, _>("input_tokens")?)
    .bind(row.try_get::<Option<i64>, _>("cached_input_tokens")?)
    .bind(row.try_get::<Option<i64>, _>("cache_write_tokens")?)
    .bind(row.try_get::<Option<i64>, _>("output_tokens")?)
    .bind(row.try_get::<Option<String>, _>("usage_basis")?)
    .execute(&mut **tx)
    .await?;
    if inserted.rows_affected() != 1 {
        return Err(AppError::internal("settlements_publish_settlement_row_9"));
    }
    Ok(true)
}

fn account_settlement_from_row(row: &AnyRow) -> Result<AccountSettlementView, AppError> {
    let cost_micros: i64 = row.try_get("cost_micros")?;
    if cost_micros < 0 {
        return Err(AppError::internal(
            "settlements_account_settlement_from_row_1",
        ));
    }
    let kind = match row.try_get::<String, _>("request_kind")?.as_str() {
        "text" => AccountSettlementKind::Text,
        "generation" => AccountSettlementKind::Generation,
        _ => {
            return Err(AppError::internal(
                "settlements_account_settlement_from_row_2",
            ));
        }
    };
    Ok(AccountSettlementView {
        settlement_id: parse_uuid(row.try_get("settlement_id")?)?,
        settlement_sequence: row.try_get("settlement_sequence")?,
        request_id: parse_uuid(row.try_get("request_id")?)?,
        kind,
        account_id: parse_uuid(row.try_get("account_id")?)?,
        key_id: parse_uuid(row.try_get("key_id")?)?,
        model: row.try_get("model")?,
        cost: micros_to_decimal_string(cost_micros),
        currency: row.try_get("currency")?,
        settled_at: row.try_get("settled_at")?,
        completed_at: row.try_get("completed_at")?,
        input_tokens: row.try_get("input_tokens")?,
        cached_input_tokens: row.try_get("cached_input_tokens")?,
        cache_write_tokens: row.try_get("cache_write_tokens")?,
        output_tokens: row.try_get("output_tokens")?,
        usage_basis: row
            .try_get::<Option<String>, _>("usage_basis")?
            .map(|value| {
                RequestUsageBasis::from_storage(&value).ok_or(AppError::internal(
                    "settlements_account_settlement_from_row_3",
                ))
            })
            .transpose()?,
    })
}
