//! Runtime completion is not permission to settle an unknown financial result.
//! The gateway writes this observation before returning a finished response so
//! a delivered 502 cannot stay blank. Financial settlement stays asynchronous.
use super::super::parse_uuid;
use super::super::*;

#[cfg(test)]
pub(crate) mod tests;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct PendingProxyOperationalTerminal {
    pub status_code: i64,
    pub error_code: Option<String>,
    pub terminal_cause: Option<String>,
    pub stage: Option<String>,
    pub completed_at: i64,
    pub duration_ms: i64,
    pub first_output_ms: Option<i64>,
    pub generation_duration_ms: Option<i64>,
    pub response_object: String,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct PendingProxyOperationalTerminalAck {
    pub request_id: Uuid,
    pub reservation_id: Uuid,
    pub fence: Uuid,
    pub receipt_id: Uuid,
    pub operational_digest: String,
    // The local partition pin is never taken from a wire receipt.
    #[serde(skip)]
    pub request_created_at: i64,
}

#[derive(Clone, Default)]
pub(crate) struct ExpiredProxyOwnerScan {
    after: Option<(i64, String)>,
    upper: Option<i64>,
}

impl ExpiredProxyOwnerScan {
    pub(crate) fn has_more(&self) -> bool {
        self.after.is_some()
    }
}

fn conflict() -> AppError {
    AppError::Conflict("operational terminal authority or receipt mismatch".into())
}

fn validate(input: &PendingProxyOperationalTerminal) -> Result<(), AppError> {
    if !(200..=599).contains(&input.status_code)
        || input.duration_ms < 0
        || input.first_output_ms.is_some_and(|value| value < 0)
        || input.generation_duration_ms.is_some_and(|value| value < 0)
        || input.error_code.as_ref().is_some_and(|value| {
            value.is_empty()
                || value.len() > 128
                || !value
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || b"._-".contains(&byte))
        })
        || input.terminal_cause.as_deref().is_some_and(|value| {
            crate::model::failure_diagnostic(Some(value)).is_none()
                || value == "gateway_pre_admission"
        })
        || input.stage.as_deref().is_some_and(|stage| {
            !matches!(
                stage,
                "upstream_response_headers"
                    | "upstream_response_body"
                    | "response_delivery"
                    | "buffered_response_ready"
            )
        })
        || input.response_object.is_empty()
        || input.response_object.chars().any(char::is_control)
    {
        return Err(conflict());
    }
    Ok(())
}

#[allow(dead_code)] // API journal integration is owned separately.
impl Database {
    /// An ACK proves only that this exact runtime observation is durable. It
    /// cannot release a hold or retire a journal awaiting financial settlement.
    pub(crate) async fn record_pending_proxy_operational_terminal(
        &self,
        claim: &PendingProxySettlementClaim,
        receipt_id: Uuid,
        terminal: &PendingProxyOperationalTerminal,
        upstream_attribution: ProxyRequestUpstreamAttribution,
    ) -> Result<PendingProxyOperationalTerminalAck, AppError> {
        self.record_pending_proxy_operational_terminal_inner(
            claim,
            receipt_id,
            terminal,
            upstream_attribution,
            false,
            None,
        )
        .await
    }

    // Once checked out, unrelated pool turnover is no longer progress for
    // this writer. Keep the same acquisition and SQL future even on a stall.
    pub(crate) async fn observe_disconnect_write(
        &self,
        claim: &PendingProxySettlementClaim,
        receipt_id: Uuid,
        terminal: &PendingProxyOperationalTerminal,
        attribution: ProxyRequestUpstreamAttribution,
        owner_turn: &tokio::sync::Mutex<()>,
        on_stall: impl FnOnce(),
    ) -> Result<PendingProxyOperationalTerminalAck, AppError> {
        use std::sync::atomic::{AtomicBool, Ordering};
        let started = AtomicBool::new(false);
        let write = async {
            let _turn = owner_turn.lock().await;
            let connection = self.acquire_request_connection("write_transaction").await?;
            started.store(true, Ordering::Release);
            self.record_pending_proxy_operational_terminal_inner(
                claim,
                receipt_id,
                terminal,
                attribution,
                false,
                Some(self.completed_read(connection)),
            )
            .await
        };
        let progress = || {
            (!started.load(Ordering::Acquire)).then(|| {
                let (_, _, _, _, returned, _) = self.pool.diagnostics().snapshot();
                returned
            })
        };
        crate::proxy_lifecycle::watch_disconnect_write(write, progress, on_stall).await
    }

    // Construct this terminal future outside its caller's poll frame. Keep
    // synchronous and deferred receipt branches in the same implementation.
    #[inline(never)]
    fn record_pending_proxy_operational_terminal_inner<'a>(
        &'a self,
        claim: &'a PendingProxySettlementClaim,
        receipt_id: Uuid,
        terminal: &'a PendingProxyOperationalTerminal,
        upstream_attribution: ProxyRequestUpstreamAttribution,
        require_expired: bool,
        checkout: Option<AdmissionConnection>,
    ) -> std::pin::Pin<
        Box<
            impl std::future::Future<Output = Result<PendingProxyOperationalTerminalAck, AppError>>
            + Send
            + 'a,
        >,
    > {
        Box::pin(async move {
            validate(terminal)?;
            let bytes = serde_json::to_vec(&serde_json::json!({
                "version": 1, "claim": claim, "receipt_id": receipt_id,
                "terminal": terminal, "attribution": upstream_attribution,
            }))
            .map_err(|_| {
                AppError::internal(
                    "operational_terminal_record_pending_proxy_operational_terminal_1",
                )
            })?;
            let operational_digest = blake3::hash(&bytes).to_hex().to_string();
            let mut tx = self.begin_write_transaction_with(checkout).await?;
            let locator = sqlx::query(
            "SELECT created_at FROM request_record_locators WHERE id = $1 AND tenant_id = $2 AND key_id = $3",
        )
        .bind(claim.request_id.to_string())
        .bind(claim.tenant_id.to_string())
        .bind(claim.key_id.to_string())
        .fetch_optional(&mut *tx)
        .await?
        .ok_or_else(conflict)?;
            let created_at: i64 = locator.try_get("created_at")?;
            if terminal.completed_at < created_at {
                return Err(conflict());
            }
            // Same private request row first as claim/finalizer. No completed_at
            // predicate: an exact operational receipt may arrive after accounting.
            let (owned, _) = self
                .lock_request_terminal_owner(
                    &mut tx,
                    claim.request_id,
                    claim.tenant_id,
                    claim.key_id,
                    claim.reservation_id,
                    (Some(created_at), super::owner::TerminalLockScope::Any),
                )
                .await?;
            if owned.is_none() {
                return Err(conflict());
            }
            // Take a fresh snapshot after waiting for the owner lock: a competing
            // writer may have committed this receipt while we were waiting.
            let pending = if self.can_drain_deferred_terminal_events() {
                "o.finished_event_pending"
            } else {
                "CAST(NULL AS BIGINT)"
            };
            let expiry = if require_expired {
                "AND q.completed_at IS NULL AND q.proxy_owner_expires_at <= $5
                 AND q.proxy_owner_token = $6 AND o.request_id IS NULL"
            } else {
                ""
            };
            let mut lookup = sqlx::query(sqlx::AssertSqlSafe(format!(
                "SELECT p.tenant_id,p.key_id,p.account_id,p.reservation_id,p.owner_token,
                        p.fence,p.contract_digest,p.contract_json,p.state,
                        q.protocol,q.model,o.receipt_id,o.operational_digest,o.status_code,
                        o.error_code,o.stage,{pending} AS finished_event_pending
                 FROM request_records q
                 JOIN pending_proxy_settlements p ON p.request_id=q.id
                 LEFT JOIN proxy_operational_terminals o ON o.request_id=q.id
                 WHERE q.id=$1 AND q.created_at={created_at} AND q.tenant_id=$2
                   AND q.key_id=$3 AND q.reservation_id=$4 {expiry}"
            )))
            .persistent(false)
            .bind(claim.request_id.to_string())
            .bind(claim.tenant_id.to_string())
            .bind(claim.key_id.to_string())
            .bind(claim.reservation_id.to_string());
            if require_expired {
                lookup = lookup
                    .bind(self.request_owner_now(&mut tx).await?)
                    .bind(claim.owner_token.to_string());
            }
            let authority = lookup
                .fetch_optional(&mut *tx)
                .await?
                .ok_or_else(conflict)?;
            for (column, expected) in [
                ("tenant_id", claim.tenant_id.to_string()),
                ("key_id", claim.key_id.to_string()),
                ("account_id", claim.account_id.to_string()),
                ("reservation_id", claim.reservation_id.to_string()),
                ("owner_token", claim.owner_token.to_string()),
                ("fence", claim.fence.to_string()),
                ("contract_digest", claim.contract_digest.clone()),
            ] {
                if authority.try_get::<String, _>(column)? != expected {
                    return Err(conflict());
                }
            }
            let contract: Value = serde_json::from_str(
                &authority.try_get::<String, _>("contract_json")?,
            )
            .map_err(|_| {
                AppError::internal(
                    "operational_terminal_record_pending_proxy_operational_terminal_2",
                )
            })?;
            let contract_bytes = serde_json::to_vec(&contract).map_err(|_| {
                AppError::internal(
                    "operational_terminal_record_pending_proxy_operational_terminal_3",
                )
            })?;
            if blake3::hash(&contract_bytes).to_hex().as_str() != claim.contract_digest {
                return Err(conflict());
            }
            if contract["input_ceiling"].as_i64() != Some(claim.input_token_ceiling)
                || contract["output_ceiling"].as_i64() != Some(claim.output_token_ceiling)
                || contract["tier"].as_str() != Some(claim.requested_service_tier.as_str())
                || !matches!(
                    authority.try_get::<String, _>("state")?.as_str(),
                    "pending" | "applied"
                )
            {
                return Err(conflict());
            }
            let existing = authority.try_get::<Option<String>, _>("receipt_id")?;
            if existing.as_ref() == Some(&receipt_id.to_string()) {
                if authority.try_get::<String, _>("operational_digest")? != operational_digest {
                    return Err(conflict());
                }
                super::terminal_stats_write::enqueue_unknown_terminal_stats_write_in_transaction(
                    &mut tx,
                    &claim.request_id.to_string(),
                    Some(created_at),
                )
                .await?;
            } else {
                // Use the frozen contract, not a mutable request/candidate lookup,
                // so recovery has identical attribution after financial completion.
                let ids = match &upstream_attribution {
                    ProxyRequestUpstreamAttribution::KeepSelected => (
                        contract["upstream_account_id"].as_str().map(str::to_owned),
                        contract["model_route_id"].as_str().map(str::to_owned),
                    ),
                    ProxyRequestUpstreamAttribution::LastDispatched(Some((account, route, _))) => {
                        (Some(account.to_string()), Some(route.to_string()))
                    }
                    ProxyRequestUpstreamAttribution::LastDispatched(None) => (None, None),
                };
                if let Some(previous_receipt) = existing {
                    let row = &authority;
                    // Expiry closes a connection, not the financial claim. Only
                    // the subsequently applied receipt can supersede that marker.
                    if require_expired
                        || row.try_get::<i64, _>("status_code")? != 502
                        || row.try_get::<Option<String>, _>("error_code")?.as_deref()
                            != Some("gateway_owner_lost")
                        || row.try_get::<Option<String>, _>("stage")?.as_deref()
                            != Some("response_delivery")
                        || terminal.error_code.as_deref() == Some("gateway_owner_lost")
                    {
                        return Err(conflict());
                    }
                    // Conflict is terminal for the journal. Retry while finance
                    // or the immutable event for the old observation is pending.
                    if authority.try_get::<String, _>("state")? == "pending"
                        || row.try_get::<Option<i64>, _>("finished_event_pending")? == Some(1)
                    {
                        return Err(AppError::NotFound);
                    }
                    let updated = sqlx::query(
                    "UPDATE proxy_operational_terminals AS o SET receipt_id=$1, operational_digest=$2,
                     status_code=$3,error_code=$4,terminal_cause_code=$5,stage=$6,completed_at=$7,
                     duration_ms=$8,first_output_ms=$9,generation_duration_ms=$10,response_object=$11,
                     upstream_account_id=$12,model_route_id=$13,recorded_at=$14
                     WHERE request_id=$15 AND request_created_at=$16 AND receipt_id=$17
                     AND status_code=502 AND error_code='gateway_owner_lost' AND stage='response_delivery'
                     AND EXISTS (SELECT 1 FROM pending_proxy_settlements p
                       WHERE p.request_id=o.request_id AND p.tenant_id=o.tenant_id AND p.key_id=o.key_id
                         AND p.account_id=o.account_id AND p.reservation_id=o.reservation_id
                         AND p.owner_token=o.owner_token AND p.fence=o.fence AND p.contract_digest=o.contract_digest
                         AND p.state='applied' AND p.receipt_id=$1 AND p.status_code=$3
                         AND COALESCE(p.error_code,'')=COALESCE($4,'') AND p.response_object=$11)",
                )
                .bind(receipt_id.to_string()).bind(&operational_digest)
                .bind(terminal.status_code).bind(&terminal.error_code).bind(&terminal.terminal_cause)
                .bind(&terminal.stage).bind(terminal.completed_at).bind(terminal.duration_ms)
                .bind(terminal.first_output_ms).bind(terminal.generation_duration_ms)
                .bind(&terminal.response_object).bind(&ids.0).bind(&ids.1).bind(unix_millis())
                .bind(claim.request_id.to_string()).bind(created_at).bind(previous_receipt)
                .execute(&mut *tx).await?;
                    if updated.rows_affected() != 1 {
                        return Err(conflict());
                    }
                    // Keep the account ACK. The ordinary projector replaces the
                    // previous contribution and publishes the corrected result.
                    sqlx::query(
                    "UPDATE terminal_projection_outbox SET status_code=$1,error_code=$2,
                     terminal_cause_code=$3,completed_at=$4,duration_ms=$5,response_object=$6,
                     upstream_account_id=$7,model_route_id=$8,projected_at=NULL,statistics_outcome=NULL,
                     lease_owner=NULL,lease_expires_at=NULL
                     WHERE request_id=$9 AND created_at=$10 AND tenant_id=$11 AND key_id=$12
                       AND reservation_id=$13 AND account_id=$14 AND status_code=502
                       AND error_code='gateway_owner_lost' AND COALESCE(statistics_outcome,'') <> 'pruned'",
                )
                .bind(terminal.status_code).bind(terminal.error_code.as_deref().unwrap_or(""))
                .bind(&terminal.terminal_cause).bind(terminal.completed_at).bind(terminal.duration_ms)
                .bind(&terminal.response_object).bind(ids.0.unwrap_or_default()).bind(ids.1.unwrap_or_default())
                .bind(claim.request_id.to_string()).bind(created_at).bind(claim.tenant_id.to_string())
                .bind(claim.key_id.to_string()).bind(claim.reservation_id.to_string()).bind(claim.account_id.to_string())
                .execute(&mut *tx).await?;
                } else {
                    // Usage may remain unknown indefinitely. Publish the
                    // sender with this receipt, without settling the hold.
                    if authority.try_get::<String, _>("state")? == "pending" {
                        upstream_attribution
                            .restore_dispatched(
                                &mut tx,
                                claim.request_id,
                                claim.tenant_id,
                                claim.key_id,
                                claim.reservation_id,
                                created_at,
                            )
                            .await?;
                    }
                    sqlx::query(
                "INSERT INTO proxy_operational_terminals (request_id,request_created_at,tenant_id,key_id,account_id,reservation_id,owner_token,fence,contract_digest,receipt_id,operational_digest,status_code,error_code,terminal_cause_code,stage,completed_at,duration_ms,first_output_ms,generation_duration_ms,response_object,upstream_account_id,model_route_id,recorded_at) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21,$22,$23)",
            )
            .bind(claim.request_id.to_string())
            .bind(created_at)
            .bind(claim.tenant_id.to_string())
            .bind(claim.key_id.to_string())
            .bind(claim.account_id.to_string())
            .bind(claim.reservation_id.to_string())
            .bind(claim.owner_token.to_string())
            .bind(claim.fence.to_string())
            .bind(&claim.contract_digest)
            .bind(receipt_id.to_string())
            .bind(&operational_digest)
            .bind(terminal.status_code)
            .bind(&terminal.error_code)
            .bind(&terminal.terminal_cause)
            .bind(&terminal.stage)
            .bind(terminal.completed_at)
            .bind(terminal.duration_ms)
            .bind(terminal.first_output_ms)
            .bind(terminal.generation_duration_ms)
            .bind(&terminal.response_object)
            .bind(ids.0)
            .bind(ids.1)
            .bind(unix_millis())
            .execute(&mut *tx)
            .await?;
                    // Publish the execution receipt atomically, independently of archive
                    // permits and financial fields. Legacy storage requires numeric
                    // placeholders; the shared read model emits unknown usage until the
                    // authoritative financial source is complete.
                    super::terminal_stats_write::enqueue_unknown_terminal_stats_write_in_transaction(
            &mut tx,
            &claim.request_id.to_string(),
            Some(created_at),
        )
        .await?;
                    let pending_started = super::lifecycle::prepare_pending_started_in_transaction(
                        &mut tx,
                        &claim.request_id.to_string(),
                        true,
                    )
                    .await?;
                    let finished = crate::db::history_immutable_outbox::EventDraft {
                        event_id: Uuid::nil().to_string(),
                        tenant_id: claim.tenant_id.to_string(),
                        key_id: claim.key_id.to_string(),
                        request_id: claim.request_id.to_string(),
                        event_at: terminal.completed_at,
                        event_kind: "finished".into(),
                        protocol: authority.try_get("protocol")?,
                        model: authority.try_get("model")?,
                        status_code: Some(terminal.status_code),
                        duration_ms: Some(terminal.duration_ms),
                        input_tokens: 0,
                        output_tokens: 0,
                        cost_micros: 0,
                        error_code: terminal.error_code.clone(),
                    }
                    .prepare(&mut tx)
                    .await?;
                    if self
                        .defer_terminal_events_for_request(&mut tx, &claim.request_id.to_string())
                        .await?
                    {
                        let envelope =
                            crate::db::history_immutable_outbox::FrozenOperationalEvents::freeze(
                                &mut tx,
                                pending_started,
                                finished,
                            )
                            .await?;
                        // The exact owner row already serializes with ordinary request
                        // settlement. The locator also fences archive acceptance.
                        if self.should_defer_archive_events()
                            && matches!(self.backend, DatabaseBackend::PostgreSql)
                        {
                            sqlx::query("SELECT id FROM request_record_locators WHERE id=$1 AND created_at=$2 AND tenant_id=$3 AND key_id=$4 FOR UPDATE")
                        .bind(claim.request_id.to_string()).bind(created_at)
                        .bind(claim.tenant_id.to_string()).bind(claim.key_id.to_string())
                        .fetch_one(&mut *tx).await?;
                        }
                        let queued = sqlx::query("UPDATE proxy_operational_terminals SET finished_event_pending=1, finished_event_envelope_json=$1 WHERE request_id=$2 AND receipt_id=$3 AND finished_event_pending IS NULL")
                    .bind(envelope)
                    .bind(claim.request_id.to_string())
                    .bind(receipt_id.to_string())
                    .execute(&mut *tx)
                    .await?;
                        if queued.rows_affected() != 1 {
                            return Err(conflict());
                        }
                    } else {
                        crate::db::history_immutable_outbox::PreparedEventCapture::publish_pair(
                            &mut tx,
                            pending_started,
                            Some(finished),
                            terminal.completed_at,
                            terminal.completed_at,
                        )
                        .await?;
                    }
                }
            }
            tx.commit().await?;
            Ok(PendingProxyOperationalTerminalAck {
                request_id: claim.request_id,
                reservation_id: claim.reservation_id,
                fence: claim.fence,
                receipt_id,
                operational_digest,
                request_created_at: created_at,
            })
        })
    }

    /// A gateway that died after admitting a request stops renewing its owner
    /// lease. Record that the connection is over so the list does not keep
    /// showing the request as still running. Billing stays unknown.
    pub(crate) async fn close_expired_proxy_owners(&self, limit: i64) -> Result<u64, AppError> {
        self.close_expired_proxy_owners_page(limit, &mut ExpiredProxyOwnerScan::default())
            .await
    }

    pub(crate) async fn close_expired_proxy_owners_page(
        &self,
        limit: i64,
        scan: &mut ExpiredProxyOwnerScan,
    ) -> Result<u64, AppError> {
        self.close_owner_page(limit, scan, &[]).await
    }

    pub(crate) async fn close_unknown_proxy_owners(&self, ids: &[String]) -> Result<u64, AppError> {
        if ids.is_empty() {
            return Ok(0);
        }
        self.close_owner_page(ids.len() as i64, &mut ExpiredProxyOwnerScan::default(), ids)
            .await
    }

    async fn close_owner_page(
        &self,
        limit: i64,
        scan: &mut ExpiredProxyOwnerScan,
        unknown: &[String],
    ) -> Result<u64, AppError> {
        let mut connection = self.pool.acquire().await?;
        let now = self.request_owner_now(&mut connection).await?;
        connection.finish();
        let upper = *scan.upper.get_or_insert(now);
        // Keep both cursor shapes indexable. Fetch the contract and locator
        // only for keys with no terminal, in the same statement snapshot.
        let bounds = if !unknown.is_empty() {
            let keys = (3..3 + unknown.len())
                .map(|i| format!("${i}"))
                .collect::<Vec<_>>();
            format!(
                "AND unknown_reason IS NOT NULL AND request_id IN ({})",
                keys.join(",")
            )
        } else if scan.after.is_some() {
            "AND unknown_reason IS NULL AND (updated_at, request_id) > ($3, $4)".to_owned()
        } else {
            "AND unknown_reason IS NULL".to_owned()
        };
        let mut query = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT page.updated_at, page.request_id, l.created_at AS located_at,
                    p.tenant_id, p.key_id, p.account_id, p.reservation_id,
                    p.owner_token, p.fence, p.contract_digest, p.contract_json
             FROM (SELECT updated_at, request_id FROM pending_proxy_settlements
                   WHERE state = 'pending' AND updated_at <= $1 {bounds}
                   ORDER BY updated_at, request_id LIMIT $2) page
             LEFT JOIN proxy_operational_terminals o ON o.request_id = page.request_id
             LEFT JOIN pending_proxy_settlements p
               ON p.request_id = CASE WHEN o.request_id IS NULL THEN page.request_id END
             LEFT JOIN request_record_locators l
               ON l.id = p.request_id AND l.tenant_id = p.tenant_id AND l.key_id = p.key_id
             ORDER BY page.updated_at, page.request_id"
        )))
        .bind(upper)
        .bind(limit);
        if let Some((updated, id)) = &scan.after {
            query = query.bind(updated).bind(id);
        }
        for id in unknown {
            query = query.bind(id);
        }
        let rows = query.fetch_all(&self.pool).await?;
        if rows.is_empty() {
            scan.after = None;
            scan.upper = None;
        }
        let mut closed = 0_u64;
        for row in rows {
            let request_id_text: String = row.try_get("request_id")?;
            scan.after = Some((row.try_get("updated_at")?, request_id_text.clone()));
            let Some(created_at) = row.try_get::<Option<i64>, _>("located_at")? else {
                continue;
            };
            let request_id = parse_uuid(request_id_text)?;
            let tenant: String = row.try_get("tenant_id")?;
            let key: String = row.try_get("key_id")?;
            let eligible = sqlx::query(sqlx::AssertSqlSafe(format!("SELECT 1 FROM request_records q WHERE q.id = $1 AND q.created_at = $2 AND q.created_at = {created_at} AND q.tenant_id = $3 AND q.key_id = $4 AND q.reservation_id = $5 AND q.completed_at IS NULL AND q.proxy_owner_expires_at IS NOT NULL AND q.proxy_owner_expires_at <= $6 AND NOT EXISTS (SELECT 1 FROM proxy_operational_terminals o WHERE o.request_id = q.id)")))
                .persistent(false)
                .bind(request_id.to_string()).bind(created_at).bind(&tenant).bind(&key).bind(row.try_get::<String,_>("reservation_id")?).bind(now).fetch_optional(&self.pool).await?;
            if eligible.is_none() {
                continue;
            }
            let contract: serde_json::Value = serde_json::from_str(
                &row.try_get::<String, _>("contract_json")?,
            )
            .map_err(|_| AppError::internal("operational_terminal_close_expired_proxy_owners_1"))?;
            let claim = PendingProxySettlementClaim {
                request_id,
                tenant_id: parse_uuid(row.try_get("tenant_id")?)?,
                key_id: parse_uuid(row.try_get("key_id")?)?,
                account_id: parse_uuid(row.try_get("account_id")?)?,
                reservation_id: parse_uuid(row.try_get("reservation_id")?)?,
                owner_token: parse_uuid(row.try_get("owner_token")?)?,
                fence: parse_uuid(row.try_get("fence")?)?,
                contract_digest: row.try_get("contract_digest")?,
                input_token_ceiling: contract
                    .get("input_ceiling")
                    .and_then(serde_json::Value::as_i64)
                    .ok_or(AppError::internal(
                        "operational_terminal_close_expired_proxy_owners_1",
                    ))?,
                output_token_ceiling: contract
                    .get("output_ceiling")
                    .and_then(serde_json::Value::as_i64)
                    .ok_or(AppError::internal(
                        "operational_terminal_close_expired_proxy_owners_2",
                    ))?,
                requested_service_tier: contract
                    .get("tier")
                    .and_then(serde_json::Value::as_str)
                    .unwrap_or("default")
                    .to_owned(),
            };
            let terminal = PendingProxyOperationalTerminal {
                status_code: 502,
                error_code: Some("gateway_owner_lost".to_owned()),
                terminal_cause: None,
                stage: Some("response_delivery".to_owned()),
                completed_at: now.max(created_at),
                duration_ms: now.saturating_sub(created_at).max(0),
                first_output_ms: None,
                generation_duration_ms: None,
                response_object: format!("gap://{request_id}/response"),
            };
            let receipt_id = Uuid::now_v7();
            match self
                .record_pending_proxy_operational_terminal_inner(
                    &claim,
                    receipt_id,
                    &terminal,
                    ProxyRequestUpstreamAttribution::KeepSelected,
                    true,
                    None,
                )
                .await
            {
                Ok(_) => {
                    if self
                        .mark_pending_proxy_settlement_unknown(&claim)
                        .await
                        .is_err()
                    {
                        tracing::error!(%request_id, "expired proxy owner terminal was recorded but its settlement remains unmarked");
                    }
                    closed += 1;
                }
                Err(AppError::Conflict(_)) => {}
                Err(error) => {
                    tracing::error!(%request_id, error_category = error.diagnostic_category(), "expired proxy owner could not be closed");
                }
            }
        }
        Ok(closed)
    }
}
