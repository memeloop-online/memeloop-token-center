//! Recovery authority for an already admitted request. Registration happens
//! before dispatch. Delivery does not wait for the terminal receipt's DB ACK.
//! An absent journal ACK is unknown evidence, never permission to charge zero.
use super::super::*;

const RESERVATION_CONTRACT_SQL: &str = "SELECT r.account_id,r.enforcement_mode,r.reserved_micros,r.reserved_tokens,r.reserved_units,r.price_snapshot_json,q.upstream_account_id,q.model_route_id,q.upstream_model FROM usage_reservations r JOIN request_records q ON q.reservation_id = r.id WHERE r.id = $1 AND r.key_id = $2 AND q.id = $3 AND r.status = 'reserved'";

#[cfg(test)]
pub(crate) mod tests;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct PendingProxySettlementClaim {
    pub request_id: Uuid,
    pub tenant_id: Uuid,
    pub key_id: Uuid,
    pub account_id: Uuid,
    pub reservation_id: Uuid,
    pub owner_token: Uuid,
    pub fence: Uuid,
    pub contract_digest: String,
    pub input_token_ceiling: i64,
    pub output_token_ceiling: i64,
    pub requested_service_tier: String,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(crate) enum PendingProxySettlementEvidence {
    ProviderReported,
    /// Explicit upstream rejection/non-execution evidence, not a timeout,
    /// cancellation, missing journal, expired lease or process crash.
    ConfirmedNotExecuted,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct PendingProxySettlementAck {
    pub request_id: Uuid,
    pub reservation_id: Uuid,
    pub fence: Uuid,
    pub receipt_id: Uuid,
    pub receipt_digest: String,
    pub cost_micros: i64,
}

#[derive(Clone, Debug, Default)]
pub(crate) struct PendingProxySettlementRecoveryScan {
    after: Option<(i64, String)>,
    upper: Option<i64>,
}

impl PendingProxySettlementRecoveryScan {
    pub(crate) fn has_more(&self) -> bool {
        self.after.is_some()
    }
}

#[derive(Clone, Debug)]
pub(crate) struct PendingProxySettlementRecovery {
    pub(crate) claim: PendingProxySettlementClaim,
    pub(crate) receipt_id: Uuid,
    pub(crate) operational_digest: String,
    pub(crate) unknown_reason: Option<String>,
}

#[derive(Debug, Default)]
pub(crate) struct PendingProxySettlementRecoveryPage {
    pub(crate) scanned: u64,
    pub(crate) candidates: Vec<PendingProxySettlementRecovery>,
    pub(crate) unknown_without_terminal: Vec<String>,
}

// Exact rechecks and the periodic cursor must use the same authority join.
macro_rules! recovery_sql {
    ($filter:literal, $suffix:literal) => {
        concat!(
            "SELECT p.updated_at,p.request_id,p.tenant_id,p.key_id,p.account_id,p.reservation_id,p.owner_token,p.fence,p.contract_digest,p.contract_json,p.unknown_reason,o.receipt_id AS recovery_receipt_id,o.operational_digest AS recovery_operational_digest ",
            "FROM (SELECT request_id,updated_at,tenant_id,key_id,account_id,reservation_id,owner_token,fence,contract_digest,contract_json,unknown_reason,state ",
            "FROM pending_proxy_settlements WHERE ",
            $filter,
            ") p LEFT JOIN proxy_operational_terminals o ON o.request_id = p.request_id AND o.tenant_id = p.tenant_id AND o.key_id = p.key_id AND o.account_id = p.account_id AND o.reservation_id = p.reservation_id AND o.owner_token = p.owner_token AND o.fence = p.fence AND o.contract_digest = p.contract_digest ",
            $suffix
        )
    };
}

fn recovery_candidate(
    row: &sqlx::any::AnyRow,
) -> Result<Option<PendingProxySettlementRecovery>, AppError> {
    let Some(receipt_id) = row.try_get::<Option<String>, _>("recovery_receipt_id")? else {
        return Ok(None);
    };
    let Ok(receipt_id) = Uuid::parse_str(&receipt_id) else {
        return Ok(None);
    };
    let Ok((claim, _)) = recovery_claim(row) else {
        return Ok(None);
    };
    let Some(operational_digest) =
        row.try_get::<Option<String>, _>("recovery_operational_digest")?
    else {
        return Ok(None);
    };
    Ok(Some(PendingProxySettlementRecovery {
        claim,
        receipt_id,
        operational_digest,
        unknown_reason: row.try_get("unknown_reason")?,
    }))
}

pub(super) struct Receipt<'a> {
    pub claim: &'a PendingProxySettlementClaim,
    pub id: Uuid,
    pub digest: String,
    legacy_undelivered_digest: Option<&'a str>,
}

fn conflict() -> AppError {
    AppError::Conflict("pending settlement authority or receipt mismatch".into())
}

// Match maintain_postgres_partitions: literal UTC bounds prune children even
// with a generic plan; the exact admission timestamp remains a bind parameter.
fn dispatch_partition(timestamp: i64) -> Option<String> {
    use crate::db::time::{utc_day_add, utc_day_from_millis, utc_midnight_millis};

    let day = utc_day_from_millis(timestamp)?;
    let start = utc_midnight_millis(day)?;
    let end = utc_midnight_millis(utc_day_add(day, 1)?)?;
    Some(format!(
        " AND created_at >= {start} AND created_at < {end} AND created_at = $6"
    ))
}

fn encode(value: &Value) -> Result<(String, String), AppError> {
    let json = serde_json::to_string(value)
        .map_err(|_| AppError::internal("pending_settlement_digest_1"))?;
    let digest = blake3::hash(json.as_bytes()).to_hex().to_string();
    Ok((json, digest))
}

fn digest(value: &Value) -> Result<String, AppError> {
    Ok(encode(value)?.1)
}

fn recovery_claim(
    row: &sqlx::any::AnyRow,
) -> Result<(PendingProxySettlementClaim, Value), AppError> {
    let request_id = parse_uuid(row.try_get("request_id")?)?;
    let tenant_id = parse_uuid(row.try_get("tenant_id")?)?;
    let key_id = parse_uuid(row.try_get("key_id")?)?;
    let account_id = parse_uuid(row.try_get("account_id")?)?;
    let reservation_id = parse_uuid(row.try_get("reservation_id")?)?;
    let owner_token = parse_uuid(row.try_get("owner_token")?)?;
    let fence = parse_uuid(row.try_get("fence")?)?;
    let contract_digest: String = row.try_get("contract_digest")?;
    let contract_json: String = row.try_get("contract_json")?;
    let contract: Value = serde_json::from_str(&contract_json).map_err(|_| conflict())?;
    let encoded = serde_json::to_vec(&contract).map_err(|_| conflict())?;
    if blake3::hash(&encoded).to_hex().as_str() != contract_digest {
        return Err(conflict());
    }
    let contract_uuid = |field: &str| {
        contract
            .get(field)
            .and_then(Value::as_str)
            .and_then(|value| Uuid::parse_str(value).ok())
    };
    if contract_uuid("request_id") != Some(request_id)
        || contract_uuid("tenant_id") != Some(tenant_id)
        || contract_uuid("key_id") != Some(key_id)
        || contract_uuid("account_id") != Some(account_id)
        || contract_uuid("reservation_id") != Some(reservation_id)
    {
        return Err(conflict());
    }
    let input_token_ceiling = contract
        .get("input_ceiling")
        .and_then(Value::as_i64)
        .ok_or_else(conflict)?;
    let output_token_ceiling = contract
        .get("output_ceiling")
        .and_then(Value::as_i64)
        .ok_or_else(conflict)?;
    let requested_service_tier = contract
        .get("tier")
        .and_then(Value::as_str)
        .ok_or_else(conflict)?
        .to_owned();
    if input_token_ceiling < 0 || output_token_ceiling < 0 {
        return Err(conflict());
    }
    let claim = PendingProxySettlementClaim {
        request_id,
        tenant_id,
        key_id,
        account_id,
        reservation_id,
        owner_token,
        fence,
        contract_digest,
        input_token_ceiling,
        output_token_ceiling,
        requested_service_tier,
    };
    Ok((claim, contract))
}

pub(crate) enum DispatchPlan<'a> {
    Current,
    First(FirstDispatch<'a>),
    Switch(SwitchProxyCandidateInput<'a>),
}

pub(crate) struct FirstDispatch<'a> {
    pub reservation: &'a UsageReservation,
    pub price: &'a ModelPrice,
    pub output_limit: Option<i64>,
    pub assignment: (Uuid, Uuid),
    pub upstream_model: &'a str,
}

struct ContractTerms {
    account_id: Uuid,
    mode: String,
    reserved_micros: i64,
    price_snapshot: String,
    upstream_account_id: Option<String>,
    model_route_id: Option<String>,
    upstream_model: Option<String>,
}

impl FirstDispatch<'_> {
    fn terms(&self) -> Result<ContractTerms, AppError> {
        Ok(ContractTerms {
            account_id: self.reservation.account_id,
            mode: self.reservation.enforcement_mode.as_str().to_owned(),
            reserved_micros: self.reservation.reserved_micros,
            price_snapshot: super::lifecycle::output_validity_price_snapshot(
                self.price,
                self.output_limit,
            )?,
            upstream_account_id: Some(self.assignment.0.to_string()),
            model_route_id: Some(self.assignment.1.to_string()),
            upstream_model: Some(self.upstream_model.to_owned()),
        })
    }
}

fn contract(
    owner: &ProxyRequestOwner,
    reservation: &sqlx::any::AnyRow,
    route: &sqlx::any::AnyRow,
    input_ceiling: i64,
    output_ceiling: i64,
    tier: &str,
) -> Result<Value, AppError> {
    if input_ceiling.checked_add(output_ceiling)
        != Some(reservation.try_get::<i64, _>("reserved_tokens")?)
        || reservation.try_get::<i64, _>("reserved_units")? != 0
    {
        return Err(conflict());
    }
    // Legacy NULL prices are supported by the legacy finalizer's caller-price
    // fallback, but cannot establish an authoritative immutable receipt claim.
    let price_snapshot: String = reservation
        .try_get::<Option<String>, _>("price_snapshot_json")?
        .ok_or_else(conflict)?;
    serde_json::from_str::<ModelPrice>(&price_snapshot).map_err(|_| conflict())?;
    let terms = ContractTerms {
        account_id: parse_uuid(reservation.try_get("account_id")?)?,
        mode: reservation.try_get("enforcement_mode")?,
        reserved_micros: reservation.try_get("reserved_micros")?,
        price_snapshot,
        upstream_account_id: route.try_get("upstream_account_id")?,
        model_route_id: route.try_get("model_route_id")?,
        upstream_model: route.try_get("upstream_model")?,
    };
    Ok(contract_value(
        owner,
        &terms,
        input_ceiling,
        output_ceiling,
        tier,
    ))
}

fn contract_value(
    owner: &ProxyRequestOwner,
    terms: &ContractTerms,
    input_ceiling: i64,
    output_ceiling: i64,
    tier: &str,
) -> Value {
    serde_json::json!({
        "version": 1, "request_id": owner.request_id, "tenant_id": owner.tenant_id,
        "key_id": owner.key_id,
        "account_id": terms.account_id,
        "reservation_id": owner.reservation_id,
        "mode": terms.mode,
        "reserved_micros": terms.reserved_micros,
        "price_snapshot": terms.price_snapshot,
        "upstream_account_id": terms.upstream_account_id,
        "model_route_id": terms.model_route_id,
        "upstream_model": terms.upstream_model,
        "input_ceiling": input_ceiling, "output_ceiling": output_ceiling, "tier": tier,
    })
}

const INSERT_CLAIM: &str = "INSERT INTO pending_proxy_settlements (request_id, tenant_id, key_id, account_id, reservation_id, owner_token, fence, contract_digest, contract_json, state, created_at, updated_at)";

// Recheck the tuple version after a lock wait. A candidate switch touches
// the request first, even when the only change is in the reservation price.
fn dispatch_version(partition: &str) -> String {
    format!(
        "AND (tableoid, ctid::text) = (SELECT tableoid, ctid::text FROM request_records WHERE id = $1 {partition})"
    )
}

impl Database {
    #[cfg(test)]
    pub(crate) async fn claim_pending_proxy_settlement(
        &self,
        owner: &ProxyRequestOwner,
        input_token_ceiling: i64,
        output_token_ceiling: i64,
        requested_service_tier: Option<&str>,
    ) -> Result<PendingProxySettlementClaim, AppError> {
        self.claim_dispatch(
            owner,
            input_token_ceiling,
            output_token_ceiling,
            requested_service_tier,
            None,
            None,
            None,
        )
        .await
    }

    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn claim_dispatch(
        &self,
        owner: &ProxyRequestOwner,
        input: i64,
        output: i64,
        tier: Option<&str>,
        created: Option<i64>,
        checkout: Option<crate::db::AdmissionConnection>,
        first: Option<FirstDispatch<'_>>,
    ) -> Result<PendingProxySettlementClaim, AppError> {
        self.claim_dispatch_with_fence(
            owner,
            input,
            output,
            tier,
            created,
            checkout,
            first.map_or(DispatchPlan::Current, DispatchPlan::First),
            Uuid::now_v7(),
        )
        .await
        .map(|(claim, _)| claim)
    }

    pub(crate) async fn interrupted_dispatch(
        &self,
        owner: &ProxyRequestOwner,
        fence: Uuid,
    ) -> Result<Option<(PendingProxySettlementClaim, UsageReservation)>, AppError> {
        // A registration may still be committing. Wait for its request lock
        // before taking the claim snapshot (SQLite already has BEGIN IMMEDIATE).
        let mut tx = self.begin_write_transaction().await?;
        let request_id = owner.request_id.to_string();
        let partition = super::request_partition(&mut *tx, self.backend, &request_id)
            .await?
            .predicate();
        let lock = match self.backend {
            DatabaseBackend::PostgreSql => " FOR NO KEY UPDATE",
            DatabaseBackend::Sqlite => "",
        };
        let owned = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT proxy_owner_expires_at FROM request_records
             WHERE id=$1 AND tenant_id=$2 AND key_id=$3 AND reservation_id=$4 AND proxy_owner_token=$5
               AND completed_at IS NULL AND submission_started_at IS NULL{partition}{lock}"
        )))
        .persistent(partition.is_empty())
        .bind(&request_id)
        .bind(owner.tenant_id.to_string())
        .bind(owner.key_id.to_string())
        .bind(owner.reservation_id.to_string())
        .bind(owner.token.to_string())
        .fetch_optional(&mut *tx)
        .await?;
        let Some(owned) = owned else { return Ok(None) };
        // PostgreSQL READ COMMITTED needs a separate statement after the wait.
        let row = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT p.request_id,p.tenant_id,p.key_id,p.account_id,p.reservation_id,p.owner_token,p.fence,p.contract_digest,p.contract_json,
                    r.enforcement_mode,r.reserved_micros,r.reserved_tokens,r.rate_window_start,r.price_snapshot_json,
                    {} AS owner_now
             FROM pending_proxy_settlements p JOIN usage_reservations r
               ON r.id=p.reservation_id AND r.key_id=p.key_id AND r.account_id=p.account_id
             WHERE p.request_id=$1 AND p.tenant_id=$2 AND p.key_id=$3
               AND p.reservation_id=$4 AND p.owner_token=$5 AND p.fence=$6 AND p.state='pending'
               AND p.receipt_id IS NULL AND p.unknown_reason IS NULL
               AND r.status='reserved' AND r.reserved_units=0 AND r.price_snapshot_json IS NOT NULL
               AND NOT EXISTS (SELECT 1 FROM proxy_operational_terminals o WHERE o.request_id=p.request_id)",
            self.request_owner_clock_sql()
        )))
        .bind(request_id)
        .bind(owner.tenant_id.to_string())
        .bind(owner.key_id.to_string())
        .bind(owner.reservation_id.to_string())
        .bind(owner.token.to_string())
        .bind(fence.to_string())
        .fetch_optional(&mut *tx)
        .await?;
        tx.commit().await?;
        let Some(row) = row else { return Ok(None) };
        let now: i64 = row.try_get("owner_now")?;
        if owned
            .try_get::<Option<i64>, _>("proxy_owner_expires_at")?
            .is_none_or(|expires| expires <= now)
        {
            return Err(conflict());
        }
        let (claim, contract) = recovery_claim(&row)?;
        let mode: String = row.try_get("enforcement_mode")?;
        let reserved_micros: i64 = row.try_get("reserved_micros")?;
        let reserved_tokens: i64 = row.try_get("reserved_tokens")?;
        let snapshot: String = row.try_get("price_snapshot_json")?;
        if contract["mode"] != mode
            || contract["reserved_micros"] != reserved_micros
            || contract["price_snapshot"] != snapshot
            || claim
                .input_token_ceiling
                .checked_add(claim.output_token_ceiling)
                != Some(reserved_tokens)
        {
            return Err(conflict());
        }
        let price: ModelPrice = serde_json::from_str(&snapshot).map_err(|_| conflict())?;
        let reservation = UsageReservation {
            id: claim.reservation_id,
            account_id: claim.account_id,
            key_id: claim.key_id,
            enforcement_mode: EnforcementMode::from_storage(&mode).ok_or_else(conflict)?,
            reserved_micros,
            reserved_tokens,
            rate_window_start: row.try_get("rate_window_start")?,
            input_micros_per_million: price.input_micros_per_million,
            output_micros_per_million: price.output_micros_per_million,
            price_tiers: price.tiers,
        };
        Ok(Some((claim, reservation)))
    }

    async fn confirm_dispatch_commit(
        &self,
        owner: &ProxyRequestOwner,
        fence: Uuid,
        digest: &str,
        resized: bool,
        error: sqlx::Error,
    ) -> Result<(PendingProxySettlementClaim, Option<UsageReservation>), AppError> {
        match self.interrupted_dispatch(owner, fence).await {
            Ok(Some((claim, reservation))) if claim.contract_digest == digest => {
                Ok((claim, resized.then_some(reservation)))
            }
            Ok(_) => Err(error.into()),
            Err(_) => Err(AppError::internal("dispatch_commit_unconfirmed")),
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn claim_dispatch_with_fence(
        &self,
        owner: &ProxyRequestOwner,
        input_token_ceiling: i64,
        output_token_ceiling: i64,
        requested_service_tier: Option<&str>,
        request_created_at: Option<i64>,
        mut checkout: Option<crate::db::AdmissionConnection>,
        plan: DispatchPlan<'_>,
        fence: Uuid,
    ) -> Result<(PendingProxySettlementClaim, Option<UsageReservation>), AppError> {
        if input_token_ceiling < 0 || output_token_ceiling < 0 {
            return Err(conflict());
        }
        let tier = requested_service_tier.unwrap_or("default");
        validate_service_tier(tier)?;
        let claim = |account_id, fence, contract_digest| PendingProxySettlementClaim {
            request_id: owner.request_id,
            tenant_id: owner.tenant_id,
            key_id: owner.key_id,
            account_id,
            reservation_id: owner.reservation_id,
            owner_token: owner.token,
            fence,
            contract_digest,
            input_token_ceiling,
            output_token_ceiling,
            requested_service_tier: tier.to_owned(),
        };
        let postgres = matches!(self.backend, DatabaseBackend::PostgreSql);
        if postgres
            && let DispatchPlan::First(first) = &plan
            && self.gateway_archive_retry_deadline().is_none()
            && let Some(at) = request_created_at
            && let Some(partition) = dispatch_partition(at)
            && let Ok(terms) = first.terms()
            && let Some(tokens) = input_token_ceiling.checked_add(output_token_ceiling)
        {
            let (json, digest) = encode(&contract_value(
                owner,
                &terms,
                input_token_ceiling,
                output_token_ceiling,
                tier,
            ))?;
            // A single implicit transaction is safe only for an exact new
            // claim. Lock before sampling the lease clock, then compare every
            // predicted contract term with the database (including price bytes).
            // A miss writes neither a claim nor a stage. Never lock the
            // reservation while holding the request row.
            let sql = format!(
                "WITH locked AS MATERIALIZED (
                    SELECT proxy_owner_expires_at FROM request_records
                    WHERE id=$1 AND tenant_id=$2 AND key_id=$3 AND reservation_id=$4
                      AND proxy_owner_token=$5 AND completed_at IS NULL AND submission_started_at IS NULL
                      {partition} {version}
                      AND created_at=(SELECT created_at FROM request_record_locators
                                      WHERE id=$1 AND tenant_id=$2 AND key_id=$3)
                      AND upstream_account_id=$10 AND model_route_id=$11 AND upstream_model=$12
                    FOR NO KEY UPDATE
                 ), matched AS MATERIALIZED (
                    SELECT r.account_id, locked.proxy_owner_expires_at, {clock} AS owner_now
                    FROM locked CROSS JOIN usage_reservations r
                    WHERE r.id=$4 AND r.key_id=$3 AND r.status='reserved'
                      AND r.account_id=$13 AND r.enforcement_mode=$14 AND r.reserved_micros=$15
                      AND r.reserved_tokens=$16 AND r.reserved_units=0 AND r.price_snapshot_json=$17
                 ), inserted AS (
                    {INSERT_CLAIM}
                    SELECT $1,$2,$3,account_id,$4,$5,$7,$8,$9,'pending',owner_now,owner_now
                    FROM matched WHERE proxy_owner_expires_at > owner_now
                    ON CONFLICT(request_id) DO NOTHING RETURNING fence
                 )
                 UPDATE request_records SET in_flight_stage='upstream_response_headers'
                 FROM inserted WHERE id=$1 {partition}",
                version = dispatch_version(&partition),
                clock = self.request_owner_clock_sql(),
            );
            let mut connection = match self.take_admission_connection(checkout.take()) {
                Some(connection) => *connection,
                None => Box::pin(self.acquire_request_connection("write_transaction")).await?,
            };
            connection.query_phase(false);
            // The statement includes an implicit commit. Never replay an
            // uncertain write; only a confirmed no-op can enter the fallback.
            let result = sqlx::query(sqlx::AssertSqlSafe(sql))
                .bind(owner.request_id.to_string())
                .bind(owner.tenant_id.to_string())
                .bind(owner.key_id.to_string())
                .bind(owner.reservation_id.to_string())
                .bind(owner.token.to_string())
                .bind(at)
                .bind(fence.to_string())
                .bind(&digest)
                .bind(json)
                .bind(terms.upstream_account_id)
                .bind(terms.model_route_id)
                .bind(terms.upstream_model)
                .bind(terms.account_id.to_string())
                .bind(terms.mode)
                .bind(terms.reserved_micros)
                .bind(tokens)
                .bind(terms.price_snapshot)
                .execute(&mut *connection)
                .await;
            let result = match result {
                Ok(result) => result,
                Err(error) => {
                    drop(connection);
                    return Box::pin(
                        self.confirm_dispatch_commit(owner, fence, &digest, false, error),
                    )
                    .await;
                }
            };
            if result.rows_affected() == 1 {
                connection.finish();
                return Ok((claim(terms.account_id, fence, digest), None));
            }
            checkout = Some(self.completed_read(connection));
        }
        let mut tx = Box::pin(self.begin_write_transaction_with(checkout)).await?;
        // Same first row as finalization and the orphan CAS: a stale orphan
        // selection must recheck our responsibility after acquiring this row.
        // Record the dispatch stage with the claim; rejected claims roll it back.
        // Prune PostgreSQL partitions with the exact timestamp persisted by
        // admission when available; rebuilt owners without it resolve the
        // globally unique locator first. The locked row supplies the route even
        // after a concurrent reassignment.
        let located = super::partition::request_partition_with_created_at(
            &mut *tx,
            self.backend,
            &owner.request_id.to_string(),
            request_created_at,
        )
        .await?;
        // A failed new claim must leave the last dispatch's route, price and
        // reservation intact. Read the claim terms only after the resize.
        let resized = if let DispatchPlan::Switch(input) = plan {
            if input.request_id != owner.request_id
                || input.tenant_id != owner.tenant_id
                || input.key.key_id != owner.key_id
                || input.reservation.id != owner.reservation_id
                || input.input_token_ceiling != input_token_ceiling
                || input.output_token_ceiling != output_token_ceiling
            {
                return Err(conflict());
            }
            Some(
                Box::pin(self.switch_proxy_candidate_in_transaction(&mut tx, input, &located))
                    .await?,
            )
        } else {
            None
        };
        // Reuse the prepared UPDATE across dispatches on the same connection.
        let (timestamp, mut partition) = if let super::partition::RequestPartition::Located(at) =
            located
            && let Some(sql) = dispatch_partition(at)
        {
            (Some(at), sql)
        } else {
            (None, located.predicate())
        };
        if postgres {
            // Keep the ownership fence in the UPDATE snapshot as well as
            // supplying a constant for plan-time partition pruning.
            partition.push_str(" AND created_at = (SELECT created_at FROM request_record_locators WHERE id = $1 AND tenant_id = $2 AND key_id = $3)");
        }
        let lock_query = |version: &str| {
            format!(
                "UPDATE request_records SET in_flight_stage = 'upstream_response_headers' WHERE id = $1 AND tenant_id = $2 AND key_id = $3 AND reservation_id = $4 AND proxy_owner_token = $5 AND completed_at IS NULL AND submission_started_at IS NULL {partition} {version} RETURNING proxy_owner_expires_at,upstream_account_id,model_route_id,upstream_model"
            )
        };
        let projection = format!(
            "r.account_id,r.enforcement_mode,r.reserved_micros,r.reserved_tokens,r.reserved_units,r.price_snapshot_json,{} AS owner_now",
            self.request_owner_clock_sql()
        );
        // Candidate resize/repricing always updates the request first, even
        // when the route fields stay unchanged. READ COMMITTED rechecks this
        // predicate on the latest tuple after a wait; the subquery still sees
        // the statement snapshot. Never pair a newer request with older prices.
        let combined = if postgres {
            // Keep the version comparison a rechecked filter, not a TID scan key.
            let version = dispatch_version(&partition);
            let update = lock_query(&version);
            let snapshot = format!(
                "SELECT owned.*, {projection} FROM owned CROSS JOIN usage_reservations r
                 WHERE r.id = $4 AND r.key_id = $3 AND r.status = 'reserved'"
            );
            Some(format!("WITH owned AS ({update}) {snapshot}"))
        } else {
            None
        };
        let update = |query: String| {
            let query = sqlx::query(sqlx::AssertSqlSafe(query))
                .persistent(!postgres || timestamp.is_some())
                .bind(owner.request_id.to_string())
                .bind(owner.tenant_id.to_string())
                .bind(owner.key_id.to_string())
                .bind(owner.reservation_id.to_string())
                .bind(owner.token.to_string());
            match timestamp {
                Some(at) => query.bind(at),
                None => query,
            }
        };
        let snapshot = if let Some(query) = combined {
            update(query).fetch_optional(&mut *tx).await?
        } else {
            None
        };
        // SQLite and a missed version guard use the original two statements:
        // recheck all owner predicates and read a fresh snapshot after locking.
        let locked;
        let refreshed;
        let (owned, reservation) = if let Some(row) = snapshot.as_ref() {
            (row, row)
        } else {
            locked = update(lock_query(""))
                .fetch_optional(&mut *tx)
                .await?
                .ok_or_else(conflict)?;
            let query = format!(
                "SELECT {projection} FROM usage_reservations r WHERE r.id = $1 AND r.key_id = $2 AND r.status = 'reserved'"
            );
            refreshed = sqlx::query(sqlx::AssertSqlSafe(query))
                .bind(owner.reservation_id.to_string())
                .bind(owner.key_id.to_string())
                .fetch_optional(&mut *tx)
                .await?
                .ok_or_else(conflict)?;
            (&locked, &refreshed)
        };
        let now: i64 = reservation.try_get("owner_now")?;
        if owned
            .try_get::<Option<i64>, _>("proxy_owner_expires_at")?
            .is_none_or(|expiry| expiry <= now)
        {
            return Err(conflict());
        }
        let account_id = parse_uuid(reservation.try_get("account_id")?)?;
        let contract = contract(
            owner,
            reservation,
            owned,
            input_token_ceiling,
            output_token_ceiling,
            tier,
        )?;
        let (contract_json, contract_digest) = encode(&contract)?;
        let registered_fence = sqlx::query_scalar::<_, String>(sqlx::AssertSqlSafe(format!(
            "{INSERT_CLAIM}
             VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,'pending',$10,$10)
             ON CONFLICT(request_id) DO UPDATE SET
               fence = CASE WHEN pending_proxy_settlements.contract_digest = excluded.contract_digest
                            THEN pending_proxy_settlements.fence ELSE excluded.fence END,
               contract_digest = excluded.contract_digest, contract_json = excluded.contract_json,
               updated_at = excluded.updated_at
             WHERE pending_proxy_settlements.owner_token = excluded.owner_token
               AND pending_proxy_settlements.state = 'pending'
               AND pending_proxy_settlements.receipt_id IS NULL
             RETURNING fence"
        )))
            .bind(owner.request_id.to_string()).bind(owner.tenant_id.to_string())
            .bind(owner.key_id.to_string()).bind(account_id.to_string()).bind(owner.reservation_id.to_string())
            .bind(owner.token.to_string()).bind(fence.to_string()).bind(&contract_digest)
            .bind(contract_json).bind(now).fetch_optional(&mut *tx).await?
            .ok_or_else(conflict)?;
        let registered_fence = parse_uuid(registered_fence)?;
        // Do not write delivery_prepared/started: registration is neither
        // downstream delivery evidence nor a prohibition on route failover.
        if let Err(error) = tx.commit().await {
            return Box::pin(self.confirm_dispatch_commit(
                owner,
                fence,
                &contract_digest,
                resized.is_some(),
                error,
            ))
            .await;
        }
        #[cfg(test)]
        if crate::db::test_support::DISPATCH_COMMITTED
            .try_with(|ready| ready.notify_one())
            .is_ok()
        {
            std::future::pending::<()>().await;
        }
        Ok((
            claim(account_id, registered_fence, contract_digest),
            resized,
        ))
    }

    pub(crate) async fn mark_pending_proxy_settlement_unknown(
        &self,
        claim: &PendingProxySettlementClaim,
    ) -> Result<(), AppError> {
        let mut transaction = self.begin_write_transaction().await?;
        let (matched, created_at) = self
            .lock_request_terminal_owner(
                &mut transaction,
                claim.request_id,
                claim.tenant_id,
                claim.key_id,
                claim.reservation_id,
                (None, super::owner::TerminalLockScope::Any),
            )
            .await?;
        let marked = sqlx::query("UPDATE pending_proxy_settlements SET unknown_reason = 'authoritative_usage_unavailable', updated_at = $7 WHERE request_id = $1 AND tenant_id = $2 AND key_id = $3 AND reservation_id = $4 AND fence = $5 AND contract_digest = $6 AND state = 'pending' AND (unknown_reason IS NULL OR unknown_reason <> 'authoritative_usage_unavailable')")
            .bind(claim.request_id.to_string()).bind(claim.tenant_id.to_string()).bind(claim.key_id.to_string())
            .bind(claim.reservation_id.to_string()).bind(claim.fence.to_string()).bind(&claim.contract_digest)
            .bind(unix_millis()).execute(&mut *transaction).await?;
        if marked.rows_affected() == 0 {
            let already_unknown = sqlx::query_scalar::<_, i64>(
                "SELECT 1 FROM pending_proxy_settlements WHERE request_id = $1 AND tenant_id = $2 AND key_id = $3 AND reservation_id = $4 AND fence = $5 AND contract_digest = $6 AND state = 'pending' AND unknown_reason = 'authoritative_usage_unavailable'",
            )
            .bind(claim.request_id.to_string())
            .bind(claim.tenant_id.to_string())
            .bind(claim.key_id.to_string())
            .bind(claim.reservation_id.to_string())
            .bind(claim.fence.to_string())
            .bind(&claim.contract_digest)
            .fetch_optional(&mut *transaction)
            .await?;
            if already_unknown.is_none() {
                return Err(conflict());
            }
            transaction.commit().await?;
            return Ok(());
        }
        // The financial fact survives retirement of the source. Only an
        // existing, locked source can contribute statistics.
        if matched.is_some() {
            super::terminal_stats_write::enqueue_unknown_terminal_stats_write_in_transaction(
                &mut transaction,
                &claim.request_id.to_string(),
                created_at,
            )
            .await?;
        }
        transaction.commit().await?;
        Ok(())
    }

    /// Bounded, stable-key scan of pending settlements that already have an
    /// operational terminal. The page boundary advances for every matching
    /// pending row, including rows whose terminal cannot yet be recovered, so
    /// one unavailable receipt cannot starve later work.
    pub(crate) async fn pending_proxy_settlement_operational_recovery_page(
        &self,
        limit: i64,
        scan: &mut PendingProxySettlementRecoveryScan,
    ) -> Result<PendingProxySettlementRecoveryPage, AppError> {
        #[cfg(test)]
        if let Ok(result) = crate::db::test_support::SETTLEMENT_READ.try_with(|read| read(None)) {
            result?;
        }
        let limit = limit.clamp(1, 1_000);
        let mut connection = self.pool.acquire().await?;
        let now = self.request_owner_now(&mut connection).await?;
        connection.finish();
        let upper = *scan.upper.get_or_insert(now);
        let rows = match &scan.after {
            Some((updated_at, request_id)) => {
                sqlx::query(recovery_sql!(
                    "state = 'pending' AND updated_at <= $1 AND (updated_at, request_id) > ($2, $3) ORDER BY updated_at, request_id LIMIT $4",
                    "ORDER BY p.updated_at, p.request_id"
                ))
                .bind(upper)
                .bind(updated_at)
                .bind(request_id)
                .bind(limit)
                .fetch_all(&self.pool)
                .await?
            }
            None => {
                sqlx::query(recovery_sql!(
                    "state = 'pending' AND updated_at <= $1 ORDER BY updated_at, request_id LIMIT $2",
                    "ORDER BY p.updated_at, p.request_id"
                ))
                .bind(upper)
                .bind(limit)
                .fetch_all(&self.pool)
                .await?
            }
        };
        let scanned = rows.len() as u64;
        let complete = rows.len() < limit as usize;
        let mut candidates = Vec::with_capacity(rows.len());
        let mut unknown_without_terminal = Vec::new();
        let mut last = None;
        for row in rows {
            let request_id: String = row.try_get("request_id")?;
            let updated_at: i64 = row.try_get("updated_at")?;
            // Unknown usage alone does not prove the gateway has finished.
            // Preserve the owner check for missing receipts without scanning
            // every historical hold again in the gateway reaper.
            if row
                .try_get::<Option<String>, _>("recovery_receipt_id")?
                .is_none()
                && row
                    .try_get::<Option<String>, _>("unknown_reason")?
                    .is_some()
            {
                unknown_without_terminal.push(request_id.clone());
            }
            last = Some((updated_at, request_id));
            if let Some(candidate) = recovery_candidate(&row)? {
                candidates.push(candidate);
            }
        }
        if complete {
            scan.after = None;
            scan.upper = None;
        } else {
            scan.after = last;
        }
        Ok(PendingProxySettlementRecoveryPage {
            scanned,
            candidates,
            unknown_without_terminal,
        })
    }

    /// The wakeup is not authority. Only return still-pending, unchanged
    /// requests; a replacement receipt belongs to a future periodic scan.
    pub(crate) async fn recheck_pending_proxy_settlements(
        &self,
        expected: &[&PendingProxySettlementRecovery],
    ) -> Result<Vec<PendingProxySettlementRecovery>, AppError> {
        if expected.is_empty() {
            return Ok(Vec::new());
        }
        #[cfg(test)]
        if let Ok(result) =
            crate::db::test_support::SETTLEMENT_READ.try_with(|read| read(Some(expected.len())))
        {
            result?;
        }
        let binds = (1..=expected.len())
            .map(|i| format!("${i}"))
            .collect::<Vec<_>>()
            .join(",");
        // Bound by primary keys before filtering state, not a walk of the
        // (state, updated_at, request_id) index in periodic cursor order.
        let mut query = sqlx::query(sqlx::AssertSqlSafe(format!(
            recovery_sql!("request_id IN ({}) LIMIT {}", "WHERE p.state = 'pending'"),
            binds,
            expected.len()
        )));
        for candidate in expected {
            query = query.bind(candidate.claim.request_id.to_string());
        }
        let mut confirmed = Vec::new();
        for row in query.fetch_all(&self.pool).await? {
            if let Some(current) = recovery_candidate(&row)?
                && expected.iter().any(|prior| {
                    current.claim == prior.claim
                        && current.receipt_id == prior.receipt_id
                        && current.operational_digest == prior.operational_digest
                })
            {
                confirmed.push(current);
            }
        }
        Ok(confirmed)
    }

    #[cfg(test)]
    pub(crate) async fn finish_pending_proxy_settlement(
        &self,
        claim: &PendingProxySettlementClaim,
        receipt_id: Uuid,
        evidence: PendingProxySettlementEvidence,
        input: FinishProxyRequest<'_>,
        upstream_attribution: ProxyRequestUpstreamAttribution,
    ) -> Result<PendingProxySettlementAck, AppError> {
        self.finish_pending_proxy_settlement_with_legacy_proof(
            claim,
            receipt_id,
            evidence,
            input,
            upstream_attribution,
            None,
        )
        .await
    }

    pub(crate) async fn finish_pending_proxy_settlement_with_legacy_proof(
        &self,
        claim: &PendingProxySettlementClaim,
        receipt_id: Uuid,
        evidence: PendingProxySettlementEvidence,
        input: FinishProxyRequest<'_>,
        upstream_attribution: ProxyRequestUpstreamAttribution,
        legacy_undelivered_digest: Option<&str>,
    ) -> Result<PendingProxySettlementAck, AppError> {
        if legacy_undelivered_digest.is_some()
            && (evidence != PendingProxySettlementEvidence::ConfirmedNotExecuted
                || upstream_attribution != ProxyRequestUpstreamAttribution::LastDispatched(None))
        {
            return Err(conflict());
        }
        if input.request_id != claim.request_id
            || input.tenant_id != claim.tenant_id
            || input.reservation.id != claim.reservation_id
            || input.reservation.key_id != claim.key_id
            || input.reservation.account_id != claim.account_id
            || input.input_token_ceiling != claim.input_token_ceiling
            || input.output_token_ceiling != claim.output_token_ceiling
            || input.requested_service_tier.unwrap_or("default") != claim.requested_service_tier
        {
            return Err(conflict());
        }
        if let Some(conversation) = input.conversation.as_ref()
            && (conversation.key.tenant_id != claim.tenant_id
                || conversation.key.key_id != claim.key_id
                || conversation.key.account_id != claim.account_id)
        {
            return Err(conflict());
        }
        match evidence {
            PendingProxySettlementEvidence::ProviderReported
                if input.usage_basis != Some(crate::model::RequestUsageBasis::ProviderReported) =>
            {
                return Err(conflict());
            }
            PendingProxySettlementEvidence::ConfirmedNotExecuted
                if input.usage != TokenUsage::default()
                    || !(400..=599).contains(&input.status_code)
                    || input.usage_basis != Some(crate::model::RequestUsageBasis::NotObserved) =>
            {
                return Err(conflict());
            }
            _ => {}
        }
        let value = serde_json::json!({
            "version": 1, "claim": claim, "evidence": evidence,
            "status": input.status_code, "error": input.error_code, "response": input.response_object,
            "duration": input.duration_ms, "first_output": input.first_output_ms,
            "generation_duration": input.generation_duration_ms,
            "cause": input.terminal_cause.map(|cause| cause.as_str()),
            "input": input.usage.input_tokens, "cached": input.usage.cached_input_tokens,
            "cache_write": input.usage.cache_write_tokens, "output": input.usage.output_tokens,
            "tier": input.usage.service_tier, "cache_coverage": input.usage.cache_coverage.map(|c| (c.read_tokens, c.inclusive_input_tokens)),
            "routing_session": input.routing_session_id, "routing_at": input.routing_terminal_observed_at,
            "attribution": upstream_attribution,
            "conversation": input.conversation.as_ref().map(|c| serde_json::json!({
                "key": c.key.key_id, "tenant": c.key.tenant_id, "principal": c.key.principal_id,
                // Match every field persisted as key_snapshot_json by the
                // conversation outbox, including on the applied replay path.
                "key_snapshot": {
                    "account_id": c.key.account_id, "alias": c.key.alias,
                    "currency": c.key.currency, "credential_generation": c.key.credential_generation,
                    "policy": c.key.policy,
                },
                "body": c.request_json, "hints": c.hints, "client": c.client_name, "response": c.upstream_response_id,
            })),
        });
        let receipt = Receipt {
            claim,
            id: receipt_id,
            digest: digest(&value)?,
            legacy_undelivered_digest,
        };
        self.finish_proxy_request_with_pending_receipt(input, upstream_attribution, &receipt)
            .await?;
        // This read is required even after AlreadyFinished; only the matching
        // financial receipt is an ACK allowing the independent journal deletion.
        let cost_micros: i64 = sqlx::query_scalar("SELECT cost_micros FROM pending_proxy_settlements WHERE request_id = $1 AND reservation_id = $2 AND fence = $3 AND receipt_id = $4 AND receipt_digest = $5 AND state = 'applied'")
            .bind(claim.request_id.to_string()).bind(claim.reservation_id.to_string()).bind(claim.fence.to_string())
            .bind(receipt_id.to_string()).bind(&receipt.digest).fetch_optional(&self.pool).await?.ok_or_else(conflict)?;
        Ok(PendingProxySettlementAck {
            request_id: claim.request_id,
            reservation_id: claim.reservation_id,
            fence: claim.fence,
            receipt_id,
            receipt_digest: receipt.digest,
            cost_micros,
        })
    }
}

/// Called with the request owner row already locked. Legacy cancellation and a
/// reaper selected before registration must both pass this same guard.
pub(super) async fn guard(
    tx: &mut Transaction<'_, Any>,
    input: &FinishProxyRequest<'_>,
    receipt: Option<&Receipt<'_>>,
    locked_created_at: Option<i64>,
    attribution: &ProxyRequestUpstreamAttribution,
) -> Result<Option<FinishProxyRequestResult>, AppError> {
    let projection = match attribution {
        ProxyRequestUpstreamAttribution::KeepSelected => "",
        ProxyRequestUpstreamAttribution::LastDispatched(_) => {
            ", p.contract_json, (SELECT o.receipt_id FROM proxy_operational_terminals o
               WHERE o.request_id=p.request_id AND o.fence=p.fence AND o.contract_digest=p.contract_digest) AS operational_receipt"
        }
    };
    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT tenant_id,key_id,account_id,reservation_id,owner_token,fence,contract_digest,state,
                receipt_id,receipt_digest,cost_micros,status_code,error_code,response_object{projection}
         FROM pending_proxy_settlements p WHERE request_id = $1"
    )))
        .bind(input.request_id.to_string()).fetch_optional(&mut **tx).await?;
    let Some(row) = row else {
        return if receipt.is_none() {
            Ok(None)
        } else {
            Err(conflict())
        };
    };
    let Some(receipt) = receipt else {
        return Err(conflict());
    };
    let claim = receipt.claim;
    for (column, expected) in [
        ("tenant_id", claim.tenant_id.to_string()),
        ("key_id", claim.key_id.to_string()),
        ("account_id", claim.account_id.to_string()),
        ("reservation_id", claim.reservation_id.to_string()),
        ("owner_token", claim.owner_token.to_string()),
        ("fence", claim.fence.to_string()),
        ("contract_digest", claim.contract_digest.clone()),
    ] {
        if row.try_get::<String, _>(column)? != expected {
            return Err(conflict());
        }
    }
    if row.try_get::<String, _>("state")? == "applied" {
        if row.try_get::<Option<String>, _>("receipt_id")?.as_deref()
            != Some(receipt.id.to_string().as_str())
            || row
                .try_get::<Option<String>, _>("receipt_digest")?
                .as_deref()
                != Some(receipt.digest.as_str())
        {
            return Err(conflict());
        }
        return Ok(Some(FinishProxyRequestResult::AlreadyFinished {
            status_code: row.try_get("status_code")?,
            cost_micros: row.try_get("cost_micros")?,
            error_code: row.try_get("error_code")?,
            response_object: row.try_get("response_object")?,
        }));
    }
    // Already-applied receipts remain replayable without a live source.
    // For pending receipts reuse the authoritative timestamp of the owner.
    let mut sql = if tx.as_mut().backend_name() == "PostgreSQL" {
        let created_at = locked_created_at.ok_or_else(conflict)?;
        format!("{RESERVATION_CONTRACT_SQL} AND q.created_at = {created_at}")
    } else {
        RESERVATION_CONTRACT_SQL.to_owned()
    };
    // The original v1 writer recorded no dispatch on the operational row
    // but left the selected route on the request. Recheck that exact receipt
    // under the owner lock; a scan-time match is not settlement authority.
    if receipt.legacy_undelivered_digest.is_some() {
        sql.push_str(
            " AND q.proxy_owner_token=$4 AND EXISTS (
                SELECT 1 FROM proxy_operational_terminals o
                WHERE o.request_id=q.id AND o.request_created_at=q.created_at
                  AND o.tenant_id=q.tenant_id AND o.key_id=q.key_id
                  AND o.account_id=r.account_id AND o.reservation_id=r.id
                  AND o.owner_token=q.proxy_owner_token AND o.fence=$5
                  AND o.contract_digest=$6 AND o.receipt_id=$7 AND o.operational_digest=$8
                  AND o.upstream_account_id IS NULL AND o.model_route_id IS NULL)",
        );
    }
    let mut query = sqlx::query(sqlx::AssertSqlSafe(sql))
        .persistent(false)
        .bind(claim.reservation_id.to_string())
        .bind(claim.key_id.to_string())
        .bind(claim.request_id.to_string());
    if let Some(expected) = receipt.legacy_undelivered_digest {
        query = query
            .bind(claim.owner_token.to_string())
            .bind(claim.fence.to_string())
            .bind(&claim.contract_digest)
            .bind(receipt.id.to_string())
            .bind(expected);
    }
    let reservation = query
        .fetch_optional(&mut **tx)
        .await?
        .ok_or_else(conflict)?;
    let owner = ProxyRequestOwner {
        request_id: claim.request_id,
        tenant_id: claim.tenant_id,
        key_id: claim.key_id,
        reservation_id: claim.reservation_id,
        token: claim.owner_token,
    };
    let mut live = contract(
        &owner,
        &reservation,
        &reservation,
        claim.input_token_ceiling,
        claim.output_token_ceiling,
        &claim.requested_service_tier,
    )?;
    if receipt.legacy_undelivered_digest.is_some() {
        // No substitution: every live term, including the still-selected
        // triple, must match the frozen contract and its digest below.
        let frozen: Value = serde_json::from_str(&row.try_get::<String, _>("contract_json")?)
            .map_err(|_| conflict())?;
        if live != frozen {
            return Err(conflict());
        }
    } else if let ProxyRequestUpstreamAttribution::LastDispatched(dispatch) = attribution
        && row.try_get::<Option<String>, _>("operational_receipt")? == Some(receipt.id.to_string())
    {
        // Only the same operational receipt can have replaced the selected
        // candidate. Verify its published triple before restoring contract terms.
        let (account, route, model) = match dispatch {
            Some((account, route, model)) => (Some(account), Some(route), Some(model)),
            None => (None, None, None),
        };
        if live["upstream_account_id"] != serde_json::json!(account)
            || live["model_route_id"] != serde_json::json!(route)
            || live["upstream_model"] != serde_json::json!(model)
        {
            return Err(conflict());
        }
        let frozen: Value = serde_json::from_str(&row.try_get::<String, _>("contract_json")?)
            .map_err(|_| conflict())?;
        for field in ["upstream_account_id", "model_route_id", "upstream_model"] {
            live[field] = frozen[field].clone();
        }
    }
    if digest(&live)? != claim.contract_digest {
        return Err(conflict());
    }
    Ok(None)
}

pub(super) async fn acknowledge(
    tx: &mut Transaction<'_, Any>,
    receipt: &Receipt<'_>,
    input: &FinishProxyRequest<'_>,
    cost_micros: i64,
    now: i64,
) -> Result<(), AppError> {
    let acknowledged = sqlx::query("UPDATE pending_proxy_settlements SET state = 'applied', receipt_id = $1, receipt_digest = $2, cost_micros = $3, status_code = $4, error_code = $5, response_object = $6, applied_at = $7, updated_at = $7 WHERE request_id = $8 AND fence = $9 AND state = 'pending'")
        .bind(receipt.id.to_string()).bind(&receipt.digest).bind(cost_micros)
        .bind(input.status_code).bind(input.error_code).bind(input.response_object).bind(now)
        .bind(input.request_id.to_string()).bind(receipt.claim.fence.to_string()).execute(&mut **tx).await?;
    if acknowledged.rows_affected() != 1 {
        return Err(conflict());
    }
    Ok(())
}
