use std::collections::BTreeMap;

use sha2::{Digest, Sha256};
use sqlx::{Row, any::AnyRow};
use uuid::Uuid;

use super::super::{AppError, Database, parse_uuid, unix_millis};
use crate::provider::{
    AuthorizedUpstreamCandidate, PROXY_ROUTING_POLICY, ResolvedUpstream, UpstreamTransportSnapshot,
    open_credential, validate_config,
};

use super::types::{GrantedModelCapabilitySource, RouteSelectionOptions};

// One primary-key lookup inside the authorization snapshot; no follow-up
// query or supplier operation. Old snapshots do not carry account scope.
const ACCOUNT_QUOTA_JOIN: &str = "LEFT JOIN upstream_quota_observations allowance
    ON allowance.upstream_account_id=a.id AND allowance.tenant_id=a.tenant_id
    AND allowance.credential_generation=a.credential_generation
    AND allowance.config_revision=a.updated_at
    AND allowance.observed_at<=$6 AND allowance.valid_until>$6
    AND allowance.observation_json LIKE '%:account:%'
    AND allowance.observation_json LIKE '%\"exhausted\"%true%'";

pub(crate) struct DispatchCandidates {
    tenant_id: Uuid,
    key_id: Uuid,
    rows: std::sync::Arc<Vec<AnyRow>>,
    has_eligible_rows: bool,
    pub(crate) price: Option<std::sync::Arc<(String, crate::model::ModelPrice)>>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum EmptySnapshot<'a> {
    ReturnEmpty,
    Fallback,
    CheckGrantBeforeFallback(&'a str),
}

type DispatchSnapshot = (
    UpstreamTransportSnapshot,
    Option<crate::db::AdmissionConnection>,
);

impl Database {
    #[cfg(test)]
    pub(crate) async fn reload_prepared_upstream_snapshot(
        &self,
        upstream_account_id: Uuid,
        expected_transport_revision: i64,
        expected_credential_generation: i64,
        key_material: &[u8],
    ) -> Result<Option<UpstreamTransportSnapshot>, AppError> {
        Ok(self
            .reload_dispatch_snapshot(
                upstream_account_id,
                expected_transport_revision,
                expected_credential_generation,
                key_material,
            )
            .await?
            .map(|(snapshot, _)| snapshot))
    }

    #[cfg(test)]
    pub(crate) async fn reload_dispatch_snapshot(
        &self,
        account: Uuid,
        revision: i64,
        generation: i64,
        key_material: &[u8],
    ) -> Result<Option<DispatchSnapshot>, AppError> {
        self.reload_dispatch_snapshot_with(account, revision, generation, key_material, None)
            .await
    }

    /// Reloads one coherent account/config/credential snapshot immediately
    /// before an outbound attempt. The expected revision and generation bind
    /// this read to the tuple used during request preparation.
    ///
    /// `None` is a normal readiness transition (rotation, reconfiguration,
    /// inactive, revoked, or expired); malformed encrypted/configured material
    /// remains an explicit error and must not be hidden by failover.
    pub(crate) async fn reload_dispatch_snapshot_with(
        &self,
        upstream_account_id: Uuid,
        expected_transport_revision: i64,
        expected_credential_generation: i64,
        key_material: &[u8],
        checkout: Option<crate::db::AdmissionConnection>,
    ) -> Result<Option<DispatchSnapshot>, AppError> {
        use crate::db::queued_reads::Read;

        let key = (
            upstream_account_id,
            expected_transport_revision,
            expected_credential_generation,
        );
        let refresh = async |mut connection: crate::db::request_connection::RequestConnection| {
            connection.query_phase(false);
            let row = sqlx::query(
                    "SELECT account.updated_at AS transport_revision,
                            account.credential_generation, account.driver,
                            account.config_json, credential.credential_ciphertext, credential.expires_at
                     FROM upstream_accounts account
                     JOIN upstream_credentials credential
                       ON credential.upstream_account_id = account.id
                      AND credential.generation = account.credential_generation
                      AND credential.revoked_at IS NULL
                      AND (credential.expires_at IS NULL OR credential.expires_at > $4)
                     WHERE account.id = $1 AND account.status = 'active'
                       AND account.updated_at = $2
                       AND account.credential_generation = $3",
                )
                .bind(upstream_account_id.to_string())
                .bind(expected_transport_revision)
                .bind(expected_credential_generation)
                .bind(unix_millis())
                .fetch_optional(&mut *connection)
                .await?
                .map(std::sync::Arc::new);
            Ok::<_, sqlx::Error>((row, Some(self.completed_read(connection))))
        };
        // A committed billing socket can revalidate immediately and continue
        // to the claim. Joining another reader would surrender that socket
        // and queue the entire cohort behind new billing transactions.
        let (row, checkout) = if let Some(connection) = self.take_admission_connection(checkout) {
            refresh(*connection).await?
        } else {
            match self
                .queue_generation(&self.pool.dispatch_reads, key, true)
                .await?
            {
                Read::Shared(row) => (row, None),
                Read::Query(connection, sender) => {
                    let result = refresh(connection).await?;
                    // Only the encrypted row crosses requests.
                    let _ = sender.send(result.0.clone());
                    result
                }
            }
        };
        let Some(row) = row else {
            return Ok(None);
        };
        let now = unix_millis();
        if row
            .try_get::<Option<i64>, _>("expires_at")?
            .is_some_and(|expiry| expiry <= now)
        {
            return Ok(None);
        }
        let config_json: String = row.try_get("config_json")?;
        let persisted_config: serde_json::Value = serde_json::from_str(&config_json)
            .map_err(|_| AppError::internal("resolver_reload_prepared_upstream_snapshot_1"))?;
        let ciphertext: String = row.try_get("credential_ciphertext")?;
        let credential = open_credential(&ciphertext, key_material)?;
        let config = credential.hydrate_provider_adapter_config(persisted_config)?;
        let base_url = validate_config(&config)?;
        if credential
            .expires_at()
            .is_some_and(|expires_at| expires_at <= now)
        {
            return Ok(None);
        }
        credential.validate(now)?;
        Ok(Some((
            UpstreamTransportSnapshot {
                transport_revision: row.try_get("transport_revision")?,
                credential_generation: row.try_get("credential_generation")?,
                driver: row.try_get("driver")?,
                base_url,
                config,
                credential,
            },
            checkout,
        )))
    }

    pub async fn reload_persisted_generation_upstream(
        &self,
        tenant_id: Uuid,
        public_model: &str,
        upstream_account_id: Uuid,
        key_material: &[u8],
    ) -> Result<Option<ResolvedUpstream>, AppError> {
        let row = sqlx::query(
            route_sql!("SELECT r.id AS route_id, candidate.upstream_model, a.id AS account_id,
                    a.updated_at AS transport_revision, a.credential_generation,
                    a.driver, a.config_json, c.credential_ciphertext
             FROM model_routes r
             JOIN ", " candidate
               ON candidate.tenant_id = r.tenant_id AND candidate.model_route_id = r.id
             JOIN upstream_accounts a ON a.tenant_id = r.tenant_id AND a.id = candidate.upstream_account_id AND a.status = 'active'
             JOIN upstream_credentials c ON c.upstream_account_id = a.id AND c.generation = a.credential_generation AND c.revoked_at IS NULL AND (c.expires_at IS NULL OR c.expires_at > $4)
             WHERE r.tenant_id = $1 AND r.public_model = $2 AND r.protocol = 'generation'
               AND candidate.upstream_account_id = $3
             ORDER BY r.priority, r.id LIMIT 1"),
        )
        .bind(tenant_id.to_string())
        .bind(public_model)
        .bind(upstream_account_id.to_string())
        .bind(unix_millis())
        .fetch_optional(&self.pool)
        .await?;
        let Some(row) = row else {
            return Ok(None);
        };
        let config_json: String = row.try_get("config_json")?;
        let persisted_config: serde_json::Value = serde_json::from_str(&config_json)
            .map_err(|_| AppError::internal("resolver_reload_persisted_generation_upstream_1"))?;
        let ciphertext: String = row.try_get("credential_ciphertext")?;
        let credential = open_credential(&ciphertext, key_material)?;
        let config = credential.hydrate_provider_adapter_config(persisted_config)?;
        let base_url = validate_config(&config)?;
        Ok(Some(ResolvedUpstream {
            route_id: parse_uuid(row.try_get("route_id")?)?,
            account_id: parse_uuid(row.try_get("account_id")?)?,
            transport_revision: row.try_get("transport_revision")?,
            credential_generation: row.try_get("credential_generation")?,
            driver: row.try_get("driver")?,
            base_url,
            config,
            upstream_model: row.try_get("upstream_model")?,
            credential,
        }))
    }

    /// Resolves exact-route and route-group grants only. Credential groups are
    /// presentation metadata and are intentionally absent from this query.
    pub async fn resolve_authorized_upstream_with_hint(
        &self,
        key_id: Uuid,
        tenant_id: Uuid,
        public_model: &str,
        protocol: &str,
        selection: RouteSelectionOptions,
        key_material: &[u8],
    ) -> Result<Option<ResolvedUpstream>, AppError> {
        Ok(self
            .resolve_authorized_upstream_candidates_with_hint(
                key_id,
                tenant_id,
                public_model,
                protocol,
                selection,
                key_material,
            )
            .await?
            .into_iter()
            .next())
    }

    /// Returns every currently authorized candidate in deterministic failover
    /// order. A matching authorized account hint is preferred without
    /// narrowing the set, so health admission and request-local failover may
    /// continue with the remaining authorized candidates. Without a matching
    /// hint, lower route priorities are exhausted first; candidates at the
    /// same priority use weighted rendezvous ordering so a stable selection
    /// seed remains sticky while the candidate set is unchanged.
    pub async fn resolve_authorized_upstream_candidates_with_hint(
        &self,
        key_id: Uuid,
        tenant_id: Uuid,
        public_model: &str,
        protocol: &str,
        selection: RouteSelectionOptions,
        key_material: &[u8],
    ) -> Result<Vec<ResolvedUpstream>, AppError> {
        let candidates = self
            .list_authorized_upstream_candidates_with_hint(
                key_id,
                tenant_id,
                public_model,
                protocol,
                selection,
            )
            .await?;
        let mut resolved = Vec::with_capacity(candidates.len());
        for candidate in candidates {
            if let Some(candidate) = self
                .load_authorized_upstream_candidate(&candidate, key_material)
                .await?
            {
                resolved.push(candidate);
            }
        }
        Ok(resolved)
    }

    /// Lists authorized candidates in deterministic preference order without
    /// reading their transport configuration or encrypted credentials.
    pub async fn list_authorized_upstream_candidates_with_hint(
        &self,
        key_id: Uuid,
        tenant_id: Uuid,
        public_model: &str,
        protocol: &str,
        selection: RouteSelectionOptions,
    ) -> Result<Vec<AuthorizedUpstreamCandidate>, AppError> {
        self.list_upstream_candidates_for_dispatch(
            key_id,
            tenant_id,
            public_model,
            protocol,
            selection,
            false,
        )
        .await
    }

    /// Recovery pins may inspect unavailable candidates, but still pass the
    /// same active account, grants, loading and credential checks.
    pub(crate) async fn list_upstream_candidates_for_dispatch(
        &self,
        key_id: Uuid,
        tenant_id: Uuid,
        public_model: &str,
        protocol: &str,
        selection: RouteSelectionOptions,
        recovery_probe: bool,
    ) -> Result<Vec<AuthorizedUpstreamCandidate>, AppError> {
        self.list_dispatch_candidates_snapshot(
            key_id,
            tenant_id,
            public_model,
            protocol,
            selection.request_endpoint,
            EmptySnapshot::Fallback,
        )
        .await?
        .select(selection, recovery_probe)
    }

    /// A nonempty snapshot proves a matching exact or group grant for the
    /// effective model. Only an empty snapshot needs a separate grant read
    /// to distinguish a forbidden model from an unavailable one.
    pub(crate) async fn authorize_proxy_dispatch(
        &self,
        key_id: Uuid,
        tenant_id: Uuid,
        public_model: &str,
        protocol: &str,
        request_endpoint: Option<&'static str>,
        currency: &str,
    ) -> Result<DispatchCandidates, AppError> {
        self.list_dispatch_candidates_snapshot(
            key_id,
            tenant_id,
            public_model,
            protocol,
            request_endpoint,
            EmptySnapshot::CheckGrantBeforeFallback(currency),
        )
        .await
    }

    /// Fresh dispatch admission always repeats grants, eligibility and quota
    /// filters; it cannot use the legacy empty-eligibility fallback.
    pub(crate) async fn refresh_authorized_dispatch_candidates(
        &self,
        key_id: Uuid,
        tenant_id: Uuid,
        public_model: &str,
        protocol: &str,
        selection: RouteSelectionOptions,
    ) -> Result<Vec<AuthorizedUpstreamCandidate>, AppError> {
        self.list_dispatch_candidates_snapshot(
            key_id,
            tenant_id,
            public_model,
            protocol,
            selection.request_endpoint,
            EmptySnapshot::ReturnEmpty,
        )
        .await?
        .select(selection, false)
    }

    async fn list_dispatch_candidates_snapshot(
        &self,
        key_id: Uuid,
        tenant_id: Uuid,
        public_model: &str,
        protocol: &str,
        request_endpoint: Option<&'static str>,
        empty: EmptySnapshot<'_>,
    ) -> Result<DispatchCandidates, AppError> {
        // Availability is read in the existing candidate snapshot, never by a
        // remote probe or a new per-attempt health query.
        // Reuse SQL text across requests. Only readers queued before execution
        // share rows; ordering, recovery and fallback stay request-specific.
        static SQL: [[std::sync::OnceLock<String>; 2]; 2] =
            [const { [const { std::sync::OnceLock::new() }; 2] }; 2];
        let signals = self.key_pair_signals_enabled();
        let pg = matches!(self.backend, super::super::DatabaseBackend::PostgreSql);
        // Keep the catalog view correlated with the selected route. OFFSET 0
        // prevents PostgreSQL from flattening this into a tenant-wide scan.
        let candidates = if pg {
            route_sql!(
                "JOIN LATERAL (
                 SELECT * FROM ",
                " filtered
                 WHERE tenant_id = r.tenant_id AND model_route_id = r.id OFFSET 0
             ) candidates ON TRUE"
            )
        } else {
            route_sql!(
                "JOIN ",
                " candidates
               ON candidates.tenant_id = r.tenant_id AND candidates.model_route_id = r.id"
            )
        };
        let statement = SQL[usize::from(pg)][usize::from(signals)].get_or_init(|| format!(
            "SELECT r.id AS route_id, r.priority, candidates.scheduling_weight, candidates.upstream_model,
                     a.id AS account_id, a.driver, a.updated_at AS transport_revision,
                     a.credential_generation, allowance.observation_json AS account_quota,
                     {availability_rank} AS probe_rank, {key_pair_rank} AS key_pair_rank,
                     quota.reset_at, quota.failure_kind, legacy.cooldown_until, legacy.last_failure_kind
             FROM model_routes r
             {candidates}
             JOIN upstream_accounts a ON a.id = candidates.upstream_account_id AND a.tenant_id = r.tenant_id
             {ACCOUNT_QUOTA_JOIN}
             LEFT JOIN upstream_service_probes service_probe
               ON service_probe.upstream_account_id = a.id
              AND service_probe.credential_generation = a.credential_generation
              AND service_probe.transport_revision = a.updated_at
              AND service_probe.actual_model = candidates.upstream_model
             LEFT JOIN upstream_supplier_availability quota
               ON quota.upstream_account_id = a.id AND quota.upstream_model = candidates.upstream_model
              AND quota.credential_generation = a.credential_generation AND quota.transport_revision = a.updated_at
             LEFT JOIN upstream_account_health legacy
               ON legacy.upstream_account_id = a.id AND legacy.credential_generation = a.credential_generation
              AND legacy.transport_revision = a.updated_at
             WHERE r.tenant_id = $1 AND r.public_model = $2 AND r.protocol = $3
               AND r.enabled = 1 AND r.archived_at IS NULL AND a.status = 'active'
               AND (
                 EXISTS (SELECT 1 FROM routing_grants g WHERE g.tenant_id = r.tenant_id AND g.key_id = $4 AND g.model_route_id = r.id)
                 OR EXISTS (
                   SELECT 1 FROM routing_grants g
                   JOIN model_route_group_memberships membership
                     ON membership.tenant_id = g.tenant_id AND membership.route_group_id = g.route_group_id
                   WHERE g.tenant_id = r.tenant_id AND g.key_id = $4
                     AND g.route_group_id IS NOT NULL AND membership.model_route_id = r.id
                 )
               )
             ORDER BY r.priority ASC, r.id ASC, a.id ASC
             LIMIT $5",
            availability_rank = super::availability::CANDIDATE_AVAILABILITY_RANK,
            key_pair_rank = key_pair_rank_sql(signals, 4, "candidates.upstream_model"),
        ));
        use crate::db::queued_reads::Read;
        let currency = match empty {
            EmptySnapshot::CheckGrantBeforeFallback(currency) => Some(currency.to_uppercase()),
            _ => None,
        };
        let key = (
            tenant_id,
            key_id,
            public_model.to_owned(),
            protocol.to_owned(),
            request_endpoint,
            signals,
            currency.clone(),
        );
        let queued_at = tokio::time::Instant::now();
        let (rows, price) = match self
            .queue_generation(&self.pool.group_reads.candidates, key, true)
            .await?
        {
            Read::Shared(rows) => rows,
            Read::Query(mut connection, sender) => {
                let acquired_at = tokio::time::Instant::now();
                connection.query_phase(true);
                let rows = sqlx::query(statement.as_str())
                    .bind(tenant_id.to_string())
                    .bind(public_model)
                    .bind(protocol)
                    .bind(key_id.to_string())
                    .bind(PROXY_ROUTING_POLICY.candidate_query_limit())
                    .bind(unix_millis())
                    .bind(request_endpoint)
                    .fetch_all(&mut *connection)
                    .await?;
                let fetched_at = tokio::time::Instant::now();
                let followers = sender.receiver_count();
                // Only readers admitted before candidate SQL can receive this
                // price. Avoid a second FIFO checkout for the entire cohort.
                let price = if followers > 0
                    && rows.len() <= PROXY_ROUTING_POLICY.max_resolved_candidates()
                    && let Some(currency) = currency
                    && let Some(first) = rows.first()
                {
                    let model: String = first.try_get("upstream_model")?;
                    if rows.iter().skip(1).all(|row| {
                        row.try_get::<String, _>("upstream_model")
                            .is_ok_and(|other| other == model)
                    }) {
                        Box::pin(Self::read_admission_price(
                            &mut connection,
                            &model,
                            &currency,
                        ))
                        .await
                        .map(|price| price.map(|price| std::sync::Arc::new((model, price))))
                    } else {
                        Ok(None)
                    }
                } else {
                    Ok(None)
                };
                // A stale route may refresh to a different model. Publish the
                // candidates even if speculative pricing failed; only the
                // normal lookup for the selected model can reject admission.
                let price = match price {
                    Ok(price) => {
                        connection.finish();
                        price
                    }
                    Err(_) => {
                        // Use the same discard path as a failed direct read.
                        drop(connection);
                        None
                    }
                };
                let ready_at = tokio::time::Instant::now();
                let batch = (std::sync::Arc::new(rows), price);
                let _ = sender.send(batch.clone());
                drop(sender);
                if let Some(request_id) = crate::api::current_proxy_request_id() {
                    tracing::info!(
                        %request_id,
                        followers,
                        rows = batch.0.len(),
                        queue_ms = acquired_at.duration_since(queued_at).as_millis() as u64,
                        sql_ms = fetched_at.duration_since(acquired_at).as_millis() as u64,
                        post_query_ms = ready_at.duration_since(fetched_at).as_millis() as u64,
                        "authorized candidate snapshot timings"
                    );
                }
                batch
            }
        };
        // Only the primary view enforces catalog eligibility and excluded groups.
        // Neither legacy fallback can authorize disclosing supplier restrictions.
        let has_eligible_rows = !rows.is_empty();
        let rows = if !has_eligible_rows && empty != EmptySnapshot::ReturnEmpty {
            if matches!(empty, EmptySnapshot::CheckGrantBeforeFallback(_))
                && !Box::pin(self.credential_has_authorized_route(
                    key_id,
                    tenant_id,
                    public_model,
                    protocol,
                ))
                .await?
            {
                return Err(AppError::Forbidden);
            }
            // An empty authorized set must not stop the request. Catalog
            // eligibility and grants can hide every account; dispatch still
            // needs one active upstream on this route.
            tracing::info!(
                event = "dispatch_candidate_fallback",
                %tenant_id,
                %key_id,
                "authorized candidate set was empty; selecting a configured upstream"
            );
            self.fallback_dispatch_candidates(
                tenant_id,
                key_id,
                public_model,
                protocol,
                request_endpoint,
            )
            .await?
        } else {
            rows
        };
        if rows.len() > PROXY_ROUTING_POLICY.max_resolved_candidates() {
            return Err(AppError::BadRequest(
                "authorized routing candidate set exceeds the safety limit".into(),
            ));
        }
        Ok(DispatchCandidates {
            tenant_id,
            key_id,
            rows,
            has_eligible_rows,
            price,
        })
    }
}

impl DispatchCandidates {
    pub(crate) fn cooldown_hint(&self) -> Option<(&'static str, i64)> {
        if !self.has_eligible_rows {
            return None;
        }
        super::availability::all_candidates_cooling(&self.rows, unix_millis())
    }

    pub(crate) fn select(
        &self,
        selection: RouteSelectionOptions,
        recovery_probe: bool,
    ) -> Result<Vec<AuthorizedUpstreamCandidate>, AppError> {
        let key_id = self.key_id;
        let tenant_id = self.tenant_id;
        let RouteSelectionOptions {
            upstream_account_hint,
            avoid_route_account,
            selection_seed,
            ..
        } = selection;
        let mut candidates = BTreeMap::<(Uuid, Uuid), RoutingCandidate>::new();
        let mut account_quota = BTreeMap::new();
        let snapshot_now = unix_millis();
        for row in self.rows.iter() {
            let candidate = RoutingCandidate::from_row(row, &mut account_quota, snapshot_now)?;
            if !recovery_probe && candidate.probe_rank == 2 {
                continue;
            }
            let key = (candidate.route_id, candidate.account_id);
            match candidates.get(&key) {
                Some(existing) if existing.scheduling_weight >= candidate.scheduling_weight => {}
                _ => {
                    candidates.insert(key, candidate);
                }
            }
        }
        let mut candidates = candidates.into_values().collect::<Vec<_>>();
        let hint_disposition = order_authorized_candidates(
            &mut candidates,
            key_id,
            selection_seed,
            upstream_account_hint,
            avoid_route_account,
        );
        tracing::debug!(
            event = "authorized_candidate_order",
            %tenant_id,
            %key_id,
            %selection_seed,
            candidate_count = candidates.len(),
            hint_disposition = hint_disposition.as_str(),
            "host ordered the authorized candidate set"
        );
        let mut ordered = Vec::with_capacity(
            candidates
                .len()
                .min(PROXY_ROUTING_POLICY.max_resolved_candidates()),
        );
        for candidate in candidates {
            ordered.push(AuthorizedUpstreamCandidate {
                route_id: candidate.route_id,
                account_id: candidate.account_id,
                driver: candidate.driver,
                upstream_model: candidate.upstream_model,
                transport_revision: candidate.transport_revision,
                credential_generation: candidate.credential_generation,
            });
            if ordered.len() == PROXY_ROUTING_POLICY.max_resolved_candidates() {
                break;
            }
        }
        Ok(ordered)
    }
}

impl Database {
    async fn fallback_dispatch_candidates(
        &self,
        tenant_id: Uuid,
        key_id: Uuid,
        public_model: &str,
        protocol: &str,
        request_endpoint: Option<&'static str>,
    ) -> Result<std::sync::Arc<Vec<AnyRow>>, AppError> {
        use crate::db::queued_reads::Read;
        // Both fallback statements still enforce grants. Neither a late
        // reader nor a strict refresh can consume a previous fallback result.
        let signals = self.key_pair_signals_enabled();
        let key = (
            tenant_id,
            key_id,
            public_model.to_owned(),
            protocol.to_owned(),
            request_endpoint,
            signals,
        );
        let (mut connection, sender) = match self
            .queue_generation(&self.pool.group_reads.fallback, key, true)
            .await?
        {
            Read::Shared(rows) => return Ok(rows),
            Read::Query(connection, sender) => (connection, sender),
        };
        connection.query_phase(true);
        let limit = PROXY_ROUTING_POLICY.candidate_query_limit();
        let configured = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT r.id AS route_id, r.priority, link.scheduling_weight,
                    COALESCE(link.upstream_model, r.upstream_model) AS upstream_model,
                    a.id AS account_id, a.driver, a.updated_at AS transport_revision,
                    a.credential_generation, allowance.observation_json AS account_quota,
                    {availability_rank} AS probe_rank, {key_pair_rank} AS key_pair_rank
             FROM model_routes r
             JOIN (
               SELECT direct.tenant_id, direct.model_route_id, direct.upstream_account_id,
                      direct.scheduling_weight, direct.upstream_model
               FROM model_route_upstream_accounts direct
               UNION ALL
               SELECT included.tenant_id, included.model_route_id, member.upstream_account_id,
                      100 AS scheduling_weight, NULL
               FROM model_route_included_provider_groups included
               JOIN upstream_account_provider_groups member
                 ON member.tenant_id = included.tenant_id
                AND member.provider_group_id = included.provider_group_id
               WHERE NOT EXISTS (
                 SELECT 1 FROM model_route_upstream_accounts direct
                 WHERE direct.tenant_id = included.tenant_id
                   AND direct.model_route_id = included.model_route_id
                   AND direct.upstream_account_id = member.upstream_account_id
               )
             ) link
               ON link.tenant_id = r.tenant_id AND link.model_route_id = r.id
              AND (link.upstream_model IS NULL OR link.upstream_model = r.upstream_model
                   OR EXISTS (
                     SELECT 1 FROM model_route_eligible_upstream_accounts eligible
                     WHERE eligible.tenant_id = link.tenant_id AND eligible.model_route_id = link.model_route_id
                       AND eligible.upstream_account_id = link.upstream_account_id
                       AND eligible.upstream_model = link.upstream_model
                   ))
             JOIN upstream_accounts a
               ON a.tenant_id = r.tenant_id AND a.id = link.upstream_account_id
              AND a.status = 'active'
             {ACCOUNT_QUOTA_JOIN}
             LEFT JOIN upstream_service_probes service_probe
               ON service_probe.upstream_account_id = a.id
              AND service_probe.credential_generation = a.credential_generation
              AND service_probe.transport_revision = a.updated_at
              AND service_probe.actual_model = COALESCE(link.upstream_model, r.upstream_model)
             LEFT JOIN upstream_supplier_availability quota
               ON quota.upstream_account_id = a.id AND quota.upstream_model = COALESCE(link.upstream_model, r.upstream_model)
              AND quota.credential_generation = a.credential_generation AND quota.transport_revision = a.updated_at
             LEFT JOIN upstream_account_health legacy
               ON legacy.upstream_account_id = a.id AND legacy.credential_generation = a.credential_generation
              AND legacy.transport_revision = a.updated_at
             WHERE r.tenant_id = $1 AND r.public_model = $2 AND r.protocol = $3
               AND r.enabled = 1 AND r.archived_at IS NULL
               AND (
                 EXISTS (SELECT 1 FROM routing_grants g WHERE g.tenant_id = r.tenant_id AND g.key_id = $5 AND g.model_route_id = r.id)
                 OR EXISTS (
                   SELECT 1 FROM routing_grants g
                   JOIN model_route_group_memberships membership
                     ON membership.tenant_id = g.tenant_id AND membership.route_group_id = g.route_group_id
                   WHERE g.tenant_id = r.tenant_id AND g.key_id = $5
                     AND g.route_group_id IS NOT NULL AND membership.model_route_id = r.id
                 )
               )
             ORDER BY probe_rank ASC, r.priority ASC, r.id ASC, a.id ASC
             LIMIT $4",
            availability_rank = super::availability::CANDIDATE_AVAILABILITY_RANK,
            key_pair_rank = key_pair_rank_sql(signals, 5, "COALESCE(link.upstream_model, r.upstream_model)"),
        )))
        .bind(tenant_id.to_string())
        .bind(public_model)
        .bind(protocol)
        .bind(limit)
        .bind(key_id.to_string())
        .bind(unix_millis())
        .bind(request_endpoint)
        .fetch_all(&mut *connection)
        .await?;
        let rows = if !configured.is_empty() {
            configured
        } else {
            tracing::info!(
                event = "dispatch_candidate_fallback",
                %tenant_id,
                "no configured upstream was visible; selecting any active account on the route"
            );
            sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT r.id AS route_id, r.priority, 100 AS scheduling_weight, r.upstream_model,
                    a.id AS account_id, a.driver, a.updated_at AS transport_revision,
                    a.credential_generation, allowance.observation_json AS account_quota,
                    {availability_rank} AS probe_rank, {key_pair_rank} AS key_pair_rank
             FROM model_routes r
             JOIN upstream_accounts a
               ON a.id = r.upstream_account_id
              AND a.tenant_id = r.tenant_id
              AND a.status = 'active'
              AND NOT EXISTS (
                SELECT 1 FROM model_route_upstream_accounts direct
                WHERE direct.tenant_id = r.tenant_id AND direct.model_route_id = r.id
                  AND direct.upstream_account_id = a.id AND direct.upstream_model <> r.upstream_model
              )
             {ACCOUNT_QUOTA_JOIN}
             LEFT JOIN upstream_service_probes service_probe
               ON service_probe.upstream_account_id = a.id
              AND service_probe.credential_generation = a.credential_generation
              AND service_probe.transport_revision = a.updated_at
              AND service_probe.actual_model = r.upstream_model
             LEFT JOIN upstream_supplier_availability quota
               ON quota.upstream_account_id = a.id AND quota.upstream_model = r.upstream_model
              AND quota.credential_generation = a.credential_generation AND quota.transport_revision = a.updated_at
             LEFT JOIN upstream_account_health legacy
               ON legacy.upstream_account_id = a.id AND legacy.credential_generation = a.credential_generation
              AND legacy.transport_revision = a.updated_at
             WHERE r.tenant_id = $1 AND r.public_model = $2 AND r.protocol = $3
               AND r.enabled = 1 AND r.archived_at IS NULL
               AND (
                 EXISTS (SELECT 1 FROM routing_grants g WHERE g.tenant_id = r.tenant_id AND g.key_id = $5 AND g.model_route_id = r.id)
                 OR EXISTS (
                   SELECT 1 FROM routing_grants g
                   JOIN model_route_group_memberships membership
                     ON membership.tenant_id = g.tenant_id AND membership.route_group_id = g.route_group_id
                   WHERE g.tenant_id = r.tenant_id AND g.key_id = $5
                     AND g.route_group_id IS NOT NULL AND membership.model_route_id = r.id
                 )
               )
             ORDER BY probe_rank ASC, a.id ASC
             LIMIT $4",
            availability_rank = super::availability::CANDIDATE_AVAILABILITY_RANK,
            key_pair_rank = key_pair_rank_sql(signals, 5, "r.upstream_model"),
        )))
        .bind(tenant_id.to_string())
        .bind(public_model)
        .bind(protocol)
        .bind(limit)
        .bind(key_id.to_string())
        .bind(unix_millis())
        .bind(request_endpoint)
        .fetch_all(&mut *connection)
        .await?
        };
        connection.finish();
        let rows = std::sync::Arc::new(rows);
        let _ = sender.send(rows.clone());
        Ok(rows)
    }

    /// Reads and validates one candidate immediately before request planning.
    /// A disappeared or rotated tuple is ordinary unavailability; malformed
    /// selected material remains an explicit fail-closed error.
    pub(crate) async fn load_authorized_upstream_candidate(
        &self,
        candidate: &AuthorizedUpstreamCandidate,
        key_material: &[u8],
    ) -> Result<Option<ResolvedUpstream>, AppError> {
        Ok(self
            .load_authorized_upstream_candidate_diagnostic(candidate, key_material)
            .await?
            .0)
    }

    pub(crate) async fn load_authorized_upstream_candidate_diagnostic(
        &self,
        candidate: &AuthorizedUpstreamCandidate,
        key_material: &[u8],
    ) -> Result<(Option<ResolvedUpstream>, Option<&'static str>), AppError> {
        use crate::db::queued_reads::Read;
        let key = (
            candidate.route_id,
            candidate.account_id,
            candidate.transport_revision,
            candidate.credential_generation,
            candidate.driver.clone(),
        );
        const SNAPSHOT: &str = route_sql!("WITH snapshot AS (
                SELECT route_candidate.upstream_model, account.driver,
                       account.config_json, credential.credential_ciphertext, credential.expires_at,
                       CASE
                         WHEN route.enabled <> 1 OR route.archived_at IS NOT NULL THEN 'route_disabled'
                         WHEN account.id IS NULL THEN 'account_missing'
                         WHEN account.status <> 'active' THEN 'account_inactive'
                         WHEN route_candidate.upstream_account_id IS NULL THEN 'route_ineligible'
                         WHEN account.credential_generation <> $4 THEN 'credential_generation_changed'
                         WHEN account.updated_at <> $3 THEN 'transport_revision_changed'
                         WHEN account.driver <> $5 THEN 'driver_changed'
                         WHEN credential.upstream_account_id IS NULL THEN 'credential_missing'
                         WHEN credential.revoked_at IS NOT NULL THEN 'credential_revoked'
                         WHEN credential.expires_at IS NOT NULL AND credential.expires_at <= $6 THEN 'credential_expired'
                         ELSE 'ready'
                       END AS readiness
                FROM model_routes route
                LEFT JOIN upstream_accounts account ON account.tenant_id = route.tenant_id AND account.id = $2
                LEFT JOIN ", " route_candidate
                  ON route_candidate.tenant_id = route.tenant_id AND route_candidate.model_route_id = route.id
                 AND route_candidate.upstream_account_id = account.id
                LEFT JOIN upstream_credentials credential
                  ON credential.upstream_account_id = account.id AND credential.generation = account.credential_generation
                WHERE route.id = $1
             ) SELECT readiness, upstream_model, driver, expires_at,
                      CASE WHEN readiness = 'ready' THEN config_json ELSE NULL END AS config_json,
                      CASE WHEN readiness = 'ready' THEN credential_ciphertext ELSE NULL END AS credential_ciphertext
               FROM snapshot");
        // Only share the encrypted row with peers queued before SQL starts.
        // Each request still decrypts and validates its own transport.
        let queued_at = tokio::time::Instant::now();
        let row = match self
            .queue_generation(&self.pool.group_reads.details, key, true)
            .await?
        {
            Read::Shared(row) => row,
            Read::Query(mut connection, sender) => {
                let acquired_at = tokio::time::Instant::now();
                connection.query_phase(false);
                let row = sqlx::query(SNAPSHOT)
                    .bind(candidate.route_id.to_string())
                    .bind(candidate.account_id.to_string())
                    .bind(candidate.transport_revision)
                    .bind(candidate.credential_generation)
                    .bind(&candidate.driver)
                    .bind(unix_millis())
                    .fetch_optional(&mut *connection)
                    .await?
                    .map(std::sync::Arc::new);
                let sql_ms = acquired_at.elapsed().as_millis() as u64;
                connection.finish();
                let _ = sender.send(row.clone());
                drop(sender);
                // Report once per generation, after releasing both the socket
                // and followers. Queue time includes any preceding generation.
                if let Some(request_id) = crate::api::current_proxy_request_id() {
                    tracing::info!(
                        %request_id,
                        queue_ms = acquired_at.duration_since(queued_at).as_millis() as u64,
                        sql_ms,
                        "authorized candidate reader timings"
                    );
                }
                row
            }
        };
        let Some(row) = row else {
            return Ok((None, Some("route_missing")));
        };
        let readiness: String = row.try_get("readiness")?;
        let reason = match readiness.as_str() {
            "ready" => None,
            "route_disabled" => Some("route_disabled"),
            "account_missing" => Some("account_missing"),
            "account_inactive" => Some("account_inactive"),
            "route_ineligible" => Some("route_ineligible"),
            "credential_generation_changed" => Some("credential_generation_changed"),
            "transport_revision_changed" => Some("transport_revision_changed"),
            "driver_changed" => Some("driver_changed"),
            "credential_missing" => Some("credential_missing"),
            "credential_revoked" => Some("credential_revoked"),
            "credential_expired" => Some("credential_expired"),
            _ => return Err(AppError::internal("resolver_candidate_readiness")),
        };
        if reason.is_some() {
            return Ok((None, reason));
        }
        if row
            .try_get::<Option<i64>, _>("expires_at")?
            .is_some_and(|expiry| expiry <= unix_millis())
        {
            return Ok((None, Some("credential_expired")));
        }
        let config_json: String = row.try_get("config_json")?;
        let persisted_config: serde_json::Value = serde_json::from_str(&config_json)
            .map_err(|_| AppError::internal("resolver_load_authorized_upstream_candidate_1"))?;
        let ciphertext: String = row.try_get("credential_ciphertext")?;
        let credential = open_credential(&ciphertext, key_material)?;
        let config = credential.hydrate_provider_adapter_config(persisted_config)?;
        let base_url = validate_config(&config)?;
        let now = unix_millis();
        if credential
            .expires_at()
            .is_some_and(|expires_at| expires_at <= now)
        {
            return Ok((None, Some("credential_expired")));
        }
        credential.validate(now)?;
        Ok((
            Some(ResolvedUpstream {
                route_id: candidate.route_id,
                account_id: candidate.account_id,
                transport_revision: candidate.transport_revision,
                credential_generation: candidate.credential_generation,
                driver: row.try_get("driver")?,
                base_url,
                config,
                upstream_model: if candidate.driver == crate::oauth::managed::kimi::PROVIDER_DRIVER
                {
                    candidate.upstream_model.clone()
                } else {
                    row.try_get("upstream_model")?
                },
                credential,
            }),
            None,
        ))
    }

    pub async fn granted_available_models(
        &self,
        key_id: Uuid,
        tenant_id: Uuid,
    ) -> Result<Vec<String>, AppError> {
        let rows = sqlx::query(
            route_sql!("SELECT DISTINCT r.public_model AS model
             FROM model_routes r
             WHERE r.tenant_id = $1 AND r.enabled = 1 AND r.archived_at IS NULL
               AND (
                 EXISTS (SELECT 1 FROM routing_grants g WHERE g.tenant_id = r.tenant_id AND g.key_id = $2 AND g.model_route_id = r.id)
                 OR EXISTS (
                   SELECT 1 FROM routing_grants g
                   JOIN model_route_group_memberships membership
                     ON membership.tenant_id = g.tenant_id AND membership.route_group_id = g.route_group_id
                   WHERE g.tenant_id = r.tenant_id AND g.key_id = $2
                     AND g.route_group_id IS NOT NULL AND membership.model_route_id = r.id
                 )
               )
               AND EXISTS (
                 SELECT 1 FROM ", " candidate
                 JOIN upstream_accounts account ON account.id = candidate.upstream_account_id AND account.tenant_id = r.tenant_id AND account.status = 'active'
                 JOIN upstream_credentials credential ON credential.upstream_account_id = account.id AND credential.generation = account.credential_generation AND credential.revoked_at IS NULL AND (credential.expires_at IS NULL OR credential.expires_at > $3)
                 WHERE candidate.tenant_id = r.tenant_id AND candidate.model_route_id = r.id
               )
             ORDER BY model"),
        )
        .bind(tenant_id.to_string())
        .bind(key_id.to_string())
        .bind(unix_millis())
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter()
            .map(|row| row.try_get::<String, _>("model").map_err(AppError::from))
            .collect()
    }

    /// Returns only candidates that can be selected right now by the normal
    /// exact-route or route-group authorization path.
    pub async fn granted_model_capability_sources(
        &self,
        key_id: Uuid,
        tenant_id: Uuid,
    ) -> Result<Vec<GrantedModelCapabilitySource>, AppError> {
        let rows = sqlx::query(
            route_sql!("SELECT DISTINCT r.public_model, candidate.upstream_model, r.protocol, account.driver, account.config_json,
                    COALESCE(r.context_window, CASE WHEN model.context_window > 0 THEN model.context_window END) AS context_window
             FROM model_routes r
             JOIN ", " candidate
               ON candidate.tenant_id = r.tenant_id AND candidate.model_route_id = r.id
             JOIN upstream_accounts account
               ON account.tenant_id = r.tenant_id AND account.id = candidate.upstream_account_id
              AND account.status = 'active'
             JOIN upstream_credentials credential
               ON credential.upstream_account_id = account.id
              AND credential.generation = account.credential_generation
              AND credential.revoked_at IS NULL
              AND (credential.expires_at IS NULL OR credential.expires_at > $3)
             LEFT JOIN upstream_model_catalog_state state
               ON state.upstream_account_id = account.id AND state.credential_generation = account.credential_generation
             LEFT JOIN upstream_model_catalog_snapshots snapshot
               ON snapshot.id = state.current_snapshot_id AND snapshot.upstream_account_id = account.id
              AND snapshot.credential_generation = account.credential_generation
             LEFT JOIN upstream_models model
               ON model.snapshot_id = snapshot.id AND model.upstream_account_id = account.id
              AND model.model_id = candidate.upstream_model AND model.protocol = r.protocol
             WHERE r.tenant_id = $1 AND r.enabled = 1 AND r.archived_at IS NULL
               AND (
                 EXISTS (SELECT 1 FROM routing_grants g WHERE g.tenant_id = r.tenant_id AND g.key_id = $2 AND g.model_route_id = r.id)
                 OR EXISTS (
                   SELECT 1 FROM routing_grants g
                   JOIN model_route_group_memberships membership
                     ON membership.tenant_id = g.tenant_id AND membership.route_group_id = g.route_group_id
                   WHERE g.tenant_id = r.tenant_id AND g.key_id = $2
                     AND g.route_group_id IS NOT NULL AND membership.model_route_id = r.id
                 )
               )
             ORDER BY r.public_model, candidate.upstream_model, r.protocol, account.driver, account.config_json
             LIMIT 1001"),
        )
        .bind(tenant_id.to_string())
        .bind(key_id.to_string())
        .bind(unix_millis())
        .fetch_all(&self.pool)
        .await?;
        if rows.len() > 1000 {
            return Err(AppError::BadRequest(
                "authorized model capability set exceeds the safety limit".into(),
            ));
        }
        rows.into_iter()
            .map(|row| {
                Ok(GrantedModelCapabilitySource {
                    context_window: row.try_get("context_window")?,
                    public_model: row.try_get("public_model")?,
                    upstream_model: row.try_get("upstream_model")?,
                    protocol: row.try_get("protocol")?,
                    driver: row.try_get("driver")?,
                    config_json: row.try_get("config_json")?,
                })
            })
            .collect()
    }

    /// Checks only normalized route authorization. Route enablement, runtime account and
    /// credential readiness belongs to candidate resolution so an authorized
    /// key receives a typed availability failure instead of a misleading 403.
    pub async fn credential_has_authorized_route(
        &self,
        key_id: Uuid,
        tenant_id: Uuid,
        public_model: &str,
        protocol: &str,
    ) -> Result<bool, AppError> {
        let key = (
            tenant_id,
            key_id,
            public_model.to_owned(),
            protocol.to_owned(),
        );
        let (mut connection, sender) =
            match self.queue_generation(&self.grant_reads, key, true).await? {
                crate::db::queued_reads::Read::Query(connection, sender) => (connection, sender),
                crate::db::queued_reads::Read::Shared(authorized) => return Ok(authorized),
            };
        connection.query_phase(false);
        let found = sqlx::query(
            "SELECT r.id
             FROM model_routes r
             WHERE r.tenant_id = $1 AND r.public_model = $2 AND r.protocol = $3 AND r.archived_at IS NULL
               AND (
                 EXISTS (SELECT 1 FROM routing_grants g WHERE g.tenant_id = r.tenant_id AND g.key_id = $4 AND g.model_route_id = r.id)
                 OR EXISTS (
                   SELECT 1 FROM routing_grants g
                   JOIN model_route_group_memberships membership
                     ON membership.tenant_id = g.tenant_id AND membership.route_group_id = g.route_group_id
                   WHERE g.tenant_id = r.tenant_id AND g.key_id = $4
                     AND g.route_group_id IS NOT NULL AND membership.model_route_id = r.id
                 )
               )
             LIMIT 1",
        )
        .bind(tenant_id.to_string())
        .bind(public_model)
        .bind(protocol)
        .bind(key_id.to_string())
        .fetch_optional(&mut *connection)
        .await?;
        connection.finish();
        let _ = sender.send(found.is_some());
        Ok(found.is_some())
    }
}

struct RoutingCandidate {
    route_id: Uuid,
    account_id: Uuid,
    driver: String,
    upstream_model: String,
    transport_revision: i64,
    credential_generation: i64,
    priority: i64,
    scheduling_weight: i64,
    probe_rank: u8,
    key_pair_rank: u8,
    account_exhausted: bool,
}

impl RoutingCandidate {
    fn from_row(
        row: &AnyRow,
        account_quota: &mut BTreeMap<Uuid, bool>,
        now: i64,
    ) -> Result<Self, AppError> {
        let scheduling_weight: i64 = row.try_get("scheduling_weight")?;
        if !(1..=1_000_000).contains(&scheduling_weight) {
            return Err(AppError::internal("resolver_from_row_1"));
        }
        let probe_rank: i64 = row.try_get("probe_rank")?;
        if !(0..=2).contains(&probe_rank) {
            return Err(AppError::internal("resolver_from_row_2"));
        }
        let account_id = parse_uuid(row.try_get("account_id")?)?;
        let driver: String = row.try_get("driver")?;
        let transport_revision = row.try_get("transport_revision")?;
        let credential_generation = row.try_get("credential_generation")?;
        // The SQL predicates only prune irrelevant payloads. A typed,
        // generation-fenced observation is still required for a demotion.
        // The same account can occur on multiple authorized routes.
        let account_exhausted = if let Some(value) = account_quota.get(&account_id) {
            *value
        } else if let Some(json) = row.try_get::<Option<String>, _>("account_quota")? {
            use crate::upstream_quota::observations::RoutingQuotaObservation;
            let exhausted =
                serde_json::from_str::<RoutingQuotaObservation>(&json).is_ok_and(|value| {
                    value.account_id == account_id
                        && value.provider == driver
                        && value.generation == credential_generation
                        && value.config_revision == transport_revision
                        && value.account_exhausted(now)
                });
            account_quota.insert(account_id, exhausted);
            exhausted
        } else {
            false
        };
        Ok(Self {
            route_id: parse_uuid(row.try_get("route_id")?)?,
            account_id,
            driver,
            upstream_model: row.try_get("upstream_model")?,
            transport_revision,
            credential_generation,
            account_exhausted,
            priority: row.try_get("priority")?,
            scheduling_weight,
            probe_rank: u8::try_from(probe_rank)
                .map_err(|_| AppError::internal("resolver_from_row_1"))?,
            key_pair_rank: u8::try_from(row.try_get::<i64, _>("key_pair_rank")?)
                .map_err(|_| AppError::internal("resolver_from_row_1"))?,
        })
    }
}

#[derive(Debug, PartialEq, Eq)]
enum HintDisposition {
    Absent,
    Preferred,
    OutsideAuthorizedSet,
}

impl HintDisposition {
    fn as_str(&self) -> &'static str {
        match self {
            Self::Absent => "absent",
            Self::Preferred => "preferred",
            Self::OutsideAuthorizedSet => "outside_authorized_set",
        }
    }
}

/// This boundary accepts only a mutable slice of host-authorized candidates:
/// a policy hint can reorder, but cannot append, remove, or load an
/// account. A service probe reorders the same set and never removes an
/// account. Cooldown admission, transport validation and budget reservation
/// remain later host-owned checks, including for the preferred candidate.
fn order_authorized_candidates(
    candidates: &mut [RoutingCandidate],
    key_id: Uuid,
    selection_seed: Uuid,
    hint: Option<Uuid>,
    avoid: Option<(Uuid, Uuid)>,
) -> HintDisposition {
    let disposition = match hint {
        None => HintDisposition::Absent,
        Some(id)
            if candidates
                .iter()
                .any(|candidate| candidate.account_id == id) =>
        {
            HintDisposition::Preferred
        }
        Some(_) => HintDisposition::OutsideAuthorizedSet,
    };
    let rank = |c: &RoutingCandidate| {
        (
            hint_rank(hint, c),
            avoid_rank(avoid, c),
            c.probe_rank,
            c.priority,
        )
    };
    candidates.sort_by_key(rank);
    for group in candidates.chunk_by_mut(|a, b| rank(a) == rank(b)) {
        if group.len() < 2 {
            continue;
        }
        let key = |c: &RoutingCandidate| {
            // Scores are nonnegative. Normalize -0 before ordering their bits.
            let score = weighted_rendezvous_score(key_id, selection_seed, c);
            (score.abs().to_bits(), c.route_id, c.account_id)
        };
        if group.len() == 2 {
            if key(&group[1]) < key(&group[0]) {
                group.swap(0, 1);
            }
            if group[0].probe_rank == 0
                && group[0].route_id == group[1].route_id
                && group[0].key_pair_rank != 0
                && group[1].key_pair_rank == 0
            {
                group.swap(0, 1);
            }
            continue;
        }
        group.sort_by_cached_key(key);
        if group[0].probe_rank != 0 {
            continue;
        }
        // Move healthy siblings into the earliest overloaded slot of their
        // own route, preserving the exact swap order without rescanning tails.
        let mut deferred = BTreeMap::<_, std::collections::VecDeque<usize>>::new();
        for i in 0..group.len() {
            let route = group[i].route_id;
            if group[i].key_pair_rank != 0 {
                deferred.entry(route).or_default().push_back(i);
            } else if let Some(slots) = deferred.get_mut(&route)
                && let Some(slot) = slots.pop_front()
            {
                group.swap(slot, i);
                slots.push_back(i);
            }
        }
    }
    crate::upstream_quota::observations::defer_exhausted(candidates, |candidate| {
        (candidate.probe_rank == 0).then_some(candidate.account_exhausted)
    });
    disposition
}

fn key_pair_rank_sql(enabled: bool, key_parameter: u8, actual_model: &str) -> String {
    if !enabled {
        return "CASE WHEN CAST($7 AS TEXT) IS NULL THEN 0 ELSE 0 END".into();
    }
    format!(
        "COALESCE((SELECT CASE WHEN signal.key_pair_signal='overload' THEN 1 ELSE 0 END
        FROM session_routing_terminals signal JOIN key_records signal_key
          ON signal_key.id=signal.key_id AND signal_key.tenant_id=signal.tenant_id
         AND signal_key.principal_id=signal.principal_id
         AND signal_key.credential_generation=signal.key_credential_generation
        WHERE signal.tenant_id=r.tenant_id AND signal.key_id=${key_parameter}
          AND signal.model=$2 AND signal.protocol=$3 AND signal.key_endpoint=$7
          AND signal.model_route_id=r.id AND signal.upstream_account_id=a.id
          AND signal.upstream_credential_generation=a.credential_generation
          AND signal.upstream_transport_revision=a.updated_at
          AND signal.upstream_model={actual_model}
          AND signal.key_pair_signal IS NOT NULL
          AND signal.observed_at <= $6 AND signal.observed_at > $6-21600000
        ORDER BY signal.observed_at DESC,signal.request_id DESC LIMIT 1),0)"
    )
}

fn avoid_rank(avoid: Option<(Uuid, Uuid)>, candidate: &RoutingCandidate) -> u8 {
    u8::from(avoid.is_some_and(|(route_id, account_id)| {
        route_id == candidate.route_id && account_id == candidate.account_id
    }))
}

fn hint_rank(hint: Option<Uuid>, candidate: &RoutingCandidate) -> u8 {
    u8::from(hint.is_some_and(|hint| hint != candidate.account_id))
}

fn weighted_rendezvous_score(
    key_id: Uuid,
    selection_seed: Uuid,
    candidate: &RoutingCandidate,
) -> f64 {
    let mut digest = Sha256::new();
    // The same account may occur behind several authorized routes for one
    // model. Those links are not extra scheduling weight for that account.
    digest.update(b"memeloop-routing-account-rendezvous-v2");
    digest.update(key_id.as_bytes());
    digest.update(selection_seed.as_bytes());
    digest.update(candidate.account_id.as_bytes());
    let output = digest.finalize();
    let mut first = [0_u8; 8];
    first.copy_from_slice(&output[..8]);
    let hash = u64::from_be_bytes(first);
    let uniform = (hash as f64 + 1.0) / (u64::MAX as f64 + 2.0);
    -uniform.ln() / candidate.scheduling_weight as f64
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn dispatch_readers_during_sql_share_only_the_next_snapshot() {
        use crate::db::queued_reads::Read;

        let db = Database::connect_with_max("sqlite::memory:", 1)
            .await
            .unwrap();
        db.migrate().await.unwrap();
        let account = Uuid::now_v7();
        let Read::Query(held, active) = db
            .queue_generation(&db.pool.dispatch_reads, (account, 1, 1), true)
            .await
            .unwrap()
        else {
            panic!("expected the initial checkout");
        };
        let refresh = || Box::pin(db.reload_dispatch_snapshot(account, 1, 1, b"test"));
        let mut leader = refresh();
        let mut delayed = refresh();
        assert!(futures_util::poll!(&mut leader).is_pending());
        assert!(futures_util::poll!(&mut delayed).is_pending());
        active.send(None).unwrap();
        drop(active);
        // Neither reader may accept the result from SQL already in flight.
        assert!(futures_util::poll!(&mut leader).is_pending());
        held.finish();
        assert!(leader.await.unwrap().is_none());
        // Keep the only connection occupied: the delayed reader must already
        // have the new missing-account result without another checkout.
        let held = db.pool.acquire().await.unwrap();
        assert!(matches!(
            futures_util::poll!(&mut delayed),
            std::task::Poll::Ready(Ok(None))
        ));
        held.finish();
    }

    fn candidate(account_id: Uuid) -> RoutingCandidate {
        RoutingCandidate {
            route_id: Uuid::from_u128(1),
            account_id,
            driver: "http-json".to_owned(),
            upstream_model: "fixture-model".into(),
            transport_revision: 1,
            credential_generation: 1,
            priority: 0,
            scheduling_weight: 100,
            probe_rank: 0,
            key_pair_rank: 0,
            account_exhausted: false,
        }
    }

    fn identities(candidates: &[RoutingCandidate]) -> Vec<(Uuid, Uuid, i64, i64)> {
        candidates
            .iter()
            .map(|c| {
                (
                    c.route_id,
                    c.account_id,
                    c.transport_revision,
                    c.credential_generation,
                )
            })
            .collect()
    }

    #[test]
    fn exhausted_account_moves_behind_healthy_choices_without_removing_fallbacks() {
        let mut exhausted = candidate(Uuid::from_u128(1));
        exhausted.account_exhausted = true;
        let hint = exhausted.account_id;
        let healthy = candidate(Uuid::from_u128(2));
        let order = |rows: &mut [RoutingCandidate]| {
            order_authorized_candidates(rows, Uuid::nil(), Uuid::nil(), Some(hint), None);
        };
        let mut rows = [exhausted, healthy];
        order(&mut rows);
        assert_eq!(rows[1].account_id, hint);
        rows[0].probe_rank = 1;
        order(&mut rows);
        assert_eq!(rows[0].account_id, hint);
        rows[1].probe_rank = 0;
        rows[0].account_exhausted = false;
        order(&mut rows);
        assert_eq!(rows[0].account_id, hint);
    }

    #[test]
    fn overload_swaps_preserve_interleaved_route_slots_and_fallback_order() {
        let mut rows = (1..=6)
            .map(|id| candidate(Uuid::from_u128(id)))
            .collect::<Vec<_>>();
        let order = |rows: &mut [RoutingCandidate]| {
            order_authorized_candidates(rows, Uuid::nil(), Uuid::nil(), None, None);
        };
        order(&mut rows);
        let ids = rows.iter().map(|r| r.account_id).collect::<Vec<_>>();
        rows[1].route_id = Uuid::from_u128(2);
        rows[4].route_id = Uuid::from_u128(2);
        for i in [0, 1, 2] {
            rows[i].key_pair_rank = 1;
        }
        rows.reverse();
        order(&mut rows);
        assert_eq!(
            rows.iter().map(|r| r.account_id).collect::<Vec<_>>(),
            [3, 4, 5, 0, 1, 2].map(|i| ids[i])
        );
    }

    #[test]
    fn key_overload_preserves_the_existing_session_avoid_rank() {
        let mut overloaded = candidate(Uuid::from_u128(1));
        overloaded.key_pair_rank = 1;
        let session_avoided = candidate(Uuid::from_u128(2));
        let mut rows = vec![overloaded, session_avoided];
        order_authorized_candidates(
            &mut rows,
            Uuid::nil(),
            Uuid::nil(),
            None,
            Some((Uuid::from_u128(1), Uuid::from_u128(2))),
        );
        assert_eq!(rows[0].account_id, Uuid::from_u128(1));
        assert_eq!(rows[1].account_id, Uuid::from_u128(2));
    }

    #[test]
    fn key_overload_only_swaps_equal_eligible_siblings_in_existing_route_slots() {
        let mut affected = candidate(Uuid::from_u128(1));
        affected.key_pair_rank = 1;
        let mut other_route = candidate(Uuid::from_u128(2));
        other_route.route_id = Uuid::from_u128(2);
        let healthy = candidate(Uuid::from_u128(3));
        let mut rows = vec![affected, other_route, healthy];
        // Seed-independent comparison: the soft policy cannot move the other
        // route's pre-existing slot or change an explicit preference.
        order_authorized_candidates(
            &mut rows,
            Uuid::nil(),
            Uuid::nil(),
            Some(Uuid::from_u128(1)),
            None,
        );
        assert_eq!(rows[0].account_id, Uuid::from_u128(1));
        assert_eq!(
            rows.iter()
                .map(|r| r.account_id)
                .collect::<std::collections::BTreeSet<_>>()
                .len(),
            3
        );
        let single = rows
            .iter()
            .find(|r| r.account_id == Uuid::from_u128(1))
            .unwrap();
        assert_eq!(single.key_pair_rank, 1);
    }

    #[test]
    fn duplicate_route_links_do_not_multiply_an_accounts_scheduling_weight() {
        let account = Uuid::from_u128(101);
        let peer = Uuid::from_u128(102);
        for seed in 1..=256 {
            let mut original = vec![candidate(account), candidate(peer)];
            order_authorized_candidates(
                &mut original,
                Uuid::nil(),
                Uuid::from_u128(seed),
                None,
                None,
            );
            let mut linked = vec![candidate(account), candidate(peer), candidate(account)];
            linked[2].route_id = Uuid::from_u128(999);
            order_authorized_candidates(
                &mut linked,
                Uuid::nil(),
                Uuid::from_u128(seed),
                None,
                None,
            );
            assert_eq!(original[0].account_id, linked[0].account_id);
        }
    }

    #[test]
    fn unhealthy_probe_sorts_last_and_stays_eligible() {
        let healthy = Uuid::from_u128(101);
        let unknown = Uuid::from_u128(102);
        let unhealthy = Uuid::from_u128(103);
        let mut candidates = vec![candidate(unhealthy), candidate(unknown), candidate(healthy)];
        candidates[0].probe_rank = 2;
        candidates[0].priority = -100;
        candidates[1].probe_rank = 1;
        candidates[1].priority = -50;
        order_authorized_candidates(
            &mut candidates,
            Uuid::from_u128(10),
            Uuid::from_u128(20),
            None,
            None,
        );
        assert_eq!(
            candidates
                .iter()
                .map(|candidate| candidate.account_id)
                .collect::<Vec<_>>(),
            vec![healthy, unknown, unhealthy]
        );
    }

    #[test]
    fn preference_preserves_every_authorized_candidate_and_revision() {
        let mut candidates = vec![
            candidate(Uuid::from_u128(101)),
            candidate(Uuid::from_u128(102)),
        ];
        candidates[1].priority = 10;
        candidates[1].transport_revision = 42;
        candidates[1].credential_generation = 7;
        let mut before = identities(&candidates);
        let disposition = order_authorized_candidates(
            &mut candidates,
            Uuid::from_u128(10),
            Uuid::from_u128(20),
            Some(Uuid::from_u128(102)),
            None,
        );
        assert_eq!(disposition, HintDisposition::Preferred);
        assert_eq!(candidates[0].account_id, Uuid::from_u128(102));
        let mut after = identities(&candidates);
        before.sort();
        after.sort();
        assert_eq!(before, after);
    }

    #[test]
    fn outside_hint_is_observable_but_cannot_change_default_order() {
        let mut candidates = vec![
            candidate(Uuid::from_u128(101)),
            candidate(Uuid::from_u128(102)),
        ];
        let key = Uuid::from_u128(10);
        let seed = Uuid::from_u128(20);
        assert_eq!(
            order_authorized_candidates(&mut candidates, key, seed, None, None),
            HintDisposition::Absent
        );
        let before = identities(&candidates);
        candidates.reverse();
        assert_eq!(
            order_authorized_candidates(
                &mut candidates,
                key,
                seed,
                Some(Uuid::from_u128(999)),
                None,
            ),
            HintDisposition::OutsideAuthorizedSet
        );
        assert_eq!(before, identities(&candidates));
    }

    #[test]
    fn hint_cannot_create_a_candidate_in_an_empty_authorized_set() {
        let mut candidates = Vec::new();
        assert_eq!(
            order_authorized_candidates(
                &mut candidates,
                Uuid::nil(),
                Uuid::nil(),
                Some(Uuid::from_u128(999)),
                None
            ),
            HintDisposition::OutsideAuthorizedSet
        );
        assert!(candidates.is_empty());
    }

    #[test]
    fn same_account_on_distinct_authorized_routes_is_not_collapsed() {
        let account = Uuid::from_u128(101);
        let mut candidates = vec![candidate(account), candidate(account)];
        candidates[1].route_id = Uuid::from_u128(2);
        candidates[1].priority = -1;
        order_authorized_candidates(
            &mut candidates,
            Uuid::nil(),
            Uuid::nil(),
            Some(account),
            None,
        );
        assert_eq!(candidates.len(), 2);
        assert_eq!(candidates[0].route_id, Uuid::from_u128(2));
        assert_eq!(candidates[1].route_id, Uuid::from_u128(1));
    }

    #[test]
    fn latest_session_transport_route_account_is_only_deprioritized() {
        let avoided = Uuid::from_u128(101);
        let alternative = Uuid::from_u128(102);
        let mut candidates = vec![candidate(avoided), candidate(alternative)];
        candidates[1].priority = 50;
        let mut before = identities(&candidates);

        let disposition = order_authorized_candidates(
            &mut candidates,
            Uuid::from_u128(10),
            Uuid::from_u128(20),
            None,
            Some((Uuid::from_u128(1), avoided)),
        );

        assert_eq!(disposition, HintDisposition::Absent);
        assert_eq!(candidates[0].account_id, alternative);
        assert_eq!(candidates[1].account_id, avoided);
        let mut after = identities(&candidates);
        before.sort();
        after.sort();
        assert_eq!(before, after);
    }

    #[test]
    fn explicit_hint_overrides_session_avoid_ordering() {
        let hinted_and_avoided = Uuid::from_u128(101);
        let mut candidates = vec![
            candidate(hinted_and_avoided),
            candidate(Uuid::from_u128(102)),
        ];

        let disposition = order_authorized_candidates(
            &mut candidates,
            Uuid::from_u128(10),
            Uuid::from_u128(20),
            Some(hinted_and_avoided),
            Some((Uuid::from_u128(1), hinted_and_avoided)),
        );

        assert_eq!(disposition, HintDisposition::Preferred);
        assert_eq!(candidates[0].account_id, hinted_and_avoided);
    }

    #[test]
    fn sole_avoided_candidate_remains_available() {
        let account = Uuid::from_u128(101);
        let mut candidates = vec![candidate(account)];
        order_authorized_candidates(
            &mut candidates,
            Uuid::from_u128(10),
            Uuid::from_u128(20),
            None,
            Some((Uuid::from_u128(1), account)),
        );
        assert_eq!(candidates[0].account_id, account);
    }

    #[test]
    fn avoid_evidence_does_not_deprioritize_same_account_on_another_route() {
        let account = Uuid::from_u128(101);
        let mut candidates = vec![candidate(account), candidate(account)];
        candidates[1].route_id = Uuid::from_u128(2);
        candidates[1].priority = 50;

        order_authorized_candidates(
            &mut candidates,
            Uuid::from_u128(10),
            Uuid::from_u128(20),
            None,
            Some((Uuid::from_u128(1), account)),
        );

        assert_eq!(candidates[0].route_id, Uuid::from_u128(2));
        assert_eq!(candidates[1].route_id, Uuid::from_u128(1));
    }

    #[test]
    fn one_key_thousands_of_distinct_requests_are_evenly_dispatched() {
        let key_id = Uuid::from_u128(10);
        let candidates = [
            candidate(Uuid::from_u128(101)),
            candidate(Uuid::from_u128(102)),
            candidate(Uuid::from_u128(103)),
            candidate(Uuid::from_u128(104)),
        ];
        let mut selections = [0_usize; 4];

        // Each request has a new request UUID. The same downstream key must
        // therefore not pin an entire concurrent wave to one account; stable
        // session affinity is handled by passing a stable seed instead.
        for ordinal in 0..4_096_u128 {
            let seed = Uuid::from_u128(1_000 + ordinal);
            let selected = candidates
                .iter()
                .enumerate()
                .min_by(|(_, left), (_, right)| {
                    weighted_rendezvous_score(key_id, seed, left)
                        .total_cmp(&weighted_rendezvous_score(key_id, seed, right))
                })
                .map(|(index, _)| index)
                .expect("candidate pool is non-empty");
            selections[selected] += 1;
        }

        // The expected share is 1,024 each. Wide bounds deliberately avoid a
        // brittle statistical fixture while still catching a one-account
        // sticky key or deterministic first-row selection.
        for selection in &selections {
            assert!((700..=1_350).contains(selection), "{selections:?}");
        }
    }

    #[tokio::test]
    async fn empty_authorized_set_still_dispatches_without_rewriting_probe() {
        let directory = tempfile::tempdir().unwrap();
        let database = Database::connect_with_max(
            &format!(
                "sqlite://{}?mode=rwc",
                directory.path().join("fallback.db").display()
            ),
            1,
        )
        .await
        .unwrap();
        database.migrate().await.unwrap();
        let tenant = format!("fallback-{}", Uuid::now_v7());
        let account = database
            .create_upstream_account(
                crate::db::CreateUpstreamAccountInput {
                    tenant_external_id: tenant,
                    name: "fallback-account".into(),
                    driver: "http-json".into(),
                    config: serde_json::json!({"base_url":"http://127.0.0.1:1"}),
                    credential: crate::provider::UpstreamCredential::None,
                    oauth_session_id: None,
                    oauth_driver: None,
                    oauth_refresh_url: None,
                },
                b"fallback-dispatch-test",
            )
            .await
            .unwrap();
        let tenant_id: String =
            sqlx::query_scalar("SELECT tenant_id FROM upstream_accounts WHERE id = $1")
                .bind(account.id.to_string())
                .fetch_one(&database.pool)
                .await
                .unwrap();
        let route_id = Uuid::now_v7();
        sqlx::query(
            "INSERT INTO model_routes (
                 id, tenant_id, public_model, upstream_account_id, upstream_model,
                 protocol, priority, enabled, created_at, updated_at
             ) VALUES ($1, $2, 'gpt-fallback', $3, 'gpt-fallback', 'openai', 0, 1, 1, 1)",
        )
        .bind(route_id.to_string())
        .bind(&tenant_id)
        .bind(account.id.to_string())
        .execute(&database.pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO upstream_service_probes (
                 upstream_account_id, status, error_code, latency_ms, checked_at
             ) VALUES ($1, 'unhealthy', 'upstream_unavailable', 1, 1)",
        )
        .bind(account.id.to_string())
        .execute(&database.pool)
        .await
        .unwrap();
        let tenant_external: String =
            sqlx::query_scalar("SELECT external_id FROM tenants WHERE id = $1")
                .bind(&tenant_id)
                .fetch_one(&database.pool)
                .await
                .unwrap();
        let issued = database
            .create_key_with_routing(
                crate::db::CreateKeyInput {
                    tenant_external_id: tenant_external,
                    principal_external_id: "member".into(),
                    alias: "fallback".into(),
                    currency: "USD".into(),
                    policy: crate::model::KeyPolicy {
                        allowed_models: vec!["gpt-fallback".into()],
                        ..crate::model::KeyPolicy::default()
                    },
                    initial_balance: rust_decimal::Decimal::ONE,
                    idempotency_key: None,
                },
                &[route_id],
                &[],
                b"fallback-dispatch-test",
            )
            .await
            .unwrap();
        let selection = RouteSelectionOptions {
            request_endpoint: None,
            upstream_account_hint: None,
            avoid_route_account: None,
            selection_seed: Uuid::now_v7(),
        };
        let tenant_uuid = Uuid::parse_str(&tenant_id).unwrap();
        let held = database.pool.acquire().await.unwrap();
        let fallback = || {
            Box::pin(database.fallback_dispatch_candidates(
                tenant_uuid,
                issued.key_id,
                "gpt-fallback",
                "openai",
                None,
            ))
        };
        let mut leader = fallback();
        let mut follower = fallback();
        assert!(futures_util::poll!(&mut leader).is_pending());
        assert!(futures_util::poll!(&mut follower).is_pending());
        held.finish();
        let first = leader.await.unwrap();
        let shared = follower.await.unwrap();
        assert_eq!(first.len(), 1);
        assert!(std::sync::Arc::ptr_eq(&first, &shared));
        let ungranted = database
            .list_authorized_upstream_candidates_with_hint(
                Uuid::now_v7(),
                tenant_uuid,
                "gpt-fallback",
                "openai",
                selection,
            )
            .await
            .unwrap();
        assert!(
            ungranted.is_empty(),
            "a key without a grant is not a candidate"
        );
        let found = database
            .list_authorized_upstream_candidates_with_hint(
                issued.key_id,
                tenant_uuid,
                "gpt-fallback",
                "openai",
                selection,
            )
            .await
            .unwrap();
        assert_eq!(
            found.len(),
            1,
            "a granted route still dispatches when catalog eligibility is empty"
        );
        assert_eq!(found[0].account_id, account.id);
        let status: String = sqlx::query_scalar(
            "SELECT status FROM upstream_service_probes WHERE upstream_account_id = $1",
        )
        .bind(account.id.to_string())
        .fetch_one(&database.pool)
        .await
        .unwrap();
        assert_eq!(status, "unhealthy");
        sqlx::query("UPDATE upstream_accounts SET status = 'disabled' WHERE id = $1")
            .bind(account.id.to_string())
            .execute(&database.pool)
            .await
            .unwrap();
        let found = database
            .list_authorized_upstream_candidates_with_hint(
                issued.key_id,
                tenant_uuid,
                "gpt-fallback",
                "openai",
                selection,
            )
            .await
            .unwrap();
        assert!(
            found.is_empty(),
            "a disabled account is not a dispatch target"
        );
    }
}
