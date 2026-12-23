use sqlx::Row;
use uuid::Uuid;

use super::super::{AppError, Database, parse_uuid, unix_millis};
use super::associations::{
    RouteAssociationReplacement, candidate_upstream_ids, ensure_route_has_eligible_candidate,
    finish_route_relation_replace, replace_route_associations, require_members_tenant,
    route_relation_snapshot, select_ids, tenant_id,
};
use super::create_idempotency::{
    RouteCreateClaim, RouteCreateFingerprintInput, claim_route_create, find_owned_route_create,
    request_fingerprint,
};
use super::equivalence::{
    DIRECT_MODELS, direct_models, find_equivalent_route_in_transaction,
    route_relations_match_in_transaction, same_ids,
};
use super::grant_revisions::{
    compare_and_bump_route_grant_revision, lock_create, lock_endpoints, lock_route,
    route_grant_revision,
};
use super::input::{
    bounded_group_names, bounded_unique_ids, create_or_find_route_groups,
    resolve_existing_route_group_names, validate_route_fields,
};
use super::types::{
    AccountModels, CreateRoutedModelRouteInput, CreateRoutedModelRouteResult, Overrides,
    ReplaceRouteRoutingInput, RouteCreateDisposition, RouteCreateIdempotencyKey, RouteRoutingView,
    UpdateRoutedModelRouteInput,
};
use crate::provider::ModelRouteView;

fn validate_context_window(window: Option<i64>) -> Result<(), AppError> {
    if window.is_some_and(|tokens| tokens <= 0) {
        return Err(AppError::BadRequest(
            "context_window must be positive".into(),
        ));
    }
    Ok(())
}

#[path = "retirement.rs"]
mod retirement;

#[path = "archive.rs"]
mod archive;

fn normalize_models(
    mut models: AccountModels,
    confirmed: Vec<Uuid>,
    ids: &[Uuid],
    default: &str,
) -> Result<Overrides, AppError> {
    for (id, name) in &mut models {
        if !ids.contains(id) {
            return Err(AppError::BadRequest(
                "upstream_models_by_account requires explicitly selected accounts".into(),
            ));
        }
        *name = name.trim().to_owned();
        if name.is_empty() || name.len() > 500 || name.chars().any(char::is_control) {
            return Err(AppError::BadRequest(
                "invalid upstream model override".into(),
            ));
        }
    }
    models.retain(|_, name| name.as_str() != default.trim());
    let mut result = Overrides {
        names: models,
        ..Default::default()
    };
    for id in confirmed {
        if !result.names.contains_key(&id) || !result.confirmed.insert(id) {
            return Err(AppError::BadRequest(
                "custom_model_confirmed_accounts requires unique accounts with model overrides"
                    .into(),
            ));
        }
    }
    Ok(result)
}

async fn edit_models(
    tx: &mut sqlx::Transaction<'_, sqlx::Any>,
    tenant: &str,
    route: Uuid,
    submitted: Option<AccountModels>,
    confirmed: Option<Vec<Uuid>>,
    ids: &[Uuid],
    default: &str,
) -> Result<Overrides, AppError> {
    let (submitted, confirmed) = match (submitted, confirmed) {
        (Some(names), Some(accounts)) => return normalize_models(names, accounts, ids, default),
        partial => partial,
    };
    let (_, mut models, _) = direct_models(
        sqlx::query(DIRECT_MODELS)
            .bind(tenant)
            .bind(route.to_string())
            .fetch_all(&mut **tx)
            .await?,
    )?;
    models
        .names
        .retain(|id, name| ids.contains(id) && name.as_str() != default.trim());
    if let Some(names) = submitted {
        let mut updated = normalize_models(names, Vec::new(), ids, default)?;
        updated.confirmed = models.confirmed;
        updated.confirmed.retain(|id| {
            updated.names.contains_key(id) && updated.names.get(id) == models.names.get(id)
        });
        return Ok(updated);
    }
    if let Some(confirmed) = confirmed {
        return normalize_models(models.names, confirmed, ids, default);
    }
    models.confirmed.retain(|id| models.names.contains_key(id));
    Ok(models)
}

async fn lock_replacement(
    tx: &mut sqlx::Transaction<'_, sqlx::Any>,
    tenant_id: &str,
    route_id: Uuid,
    credentials: &[Uuid],
    groups: &[Uuid],
) -> Result<super::associations::RouteRelationSnapshot, AppError> {
    let old = route_relation_snapshot(tx, tenant_id, route_id).await?;
    lock_endpoints(
        tx,
        tenant_id,
        &[old.credential_ids.as_slice(), credentials].concat(),
        &[old.route_group_ids.as_slice(), groups].concat(),
    )
    .await?;
    Ok(old)
}

impl Database {
    pub async fn update_routed_model_route(
        &self,
        route_id: Uuid,
        input: UpdateRoutedModelRouteInput,
    ) -> Result<(ModelRouteView, RouteRoutingView), AppError> {
        validate_context_window(input.context_window)?;
        validate_route_fields(
            &input.public_model,
            &input.upstream_model,
            &input.protocol,
            input.priority,
        )?;
        let upstream_ids = bounded_unique_ids(input.upstream_account_ids, "upstream accounts")?;
        let included = bounded_unique_ids(
            input.included_provider_group_ids,
            "included provider groups",
        )?;
        let excluded = bounded_unique_ids(
            input.excluded_provider_group_ids,
            "excluded provider groups",
        )?;
        let mut route_groups = bounded_unique_ids(input.route_group_ids, "route groups")?;
        let credential_ids = bounded_unique_ids(input.granted_credential_ids, "credentials")?;
        let route_group_names = bounded_group_names(input.route_group_names)?;
        if upstream_ids.is_empty() && included.is_empty() {
            return Err(AppError::BadRequest(
                "a route requires an explicit upstream account or included provider group".into(),
            ));
        }
        let mut tx = self.begin_write_transaction().await?;
        let tenant_id = tenant_id(&mut tx, &input.tenant_external_id).await?;
        lock_route(&mut tx, &tenant_id, route_id, &upstream_ids, &included).await?;
        let current = sqlx::query("SELECT public_model, upstream_model, protocol, priority, context_window, created_at, enabled, updated_at FROM model_routes WHERE id = $1 AND tenant_id = $2 AND archived_at IS NULL")
            .bind(route_id.to_string()).bind(&tenant_id).fetch_optional(&mut *tx).await?.ok_or(AppError::NotFound)?;
        let current_updated_at: i64 = current.try_get("updated_at")?;
        let models = edit_models(
            &mut tx,
            &tenant_id,
            route_id,
            input.upstream_models_by_account,
            input.custom_model_confirmed_accounts,
            &upstream_ids,
            &input.upstream_model,
        )
        .await?;
        if current_updated_at != input.expected_updated_at {
            let base_is_replay = current.try_get::<String, _>("public_model")?
                == input.public_model.trim()
                && current.try_get::<String, _>("upstream_model")? == input.upstream_model.trim()
                && current.try_get::<String, _>("protocol")? == input.protocol
                && current.try_get::<i64, _>("priority")? == input.priority
                && current.try_get::<Option<i64>, _>("context_window")? == input.context_window;
            let created_at: i64 = current.try_get("created_at")?;
            let enabled = current.try_get::<i64, _>("enabled")? != 0;
            let names_resolved = resolve_existing_route_group_names(
                &mut tx,
                &tenant_id,
                &route_group_names,
                &mut route_groups,
            )
            .await?;
            route_groups = bounded_unique_ids(route_groups, "route groups")?;
            if base_is_replay
                && names_resolved
                && route_relations_match_in_transaction(
                    &mut tx,
                    &tenant_id,
                    route_id,
                    &models,
                    &upstream_ids,
                    &included,
                    &excluded,
                    &route_groups,
                    &credential_ids,
                    input.custom_model_confirmed,
                )
                .await?
            {
                tx.commit().await?;
                let routing = self
                    .route_routing(route_id, &input.tenant_external_id)
                    .await?;
                return Ok((
                    ModelRouteView {
                        id: route_id,
                        tenant_id: parse_uuid(tenant_id)?,
                        tenant_external_id: Some(input.tenant_external_id),
                        public_model: input.public_model.trim().to_owned(),
                        upstream_account_id: upstream_ids
                            .first()
                            .copied()
                            .unwrap_or_else(Uuid::nil),
                        upstream_model: input.upstream_model.trim().to_owned(),
                        protocol: input.protocol,
                        priority: input.priority,
                        context_window: input.context_window,
                        enabled,
                        created_at,
                        updated_at: current_updated_at,
                    },
                    routing,
                ));
            }
            return Err(AppError::Conflict(
                "reload the model route before saving it again".into(),
            ));
        }
        require_members_tenant(&mut tx, "upstream_accounts", &upstream_ids, &tenant_id).await?;
        require_members_tenant(&mut tx, "provider_groups", &included, &tenant_id).await?;
        require_members_tenant(&mut tx, "provider_groups", &excluded, &tenant_id).await?;
        require_members_tenant(&mut tx, "route_groups", &route_groups, &tenant_id).await?;
        require_members_tenant(&mut tx, "key_records", &credential_ids, &tenant_id).await?;
        let now = unix_millis().max(current_updated_at.saturating_add(1));
        create_or_find_route_groups(
            &mut tx,
            &tenant_id,
            route_group_names,
            &mut route_groups,
            now,
        )
        .await?;
        route_groups = bounded_unique_ids(route_groups, "route groups")?;
        let old_relations = lock_replacement(
            &mut tx,
            &tenant_id,
            route_id,
            &credential_ids,
            &route_groups,
        )
        .await?;
        let direct_grants_changed = !same_ids(&old_relations.credential_ids, &credential_ids);
        compare_and_bump_route_grant_revision(
            &mut tx,
            &tenant_id,
            route_id,
            input.expected_grant_revision,
            direct_grants_changed,
        )
        .await?;
        let legacy_account_id = upstream_ids.first().copied().unwrap_or_else(Uuid::nil);
        let changed = sqlx::query("UPDATE model_routes SET public_model = $1, upstream_account_id = $2, upstream_model = $3, protocol = $4, priority = $5, updated_at = $6, context_window = $7 WHERE id = $8 AND tenant_id = $9 AND updated_at = $10")
            .bind(input.public_model.trim()).bind(legacy_account_id.to_string()).bind(input.upstream_model.trim())
            .bind(&input.protocol).bind(input.priority).bind(now).bind(input.context_window).bind(route_id.to_string()).bind(&tenant_id).bind(current_updated_at)
            .execute(&mut *tx).await?;
        if changed.rows_affected() != 1 {
            return Err(AppError::Conflict(
                "reload the model route before saving it again".into(),
            ));
        }
        replace_route_associations(
            &mut tx,
            RouteAssociationReplacement {
                route_id,
                tenant_id: &tenant_id,
                upstream_model: input.upstream_model.trim(),
                models: &models,
                upstream_ids: &upstream_ids,
                included_provider_group_ids: &included,
                excluded_provider_group_ids: &excluded,
                route_group_ids: &route_groups,
                credential_ids: &credential_ids,
                custom_model_confirmed: input.custom_model_confirmed,
            },
        )
        .await?;
        finish_route_relation_replace(
            &mut tx,
            &tenant_id,
            old_relations,
            &credential_ids,
            &route_groups,
            now,
        )
        .await?;
        let created_at: i64 = current.try_get("created_at")?;
        let enabled = current.try_get::<i64, _>("enabled")? != 0;
        if enabled {
            ensure_route_has_eligible_candidate(&mut tx, self.backend, &tenant_id, route_id)
                .await?;
        }
        tx.commit().await?;
        let route = ModelRouteView {
            id: route_id,
            tenant_id: parse_uuid(tenant_id.clone())?,
            tenant_external_id: Some(input.tenant_external_id),
            public_model: input.public_model.trim().to_owned(),
            upstream_account_id: legacy_account_id,
            upstream_model: input.upstream_model.trim().to_owned(),
            protocol: input.protocol,
            priority: input.priority,
            context_window: input.context_window,
            enabled,
            created_at,
            updated_at: now,
        };
        let routing = self.route_routing_view(route_id, &tenant_id, now).await?;
        Ok((route, routing))
    }

    pub async fn create_routed_model_route(
        &self,
        input: CreateRoutedModelRouteInput,
    ) -> Result<(ModelRouteView, RouteRoutingView), AppError> {
        let result = self
            .create_routed_model_route_with_idempotency(input, None)
            .await?;
        Ok((result.route, result.routing))
    }

    /// Returns an exact owned replay before reading mutable route dependencies.
    ///
    /// The caller already authenticated a `routes:write` service credential
    /// and enforced its tenant boundary. Keeping this lookup separate lets the
    /// HTTP layer avoid revalidating an upstream or provider registry that may
    /// have changed since the original successful create.
    pub async fn replay_routed_model_route_if_owned(
        &self,
        input: &CreateRoutedModelRouteInput,
        idempotency_key: &RouteCreateIdempotencyKey,
    ) -> Result<Option<CreateRoutedModelRouteResult>, AppError> {
        validate_context_window(input.context_window)?;
        validate_route_fields(
            &input.public_model,
            &input.upstream_model,
            &input.protocol,
            input.priority,
        )?;
        let upstream_ids =
            bounded_unique_ids(input.upstream_account_ids.clone(), "upstream accounts")?;
        let models = normalize_models(
            input.upstream_models_by_account.clone(),
            input.custom_model_confirmed_accounts.clone(),
            &upstream_ids,
            &input.upstream_model,
        )?;
        let included = bounded_unique_ids(
            input.included_provider_group_ids.clone(),
            "included provider groups",
        )?;
        let excluded = bounded_unique_ids(
            input.excluded_provider_group_ids.clone(),
            "excluded provider groups",
        )?;
        let route_groups = bounded_unique_ids(input.route_group_ids.clone(), "route groups")?;
        let credential_ids =
            bounded_unique_ids(input.granted_credential_ids.clone(), "credentials")?;
        if upstream_ids.is_empty() && included.is_empty() {
            return Err(AppError::BadRequest(
                "a route requires an explicit upstream account or included provider group".into(),
            ));
        }
        let route_group_names = bounded_group_names(input.route_group_names.clone())?;
        let mut tx = self.begin_write_transaction().await?;
        let tenant_id = tenant_id(&mut tx, &input.tenant_external_id).await?;
        let fingerprint = request_fingerprint(RouteCreateFingerprintInput {
            models: &models,
            tenant_id: &tenant_id,
            public_model: &input.public_model,
            upstream_model: &input.upstream_model,
            protocol: &input.protocol,
            priority: input.priority,
            context_window: input.context_window,
            enabled: input.enabled,
            custom_model_confirmed: input.custom_model_confirmed,
            upstream_account_ids: &upstream_ids,
            included_provider_group_ids: &included,
            excluded_provider_group_ids: &excluded,
            route_group_ids: &route_groups,
            route_group_names: &route_group_names,
            granted_credential_ids: &credential_ids,
        })?;
        lock_create(&mut tx, &tenant_id, Some(idempotency_key), &fingerprint).await?;
        let Some(route_id) = find_owned_route_create(
            &mut tx,
            &tenant_id,
            idempotency_key,
            &fingerprint,
            unix_millis(),
        )
        .await?
        else {
            tx.commit().await?;
            return Ok(None);
        };
        let route_exists = sqlx::query(
            "SELECT 1 FROM model_routes WHERE id = $1 AND tenant_id = $2 AND archived_at IS NULL",
        )
        .bind(route_id.to_string())
        .bind(&tenant_id)
        .fetch_optional(&mut *tx)
        .await?
        .is_some();
        if !route_exists {
            return Err(AppError::Conflict(
                "the previously created route is archived".into(),
            ));
        }
        tx.commit().await?;
        let (route, routing) = self
            .load_routed_model_route(route_id, &input.tenant_external_id)
            .await?;
        Ok(Some(CreateRoutedModelRouteResult {
            route,
            routing,
            disposition: RouteCreateDisposition::Reused,
        }))
    }

    /// Creates a route under an optional explicit ownership claim.
    ///
    /// Header-less callers retain the pre-existing semantic-equality replay
    /// path. New automation must supply a `RouteCreateIdempotencyKey` and
    /// accept only `Created` or `Reused` dispositions as ownership proof.
    pub async fn create_routed_model_route_with_idempotency(
        &self,
        input: CreateRoutedModelRouteInput,
        idempotency_key: Option<RouteCreateIdempotencyKey>,
    ) -> Result<CreateRoutedModelRouteResult, AppError> {
        validate_context_window(input.context_window)?;
        validate_route_fields(
            &input.public_model,
            &input.upstream_model,
            &input.protocol,
            input.priority,
        )?;
        let upstream_ids = bounded_unique_ids(input.upstream_account_ids, "upstream accounts")?;
        let models = normalize_models(
            input.upstream_models_by_account,
            input.custom_model_confirmed_accounts,
            &upstream_ids,
            &input.upstream_model,
        )?;
        let included = bounded_unique_ids(
            input.included_provider_group_ids,
            "included provider groups",
        )?;
        let excluded = bounded_unique_ids(
            input.excluded_provider_group_ids,
            "excluded provider groups",
        )?;
        let mut route_groups = bounded_unique_ids(input.route_group_ids, "route groups")?;
        let credential_ids = bounded_unique_ids(input.granted_credential_ids, "credentials")?;
        if upstream_ids.is_empty() && included.is_empty() {
            return Err(AppError::BadRequest(
                "a route requires an explicit upstream account or included provider group".into(),
            ));
        }
        let route_group_names = bounded_group_names(input.route_group_names)?;
        let mut tx = self.begin_write_transaction().await?;
        let tenant_id = tenant_id(&mut tx, &input.tenant_external_id).await?;
        let uses_default = !included.is_empty() || upstream_ids.len() > models.names.len();
        let fingerprint = request_fingerprint(RouteCreateFingerprintInput {
            models: &models,
            tenant_id: &tenant_id,
            public_model: &input.public_model,
            upstream_model: &input.upstream_model,
            protocol: &input.protocol,
            priority: input.priority,
            context_window: input.context_window,
            enabled: input.enabled,
            custom_model_confirmed: input.custom_model_confirmed
                && (idempotency_key.is_some() || uses_default),
            upstream_account_ids: &upstream_ids,
            included_provider_group_ids: &included,
            excluded_provider_group_ids: &excluded,
            route_group_ids: &route_groups,
            route_group_names: &route_group_names,
            granted_credential_ids: &credential_ids,
        })?;
        lock_create(&mut tx, &tenant_id, idempotency_key.as_ref(), &fingerprint).await?;
        let now = unix_millis();
        let route_id = Uuid::now_v7();
        if let Some(idempotency_key) = idempotency_key.as_ref()
            && let Some(existing_route_id) =
                find_owned_route_create(&mut tx, &tenant_id, idempotency_key, &fingerprint, now)
                    .await?
        {
            tx.commit().await?;
            let (route, routing) = self
                .load_routed_model_route(existing_route_id, &input.tenant_external_id)
                .await?;
            return Ok(CreateRoutedModelRouteResult {
                route,
                routing,
                disposition: RouteCreateDisposition::Reused,
            });
        }
        super::grant_revisions::lock_route_candidates(
            &mut tx,
            &tenant_id,
            route_id,
            &upstream_ids,
            &included,
        )
        .await?;
        require_members_tenant(&mut tx, "upstream_accounts", &upstream_ids, &tenant_id).await?;
        require_members_tenant(&mut tx, "provider_groups", &included, &tenant_id).await?;
        require_members_tenant(&mut tx, "provider_groups", &excluded, &tenant_id).await?;
        require_members_tenant(&mut tx, "route_groups", &route_groups, &tenant_id).await?;
        require_members_tenant(&mut tx, "key_records", &credential_ids, &tenant_id).await?;
        create_or_find_route_groups(
            &mut tx,
            &tenant_id,
            route_group_names,
            &mut route_groups,
            now,
        )
        .await?;
        route_groups = bounded_unique_ids(route_groups, "route groups")?;
        lock_endpoints(&mut tx, &tenant_id, &credential_ids, &route_groups).await?;
        let disposition = if idempotency_key.is_some() {
            RouteCreateDisposition::Created
        } else if let Some(existing) = find_equivalent_route_in_transaction(
            &mut tx,
            &tenant_id,
            &input.tenant_external_id,
            &input.public_model,
            &input.upstream_model,
            &models,
            &input.protocol,
            input.priority,
            input.context_window,
            input.enabled,
            input.custom_model_confirmed,
            &upstream_ids,
            &included,
            &excluded,
            &route_groups,
            &credential_ids,
        )
        .await?
        {
            let route_id = existing.id;
            tx.commit().await?;
            let routing = self
                .route_routing(route_id, &input.tenant_external_id)
                .await?;
            return Ok(CreateRoutedModelRouteResult {
                route: existing,
                routing,
                disposition: RouteCreateDisposition::EquivalentUnowned,
            });
        } else {
            RouteCreateDisposition::Created
        };
        if let Some(idempotency_key) = idempotency_key.as_ref() {
            match claim_route_create(
                &mut tx,
                &tenant_id,
                idempotency_key,
                &fingerprint,
                route_id,
                now,
            )
            .await?
            {
                RouteCreateClaim::Claimed => {}
                RouteCreateClaim::Reused(existing_route_id) => {
                    tx.commit().await?;
                    let (route, routing) = self
                        .load_routed_model_route(existing_route_id, &input.tenant_external_id)
                        .await?;
                    return Ok(CreateRoutedModelRouteResult {
                        route,
                        routing,
                        disposition: RouteCreateDisposition::Reused,
                    });
                }
            }
        }
        // This compatibility column is no longer used for candidate selection.
        // A nil UUID explicitly represents a provider-group-only route.
        let legacy_account_id = upstream_ids.first().copied().unwrap_or_else(Uuid::nil);
        sqlx::query("INSERT INTO model_routes (id, tenant_id, public_model, upstream_account_id, upstream_model, protocol, priority, enabled, created_at, updated_at, context_window) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)")
            .bind(route_id.to_string()).bind(&tenant_id).bind(input.public_model.trim())
            .bind(legacy_account_id.to_string()).bind(input.upstream_model.trim())
            .bind(&input.protocol).bind(input.priority).bind(i64::from(input.enabled)).bind(now).bind(now)
            .bind(input.context_window)
            .execute(&mut *tx).await?;
        let old_relations = route_relation_snapshot(&mut tx, &tenant_id, route_id).await?;
        compare_and_bump_route_grant_revision(
            &mut tx,
            &tenant_id,
            route_id,
            0,
            !credential_ids.is_empty(),
        )
        .await?;
        replace_route_associations(
            &mut tx,
            RouteAssociationReplacement {
                route_id,
                tenant_id: &tenant_id,
                upstream_model: input.upstream_model.trim(),
                models: &models,
                upstream_ids: &upstream_ids,
                included_provider_group_ids: &included,
                excluded_provider_group_ids: &excluded,
                route_group_ids: &route_groups,
                credential_ids: &credential_ids,
                custom_model_confirmed: input.custom_model_confirmed,
            },
        )
        .await?;
        finish_route_relation_replace(
            &mut tx,
            &tenant_id,
            old_relations,
            &credential_ids,
            &route_groups,
            now,
        )
        .await?;
        // Preparation may intentionally point at an account or group that is
        // not usable yet. An enabled route must still be traffic-ready.
        if input.enabled {
            ensure_route_has_eligible_candidate(&mut tx, self.backend, &tenant_id, route_id)
                .await?;
        }
        tx.commit().await?;
        let route = ModelRouteView {
            id: route_id,
            tenant_id: parse_uuid(tenant_id.clone())?,
            tenant_external_id: Some(input.tenant_external_id),
            public_model: input.public_model.trim().to_owned(),
            upstream_account_id: legacy_account_id,
            upstream_model: input.upstream_model.trim().to_owned(),
            protocol: input.protocol,
            priority: input.priority,
            context_window: input.context_window,
            enabled: input.enabled,
            created_at: now,
            updated_at: now,
        };
        let routing = self.route_routing_view(route_id, &tenant_id, now).await?;
        Ok(CreateRoutedModelRouteResult {
            route,
            routing,
            disposition,
        })
    }

    async fn load_routed_model_route(
        &self,
        route_id: Uuid,
        tenant_external_id: &str,
    ) -> Result<(ModelRouteView, RouteRoutingView), AppError> {
        let row = sqlx::query(
            "SELECT r.tenant_id, r.public_model, r.upstream_account_id, r.upstream_model, \
                    r.protocol, r.priority, r.context_window, r.enabled, r.created_at, r.updated_at \
             FROM model_routes r \
             JOIN tenants t ON t.id = r.tenant_id \
             WHERE r.id = $1 AND t.external_id = $2 AND r.archived_at IS NULL",
        )
        .bind(route_id.to_string())
        .bind(tenant_external_id)
        .fetch_optional(&self.pool)
        .await?
        .ok_or(AppError::NotFound)?;
        let tenant_id: String = row.try_get("tenant_id")?;
        let updated_at: i64 = row.try_get("updated_at")?;
        let route = ModelRouteView {
            id: route_id,
            tenant_id: parse_uuid(tenant_id.clone())?,
            tenant_external_id: Some(tenant_external_id.to_owned()),
            public_model: row.try_get("public_model")?,
            upstream_account_id: parse_uuid(row.try_get("upstream_account_id")?)?,
            upstream_model: row.try_get("upstream_model")?,
            protocol: row.try_get("protocol")?,
            priority: row.try_get("priority")?,
            context_window: row.try_get("context_window")?,
            enabled: row.try_get::<i64, _>("enabled")? != 0,
            created_at: row.try_get("created_at")?,
            updated_at,
        };
        let routing = self
            .route_routing_view(route_id, &tenant_id, updated_at)
            .await?;
        Ok((route, routing))
    }

    pub async fn route_routing(
        &self,
        route_id: Uuid,
        tenant_external_id: &str,
    ) -> Result<RouteRoutingView, AppError> {
        let row = sqlx::query(
            "SELECT r.tenant_id, r.updated_at FROM model_routes r JOIN tenants t ON t.id = r.tenant_id WHERE r.id = $1 AND t.external_id = $2 AND r.archived_at IS NULL",
        )
        .bind(route_id.to_string())
        .bind(tenant_external_id)
        .fetch_optional(&self.pool)
        .await?
        .ok_or(AppError::NotFound)?;
        let tenant_id: String = row.try_get("tenant_id")?;
        let updated_at = row.try_get("updated_at")?;
        self.route_routing_view(route_id, &tenant_id, updated_at)
            .await
    }

    pub async fn replace_route_routing(
        &self,
        route_id: Uuid,
        input: ReplaceRouteRoutingInput,
    ) -> Result<RouteRoutingView, AppError> {
        let upstream_ids = bounded_unique_ids(input.upstream_account_ids, "upstream accounts")?;
        let included = bounded_unique_ids(
            input.included_provider_group_ids,
            "included provider groups",
        )?;
        let excluded = bounded_unique_ids(
            input.excluded_provider_group_ids,
            "excluded provider groups",
        )?;
        let mut route_groups = bounded_unique_ids(input.route_group_ids, "route groups")?;
        let credential_ids = bounded_unique_ids(input.granted_credential_ids, "credentials")?;
        if upstream_ids.is_empty() && included.is_empty() {
            return Err(AppError::BadRequest(
                "a route requires an explicit upstream account or included provider group".into(),
            ));
        }
        let mut tx = self.begin_write_transaction().await?;
        let tenant_id = tenant_id(&mut tx, &input.tenant_external_id).await?;
        lock_route(&mut tx, &tenant_id, route_id, &upstream_ids, &included).await?;
        let route = sqlx::query(
            "SELECT upstream_model, enabled, updated_at FROM model_routes WHERE id = $1 AND tenant_id = $2 AND archived_at IS NULL",
        )
        .bind(route_id.to_string())
        .bind(&tenant_id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(AppError::NotFound)?;
        let current_updated_at: i64 = route.try_get("updated_at")?;
        if current_updated_at != input.expected_updated_at {
            return Err(AppError::Conflict(
                "reload the model route before saving routing rules".into(),
            ));
        }
        let upstream_model: String = route.try_get("upstream_model")?;
        let models = edit_models(
            &mut tx,
            &tenant_id,
            route_id,
            input.upstream_models_by_account,
            input.custom_model_confirmed_accounts,
            &upstream_ids,
            &upstream_model,
        )
        .await?;
        require_members_tenant(&mut tx, "upstream_accounts", &upstream_ids, &tenant_id).await?;
        require_members_tenant(&mut tx, "provider_groups", &included, &tenant_id).await?;
        require_members_tenant(&mut tx, "provider_groups", &excluded, &tenant_id).await?;
        require_members_tenant(&mut tx, "route_groups", &route_groups, &tenant_id).await?;
        require_members_tenant(&mut tx, "key_records", &credential_ids, &tenant_id).await?;
        let route_group_names = bounded_group_names(input.route_group_names)?;
        create_or_find_route_groups(
            &mut tx,
            &tenant_id,
            route_group_names,
            &mut route_groups,
            unix_millis(),
        )
        .await?;
        route_groups = bounded_unique_ids(route_groups, "route groups")?;
        let old_relations = lock_replacement(
            &mut tx,
            &tenant_id,
            route_id,
            &credential_ids,
            &route_groups,
        )
        .await?;
        let direct_grants_changed = !same_ids(&old_relations.credential_ids, &credential_ids);
        compare_and_bump_route_grant_revision(
            &mut tx,
            &tenant_id,
            route_id,
            input.expected_grant_revision,
            direct_grants_changed,
        )
        .await?;
        replace_route_associations(
            &mut tx,
            RouteAssociationReplacement {
                route_id,
                tenant_id: &tenant_id,
                upstream_model: &upstream_model,
                models: &models,
                upstream_ids: &upstream_ids,
                included_provider_group_ids: &included,
                excluded_provider_group_ids: &excluded,
                route_group_ids: &route_groups,
                credential_ids: &credential_ids,
                custom_model_confirmed: input.custom_model_confirmed,
            },
        )
        .await?;
        if route.try_get::<i64, _>("enabled")? != 0 {
            ensure_route_has_eligible_candidate(&mut tx, self.backend, &tenant_id, route_id)
                .await?;
        }
        let now = unix_millis().max(current_updated_at.saturating_add(1));
        finish_route_relation_replace(
            &mut tx,
            &tenant_id,
            old_relations,
            &credential_ids,
            &route_groups,
            now,
        )
        .await?;
        let changed = sqlx::query("UPDATE model_routes SET updated_at = $1 WHERE id = $2 AND tenant_id = $3 AND updated_at = $4")
            .bind(now).bind(route_id.to_string()).bind(&tenant_id).bind(current_updated_at)
            .execute(&mut *tx).await?;
        if changed.rows_affected() != 1 {
            return Err(AppError::Conflict(
                "reload the model route before saving routing rules".into(),
            ));
        }
        tx.commit().await?;
        self.route_routing_view(route_id, &tenant_id, now).await
    }

    async fn route_routing_view(
        &self,
        route_id: Uuid,
        tenant_id: &str,
        updated_at: i64,
    ) -> Result<RouteRoutingView, AppError> {
        let (upstream_account_ids, models, default_custom) = direct_models(
            sqlx::query(DIRECT_MODELS)
                .bind(tenant_id)
                .bind(route_id.to_string())
                .fetch_all(&self.pool)
                .await?,
        )?;
        let included_provider_group_ids = select_ids(&self.pool, "SELECT provider_group_id AS id FROM model_route_included_provider_groups WHERE tenant_id = $1 AND model_route_id = $2 ORDER BY provider_group_id", tenant_id, route_id).await?;
        let excluded_provider_group_ids = select_ids(&self.pool, "SELECT provider_group_id AS id FROM model_route_excluded_provider_groups WHERE tenant_id = $1 AND model_route_id = $2 ORDER BY provider_group_id", tenant_id, route_id).await?;
        let route_group_ids = select_ids(&self.pool, "SELECT route_group_id AS id FROM model_route_group_memberships WHERE tenant_id = $1 AND model_route_id = $2 ORDER BY route_group_id", tenant_id, route_id).await?;
        let granted_credential_ids = select_ids(&self.pool, "SELECT key_id AS id FROM routing_grants WHERE tenant_id = $1 AND model_route_id = $2 ORDER BY key_id", tenant_id, route_id).await?;
        let candidate_upstream_account_ids =
            candidate_upstream_ids(&self.pool, tenant_id, route_id).await?;
        let custom_model_confirmed = default_custom || sqlx::query("SELECT 1 FROM model_route_included_provider_groups WHERE tenant_id = $1 AND model_route_id = $2 AND catalog_policy = 'explicit_custom' LIMIT 1")
            .bind(tenant_id).bind(route_id.to_string()).fetch_optional(&self.pool).await?.is_some();
        let grant_revision = route_grant_revision(&self.pool, tenant_id, route_id).await?;
        Ok(RouteRoutingView {
            upstream_models_by_account: models.names,
            custom_model_confirmed_accounts: models.confirmed.into_iter().collect(),
            route_id,
            upstream_account_ids,
            included_provider_group_ids,
            excluded_provider_group_ids,
            route_group_ids,
            granted_credential_ids,
            candidate_upstream_account_ids,
            updated_at,
            grant_revision,
            custom_model_confirmed,
        })
    }
}
