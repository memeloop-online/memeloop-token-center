use super::super::*;
use super::accounts::upstream_account_view;
use super::*;

fn oauth_refresh_outcome_unknown() -> AppError {
    AppError::Conflict(
        "The authorization refresh outcome is unknown. You can authorize this account again to restore access."
            .into(),
    )
}

pub struct ReauthorizeUpstreamAccountInput {
    pub tenant_external_id: String,
    pub expected_updated_at: i64,
    pub expected_credential_generation: i64,
    pub driver: String,
    pub oauth_session_id: Uuid,
    pub oauth_driver: String,
    pub oauth_refresh_url: Option<String>,
    pub provider_config: Option<Value>,
    pub credential: UpstreamCredential,
}

/// Generation-bound lifecycle metadata returned by an acquired refresh claim.
#[derive(Debug)]
pub struct ClaimedUpstreamOAuthRefresh {
    pub credential_generation: i64,
    pub attempt_created_at: i64,
    pub driver: String,
    pub refresh_url: String,
}

/// Exact replay or a newly acquired generation-bound refresh claim.
#[derive(Debug)]
pub enum ClaimUpstreamOAuthRefreshResult {
    Replay(Box<UpstreamAccountView>),
    Claimed(ClaimedUpstreamOAuthRefresh),
}

#[derive(Clone, Copy, Default)]
pub(crate) struct OAuthScanCursor {
    priority: i64,
    expiry: i64,
    account: Uuid,
}

fn oauth_refresh_lifecycle_from_row(row: &sqlx::any::AnyRow) -> Result<(String, String), AppError> {
    if let (Some(driver), Some(refresh_url)) = (
        row.try_get::<Option<String>, _>("oauth_driver")?,
        row.try_get::<Option<String>, _>("oauth_refresh_url")?,
    ) {
        return Ok((driver, refresh_url));
    }
    let config: Value = serde_json::from_str(&row.try_get::<String, _>("config_json")?)
        .map_err(|_| AppError::internal("oauth_oauth_refresh_lifecycle_from_row_1"))?;
    let driver = config
        .pointer("/oauth/driver")
        .and_then(Value::as_str)
        .ok_or_else(|| AppError::BadRequest("upstream OAuth driver is missing".into()))?;
    let refresh_url = config
        .pointer("/oauth/refresh_url")
        .and_then(Value::as_str)
        .ok_or_else(|| AppError::BadRequest("upstream OAuth refresh URL is missing".into()))?;
    Ok((driver.to_owned(), refresh_url.to_owned()))
}

pub(crate) struct OAuthReauthorizationSnapshot {
    pub config: Value,
    pub driver: String,
    pub credential: Option<UpstreamCredential>,
    // Admission must report config/schema errors before target mismatches.
    pub target: Result<crate::oauth::OAuthReauthorizationTarget, AppError>,
}

impl Database {
    pub async fn reject_generic_oauth_ready(
        &self,
        session_id: Uuid,
        lease_owner: Uuid,
        now: i64,
    ) -> Result<(), AppError> {
        let changed = sqlx::query("UPDATE oauth_login_sessions SET status = 'failed', ready_ciphertext = NULL, lease_owner = NULL, lease_expires_at = NULL, updated_at = $1 WHERE id = $2 AND flow_kind = 'generic_authorization_code' AND status = 'finalizing' AND lease_owner = $3")
            .bind(now).bind(session_id.to_string()).bind(lease_owner.to_string()).execute(&self.pool).await?;
        if changed.rows_affected() != 1 {
            return Err(AppError::Conflict("OAuth completion lease changed".into()));
        }
        Ok(())
    }
    /// A scoped snapshot ties admission, private config hydration and CAS to
    /// the same account version. Fixed providers do not read the credential here.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn oauth_reauthorization_snapshot(
        &self,
        account_id: Uuid,
        tenant_external_id: &str,
        account_name: &str,
        provider_driver: &str,
        expected_oauth_driver: &str,
        key_material: Option<&[u8]>,
    ) -> Result<OAuthReauthorizationSnapshot, AppError> {
        macro_rules! snapshot_sql {
            ($credential:literal, $join:literal) => {
                concat!(
                    "SELECT a.name, a.driver, a.auth_kind, a.config_json, a.oauth_session_id, a.oauth_driver, a.oauth_refresh_url, a.updated_at, a.credential_generation",
                    $credential,
                    " FROM upstream_accounts a JOIN tenants t ON t.id = a.tenant_id ",
                    $join,
                    " WHERE a.id = $1 AND t.external_id = $2"
                )
            };
        }
        let statement = if key_material.is_some() {
            snapshot_sql!(
                ", c.credential_ciphertext",
                "LEFT JOIN upstream_credentials c ON c.upstream_account_id = a.id AND c.generation = a.credential_generation AND a.auth_kind = 'oauth'"
            )
        } else {
            snapshot_sql!("", "")
        };
        let row = sqlx::query(statement)
            .bind(account_id.to_string())
            .bind(tenant_external_id)
            .fetch_optional(&self.pool)
            .await?
            .ok_or(AppError::Forbidden)?;
        let config: Value = serde_json::from_str(&row.try_get::<String, _>("config_json")?)
            .map_err(|_| AppError::internal("accounts_upstream_account_view_1"))?;
        let driver: String = row.try_get("driver")?;
        let credential = key_material
            .map(|key| -> Result<UpstreamCredential, AppError> {
                let ciphertext = row
                    .try_get::<Option<String>, _>("credential_ciphertext")?
                    .ok_or(AppError::NotFound)?;
                open_credential(&ciphertext, key)
            })
            .transpose()?;
        let target = (|| {
            let auth_kind: String = row.try_get("auth_kind")?;
            let oauth_session_id: Option<String> = row.try_get("oauth_session_id")?;
            let oauth_driver: Option<String> = row.try_get("oauth_driver")?;
            if oauth_driver.as_deref() == Some(crate::oauth::authorization_code::FLOW)
                || !upstream_can_reauthorize(
                    &driver,
                    &auth_kind,
                    oauth_session_id.as_deref(),
                    oauth_driver.as_deref(),
                )
            {
                return Err(AppError::BadRequest(
                    "upstream account does not support interactive reauthorization".into(),
                ));
            }
            let (existing_oauth_driver, _) = oauth_refresh_lifecycle_from_row(&row)?;
            if row.try_get::<String, _>("name")? != account_name.trim()
                || driver != provider_driver
                || existing_oauth_driver != expected_oauth_driver
            {
                return Err(AppError::Conflict(
                    "reauthorization must use the existing upstream name, driver, configuration, and OAuth lifecycle".into(),
                ));
            }
            Ok(crate::oauth::OAuthReauthorizationTarget {
                account_id,
                expected_updated_at: row.try_get("updated_at")?,
                expected_credential_generation: row.try_get("credential_generation")?,
            })
        })();
        Ok(OAuthReauthorizationSnapshot {
            config,
            driver,
            credential,
            target,
        })
    }

    /// Reads only the current generation's transport proxy while starting an
    /// interactive reauthorization. A disconnected account deliberately keeps
    /// its revoked current credential as the stable-identity anchor, so this
    /// control-plane read must not use the active inference credential lookup.
    #[allow(clippy::too_many_arguments)]
    pub async fn upstream_oauth_reauthorization_proxy_snapshot(
        &self,
        account_id: Uuid,
        tenant_external_id: &str,
        expected_updated_at: i64,
        expected_credential_generation: i64,
        expected_oauth_driver: &str,
        key_material: &[u8],
    ) -> Result<Option<String>, AppError> {
        let row = sqlx::query(
            "SELECT a.updated_at, a.credential_generation, a.auth_kind, a.oauth_session_id, a.oauth_driver, c.credential_ciphertext FROM upstream_accounts a JOIN tenants t ON t.id = a.tenant_id JOIN upstream_credentials c ON c.upstream_account_id = a.id AND c.generation = a.credential_generation WHERE a.id = $1 AND t.external_id = $2",
        )
        .bind(account_id.to_string())
        .bind(tenant_external_id)
        .fetch_optional(&self.pool)
        .await?
        .ok_or(AppError::Forbidden)?;
        if row.try_get::<i64, _>("updated_at")? != expected_updated_at
            || row.try_get::<i64, _>("credential_generation")? != expected_credential_generation
        {
            return Err(AppError::Conflict(
                "upstream credential changed while reauthorization was starting; retry".into(),
            ));
        }
        if row.try_get::<String, _>("auth_kind")? != "oauth"
            || row
                .try_get::<Option<String>, _>("oauth_session_id")?
                .is_none()
            || row.try_get::<Option<String>, _>("oauth_driver")?.as_deref()
                != Some(expected_oauth_driver)
        {
            return Err(AppError::Conflict(
                "upstream OAuth lifecycle changed while reauthorization was starting; retry".into(),
            ));
        }
        let credential = open_credential(
            &row.try_get::<String, _>("credential_ciphertext")?,
            key_material,
        )?;
        Ok(credential.proxy().map(|(proxy, _)| proxy.to_owned()))
    }

    /// Read a completed, exact replay before transport validation performs DNS work.
    /// A concurrent miss is still serialized by the transactional rotation claim.
    #[allow(clippy::too_many_arguments)]
    pub async fn upstream_transport_proxy_rotation_replay(
        &self,
        account_id: Uuid,
        tenant_external_id: &str,
        proxy_url: &str,
        expected_updated_at: i64,
        expected_credential_generation: i64,
        idempotency_key: &str,
        key_material: &[u8],
    ) -> Result<Option<UpstreamAccountView>, AppError> {
        validate_idempotency_key(idempotency_key, "Idempotency-Key")?;
        let idempotency_key = idempotency_key.trim();
        let request_hash = upstream_transport_proxy_request_hash(
            account_id,
            tenant_external_id,
            proxy_url,
            expected_updated_at,
            expected_credential_generation,
            key_material,
        );
        let row = sqlx::query(
            "SELECT resource_kind, resource_id, request_hash, response_ciphertext, expires_at FROM credential_rotation_replays WHERE idempotency_key = $1",
        )
        .bind(idempotency_key)
        .fetch_optional(&self.pool)
        .await?;
        let Some(row) = row else { return Ok(None) };
        if row.try_get::<String, _>("resource_kind")? != UPSTREAM_TRANSPORT_PROXY_ROTATION_RESOURCE
            || row.try_get::<String, _>("resource_id")? != account_id.to_string()
            || row.try_get::<String, _>("request_hash")? != request_hash
        {
            return Err(AppError::BadRequest(
                "Idempotency-Key was already used for a different credential rotation".into(),
            ));
        }
        open_rotation_replay(
            super::super::rotation::RotationReplay {
                response_ciphertext: row.try_get("response_ciphertext")?,
                expires_at: row.try_get("expires_at")?,
            },
            unix_millis(),
        )
        .map(Some)
    }

    async fn begin_upstream_oauth_write_transaction(
        &self,
        account_id: Uuid,
        phase: OAuthRefreshWritePhase,
    ) -> Result<Transaction<'static, Any>, sqlx::Error> {
        let transaction = self.begin_write_transaction().await?;
        #[cfg(not(test))]
        let _ = (account_id, phase);
        #[cfg(test)]
        self.pause_oauth_refresh_write_phase(account_id, phase)
            .await;
        Ok(transaction)
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn rotate_codex_transport_proxy(
        &self,
        account_id: Uuid,
        tenant_external_id: &str,
        proxy_url: String,
        expected_updated_at: i64,
        expected_credential_generation: i64,
        idempotency_key: &str,
        actor_service_id: Option<Uuid>,
        key_material: &[u8],
    ) -> Result<(UpstreamAccountView, bool), AppError> {
        validate_idempotency_key(idempotency_key, "Idempotency-Key")?;
        let idempotency_key = idempotency_key.trim();
        let now = unix_millis();
        let request_hash = upstream_transport_proxy_request_hash(
            account_id,
            tenant_external_id,
            &proxy_url,
            expected_updated_at,
            expected_credential_generation,
            key_material,
        );
        let replay_expires_at = now.saturating_add(CREDENTIAL_ROTATION_REPLAY_TTL_MILLIS);
        let mut tx = self.begin_write_transaction().await?;
        if let Some(replay) = claim_credential_rotation(
            &mut tx,
            UPSTREAM_TRANSPORT_PROXY_ROTATION_RESOURCE,
            account_id,
            idempotency_key,
            &request_hash,
            now,
            replay_expires_at,
        )
        .await?
        {
            let view = open_rotation_replay(replay, now)?;
            tx.commit().await?;
            return Ok((view, false));
        }

        crate::db::transport_proxy_management::lock(&mut tx).await?;
        let select = match self.backend {
            DatabaseBackend::PostgreSql => {
                "SELECT a.id, a.tenant_id, t.external_id AS tenant_external_id, a.name, a.notes, a.driver, a.auth_kind, a.config_json, a.status, a.credential_generation, a.oauth_session_id, a.oauth_driver, a.oauth_refresh_url, a.created_at, a.updated_at, c.expires_at, c.credential_ciphertext, (SELECT COUNT(DISTINCT candidate.model_route_id) FROM model_route_eligible_upstream_accounts candidate JOIN model_routes counted_route ON counted_route.tenant_id = candidate.tenant_id AND counted_route.id = candidate.model_route_id AND counted_route.archived_at IS NULL WHERE candidate.tenant_id = a.tenant_id AND candidate.upstream_account_id = a.id) AS route_count FROM upstream_accounts a JOIN tenants t ON t.id = a.tenant_id JOIN upstream_credentials c ON c.upstream_account_id = a.id AND c.generation = a.credential_generation AND c.revoked_at IS NULL WHERE a.id = $1 AND t.external_id = $2 FOR UPDATE OF a, c"
            }
            DatabaseBackend::Sqlite => {
                "SELECT a.id, a.tenant_id, t.external_id AS tenant_external_id, a.name, a.notes, a.driver, a.auth_kind, a.config_json, a.status, a.credential_generation, a.oauth_session_id, a.oauth_driver, a.oauth_refresh_url, a.created_at, a.updated_at, c.expires_at, c.credential_ciphertext, (SELECT COUNT(DISTINCT candidate.model_route_id) FROM model_route_eligible_upstream_accounts candidate JOIN model_routes counted_route ON counted_route.tenant_id = candidate.tenant_id AND counted_route.id = candidate.model_route_id AND counted_route.archived_at IS NULL WHERE candidate.tenant_id = a.tenant_id AND candidate.upstream_account_id = a.id) AS route_count FROM upstream_accounts a JOIN tenants t ON t.id = a.tenant_id JOIN upstream_credentials c ON c.upstream_account_id = a.id AND c.generation = a.credential_generation AND c.revoked_at IS NULL WHERE a.id = $1 AND t.external_id = $2"
            }
        };
        let row = sqlx::query(select)
            .bind(account_id.to_string())
            .bind(tenant_external_id)
            .fetch_optional(&mut *tx)
            .await?
            .ok_or(AppError::NotFound)?;
        let driver: String = row.try_get("driver")?;
        let bound: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM transport_proxy_bindings WHERE account_id = $1 AND group_id IS NOT NULL")
            .bind(account_id.to_string()).fetch_one(&mut *tx).await?;
        if bound != 0 {
            return Err(AppError::ProxyGroupConflict("proxy_group_in_use"));
        }
        if driver == crate::oauth::codex_device::PROVIDER_DRIVER {
            if row.try_get::<String, _>("auth_kind")? != "oauth" {
                return Err(AppError::BadRequest(
                    "Codex transport proxy updates require an OAuth credential".into(),
                ));
            }
            crate::provider::validate_codex_proxy_url(&proxy_url)?;
        }
        let generation: i64 = row.try_get("credential_generation")?;
        let updated_at: i64 = row.try_get("updated_at")?;
        if generation != expected_credential_generation || updated_at != expected_updated_at {
            return Err(AppError::Conflict(
                "reload the upstream provider before changing its transport proxy".into(),
            ));
        }
        let refresh_select = match self.backend {
            DatabaseBackend::PostgreSql => {
                "SELECT request_started_at, pending_credential_ciphertext, lease_expires_at FROM upstream_oauth_refresh_leases WHERE account_id = $1 AND credential_generation = $2 FOR UPDATE"
            }
            DatabaseBackend::Sqlite => {
                "SELECT request_started_at, pending_credential_ciphertext, lease_expires_at FROM upstream_oauth_refresh_leases WHERE account_id = $1 AND credential_generation = $2"
            }
        };
        let refresh = sqlx::query(refresh_select)
            .bind(account_id.to_string())
            .bind(generation)
            .fetch_optional(&mut *tx)
            .await?;
        let ciphertext: String = row.try_get("credential_ciphertext")?;
        let current_credential = open_credential(&ciphertext, key_material)?;
        let current_proxy = current_credential
            .proxy()
            .map(|(value, scope)| (value.to_owned(), scope));
        let proxy_changed = current_proxy
            .as_ref()
            .map(|(value, scope)| (value.as_str(), *scope))
            != Some((proxy_url.as_str(), crate::network::OutboundScope::Private));
        let replacement = current_credential
            .clone()
            .with_transport_proxy(proxy_url.clone())?;
        let (old_metadata, new_metadata) = if driver == crate::oauth::codex_device::PROVIDER_DRIVER
        {
            (
                current_credential.codex_proxy_metadata(key_material)?,
                replacement.codex_proxy_metadata(key_material)?,
            )
        } else {
            (
                current_credential.proxy_metadata(key_material)?,
                replacement.proxy_metadata(key_material)?,
            )
        };
        let mut view = upstream_account_view(row)?;

        let managed_transport = driver == crate::oauth::codex_device::PROVIDER_DRIVER
            || crate::oauth::authorization_code::supports_managed_transport(&current_credential);
        let changed = if managed_transport {
            let changed = self
                .apply_legacy_transport_proxy(
                    &mut tx,
                    account_id,
                    tenant_external_id,
                    &proxy_url,
                    generation,
                    updated_at,
                    !proxy_changed,
                    actor_service_id,
                    key_material,
                )
                .await?;
            let current = sqlx::query("SELECT config_json, credential_generation, updated_at FROM upstream_accounts WHERE id = $1")
                .bind(account_id.to_string()).fetch_one(&mut *tx).await?;
            view.config = serde_json::from_str(&current.try_get::<String, _>("config_json")?)
                .map_err(|_| AppError::internal("transport_policy_read"))?;
            view.credential_generation = current.try_get("credential_generation")?;
            view.updated_at = current.try_get("updated_at")?;
            changed
        } else if proxy_changed {
            let mut preserve_refresh_fence = false;
            if let Some(refresh) = refresh {
                let dispatched = refresh
                    .try_get::<Option<i64>, _>("request_started_at")?
                    .is_some();
                let pending = refresh
                    .try_get::<Option<String>, _>("pending_credential_ciphertext")?
                    .is_some();
                let active = refresh.try_get::<i64, _>("lease_expires_at")? > now;
                if pending || (dispatched && active) {
                    return Err(AppError::Conflict(
                        "OAuth refresh for this credential generation was already dispatched; recover that refresh or authorize again before changing its transport proxy"
                            .into(),
                    ));
                }
                preserve_refresh_fence = dispatched;
            }
            let replacement_ciphertext = seal_credential(&replacement, key_material)?;
            let next_generation = generation
                .checked_add(1)
                .ok_or(AppError::internal("oauth_site_1"))?;
            let next_updated_at = now.max(updated_at.saturating_add(1));
            if preserve_refresh_fence {
                let fenced = sqlx::query(
                    "UPDATE upstream_oauth_refresh_leases SET credential_generation = $1, idempotency_key = $2 WHERE account_id = $3 AND credential_generation = $4 AND request_started_at IS NOT NULL AND pending_credential_ciphertext IS NULL AND lease_expires_at <= $5",
                )
                .bind(next_generation)
                .bind(format!("transport-proxy-fence-{}", Uuid::now_v7()))
                .bind(account_id.to_string())
                .bind(generation)
                .bind(now)
                .execute(&mut *tx)
                .await?;
                if fenced.rows_affected() != 1 {
                    return Err(oauth_refresh_outcome_unknown());
                }
            }
            sqlx::query(
                "UPDATE upstream_credentials SET revoked_at = $1 WHERE upstream_account_id = $2 AND generation = $3 AND revoked_at IS NULL",
            )
            .bind(now)
            .bind(account_id.to_string())
            .bind(generation)
            .execute(&mut *tx)
            .await?;
            sqlx::query(
                "INSERT INTO upstream_credentials (id, upstream_account_id, generation, credential_ciphertext, expires_at, created_at) VALUES ($1, $2, $3, $4, $5, $6)",
            )
            .bind(Uuid::now_v7().to_string())
            .bind(account_id.to_string())
            .bind(next_generation)
            .bind(replacement_ciphertext)
            .bind(replacement.expires_at())
            .bind(now)
            .execute(&mut *tx)
            .await?;
            let changed = sqlx::query(
                "UPDATE upstream_accounts SET credential_generation = $1, updated_at = $2 WHERE id = $3 AND credential_generation = $4 AND updated_at = $5",
            )
            .bind(next_generation)
            .bind(next_updated_at)
            .bind(account_id.to_string())
            .bind(generation)
            .bind(updated_at)
            .execute(&mut *tx)
            .await?;
            if changed.rows_affected() != 1 {
                return Err(AppError::Conflict(
                    "reload the upstream provider before changing its transport proxy".into(),
                ));
            }
            view.credential_generation = next_generation;
            view.credential_expires_at = replacement.expires_at();
            view.updated_at = next_updated_at;
            true
        } else {
            false
        };
        if changed {
            sqlx::query(
                "INSERT INTO upstream_transport_proxy_audit (id, upstream_account_id, tenant_id, credential_generation, previous_fingerprint, previous_scheme, new_fingerprint, new_scheme, remote_dns, actor_service_id, operator_is_bootstrap, created_at) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)",
            )
            .bind(Uuid::now_v7().to_string())
            .bind(account_id.to_string())
            .bind(view.tenant_id.to_string())
            .bind(view.credential_generation)
            .bind(old_metadata.fingerprint)
            .bind(old_metadata.scheme)
            .bind(new_metadata.fingerprint.clone())
            .bind(new_metadata.scheme.clone())
            .bind(new_metadata.remote_dns)
            .bind(actor_service_id.map(|id| id.to_string()))
            .bind(actor_service_id.is_none())
            .bind(now)
            .execute(&mut *tx)
            .await?;
        }
        view.attach_proxy_metadata(&replacement, key_material)?;
        store_credential_rotation_response(
            &mut tx,
            idempotency_key,
            &view,
            UPSTREAM_TRANSPORT_PROXY_ROTATION_RESOURCE,
            account_id,
            &request_hash,
            replay_expires_at,
        )
        .await?;
        tx.commit().await?;
        Ok((view, changed))
    }

    pub async fn disconnect_upstream_oauth(
        &self,
        account_id: Uuid,
        tenant_external_id: &str,
        expected_updated_at: i64,
        key_material: &[u8],
    ) -> Result<(UpstreamAccountView, String, UpstreamCredential), AppError> {
        let now = unix_millis();
        // Reserve SQLite's writer before reading the generation/CAS snapshot.
        // A deferred read transaction cannot safely upgrade during worker writes.
        let mut tx = self
            .begin_upstream_oauth_write_transaction(account_id, OAuthRefreshWritePhase::Disconnect)
            .await?;
        let select = match self.backend {
            DatabaseBackend::PostgreSql => {
                "SELECT a.auth_kind, a.oauth_session_id, a.oauth_driver, a.updated_at, c.credential_ciphertext, c.revoked_at FROM upstream_accounts a JOIN tenants t ON t.id = a.tenant_id JOIN upstream_credentials c ON c.upstream_account_id = a.id AND c.generation = a.credential_generation WHERE a.id = $1 AND t.external_id = $2 FOR UPDATE OF a, c"
            }
            DatabaseBackend::Sqlite => {
                "SELECT a.auth_kind, a.oauth_session_id, a.oauth_driver, a.updated_at, c.credential_ciphertext, c.revoked_at FROM upstream_accounts a JOIN tenants t ON t.id = a.tenant_id JOIN upstream_credentials c ON c.upstream_account_id = a.id AND c.generation = a.credential_generation WHERE a.id = $1 AND t.external_id = $2"
            }
        };
        let row = sqlx::query(select)
            .bind(account_id.to_string())
            .bind(tenant_external_id)
            .fetch_optional(&mut *tx)
            .await?
            .ok_or(AppError::Forbidden)?;
        let oauth_driver = row
            .try_get::<Option<String>, _>("oauth_driver")?
            .ok_or_else(|| {
                AppError::BadRequest("upstream account has no OAuth lifecycle".into())
            })?;
        if row.try_get::<String, _>("auth_kind")? != "oauth"
            || row
                .try_get::<Option<String>, _>("oauth_session_id")?
                .is_none()
        {
            return Err(AppError::BadRequest(
                "upstream account has no OAuth lifecycle".into(),
            ));
        }
        let current_updated_at: i64 = row.try_get("updated_at")?;
        if current_updated_at != expected_updated_at {
            return Err(AppError::Conflict(
                "reload the upstream provider before disconnecting it".into(),
            ));
        }
        let credential = open_credential(
            &row.try_get::<String, _>("credential_ciphertext")?,
            key_material,
        )?;
        if row.try_get::<Option<i64>, _>("revoked_at")?.is_none() {
            let updated_at = now.max(current_updated_at.saturating_add(1));
            sqlx::query(
                "UPDATE upstream_credentials SET revoked_at = $1 WHERE upstream_account_id = $2 AND generation = (SELECT credential_generation FROM upstream_accounts WHERE id = $2) AND revoked_at IS NULL",
            )
            .bind(now)
            .bind(account_id.to_string())
            .execute(&mut *tx)
            .await?;
            let changed = sqlx::query(
                "UPDATE upstream_accounts SET status = 'disabled', updated_at = $1 WHERE id = $2 AND updated_at = $3",
            )
            .bind(updated_at)
            .bind(account_id.to_string())
            .bind(current_updated_at)
            .execute(&mut *tx)
            .await?;
            if changed.rows_affected() != 1 {
                return Err(AppError::Conflict(
                    "upstream provider changed while it was being disconnected".into(),
                ));
            }
        }
        tx.commit().await?;
        let view = self
            .upstream_account_for_reauthorization(account_id, tenant_external_id)
            .await?;
        Ok((view, oauth_driver, credential))
    }

    /// Completes an interactive OAuth flow against an existing stable
    /// upstream identity. The opaque OAuth session id is the replay key: a
    /// repeated poll returns the already-installed generation instead of
    /// rotating twice.
    pub async fn reauthorize_upstream_account(
        &self,
        account_id: Uuid,
        input: ReauthorizeUpstreamAccountInput,
        key_material: &[u8],
    ) -> Result<UpstreamAccountView, AppError> {
        self.reauthorize_upstream_account_with_transport(account_id, input, None, key_material)
            .await
    }

    pub(crate) async fn reauthorize_upstream_account_with_transport(
        &self,
        account_id: Uuid,
        input: ReauthorizeUpstreamAccountInput,
        transport_group: Option<&crate::db::transport_proxy_management::OAuthGroupSnapshot>,
        key_material: &[u8],
    ) -> Result<UpstreamAccountView, AppError> {
        if input.credential.auth_kind() != "oauth" {
            return Err(AppError::BadRequest(
                "interactive authorization must produce an OAuth credential".into(),
            ));
        }
        if !matches!(
            input.oauth_driver.as_str(),
            crate::oauth::LEGACY_READ_DRIVER
                | "provider_adapter"
                | "openai_codex_device"
                | "github_copilot_device"
                | "kimi-oauth"
                | "generic_authorization_code"
        ) {
            return Err(AppError::BadRequest(
                "unsupported OAuth reauthorization lifecycle".into(),
            ));
        }
        if input.oauth_refresh_url.is_none() {
            return Err(AppError::BadRequest(
                "OAuth reauthorization refresh endpoint is required".into(),
            ));
        }
        let mut provider_config_json = input
            .provider_config
            .as_ref()
            .map(|config| {
                if !config.is_object() {
                    return Err(AppError::BadRequest(
                        "upstream provider configuration must be an object".into(),
                    ));
                }
                serde_json::to_string(config).map_err(|_| AppError::BadRequest("config".into()))
            })
            .transpose()?;
        let now = unix_millis();
        let mut tx = self.begin_write_transaction().await?;
        if let Some(snapshot) = transport_group {
            if snapshot.tenant_external_id != input.tenant_external_id
                || snapshot.account_binding.as_ref().map(|(id, _)| *id) != Some(account_id)
            {
                return Err(AppError::Forbidden);
            }
            crate::db::transport_proxy_management::lock_oauth_transport_group(&mut tx).await?;
            self.validate_oauth_transport_group_tx(&mut tx, snapshot, key_material)
                .await?;
        }
        let select = match self.backend {
            DatabaseBackend::PostgreSql => {
                "SELECT a.id, a.tenant_id, t.external_id AS tenant_external_id, a.name, a.notes, a.driver, a.auth_kind, a.config_json, a.status, a.credential_generation, a.oauth_session_id, a.oauth_driver, a.oauth_refresh_url, a.created_at, a.updated_at, c.expires_at, c.credential_ciphertext, c.revoked_at, (SELECT COUNT(DISTINCT candidate.model_route_id) FROM model_route_eligible_upstream_accounts candidate JOIN model_routes counted_route ON counted_route.tenant_id = candidate.tenant_id AND counted_route.id = candidate.model_route_id AND counted_route.archived_at IS NULL WHERE candidate.tenant_id = a.tenant_id AND candidate.upstream_account_id = a.id) AS route_count FROM upstream_accounts a JOIN tenants t ON t.id = a.tenant_id LEFT JOIN upstream_credentials c ON c.upstream_account_id = a.id AND c.generation = a.credential_generation WHERE a.id = $1 AND t.external_id = $2 FOR UPDATE OF a"
            }
            DatabaseBackend::Sqlite => {
                "SELECT a.id, a.tenant_id, t.external_id AS tenant_external_id, a.name, a.notes, a.driver, a.auth_kind, a.config_json, a.status, a.credential_generation, a.oauth_session_id, a.oauth_driver, a.oauth_refresh_url, a.created_at, a.updated_at, c.expires_at, c.credential_ciphertext, c.revoked_at, (SELECT COUNT(DISTINCT candidate.model_route_id) FROM model_route_eligible_upstream_accounts candidate JOIN model_routes counted_route ON counted_route.tenant_id = candidate.tenant_id AND counted_route.id = candidate.model_route_id AND counted_route.archived_at IS NULL WHERE candidate.tenant_id = a.tenant_id AND candidate.upstream_account_id = a.id) AS route_count FROM upstream_accounts a JOIN tenants t ON t.id = a.tenant_id LEFT JOIN upstream_credentials c ON c.upstream_account_id = a.id AND c.generation = a.credential_generation WHERE a.id = $1 AND t.external_id = $2"
            }
        };
        let row = sqlx::query(select)
            .bind(account_id.to_string())
            .bind(&input.tenant_external_id)
            .fetch_optional(&mut *tx)
            .await?
            .ok_or(AppError::Forbidden)?;
        let current_session = row.try_get::<Option<String>, _>("oauth_session_id")?;
        if let Some(encoded) = &provider_config_json {
            let current: Value = serde_json::from_str(&row.try_get::<String, _>("config_json")?)
                .map_err(|_| {
                    AppError::internal("oauth_reauthorize_upstream_account_with_transport_1")
                })?;
            let mut replacement: Value = serde_json::from_str(encoded).map_err(|_| {
                AppError::internal("oauth_reauthorize_upstream_account_with_transport_2")
            })?;
            let stamp_key = super::super::transport_proxy_management::CONFIG_KEY;
            if let Some(stamp) = current.get(stamp_key) {
                replacement
                    .as_object_mut()
                    .ok_or(AppError::internal(
                        "oauth_reauthorize_upstream_account_with_transport_1",
                    ))?
                    .insert(stamp_key.into(), stamp.clone());
            } else if replacement.get(stamp_key).is_some() {
                return Err(AppError::BadRequest(
                    "transport proxy binding is managed separately".into(),
                ));
            }
            provider_config_json = Some(replacement.to_string());
        }
        let completed_session = input.oauth_session_id.to_string();
        if current_session.as_deref() == Some(completed_session.as_str()) {
            let ciphertext = row.try_get::<Option<String>, _>("credential_ciphertext")?;
            let mut view = upstream_account_view(row)?;
            if let Some(ciphertext) = ciphertext {
                let credential = open_credential(&ciphertext, key_material)?;
                view.attach_proxy_metadata(&credential, key_material)?;
            } else {
                view.can_update_transport_proxy = false;
            }
            tx.commit().await?;
            return Ok(view);
        }
        let current_driver: String = row.try_get("driver")?;
        let current_auth_kind: String = row.try_get("auth_kind")?;
        let current_oauth_driver = row.try_get::<Option<String>, _>("oauth_driver")?;
        let adopting = current_oauth_driver.as_deref() != Some(input.oauth_driver.as_str());
        if current_driver != input.driver
            || (adopting
                && (input.oauth_driver != crate::oauth::authorization_code::FLOW
                    || current_oauth_driver.is_none()))
            || !upstream_can_reauthorize(
                &current_driver,
                &current_auth_kind,
                current_session.as_deref(),
                Some(&input.oauth_driver),
            )
        {
            return Err(AppError::BadRequest(
                "upstream account does not support interactive reauthorization".into(),
            ));
        }
        let current_status = row.try_get::<String, _>("status")?;
        if !matches!(current_status.as_str(), "active" | "disabled") {
            return Err(AppError::Forbidden);
        }
        if row.try_get::<i64, _>("updated_at")? != input.expected_updated_at
            || row.try_get::<i64, _>("credential_generation")?
                != input.expected_credential_generation
        {
            return Err(AppError::Conflict(
                "reload the upstream provider before authorizing it again".into(),
            ));
        }
        let current_credential = open_credential(
            &row.try_get::<String, _>("credential_ciphertext")?,
            key_material,
        )?;
        let current_credential = if adopting {
            let (lifecycle, url) = oauth_refresh_lifecycle_from_row(&row)?;
            crate::oauth::authorization_code::adopt_for_reauthorization(
                &current_credential,
                &input.credential,
                &current_driver,
                &lifecycle,
                &url,
            )?
        } else {
            current_credential
        };
        // Generic reauthorization changes credentials, not the operator's
        // enable/disable decision. Existing native disconnect recovery is kept.
        let installed_status = if input.oauth_driver != crate::oauth::authorization_code::FLOW
            && row.try_get::<Option<i64>, _>("revoked_at")?.is_some()
        {
            "active"
        } else {
            current_status.as_str()
        };
        if input.oauth_driver == crate::oauth::authorization_code::FLOW
            && !crate::oauth::authorization_code::same_reauthorization_identity(
                &current_credential,
                &input.credential,
            )
        {
            return Err(AppError::Conflict(
                "OAuth reauthorization must retain the proven original account identity".into(),
            ));
        }
        let credential = if current_driver == crate::oauth::codex_device::PROVIDER_DRIVER {
            crate::oauth::refresh_recipe::preserve_codex_reauthorization_binding(
                account_id,
                &current_credential,
                input.credential,
                input.oauth_driver == crate::oauth::codex_device::OAUTH_DRIVER
                    && input.oauth_refresh_url.as_deref()
                        == Some(crate::oauth::codex_device::TOKEN_ENDPOINT),
            )?
        } else if current_driver == crate::oauth::managed::kimi::PROVIDER_DRIVER {
            crate::oauth::refresh_recipe::preserve_kimi_refresh_binding(
                account_id,
                &current_credential,
                input.credential,
                input.oauth_driver == crate::oauth::kimi_device::OAUTH_DRIVER
                    && input.oauth_refresh_url.as_deref()
                        == Some(crate::oauth::managed::kimi::TOKEN_ENDPOINT),
            )?
        } else {
            input.credential
        };
        let credential = credential.preserve_proxy_from(&current_credential);
        if current_driver == crate::oauth::codex_device::PROVIDER_DRIVER
            && let Some((proxy_url, proxy_scope)) = credential.proxy()
        {
            if proxy_scope != crate::network::OutboundScope::Private {
                return Err(AppError::BadRequest(
                    "OpenAI Codex proxy endpoint is outside the approved private network".into(),
                ));
            }
            crate::provider::validate_codex_proxy_url(proxy_url)?;
        }
        credential.validate(now)?;
        let ciphertext = seal_credential(&credential, key_material)?;
        let current_generation: i64 = row.try_get("credential_generation")?;
        if input.oauth_driver == crate::oauth::authorization_code::FLOW {
            let lease_sql = match self.backend {
                DatabaseBackend::PostgreSql => {
                    "SELECT account_id FROM upstream_oauth_refresh_leases WHERE account_id = $1 AND credential_generation = $2 AND lease_expires_at > $3 FOR UPDATE"
                }
                DatabaseBackend::Sqlite => {
                    "SELECT account_id FROM upstream_oauth_refresh_leases WHERE account_id = $1 AND credential_generation = $2 AND lease_expires_at > $3"
                }
            };
            if sqlx::query(lease_sql)
                .bind(account_id.to_string())
                .bind(current_generation)
                .bind(now)
                .fetch_optional(&mut *tx)
                .await?
                .is_some()
            {
                return Err(AppError::Conflict("OAuth refresh is still in progress; retry the staged authorization after it completes".into()));
            }
        }
        let generation = current_generation
            .checked_add(1)
            .ok_or(AppError::internal("oauth_site_2"))?;
        let updated_at = now.max(input.expected_updated_at.saturating_add(1));
        sqlx::query(
            "UPDATE upstream_credentials SET revoked_at = $1 WHERE upstream_account_id = $2 AND revoked_at IS NULL",
        )
        .bind(now)
        .bind(account_id.to_string())
        .execute(&mut *tx)
        .await?;
        sqlx::query(
            "INSERT INTO upstream_credentials (id, upstream_account_id, generation, credential_ciphertext, expires_at, created_at) VALUES ($1, $2, $3, $4, $5, $6)",
        )
        .bind(Uuid::now_v7().to_string())
        .bind(account_id.to_string())
        .bind(generation)
        .bind(ciphertext)
        .bind(credential.expires_at())
        .bind(now)
        .execute(&mut *tx)
        .await?;
        let changed = sqlx::query(
            "UPDATE upstream_accounts SET auth_kind = 'oauth', credential_generation = $1, oauth_session_id = $2, oauth_driver = $3, oauth_refresh_url = $4, config_json = COALESCE($5, config_json), status = $6, updated_at = $7 WHERE id = $8 AND updated_at = $9 AND credential_generation = $10",
        )
        .bind(generation)
        .bind(input.oauth_session_id.to_string())
        .bind(&input.oauth_driver)
        .bind(&input.oauth_refresh_url)
        .bind(provider_config_json)
        .bind(installed_status)
        .bind(updated_at)
        .bind(account_id.to_string())
        .bind(input.expected_updated_at)
        .bind(input.expected_credential_generation)
        .execute(&mut *tx)
        .await?;
        if changed.rows_affected() != 1 {
            return Err(AppError::Conflict(
                "upstream provider changed while authorization was completing".into(),
            ));
        }
        tx.commit().await?;
        let (mut view, installed) = self
            .upstream_account_with_credential(account_id, key_material)
            .await?;
        view.attach_proxy_metadata(&installed, key_material)?;
        Ok(view)
    }

    pub async fn rotate_upstream_credential(
        &self,
        account_id: Uuid,
        credential: UpstreamCredential,
        idempotency_key: &str,
        key_material: &[u8],
    ) -> Result<UpstreamAccountView, AppError> {
        let (account, _) = self
            .rotate_upstream_credential_with_outcome(
                account_id,
                credential,
                idempotency_key,
                None,
                key_material,
            )
            .await?;
        Ok(account)
    }

    /// Rotates an upstream credential and reports whether this invocation
    /// installed a new credential generation. An exact idempotency replay
    /// returns the stored account view with `changed` set to false.
    pub async fn rotate_upstream_credential_with_outcome(
        &self,
        account_id: Uuid,
        credential: UpstreamCredential,
        idempotency_key: &str,
        expected_generation: Option<i64>,
        key_material: &[u8],
    ) -> Result<(UpstreamAccountView, bool), AppError> {
        validate_idempotency_key(idempotency_key, "Idempotency-Key")?;
        let idempotency_key = idempotency_key.trim();
        let now = unix_millis();
        let request_hash = upstream_credential_rotation_request_hash(account_id, &credential)?;
        let expires_at = now.saturating_add(CREDENTIAL_ROTATION_REPLAY_TTL_MILLIS);
        let mut tx = self.pool.begin().await?;
        if let Some(replay) = claim_credential_rotation(
            &mut tx,
            UPSTREAM_CREDENTIAL_ROTATION_RESOURCE,
            account_id,
            idempotency_key,
            &request_hash,
            now,
            expires_at,
        )
        .await?
        {
            let view = open_rotation_replay(replay, now)?;
            tx.commit().await?;
            return Ok((view, false));
        }
        let view = self
            .rotate_upstream_credential_claimed(
                &mut tx,
                account_id,
                credential,
                idempotency_key,
                UPSTREAM_CREDENTIAL_ROTATION_RESOURCE,
                &request_hash,
                expires_at,
                expected_generation,
                None,
                key_material,
            )
            .await?;
        tx.commit().await?;
        Ok((view, true))
    }
    /// Claim an OAuth refresh before contacting the authorization server. A
    /// retry with the same key returns the stored result, while a concurrent
    /// retry observes the in-progress tombstone and cannot refresh twice.
    pub async fn begin_upstream_oauth_refresh(
        &self,
        account_id: Uuid,
        idempotency_key: &str,
        key_material: &[u8],
    ) -> Result<Option<UpstreamAccountView>, AppError> {
        match self
            .claim_upstream_oauth_refresh(account_id, idempotency_key, key_material)
            .await?
        {
            ClaimUpstreamOAuthRefreshResult::Replay(view) => Ok(Some(*view)),
            ClaimUpstreamOAuthRefreshResult::Claimed(_) => Ok(None),
        }
    }

    /// Claim an OAuth refresh and return lifecycle metadata from the same
    /// locked credential generation as the lease.
    pub async fn claim_upstream_oauth_refresh(
        &self,
        account_id: Uuid,
        idempotency_key: &str,
        key_material: &[u8],
    ) -> Result<ClaimUpstreamOAuthRefreshResult, AppError> {
        self.claim_upstream_oauth_refresh_for_generation(
            account_id,
            idempotency_key,
            None,
            key_material,
        )
        .await
    }

    /// Worker selection is a snapshot. Do not dispatch against authorization
    /// installed after that snapshot by a manual refresh or reauthorization.
    pub(crate) async fn claim_upstream_oauth_refresh_for_generation(
        &self,
        account_id: Uuid,
        idempotency_key: &str,
        expected_generation: Option<i64>,
        key_material: &[u8],
    ) -> Result<ClaimUpstreamOAuthRefreshResult, AppError> {
        self.claim_upstream_oauth_refresh_for_actor(
            account_id,
            idempotency_key,
            expected_generation,
            key_material,
            None,
        )
        .await
    }

    pub(crate) async fn claim_upstream_oauth_refresh_for_actor(
        &self,
        account_id: Uuid,
        idempotency_key: &str,
        expected_generation: Option<i64>,
        key_material: &[u8],
        human_grant: Option<Uuid>,
    ) -> Result<ClaimUpstreamOAuthRefreshResult, AppError> {
        validate_idempotency_key(idempotency_key, "Idempotency-Key")?;
        let idempotency_key = idempotency_key.trim();
        let now = unix_millis();
        let request_hash =
            credential_rotation_request_hash(UPSTREAM_OAUTH_REFRESH_RESOURCE, account_id);
        let expires_at = now.saturating_add(CREDENTIAL_ROTATION_REPLAY_TTL_MILLIS);
        let mut tx = self
            .begin_upstream_oauth_write_transaction(account_id, OAuthRefreshWritePhase::Claim)
            .await?;
        if let Some(grant_id) = human_grant {
            // Serialize refresh admission against grant revocation. Once
            // admitted, an in-flight exchange still follows its durable fence.
            let query = match self.backend {
                DatabaseBackend::PostgreSql => {
                    "SELECT g.scopes_json FROM operator_human_grants g WHERE g.grant_id = $1 AND (g.tenant_external_id IS NULL OR EXISTS (SELECT 1 FROM upstream_accounts a JOIN tenants t ON t.id = a.tenant_id WHERE a.id = $2 AND t.external_id = g.tenant_external_id AND t.status = 'active')) FOR SHARE OF g"
                }
                DatabaseBackend::Sqlite => {
                    "SELECT g.scopes_json FROM operator_human_grants g WHERE g.grant_id = $1 AND (g.tenant_external_id IS NULL OR EXISTS (SELECT 1 FROM upstream_accounts a JOIN tenants t ON t.id = a.tenant_id WHERE a.id = $2 AND t.external_id = g.tenant_external_id AND t.status = 'active'))"
                }
            };
            let payload: String = sqlx::query_scalar(query)
                .bind(grant_id.to_string())
                .bind(account_id.to_string())
                .fetch_optional(&mut *tx)
                .await?
                .ok_or(AppError::Forbidden)?;
            let scopes: Vec<String> =
                serde_json::from_str(&payload).map_err(|_| AppError::Forbidden)?;
            crate::db::credentials::validate_service_scopes(&scopes)
                .map_err(|_| AppError::Forbidden)?;
            if !scopes.iter().any(|scope| scope == "oauth:write") {
                return Err(AppError::Forbidden);
            }
        }
        let replay = claim_credential_rotation(
            &mut tx,
            UPSTREAM_OAUTH_REFRESH_RESOURCE,
            account_id,
            idempotency_key,
            &request_hash,
            now,
            expires_at,
        )
        .await?;
        if expected_generation.is_some() {
            // Preserve idempotency → account lock order before replay recovery: a late signal must not
            // revive a disabled account through a saved refresh response.
            let select = match self.backend {
                DatabaseBackend::PostgreSql => {
                    "SELECT status FROM upstream_accounts WHERE id=$1 FOR UPDATE"
                }
                DatabaseBackend::Sqlite => "SELECT status FROM upstream_accounts WHERE id=$1",
            };
            let account = sqlx::query(select)
                .bind(account_id.to_string())
                .fetch_optional(&mut *tx)
                .await?
                .ok_or(AppError::NotFound)?;
            if account.try_get::<String, _>("status")? != "active" {
                return Err(AppError::Conflict(
                    "OAuth account was disabled before automatic refresh".into(),
                ));
            }
        }
        if let Some(replay) = replay {
            if replay.response_ciphertext.is_some() {
                let view: UpstreamAccountView = open_rotation_replay(replay, now)?;
                // The durable response records the resulting generation, including
                // legacy/worker receipts whose request hash has no generation field.
                if expected_generation.is_some_and(|expected| {
                    expected.checked_add(1) != Some(view.credential_generation)
                }) {
                    return Err(AppError::Conflict(
                        "Idempotency-Key belongs to a different OAuth credential generation".into(),
                    ));
                }
                tx.commit().await?;
                return Ok(ClaimUpstreamOAuthRefreshResult::Replay(Box::new(view)));
            }
            let pending = sqlx::query(
                "SELECT credential_generation, pending_credential_ciphertext, request_started_at FROM upstream_oauth_refresh_leases WHERE account_id = $1 AND idempotency_key = $2",
            )
            .bind(account_id.to_string())
            .bind(idempotency_key)
            .fetch_optional(&mut *tx)
            .await?;
            let Some(pending) = pending else {
                return Err(AppError::Conflict(
                    "OAuth refresh is already in progress for this Idempotency-Key".into(),
                ));
            };
            let pending_generation: i64 = pending.try_get("credential_generation")?;
            if expected_generation.is_some_and(|expected| expected != pending_generation) {
                return Err(AppError::Conflict(
                    "Idempotency-Key belongs to a different OAuth credential generation".into(),
                ));
            }
            let pending_ciphertext: Option<String> =
                pending.try_get("pending_credential_ciphertext")?;
            let Some(pending_ciphertext) = pending_ciphertext else {
                if pending
                    .try_get::<Option<i64>, _>("request_started_at")?
                    .is_some()
                {
                    return Err(oauth_refresh_outcome_unknown());
                }
                return Err(AppError::Conflict(
                    "OAuth refresh is already in progress for this Idempotency-Key".into(),
                ));
            };
            let credential = open_credential(&pending_ciphertext, key_material)?;
            let expected_generation: i64 = pending.try_get("credential_generation")?;
            let view = self
                .rotate_upstream_credential_claimed(
                    &mut tx,
                    account_id,
                    credential,
                    idempotency_key,
                    UPSTREAM_OAUTH_REFRESH_RESOURCE,
                    &request_hash,
                    replay.expires_at,
                    Some(expected_generation),
                    Some(&pending_ciphertext),
                    key_material,
                )
                .await?;
            sqlx::query(
                "DELETE FROM upstream_oauth_refresh_leases WHERE account_id = $1 AND idempotency_key = $2 AND credential_generation = $3",
            )
            .bind(account_id.to_string())
            .bind(idempotency_key)
            .bind(expected_generation)
            .execute(&mut *tx)
            .await?;
            tx.commit().await?;
            return Ok(ClaimUpstreamOAuthRefreshResult::Replay(Box::new(view)));
        }
        let select = match self.backend {
            DatabaseBackend::PostgreSql => {
                "SELECT auth_kind, status, credential_generation, oauth_session_id, oauth_driver, oauth_refresh_url, config_json FROM upstream_accounts WHERE id = $1 FOR UPDATE"
            }
            DatabaseBackend::Sqlite => {
                "SELECT auth_kind, status, credential_generation, oauth_session_id, oauth_driver, oauth_refresh_url, config_json FROM upstream_accounts WHERE id = $1"
            }
        };
        let account = sqlx::query(select)
            .bind(account_id.to_string())
            .fetch_optional(&mut *tx)
            .await?
            .ok_or(AppError::NotFound)?;
        if account.try_get::<String, _>("auth_kind")? != "oauth"
            || !matches!(
                account.try_get::<String, _>("status")?.as_str(),
                "active" | "disabled"
            )
            || account
                .try_get::<Option<String>, _>("oauth_session_id")?
                .is_none()
        {
            return Err(AppError::BadRequest(
                "upstream account has no managed OAuth lifecycle".into(),
            ));
        }
        let generation: i64 = account.try_get("credential_generation")?;
        if expected_generation.is_some_and(|expected| expected != generation) {
            return Err(AppError::Conflict(
                "OAuth credential changed after automatic refresh was scheduled".into(),
            ));
        }
        let (driver, refresh_url) = oauth_refresh_lifecycle_from_row(&account)?;
        let lease_expires_at = now.saturating_add(UPSTREAM_OAUTH_REFRESH_LEASE_MILLIS);
        let leased = sqlx::query(
            "INSERT INTO upstream_oauth_refresh_leases (account_id, credential_generation, idempotency_key, lease_expires_at, created_at) VALUES ($1, $2, $3, $4, $5) ON CONFLICT(account_id) DO UPDATE SET credential_generation = excluded.credential_generation, idempotency_key = excluded.idempotency_key, pending_credential_ciphertext = NULL, pending_expires_at = NULL, request_started_at = NULL, lease_expires_at = excluded.lease_expires_at, created_at = excluded.created_at WHERE (upstream_oauth_refresh_leases.pending_credential_ciphertext IS NULL AND upstream_oauth_refresh_leases.request_started_at IS NULL AND upstream_oauth_refresh_leases.lease_expires_at <= $5) OR upstream_oauth_refresh_leases.credential_generation <> excluded.credential_generation",
        )
        .bind(account_id.to_string())
        .bind(generation)
        .bind(idempotency_key)
        .bind(lease_expires_at)
        .bind(now)
        .execute(&mut *tx)
        .await?;
        if leased.rows_affected() != 1 {
            let current_lease = sqlx::query(
                "SELECT request_started_at, pending_credential_ciphertext FROM upstream_oauth_refresh_leases WHERE account_id = $1 AND credential_generation = $2",
            )
            .bind(account_id.to_string())
            .bind(generation)
            .fetch_optional(&mut *tx)
            .await?;
            if let Some(current_lease) = current_lease {
                let request_started_at: Option<i64> =
                    current_lease.try_get("request_started_at")?;
                let pending_ciphertext: Option<String> =
                    current_lease.try_get("pending_credential_ciphertext")?;
                if request_started_at.is_some() && pending_ciphertext.is_none() {
                    return Err(oauth_refresh_outcome_unknown());
                }
            }
            return Err(AppError::Conflict(
                "OAuth refresh is already in progress for this credential generation".into(),
            ));
        }
        tx.commit().await?;
        Ok(ClaimUpstreamOAuthRefreshResult::Claimed(
            ClaimedUpstreamOAuthRefresh {
                credential_generation: generation,
                attempt_created_at: now,
                driver,
                refresh_url,
            },
        ))
    }
    /// Persist the one-way boundary immediately before a refresh-token request
    /// is dispatched. Once set, neither abort nor lease expiry may make the
    /// current credential generation eligible for another remote refresh.
    pub async fn mark_upstream_oauth_refresh_request_started(
        &self,
        account_id: Uuid,
        idempotency_key: &str,
    ) -> Result<(), AppError> {
        validate_idempotency_key(idempotency_key, "Idempotency-Key")?;
        let idempotency_key = idempotency_key.trim();
        let now = unix_millis();
        let mut tx = self
            .begin_upstream_oauth_write_transaction(
                account_id,
                OAuthRefreshWritePhase::RequestStart,
            )
            .await?;
        let account_select = match self.backend {
            DatabaseBackend::PostgreSql => {
                "SELECT credential_generation FROM upstream_accounts WHERE id = $1 FOR UPDATE"
            }
            DatabaseBackend::Sqlite => {
                "SELECT credential_generation FROM upstream_accounts WHERE id = $1"
            }
        };
        let credential_generation: i64 = sqlx::query_scalar(account_select)
            .bind(account_id.to_string())
            .fetch_optional(&mut *tx)
            .await?
            .ok_or(AppError::NotFound)?;
        let started = sqlx::query(
            "UPDATE upstream_oauth_refresh_leases SET request_started_at = $1 WHERE account_id = $2 AND idempotency_key = $3 AND request_started_at IS NULL AND pending_credential_ciphertext IS NULL AND credential_generation = $4",
        )
        .bind(now)
        .bind(account_id.to_string())
        .bind(idempotency_key)
        .bind(credential_generation)
        .execute(&mut *tx)
        .await?;
        if started.rows_affected() != 1 {
            return Err(AppError::Conflict(
                "OAuth refresh claim is missing, stale, or already dispatched".into(),
            ));
        }
        tx.commit().await?;
        Ok(())
    }
    pub(crate) async fn mark_upstream_oauth_refresh_request_not_sent(
        &self,
        account_id: Uuid,
        idempotency_key: &str,
        expected_generation: i64,
    ) -> Result<(), AppError> {
        validate_idempotency_key(idempotency_key, "Idempotency-Key")?;
        let mut tx = self
            .begin_upstream_oauth_write_transaction(account_id, OAuthRefreshWritePhase::Abort)
            .await?;
        let select = match self.backend {
            DatabaseBackend::PostgreSql => {
                "SELECT credential_generation FROM upstream_accounts WHERE id = $1 FOR UPDATE"
            }
            DatabaseBackend::Sqlite => {
                "SELECT credential_generation FROM upstream_accounts WHERE id = $1"
            }
        };
        let generation: i64 = sqlx::query_scalar(select)
            .bind(account_id.to_string())
            .fetch_optional(&mut *tx)
            .await?
            .ok_or(AppError::NotFound)?;
        if generation != expected_generation {
            return Err(AppError::Conflict(
                "OAuth refresh unsent claim was superseded by a new credential generation".into(),
            ));
        }
        let changed = sqlx::query(
            "UPDATE upstream_oauth_refresh_leases SET request_started_at = NULL WHERE account_id = $1 AND idempotency_key = $2 AND credential_generation = $3 AND request_started_at IS NOT NULL AND pending_credential_ciphertext IS NULL",
        )
        .bind(account_id.to_string())
        .bind(idempotency_key.trim())
        .bind(generation)
        .execute(&mut *tx)
        .await?;
        if changed.rows_affected() != 1 {
            return Err(AppError::Conflict(
                "OAuth refresh unsent claim is missing, superseded, or already has a result".into(),
            ));
        }
        tx.commit().await?;
        Ok(())
    }

    pub async fn finish_upstream_oauth_refresh(
        &self,
        account_id: Uuid,
        credential: UpstreamCredential,
        idempotency_key: &str,
        key_material: &[u8],
    ) -> Result<UpstreamAccountView, AppError> {
        self.finish_upstream_oauth_refresh_with_retry_delays(
            account_id,
            credential,
            idempotency_key,
            key_material,
            &[
                std::time::Duration::from_millis(100),
                std::time::Duration::from_millis(500),
                std::time::Duration::from_secs(1),
                std::time::Duration::from_secs(2),
                std::time::Duration::from_secs(4),
                std::time::Duration::from_secs(8),
            ],
        )
        .await
    }

    async fn finish_upstream_oauth_refresh_with_retry_delays(
        &self,
        account_id: Uuid,
        credential: UpstreamCredential,
        idempotency_key: &str,
        key_material: &[u8],
        retry_delays: &[std::time::Duration],
    ) -> Result<UpstreamAccountView, AppError> {
        validate_idempotency_key(idempotency_key, "Idempotency-Key")?;
        let idempotency_key = idempotency_key.trim();
        // Seal once: bounded finalize retries reuse identical ciphertext and
        // never contact the authorization server again.
        let pending_ciphertext = seal_credential(&credential, key_material)?;
        for attempt in 0..=retry_delays.len() {
            let result = self
                .finish_upstream_oauth_refresh_attempt(
                    account_id,
                    credential.clone(),
                    &pending_ciphertext,
                    idempotency_key,
                    key_material,
                )
                .await;
            match result {
                Ok(view) => return Ok(view),
                Err(error)
                    if attempt < retry_delays.len()
                        && retryable_oauth_local_persistence_failure(&error) =>
                {
                    if retry_delays[attempt].is_zero() {
                        tokio::task::yield_now().await;
                    } else {
                        tokio::time::sleep(retry_delays[attempt]).await;
                    }
                }
                Err(error) => return Err(error),
            }
        }
        unreachable!("bounded OAuth finalize loop always returns")
    }
    async fn finish_upstream_oauth_refresh_attempt(
        &self,
        account_id: Uuid,
        credential: UpstreamCredential,
        pending_ciphertext: &str,
        idempotency_key: &str,
        key_material: &[u8],
    ) -> Result<UpstreamAccountView, AppError> {
        let request_hash =
            credential_rotation_request_hash(UPSTREAM_OAUTH_REFRESH_RESOURCE, account_id);
        if let Some(view) = self
            .stage_upstream_oauth_refresh_pending(
                account_id,
                &credential,
                pending_ciphertext,
                idempotency_key,
                &request_hash,
                key_material,
            )
            .await?
        {
            return Ok(view);
        }
        let mut tx = self
            .begin_upstream_oauth_write_transaction(account_id, OAuthRefreshWritePhase::Finalize)
            .await?;
        let replay_row = sqlx::query(
            "SELECT resource_kind, resource_id, request_hash, response_ciphertext, expires_at FROM credential_rotation_replays WHERE idempotency_key = $1",
        )
        .bind(idempotency_key)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or_else(|| AppError::BadRequest("OAuth refresh claim is missing; retry authorization with a new Idempotency-Key".into()))?;
        if replay_row.try_get::<String, _>("resource_kind")? != UPSTREAM_OAUTH_REFRESH_RESOURCE
            || replay_row.try_get::<String, _>("resource_id")? != account_id.to_string()
            || replay_row.try_get::<String, _>("request_hash")? != request_hash
        {
            return Err(AppError::BadRequest(
                "Idempotency-Key was already used for a different credential rotation".into(),
            ));
        }
        let expires_at: i64 = replay_row.try_get("expires_at")?;
        let response_ciphertext: Option<String> = replay_row.try_get("response_ciphertext")?;
        if response_ciphertext.is_some() {
            let view = open_rotation_replay(
                RotationReplay {
                    response_ciphertext,
                    expires_at,
                },
                unix_millis(),
            )?;
            tx.commit().await?;
            return Ok(view);
        }
        let lease = sqlx::query(
            "SELECT credential_generation, pending_credential_ciphertext FROM upstream_oauth_refresh_leases WHERE account_id = $1 AND idempotency_key = $2",
        )
        .bind(account_id.to_string())
        .bind(idempotency_key)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or_else(|| AppError::Conflict("OAuth refresh lease is missing or was superseded".into()))?;
        if lease
            .try_get::<Option<String>, _>("pending_credential_ciphertext")?
            .as_deref()
            != Some(pending_ciphertext)
        {
            return Err(AppError::Conflict(
                "OAuth refresh pending result does not match its lease".into(),
            ));
        }
        let expected_generation: i64 = lease.try_get("credential_generation")?;
        let view = self
            .rotate_upstream_credential_claimed(
                &mut tx,
                account_id,
                credential,
                idempotency_key,
                UPSTREAM_OAUTH_REFRESH_RESOURCE,
                &request_hash,
                expires_at,
                Some(expected_generation),
                Some(pending_ciphertext),
                key_material,
            )
            .await?;
        sqlx::query(
            "DELETE FROM upstream_oauth_refresh_leases WHERE account_id = $1 AND idempotency_key = $2 AND credential_generation = $3",
        )
        .bind(account_id.to_string())
        .bind(idempotency_key)
        .bind(expected_generation)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(view)
    }
    async fn stage_upstream_oauth_refresh_pending(
        &self,
        account_id: Uuid,
        credential: &UpstreamCredential,
        pending_ciphertext: &str,
        idempotency_key: &str,
        request_hash: &str,
        _key_material: &[u8],
    ) -> Result<Option<UpstreamAccountView>, AppError> {
        let mut tx = self
            .begin_upstream_oauth_write_transaction(account_id, OAuthRefreshWritePhase::Stage)
            .await?;
        let replay = sqlx::query(
            "SELECT resource_kind, resource_id, request_hash, response_ciphertext, expires_at FROM credential_rotation_replays WHERE idempotency_key = $1",
        )
        .bind(idempotency_key)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or_else(|| AppError::BadRequest("OAuth refresh claim is missing; retry authorization with a new Idempotency-Key".into()))?;
        if replay.try_get::<String, _>("resource_kind")? != UPSTREAM_OAUTH_REFRESH_RESOURCE
            || replay.try_get::<String, _>("resource_id")? != account_id.to_string()
            || replay.try_get::<String, _>("request_hash")? != request_hash
        {
            return Err(AppError::BadRequest(
                "Idempotency-Key was already used for a different credential rotation".into(),
            ));
        }
        let expires_at: i64 = replay.try_get("expires_at")?;
        let response_ciphertext: Option<String> = replay.try_get("response_ciphertext")?;
        if response_ciphertext.is_some() {
            let view = open_rotation_replay(
                RotationReplay {
                    response_ciphertext,
                    expires_at,
                },
                unix_millis(),
            )?;
            tx.commit().await?;
            return Ok(Some(view));
        }
        let staged = sqlx::query(
            "UPDATE upstream_oauth_refresh_leases SET pending_credential_ciphertext = $1, pending_expires_at = $2 WHERE account_id = $3 AND idempotency_key = $4 AND (pending_credential_ciphertext IS NULL OR pending_credential_ciphertext = $1)",
        )
        .bind(pending_ciphertext)
        .bind(credential.expires_at())
        .bind(account_id.to_string())
        .bind(idempotency_key)
        .execute(&mut *tx)
        .await?;
        if staged.rows_affected() != 1 {
            return Err(AppError::Conflict(
                "OAuth refresh lease is missing or contains a different pending result".into(),
            ));
        }
        tx.commit().await?;
        Ok(None)
    }
    pub async fn abort_upstream_oauth_refresh(
        &self,
        account_id: Uuid,
        idempotency_key: &str,
    ) -> Result<(), AppError> {
        let mut tx = self
            .begin_upstream_oauth_write_transaction(account_id, OAuthRefreshWritePhase::Abort)
            .await?;
        sqlx::query(
            "DELETE FROM upstream_oauth_refresh_leases WHERE account_id = $1 AND idempotency_key = $2 AND pending_credential_ciphertext IS NULL AND request_started_at IS NULL",
        )
        .bind(account_id.to_string())
        .bind(idempotency_key)
        .execute(&mut *tx)
        .await?;
        sqlx::query(
            "DELETE FROM credential_rotation_replays WHERE idempotency_key = $1 AND resource_kind = $2 AND resource_id = $3 AND response_ciphertext IS NULL AND NOT EXISTS (SELECT 1 FROM upstream_oauth_refresh_leases l WHERE l.account_id = $3 AND l.idempotency_key = $1)",
        )
        .bind(idempotency_key)
        .bind(UPSTREAM_OAUTH_REFRESH_RESOURCE)
        .bind(account_id.to_string())
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(())
    }

    pub async fn abort_expired_undispatched_upstream_oauth_refresh(
        &self,
        account_id: Uuid,
        idempotency_key: &str,
    ) -> Result<(), AppError> {
        let mut tx = self
            .begin_upstream_oauth_write_transaction(account_id, OAuthRefreshWritePhase::Abort)
            .await?;
        let now = unix_millis();
        sqlx::query(
            "DELETE FROM upstream_oauth_refresh_leases WHERE account_id = $1 AND idempotency_key = $2 AND lease_expires_at <= $3 AND pending_credential_ciphertext IS NULL AND request_started_at IS NULL",
        )
        .bind(account_id.to_string())
        .bind(idempotency_key)
        .bind(now)
        .execute(&mut *tx)
        .await?;
        sqlx::query(
            "DELETE FROM credential_rotation_replays WHERE idempotency_key = $1 AND resource_kind = $2 AND resource_id = $3 AND response_ciphertext IS NULL AND NOT EXISTS (SELECT 1 FROM upstream_oauth_refresh_leases l WHERE l.account_id = $3 AND l.idempotency_key = $1)",
        )
        .bind(idempotency_key)
        .bind(UPSTREAM_OAUTH_REFRESH_RESOURCE)
        .bind(account_id.to_string())
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(())
    }
    /// Returns core-owned OAuth lifecycle metadata. The config fallback is
    /// read-only compatibility for accounts created before schema v32.
    pub async fn upstream_oauth_lifecycle(
        &self,
        account_id: Uuid,
    ) -> Result<(String, String), AppError> {
        let row = sqlx::query(
            "SELECT driver, auth_kind, oauth_session_id, oauth_driver, oauth_refresh_url, config_json FROM upstream_accounts WHERE id = $1",
        )
        .bind(account_id.to_string())
        .fetch_optional(&self.pool)
        .await?
        .ok_or(AppError::NotFound)?;
        if row.try_get::<String, _>("auth_kind")? != "oauth"
            || row
                .try_get::<Option<String>, _>("oauth_session_id")?
                .is_none()
        {
            return Err(AppError::BadRequest(
                "upstream account has no managed OAuth lifecycle".into(),
            ));
        }
        oauth_refresh_lifecycle_from_row(&row)
    }
    /// The recovery endpoint can only finalize ciphertext already saved by
    /// the original attempt. It has no dispatch path and never exports its key.
    pub(crate) async fn recover_upstream_oauth_refresh(
        &self,
        account_id: Uuid,
        key_material: &[u8],
    ) -> Result<UpstreamAccountView, AppError> {
        let row = sqlx::query("SELECT l.idempotency_key, l.pending_credential_ciphertext FROM upstream_oauth_refresh_leases l JOIN upstream_accounts a ON a.id = l.account_id AND a.credential_generation = l.credential_generation WHERE l.account_id = $1 AND l.pending_credential_ciphertext IS NOT NULL")
            .bind(account_id.to_string()).fetch_optional(&self.pool).await?
            .ok_or_else(|| AppError::Conflict("No saved authorization result is available. Check the current authorization state before continuing.".into()))?;
        let key: String = row.try_get("idempotency_key")?;
        let pending: String = row.try_get("pending_credential_ciphertext")?;
        let credential = open_credential(&pending, key_material)?;
        self.finish_upstream_oauth_refresh_attempt(
            account_id,
            credential,
            &pending,
            &key,
            key_material,
        )
        .await
    }

    /// Recover a saved result (including manual/takeover attempts) with the
    /// original key. A fresh key cannot install another attempt's pending token.
    pub(crate) async fn upstream_oauth_refresh_recovery_key(
        &self,
        account_id: Uuid,
        generation: i64,
    ) -> Result<Option<String>, AppError> {
        Ok(sqlx::query_scalar(
            "SELECT idempotency_key FROM upstream_oauth_refresh_leases WHERE account_id = $1 AND credential_generation = $2 AND (pending_credential_ciphertext IS NOT NULL OR request_started_at IS NULL)",
        )
        .bind(account_id.to_string())
        .bind(generation)
        .fetch_optional(&self.pool)
        .await?)
    }

    pub async fn list_managed_oauth_refresh_candidates(
        &self,
        refresh_before: i64,
        limit: i64,
    ) -> Result<Vec<(Uuid, i64)>, AppError> {
        self.oauth_refresh_candidates_for_catalog(
            refresh_before,
            100,
            &mut OAuthScanCursor::default(),
            limit,
            &crate::provider::ProviderCatalog::builtins(),
        )
        .await
    }

    pub(crate) async fn oauth_refresh_candidates_for_catalog(
        &self,
        now: i64,
        refresh_at_percent: i64,
        after: &mut OAuthScanCursor,
        limit: i64,
        catalog: &crate::provider::ProviderCatalog,
    ) -> Result<Vec<(Uuid, i64)>, AppError> {
        // Filter before LIMIT so retired accounts cannot starve active providers.
        let drivers = catalog.oauth_refresh_driver_ids().collect::<Vec<_>>();
        if drivers.is_empty() {
            return Ok(Vec::new());
        }
        let ids = (1..=drivers.len())
            .map(|i| format!("${i}"))
            .collect::<Vec<_>>()
            .join(",");
        let current = drivers.len() + 1;
        let percent = current + 1;
        let priority = percent + 1;
        let expiry = priority + 1;
        let account = expiry + 1;
        let count = account + 1;
        // Compare elapsed milliseconds to ceil(lifetime * percent / 100).
        // Split before multiplying so even i64::MAX expiry fits in BIGINT.
        // A scan after downtime still matches every elapsed threshold.
        let sql = format!(
            "WITH due AS (
             SELECT a.id, a.credential_generation,
                    CAST(CASE WHEN l.pending_credential_ciphertext IS NOT NULL THEN 0
                         WHEN r.upstream_account_id IS NOT NULL THEN 1 ELSE 2 END AS BIGINT) AS priority,
                    COALESCE(c.expires_at, 0) AS expiry
             FROM upstream_accounts a
             JOIN upstream_credentials c ON c.upstream_account_id = a.id
                AND c.generation = a.credential_generation AND c.revoked_at IS NULL
             LEFT JOIN upstream_oauth_rejected_generations r ON r.upstream_account_id = a.id
                AND r.credential_generation = a.credential_generation
             LEFT JOIN upstream_oauth_refresh_leases l ON l.account_id = a.id
                AND l.credential_generation = a.credential_generation
             WHERE a.status = 'active' AND a.auth_kind = 'oauth'
               AND a.oauth_session_id IS NOT NULL AND a.oauth_refresh_url IS NOT NULL
               AND a.driver IN ({ids})
               AND (l.pending_credential_ciphertext IS NOT NULL
                    OR c.expires_at <= ${current}
                    OR (${current} - c.created_at >=
                        ((c.expires_at - c.created_at) / 100) * ${percent}
                        + (((c.expires_at - c.created_at) % 100) * ${percent} + 99) / 100)
                    OR r.upstream_account_id IS NOT NULL)
               AND (l.request_started_at IS NULL OR l.pending_credential_ciphertext IS NOT NULL)
             )
             SELECT id, credential_generation, priority, expiry FROM due
             ORDER BY CASE WHEN (priority, expiry, id) > (${priority}, ${expiry}, ${account})
                           THEN 0 ELSE 1 END,
                      priority, expiry, id LIMIT ${count}",
        );
        let mut query = sqlx::query(sqlx::AssertSqlSafe(sql));
        for driver in drivers {
            query = query.bind(driver);
        }
        let rows = query
            .bind(now)
            .bind(refresh_at_percent)
            .bind(after.priority)
            .bind(after.expiry)
            .bind(after.account.to_string())
            .bind(limit)
            .fetch_all(&self.pool)
            .await?;
        // Only rotate full pages. A failed claim, including a failure before
        // a lease exists, must not occupy the first page indefinitely.
        *after = match rows.last() {
            Some(row) if rows.len() as i64 == limit => OAuthScanCursor {
                priority: row.try_get("priority")?,
                expiry: row.try_get("expiry")?,
                account: parse_uuid(row.try_get("id")?)?,
            },
            _ => OAuthScanCursor::default(),
        };
        rows.into_iter()
            .map(|row| {
                Ok((
                    parse_uuid(row.try_get("id")?)?,
                    row.try_get("credential_generation")?,
                ))
            })
            .collect()
    }

    pub(crate) async fn observe_rejected_oauth_generation(
        &self,
        account_id: Uuid,
        generation: i64,
    ) -> Result<(), AppError> {
        sqlx::query("INSERT INTO upstream_oauth_rejected_generations (upstream_account_id, credential_generation, observed_at) SELECT a.id, a.credential_generation, $3 FROM upstream_accounts a JOIN upstream_credentials c ON c.upstream_account_id=a.id AND c.generation=a.credential_generation WHERE a.id=$1 AND a.credential_generation=$2 AND a.status='active' AND a.auth_kind='oauth' AND a.oauth_session_id IS NOT NULL AND a.oauth_refresh_url IS NOT NULL AND c.revoked_at IS NULL ON CONFLICT (upstream_account_id) DO UPDATE SET credential_generation=excluded.credential_generation, observed_at=excluded.observed_at, verification_started_at=NULL, verification_finished_at=NULL, verification_error_code=NULL WHERE upstream_oauth_rejected_generations.credential_generation < excluded.credential_generation")
            .bind(account_id.to_string()).bind(generation).bind(unix_millis())
            .execute(&self.pool).await?;
        Ok(())
    }

    /// The durable evidence is also the verification outbox. Selection runs in
    /// its own worker role and never delays another account's OAuth exchange.
    pub(crate) async fn list_rejected_oauth_verifications(
        &self,
        now: i64,
        limit: i64,
    ) -> Result<Vec<(Uuid, i64)>, AppError> {
        let rows = sqlx::query("SELECT r.upstream_account_id, r.credential_generation FROM upstream_oauth_rejected_generations r JOIN upstream_accounts a ON a.id=r.upstream_account_id WHERE a.status='active' AND a.credential_generation>r.credential_generation AND r.verification_finished_at IS NULL AND (r.verification_started_at IS NULL OR r.verification_started_at <= $1) ORDER BY r.observed_at, r.upstream_account_id LIMIT $2")
            .bind(now.saturating_sub(120_000)).bind(limit).fetch_all(&self.pool).await?;
        rows.into_iter()
            .map(|row| {
                Ok((
                    parse_uuid(row.try_get("upstream_account_id")?)?,
                    row.try_get("credential_generation")?,
                ))
            })
            .collect()
    }

    pub(crate) async fn claim_rejected_oauth_verification(
        &self,
        account_id: Uuid,
        rejected_generation: i64,
        started: i64,
    ) -> Result<bool, AppError> {
        Ok(sqlx::query("UPDATE upstream_oauth_rejected_generations SET verification_started_at=$3 WHERE upstream_account_id=$1 AND credential_generation=$2 AND verification_finished_at IS NULL AND (verification_started_at IS NULL OR verification_started_at<=$4) AND EXISTS (SELECT 1 FROM upstream_accounts a WHERE a.id=$1 AND a.status='active' AND a.credential_generation>$2)")
            .bind(account_id.to_string()).bind(rejected_generation).bind(started).bind(started.saturating_sub(120_000))
            .execute(&self.pool).await?.rows_affected() == 1)
    }

    pub(crate) async fn finish_rejected_oauth_verification(
        &self,
        account_id: Uuid,
        rejected_generation: i64,
        started: i64,
        error: Option<&str>,
    ) -> Result<(), AppError> {
        sqlx::query("UPDATE upstream_oauth_rejected_generations SET verification_finished_at=$4, verification_error_code=$5 WHERE upstream_account_id=$1 AND credential_generation=$2 AND verification_started_at=$3 AND verification_finished_at IS NULL")
            .bind(account_id.to_string()).bind(rejected_generation).bind(started).bind(unix_millis()).bind(error)
            .execute(&self.pool).await?;
        Ok(())
    }

    #[cfg(test)]
    pub(crate) async fn has_rejected_oauth_generation(
        &self,
        account_id: Uuid,
        generation: i64,
    ) -> Result<bool, AppError> {
        Ok(sqlx::query("SELECT 1 FROM upstream_oauth_rejected_generations WHERE upstream_account_id=$1 AND credential_generation=$2")
            .bind(account_id.to_string()).bind(generation)
            .fetch_optional(&self.pool).await?.is_some())
    }
    #[allow(clippy::too_many_arguments)]
    async fn rotate_upstream_credential_claimed(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::Any>,
        account_id: Uuid,
        credential: UpstreamCredential,
        idempotency_key: &str,
        resource_kind: &str,
        request_hash: &str,
        replay_expires_at: i64,
        expected_generation: Option<i64>,
        prepared_ciphertext: Option<&str>,
        key_material: &[u8],
    ) -> Result<UpstreamAccountView, AppError> {
        let now = unix_millis();
        let ciphertext = match prepared_ciphertext {
            Some(ciphertext) => ciphertext.to_owned(),
            None => seal_credential(&credential, key_material)?,
        };
        let select = match self.backend {
            DatabaseBackend::PostgreSql => {
                "SELECT a.tenant_id, t.external_id AS tenant_external_id, a.name, a.notes, a.driver, a.auth_kind, a.config_json, a.status, a.credential_generation, a.oauth_session_id, a.oauth_driver, a.oauth_refresh_url, a.created_at, a.updated_at, (SELECT COUNT(DISTINCT candidate.model_route_id) FROM model_route_eligible_upstream_accounts candidate JOIN model_routes counted_route ON counted_route.tenant_id = candidate.tenant_id AND counted_route.id = candidate.model_route_id AND counted_route.archived_at IS NULL WHERE candidate.tenant_id = a.tenant_id AND candidate.upstream_account_id = a.id) AS route_count FROM upstream_accounts a JOIN tenants t ON t.id = a.tenant_id WHERE a.id = $1 FOR UPDATE OF a"
            }
            DatabaseBackend::Sqlite => {
                "SELECT a.tenant_id, t.external_id AS tenant_external_id, a.name, a.notes, a.driver, a.auth_kind, a.config_json, a.status, a.credential_generation, a.oauth_session_id, a.oauth_driver, a.oauth_refresh_url, a.created_at, a.updated_at, (SELECT COUNT(DISTINCT candidate.model_route_id) FROM model_route_eligible_upstream_accounts candidate JOIN model_routes counted_route ON counted_route.tenant_id = candidate.tenant_id AND counted_route.id = candidate.model_route_id AND counted_route.archived_at IS NULL WHERE candidate.tenant_id = a.tenant_id AND candidate.upstream_account_id = a.id) AS route_count FROM upstream_accounts a JOIN tenants t ON t.id = a.tenant_id WHERE a.id = $1"
            }
        };
        let row = sqlx::query(select)
            .bind(account_id.to_string())
            .fetch_optional(&mut **tx)
            .await?
            .ok_or(AppError::NotFound)?;
        let status: String = row.try_get("status")?;
        if !matches!(status.as_str(), "active" | "disabled") {
            return Err(AppError::Forbidden);
        }
        let auth_kind = credential.auth_kind().to_owned();
        let current_generation: i64 = row.try_get("credential_generation")?;
        if expected_generation.is_some_and(|expected| expected != current_generation) {
            return Err(AppError::Conflict(
                "OAuth credential changed while refresh was in progress".into(),
            ));
        }
        if resource_kind == UPSTREAM_CREDENTIAL_ROTATION_RESOURCE
            && crate::oauth::refresh_recipe::NativeRefreshProfile::provider(
                &row.try_get::<String, _>("driver")?,
            )
            .is_some()
        {
            crate::oauth::refresh_recipe::reject_supplied_binding(&credential)?;
            let current_ciphertext: String = sqlx::query_scalar(
                "SELECT credential_ciphertext FROM upstream_credentials WHERE upstream_account_id = $1 AND generation = $2",
            )
            .bind(account_id.to_string())
            .bind(current_generation)
            .fetch_one(&mut **tx)
            .await?;
            let current = open_credential(&current_ciphertext, key_material)?;
            if crate::oauth::refresh_recipe::binding(current.adapter_state())?.is_some() {
                // A raw token replacement cannot prove the authorization
                // server account that issued the new credential.
                return Err(AppError::Conflict(
                    "reauthorize the bound OAuth account to replace its credential".into(),
                ));
            }
        }
        let generation = current_generation + 1;
        let updated_at = now.max(row.try_get::<i64, _>("updated_at")?.saturating_add(1));
        if resource_kind == UPSTREAM_OAUTH_REFRESH_RESOURCE
            && expected_generation == Some(current_generation)
            && prepared_ciphertext.is_some()
            && row
                .try_get::<Option<String>, _>("oauth_session_id")?
                .is_some()
        {
            super::oauth_catalog::carry_forward_refresh_catalog(
                tx,
                account_id,
                &row,
                &credential,
                key_material,
            )
            .await?;
        }
        sqlx::query(
            "UPDATE upstream_credentials SET revoked_at = $1 WHERE upstream_account_id = $2 AND revoked_at IS NULL",
        )
        .bind(now)
        .bind(account_id.to_string())
        .execute(&mut **tx)
        .await?;
        sqlx::query(
            "INSERT INTO upstream_credentials (id, upstream_account_id, generation, credential_ciphertext, expires_at, created_at) VALUES ($1, $2, $3, $4, $5, $6)",
        )
        .bind(Uuid::now_v7().to_string())
        .bind(account_id.to_string())
        .bind(generation)
        .bind(ciphertext)
        .bind(credential.expires_at())
        .bind(now)
        .execute(&mut **tx)
        .await?;
        sqlx::query(
            "UPDATE upstream_accounts SET auth_kind = $1, credential_generation = $2, oauth_session_id = CASE WHEN $1 = 'oauth' THEN oauth_session_id ELSE NULL END, oauth_driver = CASE WHEN $1 = 'oauth' THEN oauth_driver ELSE NULL END, oauth_refresh_url = CASE WHEN $1 = 'oauth' THEN oauth_refresh_url ELSE NULL END, updated_at = $3 WHERE id = $4",
        )
        .bind(&auth_kind)
        .bind(generation)
        .bind(updated_at)
        .bind(account_id.to_string())
        .execute(&mut **tx)
        .await?;

        let config_json: String = row.try_get("config_json")?;
        let can_update_transport_proxy = credential.supports_transport_proxy();
        let mut view = UpstreamAccountView {
            id: account_id,
            tenant_id: parse_uuid(row.try_get("tenant_id")?)?,
            tenant_external_id: Some(row.try_get("tenant_external_id")?),
            name: row.try_get("name")?,
            driver: row.try_get("driver")?,
            auth_kind: auth_kind.clone(),
            notes: row.try_get("notes")?,
            connection_method: upstream_connection_method(
                row.try_get::<String, _>("driver")?.as_str(),
                credential.auth_kind(),
            ),
            credential_generation: generation,
            status,
            config: serde_json::from_str(&config_json)
                .map_err(|_| AppError::internal("oauth_site_1"))?,
            credential_expires_at: credential.expires_at(),
            has_proxy: false,
            proxy_scheme: None,
            proxy_remote_dns: false,
            proxy_label: None,
            proxy_fingerprint: None,
            can_update_transport_proxy,
            import_source_identity_hash: None,
            import_source_document_sha256: None,
            can_refresh: auth_kind == "oauth"
                && row
                    .try_get::<Option<String>, _>("oauth_session_id")?
                    .is_some()
                && row
                    .try_get::<Option<String>, _>("oauth_refresh_url")?
                    .is_some(),
            can_rotate: auth_kind != "none",
            can_reauthorize: upstream_can_reauthorize(
                &row.try_get::<String, _>("driver")?,
                &auth_kind,
                row.try_get::<Option<String>, _>("oauth_session_id")?
                    .as_deref(),
                row.try_get::<Option<String>, _>("oauth_driver")?.as_deref(),
            ),
            route_count: row.try_get("route_count")?,
            created_at: row.try_get("created_at")?,
            updated_at,
        };
        view.attach_proxy_metadata(&credential, key_material)?;
        store_credential_rotation_response(
            tx,
            idempotency_key,
            &view,
            resource_kind,
            account_id,
            request_hash,
            replay_expires_at,
        )
        .await?;
        Ok(view)
    }
}

// These failures can occur before staging a returned, rotated refresh token.
// Retrying is strictly local and bounded; authorization-server POSTs stay fenced.
fn retryable_oauth_local_persistence_failure(error: &AppError) -> bool {
    matches!(
        error,
        AppError::Internal { .. }
            | AppError::Storage { .. }
            | AppError::Overloaded
            | AppError::Capacity {
                code: "database_pool_exhausted",
                ..
            }
            | AppError::DatabaseUnavailable(crate::error::DatabaseFailure::Unavailable)
    )
}

fn upstream_credential_rotation_request_hash(
    account_id: Uuid,
    credential: &UpstreamCredential,
) -> Result<String, AppError> {
    let encoded = serde_json::to_vec(credential)
        .map_err(|_| AppError::internal("oauth_upstream_credential_rotation_request_hash_1"))?;
    let mut hash = Sha256::new();
    hash.update(b"memeloop-token-center/upstream-credential-rotation-request/v1\0");
    hash.update(account_id.as_bytes());
    hash.update([0]);
    hash.update(encoded);
    Ok(format!("{:x}", hash.finalize()))
}

fn upstream_transport_proxy_request_hash(
    account_id: Uuid,
    tenant_external_id: &str,
    proxy_url: &str,
    expected_updated_at: i64,
    expected_credential_generation: i64,
    key_material: &[u8],
) -> String {
    let mut hash = Sha256::new();
    hash.update(b"memeloop-token-center/upstream-transport-proxy-request/v1\0");
    hash.update(key_material);
    hash.update([0]);
    hash.update(account_id.as_bytes());
    hash.update([0]);
    hash.update(tenant_external_id.as_bytes());
    hash.update([0]);
    hash.update(proxy_url.as_bytes());
    hash.update([0]);
    hash.update(expected_updated_at.to_be_bytes());
    hash.update(expected_credential_generation.to_be_bytes());
    format!("{:x}", hash.finalize())
}

#[cfg(test)]
mod tests {
    mod polling_fixture {
        include!("../../../tests/support/polling.rs");
    }

    use std::{
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
        time::Duration,
    };

    use axum::{
        body::{Body, to_bytes},
        http::{Request, StatusCode, header},
    };
    use serde_json::{Value, json};
    use tower::ServiceExt;
    use wiremock::{
        Mock, MockServer, ResponseTemplate,
        matchers::{header as matches_header, method, path},
    };

    use super::*;
    use crate::{
        AppState, api,
        config::{Config, RuntimeRole},
    };

    #[test]
    fn local_retry_tracks_transient_sqlx_classes_without_retrying_fences() {
        for error in [
            AppError::from(sqlx::Error::PoolTimedOut),
            AppError::from(sqlx::Error::Io(std::io::Error::from(
                std::io::ErrorKind::ConnectionReset,
            ))),
            AppError::internal("oauth_local_retry_fixture"),
            AppError::storage("oauth_local_retry_fixture"),
        ] {
            assert!(retryable_oauth_local_persistence_failure(&error));
        }
        for error in [
            AppError::DatabaseUnavailable(crate::error::DatabaseFailure::StorageFull),
            AppError::capacity_error("unrelated_resource_exhausted"),
            AppError::Conflict("credential generation superseded".into()),
            AppError::BadRequest("claim missing".into()),
            AppError::OAuthRefresh(crate::oauth::OAuthRefreshFailure::new(
                crate::oauth::OAuthRefreshFailureKind::InvalidGrant,
                Some(400),
            )),
        ] {
            assert!(!retryable_oauth_local_persistence_failure(&error));
        }
    }

    mod http1_request {
        include!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/support/http1_request.rs"
        ));
    }

    #[tokio::test]
    async fn codex_binding_survives_verified_reauthorization_and_cannot_be_set_by_raw_rotation() {
        use crate::oauth::{
            codex_device::{OAUTH_DRIVER, PROVIDER_DRIVER, TOKEN_ENDPOINT},
            refresh_recipe,
        };
        let directory = tempfile::tempdir().unwrap();
        let database_url = format!(
            "sqlite://{}?mode=rwc",
            directory.path().join("codex-refresh-binding.db").display()
        );
        let db = Database::connect(&database_url).await.unwrap();
        db.migrate().await.unwrap();
        let key = b"synthetic codex binding fixture";
        let credential = |provider_account: &str, token: &str| UpstreamCredential::OAuth {
            access_token: token.to_owned(),
            refresh_token: Some("fixture-refresh".into()),
            expires_at: Some(4_102_444_800_000),
            header: "authorization".into(),
            prefix: "Bearer ".into(),
            adapter_state: Some(
                json!({"schema": "openai-codex-oauth-v1", "account_id": provider_account}),
            ),
            proxy_url: None,
            proxy_network_scope: None,
        };
        let original = db
            .create_upstream_account(
                CreateUpstreamAccountInput {
                    tenant_external_id: "codex-binding-fixture".into(),
                    name: "Codex binding fixture".into(),
                    driver: PROVIDER_DRIVER.into(),
                    config: json!({"base_url": "https://chatgpt.com/backend-api/codex"}),
                    credential: credential("fixture-account", "first-access"),
                    oauth_session_id: Some(Uuid::now_v7()),
                    oauth_driver: Some(OAUTH_DRIVER.into()),
                    oauth_refresh_url: Some(TOKEN_ENDPOINT.into()),
                },
                key,
            )
            .await
            .unwrap();
        let account_id = original.id;
        let mut bound_credential = credential("fixture-account", "bound-access");
        let UpstreamCredential::OAuth {
            adapter_state: Some(state),
            ..
        } = &mut bound_credential
        else {
            unreachable!()
        };
        state["refresh_binding"] = json!({
            "package_id": "codex-refresh-fixture", "package_digest": format!("sha256:{}", "a".repeat(64)),
            "recipe_id": "codex-refresh-v1", "account_id": account_id,
        });
        let binding = refresh_recipe::binding(bound_credential.adapter_state())
            .unwrap()
            .unwrap();
        assert!(matches!(
            db.rotate_upstream_credential(
                account_id,
                bound_credential.clone(),
                "submit-binding",
                key
            )
            .await,
            Err(AppError::BadRequest(_))
        ));
        let rotated = db
            .rotate_upstream_credential(
                account_id,
                credential("fixture-account", "rotated-access"),
                "legacy-rotation",
                key,
            )
            .await
            .unwrap();
        assert_eq!(
            rotated.credential_generation,
            original.credential_generation + 1
        );
        // Seed a host-managed binding in the existing encrypted fixture. This
        // test does not require an account adoption endpoint or a remote token.
        sqlx::query("UPDATE upstream_credentials SET credential_ciphertext = $1 WHERE upstream_account_id = $2 AND generation = $3")
            .bind(seal_credential(&bound_credential, key).unwrap()).bind(account_id.to_string()).bind(rotated.credential_generation)
            .execute(&db.pool).await.unwrap();
        assert!(matches!(
            db.rotate_upstream_credential(
                account_id,
                credential("fixture-account", "raw-access"),
                "remove-binding",
                key
            )
            .await,
            Err(AppError::Conflict(_))
        ));
        let replacement = |credential| ReauthorizeUpstreamAccountInput {
            tenant_external_id: "codex-binding-fixture".into(),
            expected_updated_at: rotated.updated_at,
            expected_credential_generation: rotated.credential_generation,
            driver: PROVIDER_DRIVER.into(),
            oauth_session_id: Uuid::now_v7(),
            oauth_driver: OAUTH_DRIVER.into(),
            oauth_refresh_url: Some(TOKEN_ENDPOINT.into()),
            provider_config: None,
            credential,
        };
        assert!(matches!(
            db.reauthorize_upstream_account(
                account_id,
                replacement(credential("wrong-account", "wrong-access")),
                key
            )
            .await,
            Err(AppError::Conflict(_))
        ));
        assert!(matches!(
            db.reauthorize_upstream_account(account_id, replacement(bound_credential), key)
                .await,
            Err(AppError::BadRequest(_))
        ));
        let installed = db
            .reauthorize_upstream_account(
                account_id,
                replacement(credential("fixture-account", "reauthorized-access")),
                key,
            )
            .await
            .unwrap();
        assert_eq!(
            installed.credential_generation,
            rotated.credential_generation + 1
        );
        let (_, stored) = db
            .upstream_account_with_credential(account_id, key)
            .await
            .unwrap();
        assert_eq!(
            refresh_recipe::binding(stored.adapter_state()).unwrap(),
            Some(binding)
        );
        assert!(
            matches!(stored, UpstreamCredential::OAuth { access_token, .. } if access_token == "reauthorized-access")
        );
        db.close().await;
    }

    #[tokio::test]
    async fn declared_provider_reauthorization_keeps_identity_and_contract() {
        let directory = tempfile::tempdir().unwrap();
        let db = Database::connect(&format!(
            "sqlite://{}?mode=rwc",
            directory.path().join("declared-reauth.db").display()
        ))
        .await
        .unwrap();
        db.migrate().await.unwrap();
        let key = b"declared reauthorization fixture key";
        let adapter = json!({
            "api_version":"oauth-adapter-v1","flow_kind":"authorization_code_pkce",
            "login_url":"https://provider.example/authorize","poll_url":"https://provider.example/token","refresh_url":"https://provider.example/token",
            "authorization_code":{"token_encoding":"json","include_state":true},
            "identity":{"url":"https://provider.example/profile","id_pointer":"/account/id"}
        });
        let credential = UpstreamCredential::OAuth {
            access_token: "fixture-access".into(),
            refresh_token: Some("fixture-refresh".into()),
            expires_at: Some(unix_millis() + 3_600_000),
            header: "authorization".into(),
            prefix: "Bearer ".into(),
            proxy_url: None,
            proxy_network_scope: None,
            adapter_state: Some(json!({"authorization_code":{
                "adapter":adapter,"client_id":"fixture-client","client_secret":null,"refresh_url":"https://provider.example/token","network_scope":"public",
                "login_client":{"client_id":"fixture-client","client_secret":null,"redirect_uri":"https://provider.example/callback","scopes":["profile"]},
                "provider_identity":{"url":"https://provider.example/profile","id":"fixture-account"}
            }})),
        };
        let account = db
            .create_upstream_account(
                CreateUpstreamAccountInput {
                    tenant_external_id: "declared-reauth".into(),
                    name: "Declared provider".into(),
                    driver: "fixture-declared-provider".into(),
                    config: json!({"base_url":"https://provider.example","network_scope":"public"}),
                    credential: credential.clone(),
                    oauth_session_id: Some(Uuid::now_v7()),
                    oauth_driver: Some(crate::oauth::authorization_code::FLOW.into()),
                    oauth_refresh_url: Some("https://provider.example/token".into()),
                },
                key,
            )
            .await
            .unwrap();
        let replacement = || ReauthorizeUpstreamAccountInput {
            tenant_external_id: "declared-reauth".into(),
            expected_updated_at: account.updated_at,
            expected_credential_generation: account.credential_generation,
            driver: "fixture-declared-provider".into(),
            oauth_session_id: Uuid::now_v7(),
            oauth_driver: crate::oauth::authorization_code::FLOW.into(),
            oauth_refresh_url: Some("https://provider.example/token".into()),
            provider_config: None,
            credential: credential.clone(),
        };
        for pointer in [
            "/authorization_code/provider_identity/id",
            "/authorization_code/adapter/authorization_code/token_encoding",
        ] {
            let mut invalid = replacement();
            if let UpstreamCredential::OAuth {
                adapter_state: Some(state),
                ..
            } = &mut invalid.credential
            {
                *state.pointer_mut(pointer).unwrap() = json!(if pointer.ends_with("/id") {
                    "other-account"
                } else {
                    "form"
                });
            }
            assert!(matches!(
                db.reauthorize_upstream_account(account.id, invalid, key)
                    .await,
                Err(AppError::Conflict(_))
            ));
        }
        let changed = db
            .reauthorize_upstream_account(account.id, replacement(), key)
            .await
            .unwrap();
        assert_eq!(changed.id, account.id);
        assert_eq!(
            changed.credential_generation,
            account.credential_generation + 1
        );
        assert!(changed.can_reauthorize);
    }

    #[tokio::test]
    async fn generic_reauthorization_preserves_account_and_fences_refresh_generation() {
        let directory = tempfile::tempdir().unwrap();
        let db = Database::connect(&format!(
            "sqlite://{}?mode=rwc",
            directory.path().join("generic-reauth.db").display()
        ))
        .await
        .unwrap();
        db.migrate().await.unwrap();
        let key = b"generic reauthorization fixture key";
        let credential = UpstreamCredential::OAuth {
            access_token: "generic-fixture-access".into(),
            refresh_token: Some("generic-fixture-refresh".into()),
            expires_at: Some(unix_millis() + 3_600_000),
            header: "authorization".into(),
            prefix: "Bearer ".into(),
            adapter_state: Some(json!({"authorization_code":{
                "client_id":"fixture-client","client_secret":null,"refresh_url":"https://auth.example.com/token","network_scope":"public",
                "login_client":{"client_id":"fixture-client","client_secret":null,"redirect_uri":"http://127.0.0.1:51121/oauth-callback","scopes":["profile"]},
                "identity":{"issuer":"https://accounts.google.com","subject":"fixture-google-account"}
            }})),
            proxy_url: Some("socks5h://192.168.1.20:1080".into()),
            proxy_network_scope: Some(crate::network::OutboundScope::Private),
        };
        let account = db
            .create_upstream_account(
                CreateUpstreamAccountInput {
                    tenant_external_id: "generic-reauth".into(),
                    name: "Provider OAuth".into(),
                    driver: crate::provider::antigravity::DRIVER.into(),
                    config: json!({"base_url":"https://api.example.com","network_scope":"public"}),
                    credential: credential.clone(),
                    oauth_session_id: Some(Uuid::now_v7()),
                    oauth_driver: Some(crate::oauth::authorization_code::FLOW.into()),
                    oauth_refresh_url: Some("https://auth.example.com/token".into()),
                },
                key,
            )
            .await
            .unwrap();
        assert!(account.can_reauthorize);
        sqlx::query("UPDATE upstream_accounts SET status = 'disabled' WHERE id = $1")
            .bind(account.id.to_string())
            .execute(&db.pool)
            .await
            .unwrap();
        let session_id = Uuid::now_v7();
        let make_input = || ReauthorizeUpstreamAccountInput {
            tenant_external_id: "generic-reauth".into(),
            expected_updated_at: account.updated_at,
            expected_credential_generation: account.credential_generation,
            driver: crate::provider::antigravity::DRIVER.into(),
            oauth_session_id: session_id,
            oauth_driver: crate::oauth::authorization_code::FLOW.into(),
            oauth_refresh_url: Some("https://auth.example.com/token".into()),
            provider_config: None,
            credential: credential.clone(),
        };
        let mut wrong_identity = make_input();
        if let UpstreamCredential::OAuth {
            adapter_state: Some(state),
            ..
        } = &mut wrong_identity.credential
        {
            state["authorization_code"]["identity"]["subject"] = json!("different-google-account");
        }
        assert!(matches!(
            db.reauthorize_upstream_account(account.id, wrong_identity, key)
                .await,
            Err(AppError::Conflict(_))
        ));
        assert_eq!(
            db.list_upstream_accounts("generic-reauth").await.unwrap()[0].credential_generation,
            1
        );
        sqlx::query("INSERT INTO upstream_oauth_refresh_leases (account_id, credential_generation, idempotency_key, lease_expires_at, created_at) VALUES ($1, 1, $2, $3, $4)")
            .bind(account.id.to_string()).bind(Uuid::now_v7().to_string()).bind(unix_millis()+60_000).bind(unix_millis()).execute(&db.pool).await.unwrap();
        assert!(matches!(
            db.reauthorize_upstream_account(account.id, make_input(), key)
                .await,
            Err(AppError::Conflict(_))
        ));
        sqlx::query("DELETE FROM upstream_oauth_refresh_leases WHERE account_id = $1")
            .bind(account.id.to_string())
            .execute(&db.pool)
            .await
            .unwrap();
        let updated = db
            .reauthorize_upstream_account(account.id, make_input(), key)
            .await
            .unwrap();
        assert_eq!(updated.id, account.id);
        assert_eq!(updated.name, account.name);
        assert_eq!(updated.config, account.config);
        assert_eq!(updated.status, "disabled");
        assert!(updated.has_proxy);
        assert_eq!(updated.credential_generation, 2);
        let replay = db
            .reauthorize_upstream_account(account.id, make_input(), key)
            .await
            .unwrap();
        assert_eq!(replay.credential_generation, 2);
        let mut stale = make_input();
        stale.oauth_session_id = Uuid::now_v7();
        assert!(matches!(
            db.reauthorize_upstream_account(account.id, stale, key)
                .await,
            Err(AppError::Conflict(_))
        ));
        assert_eq!(
            db.list_upstream_accounts("generic-reauth")
                .await
                .unwrap()
                .len(),
            1
        );
    }

    async fn pause_at_refresh_phase(
        phases: &mut tokio::sync::mpsc::UnboundedReceiver<OAuthRefreshWritePhase>,
        resume: &tokio::sync::mpsc::UnboundedSender<OAuthRefreshWritePhase>,
        competing_writer: &Database,
        expected: OAuthRefreshWritePhase,
    ) {
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(10), phases.recv())
                .await
                .expect("OAuth refresh phase must reach its deadlock guard"),
            Some(expected)
        );
        // busy_timeout belongs to a connection, not the pool. Probe that same connection.
        let mut probe = competing_writer.pool.acquire().await.unwrap();
        sqlx::query("PRAGMA busy_timeout = 0")
            .execute(&mut *probe)
            .await
            .unwrap();
        let error = sqlx::query("BEGIN IMMEDIATE")
            .execute(&mut *probe)
            .await
            .expect_err("the refresh phase must hold SQLite's write reservation");
        assert!(
            error.to_string().contains("busy") || error.to_string().contains("locked"),
            "expected SQLITE_BUSY from competing BEGIN IMMEDIATE: {error}"
        );
        resume.send(expected).unwrap();
    }

    async fn arm_refresh_phase_seam(
        database: &Database,
        account_id: Uuid,
    ) -> (
        tokio::sync::mpsc::UnboundedReceiver<OAuthRefreshWritePhase>,
        tokio::sync::mpsc::UnboundedSender<OAuthRefreshWritePhase>,
    ) {
        let (entered, phases) = tokio::sync::mpsc::unbounded_channel();
        let (resume, resumes) = tokio::sync::mpsc::unbounded_channel();
        *database.oauth_refresh_write_phase_seam.lock().await = Some(OAuthRefreshWritePhaseSeam {
            account_id,
            entered,
            resume: std::sync::Arc::new(tokio::sync::Mutex::new(resumes)),
        });
        (phases, resume)
    }

    #[tokio::test]
    async fn postgres_provider_secret_rotation_serializes_refresh_dispatch() {
        let Ok(database_url) = std::env::var("MTC_TEST_POSTGRES_URL") else {
            eprintln!("MTC_TEST_POSTGRES_URL is unset; skipping OAuth/config lock-order test");
            return;
        };
        let isolated = crate::db::test_support::PostgresTestDatabase::create(&database_url).await;
        let database = Database::connect_with_max(isolated.url(), 8).await.unwrap();
        database.migrate().await.unwrap();
        let unique = Uuid::now_v7();
        let tenant = format!("oauth-config-lock-{unique}");
        let key = b"OAuth config/refresh lock-order fixture key";
        let credential = |secret: &str| {
            UpstreamCredential::OAuth {
                access_token: "synthetic-access".into(),
                refresh_token: Some("synthetic-refresh".into()),
                expires_at: Some(unix_millis() + 3_600_000),
                header: "authorization".into(),
                prefix: "Bearer ".into(),
                adapter_state: None,
                proxy_url: None,
                proxy_network_scope: None,
            }
            .with_provider_adapter_secret_patch(&json!([
                {"path":["client_secret"],"value":secret}
            ]))
            .unwrap()
        };
        let account = database
            .create_upstream_account(
                CreateUpstreamAccountInput {
                    tenant_external_id: tenant.clone(),
                    name: format!("OAuth config lock {unique}"),
                    driver: "http-json".into(),
                    config: json!({"base_url":"https://provider.example/api"}),
                    credential: credential("secret-v1"),
                    oauth_session_id: Some(Uuid::now_v7()),
                    oauth_driver: Some("provider_adapter".into()),
                    oauth_refresh_url: Some("https://provider.example/refresh".into()),
                },
                key,
            )
            .await
            .unwrap();
        assert!(
            database
                .begin_upstream_oauth_refresh(account.id, "refresh-lock-order", key)
                .await
                .unwrap()
                .is_none()
        );

        let (mut phases, resume) = arm_refresh_phase_seam(&database, account.id).await;
        let updater_database = database.clone();
        let updater_account = account.clone();
        let updater_tenant = tenant.clone();
        let updater = tokio::spawn(async move {
            updater_database
                .update_upstream_account(
                    updater_account.id,
                    &updater_tenant,
                    UpdateUpstreamAccountInput {
                        name: updater_account.name,
                        config: updater_account.config,
                        expected_updated_at: updater_account.updated_at,
                        expected_credential_generation: Some(1),
                        credential: Some(credential("secret-v2")),
                    },
                    key,
                )
                .await
        });
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(10), phases.recv())
                .await
                .unwrap(),
            Some(OAuthRefreshWritePhase::ProviderConfigUpdate)
        );
        *database.oauth_refresh_write_phase_seam.lock().await = None;

        let lock_probe = Database::connect_with_max(isolated.url(), 1).await.unwrap();
        let mut probe_transaction = lock_probe.begin_write_transaction().await.unwrap();
        let lock_error = sqlx::query(
            "SELECT credential_generation FROM upstream_accounts WHERE id = $1 FOR UPDATE NOWAIT",
        )
        .bind(account.id.to_string())
        .execute(&mut *probe_transaction)
        .await
        .expect_err("provider config update must hold the account row lock");
        let lock_error_code = lock_error
            .as_database_error()
            .and_then(|error| error.code().map(|code| code.into_owned()));
        assert_eq!(lock_error_code.as_deref(), Some("55P03"));
        probe_transaction.rollback().await.unwrap();

        resume
            .send(OAuthRefreshWritePhase::ProviderConfigUpdate)
            .unwrap();
        let updated = updater.await.unwrap().unwrap();
        assert_eq!(updated.credential_generation, 2);
        assert!(matches!(
            database
                .mark_upstream_oauth_refresh_request_started(account.id, "refresh-lock-order")
                .await,
            Err(AppError::Conflict(_))
        ));
        lock_probe.close().await;
        database.close().await;
        isolated.cleanup().await;
    }

    #[tokio::test]
    async fn sqlite_oauth_disconnect_reserves_writer_before_reading_and_preserves_cas() {
        let directory = tempfile::tempdir().unwrap();
        let database_url = format!(
            "sqlite://{}?mode=rwc",
            directory
                .path()
                .join("oauth-disconnect-writer.db")
                .display()
        );
        let state = AppState::initialize(Config::for_test(database_url.clone()))
            .await
            .unwrap();
        let competing_writer = Database::connect_with_max(&database_url, 1).await.unwrap();
        let credential = |token: &str| UpstreamCredential::OAuth {
            access_token: token.into(),
            refresh_token: Some("disconnect-refresh".into()),
            expires_at: Some(4_102_444_800_000),
            header: "authorization".into(),
            prefix: "Bearer ".into(),
            adapter_state: None,
            proxy_url: None,
            proxy_network_scope: None,
        };
        let original = state
            .db
            .create_upstream_account(
                CreateUpstreamAccountInput {
                    tenant_external_id: "disconnect-writer".into(),
                    name: "cursor-disconnect".into(),
                    driver: "http-json".into(),
                    config: json!({"base_url": "https://api.example.test"}),
                    credential: credential("disconnect-v1"),
                    oauth_session_id: Some(Uuid::from_u128(1)),
                    oauth_driver: Some("cursor".into()),
                    oauth_refresh_url: Some("https://oauth.example.test/refresh".into()),
                },
                state.config.key_pepper.as_bytes(),
            )
            .await
            .unwrap();
        let rotated = state
            .db
            .rotate_upstream_credential(
                original.id,
                credential("disconnect-v2"),
                "disconnect-writer-rotation",
                state.config.key_pepper.as_bytes(),
            )
            .await
            .unwrap();
        assert_eq!(rotated.credential_generation, 2);
        assert!(matches!(
            state
                .db
                .disconnect_upstream_oauth(
                    original.id,
                    "disconnect-writer",
                    original.updated_at,
                    state.config.key_pepper.as_bytes(),
                )
                .await,
            Err(AppError::Conflict(_))
        ));
        let still_active = state
            .db
            .upstream_account_with_credential(original.id, state.config.key_pepper.as_bytes())
            .await
            .unwrap();
        assert_eq!(still_active.0.credential_generation, 2);
        assert_eq!(still_active.0.status, "active");

        // A failure in the second write must also roll back credential revocation.
        sqlx::query(
            "CREATE TRIGGER reject_disconnect BEFORE UPDATE OF status ON upstream_accounts WHEN NEW.status = 'disabled' BEGIN SELECT RAISE(ABORT, 'test disconnect rollback'); END",
        )
        .execute(&state.db.pool)
        .await
        .unwrap();
        assert!(matches!(
            state
                .db
                .disconnect_upstream_oauth(
                    rotated.id,
                    "disconnect-writer",
                    rotated.updated_at,
                    state.config.key_pepper.as_bytes(),
                )
                .await,
            Err(AppError::Internal { .. })
        ));
        let after_rollback = state
            .db
            .upstream_account_with_credential(original.id, state.config.key_pepper.as_bytes())
            .await
            .unwrap();
        assert_eq!(after_rollback.0.status, "active");
        assert_eq!(after_rollback.0.credential_generation, 2);
        sqlx::query("DROP TRIGGER reject_disconnect")
            .execute(&state.db.pool)
            .await
            .unwrap();

        let (mut phases, resume) = arm_refresh_phase_seam(&state.db, original.id).await;
        let disconnect_state = state.clone();
        let disconnect = tokio::spawn(async move {
            disconnect_state
                .db
                .disconnect_upstream_oauth(
                    rotated.id,
                    "disconnect-writer",
                    rotated.updated_at,
                    disconnect_state.config.key_pepper.as_bytes(),
                )
                .await
        });
        // The account-scoped barrier runs immediately after BEGIN, before any
        // SELECT. A deferred BEGIN lets this competing writer acquire its lock
        // and fails this assertion deterministically; no scheduling sleep is used.
        pause_at_refresh_phase(
            &mut phases,
            &resume,
            &competing_writer,
            OAuthRefreshWritePhase::Disconnect,
        )
        .await;
        let (disconnected, driver, _) = tokio::time::timeout(Duration::from_secs(10), disconnect)
            .await
            .expect("disconnect must finish after write admission resumes")
            .unwrap()
            .unwrap();
        *state.db.oauth_refresh_write_phase_seam.lock().await = None;
        assert_eq!(driver, "cursor");
        assert_eq!(disconnected.id, original.id);
        assert_eq!(disconnected.credential_generation, 2);
        assert_eq!(disconnected.status, "disabled");
        assert!(disconnected.can_reauthorize);
        assert!(
            state
                .db
                .upstream_account_with_credential(original.id, state.config.key_pepper.as_bytes())
                .await
                .is_err()
        );
        // The reservation is released on commit, rather than leaked by the seam.
        competing_writer
            .begin_write_transaction()
            .await
            .unwrap()
            .rollback()
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn sqlite_oauth_refresh_waits_for_write_admission_and_replays_once() {
        let directory = tempfile::tempdir().unwrap();
        let database_url = format!(
            "sqlite://{}?mode=rwc",
            directory
                .path()
                .join("oauth-refresh-write-admission.db")
                .display()
        );
        let state = AppState::initialize(Config::for_test(database_url.clone()))
            .await
            .unwrap();
        // Keep this as a separate Database, rather than a pool clone, so the
        // contract covers the control and worker process deployment shape.
        let competing_writer = Database::connect_with_max(&database_url, 1).await.unwrap();
        let oauth_server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/oauth/refresh"))
            .and(matches_header("authorization", "Bearer refresh-v1"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "accessToken": "access-v2"
            })))
            .expect(1)
            .mount(&oauth_server)
            .await;
        Mock::given(method("POST"))
            .and(path("/oauth/fail"))
            .and(matches_header("authorization", "Bearer refresh-fail"))
            .respond_with(ResponseTemplate::new(500))
            .expect(1)
            .mount(&oauth_server)
            .await;

        let account = state
            .db
            .create_upstream_account(
                CreateUpstreamAccountInput {
                    tenant_external_id: "oauth-write-admission".into(),
                    name: "cursor-refresh".into(),
                    driver: "http-json".into(),
                    config: json!({"base_url": "https://api.example.test"}),
                    credential: UpstreamCredential::OAuth {
                        access_token: "access-v1".into(),
                        refresh_token: Some("refresh-v1".into()),
                        expires_at: Some(4_102_444_800_000),
                        header: "authorization".into(),
                        prefix: "Bearer ".into(),
                        adapter_state: None,
                        proxy_url: None,
                        proxy_network_scope: None,
                    },
                    oauth_session_id: Some(Uuid::from_u128(1)),
                    oauth_driver: Some("cursor".into()),
                    oauth_refresh_url: Some(format!("{}/oauth/refresh", oauth_server.uri())),
                },
                state.config.key_pepper.as_bytes(),
            )
            .await
            .unwrap();
        let (mut phases, resume) = arm_refresh_phase_seam(&state.db, account.id).await;
        let idempotency_key = "oauth-refresh-write-admission";
        let first_request = Request::post(format!(
            "/internal/v1/upstreams/{}/oauth/refresh",
            account.id
        ))
        .header(header::AUTHORIZATION, "Bearer test-service-token")
        .header("idempotency-key", idempotency_key)
        .body(Body::empty())
        .unwrap();
        let refresh_state = state.clone();
        let refresh_task = tokio::spawn(async move {
            api::router_for_role(refresh_state, RuntimeRole::Control)
                .oneshot(first_request)
                .await
                .unwrap()
        });
        pause_at_refresh_phase(
            &mut phases,
            &resume,
            &competing_writer,
            OAuthRefreshWritePhase::Claim,
        )
        .await;
        pause_at_refresh_phase(
            &mut phases,
            &resume,
            &competing_writer,
            OAuthRefreshWritePhase::RequestStart,
        )
        .await;
        pause_at_refresh_phase(
            &mut phases,
            &resume,
            &competing_writer,
            OAuthRefreshWritePhase::Stage,
        )
        .await;
        pause_at_refresh_phase(
            &mut phases,
            &resume,
            &competing_writer,
            OAuthRefreshWritePhase::Finalize,
        )
        .await;
        let first_response = tokio::time::timeout(Duration::from_secs(10), refresh_task)
            .await
            .expect("OAuth refresh must complete after all phases release")
            .unwrap();
        *state.db.oauth_refresh_write_phase_seam.lock().await = None;
        assert_eq!(first_response.status(), StatusCode::OK);
        let first: Value = serde_json::from_slice(
            &to_bytes(first_response.into_body(), 1024 * 1024)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(first["credential_generation"], 2);

        let replay_request = Request::post(format!(
            "/internal/v1/upstreams/{}/oauth/refresh",
            account.id
        ))
        .header(header::AUTHORIZATION, "Bearer test-service-token")
        .header("idempotency-key", idempotency_key)
        .body(Body::empty())
        .unwrap();
        let replay_response = api::router_for_role(state.clone(), RuntimeRole::Control)
            .oneshot(replay_request)
            .await
            .unwrap();
        assert_eq!(replay_response.status(), StatusCode::OK);
        let replay: Value = serde_json::from_slice(
            &to_bytes(replay_response.into_body(), 1024 * 1024)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(replay["credential_generation"], 2);

        let credential_rows: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM upstream_credentials WHERE upstream_account_id = $1",
        )
        .bind(account.id.to_string())
        .fetch_one(&state.db.pool)
        .await
        .unwrap();
        assert_eq!(
            credential_rows, 2,
            "refresh installs exactly one generation"
        );
        let committed_replays: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM credential_rotation_replays WHERE idempotency_key = $1 AND response_ciphertext IS NOT NULL",
        )
        .bind(idempotency_key)
        .fetch_one(&state.db.pool)
        .await
        .unwrap();
        assert_eq!(committed_replays, 1);

        let failed = state
            .db
            .create_upstream_account(
                CreateUpstreamAccountInput {
                    tenant_external_id: "oauth-write-admission".into(),
                    name: "cursor-refresh-failure".into(),
                    driver: "http-json".into(),
                    config: json!({"base_url": "https://api.example.test"}),
                    credential: UpstreamCredential::OAuth {
                        access_token: "access-fail".into(),
                        refresh_token: Some("refresh-fail".into()),
                        expires_at: Some(4_102_444_800_000),
                        header: "authorization".into(),
                        prefix: "Bearer ".into(),
                        adapter_state: None,
                        proxy_url: None,
                        proxy_network_scope: None,
                    },
                    oauth_session_id: Some(Uuid::from_u128(2)),
                    oauth_driver: Some("cursor".into()),
                    oauth_refresh_url: Some(format!("{}/oauth/fail", oauth_server.uri())),
                },
                state.config.key_pepper.as_bytes(),
            )
            .await
            .unwrap();
        let (mut failure_phases, failure_resume) =
            arm_refresh_phase_seam(&state.db, failed.id).await;
        let failure_request = Request::post(format!(
            "/internal/v1/upstreams/{}/oauth/refresh",
            failed.id
        ))
        .header(header::AUTHORIZATION, "Bearer test-service-token")
        .header("idempotency-key", "oauth-refresh-write-admission-failure")
        .body(Body::empty())
        .unwrap();
        let failure_state = state.clone();
        let failure_task = tokio::spawn(async move {
            api::router_for_role(failure_state, RuntimeRole::Control)
                .oneshot(failure_request)
                .await
                .unwrap()
        });
        pause_at_refresh_phase(
            &mut failure_phases,
            &failure_resume,
            &competing_writer,
            OAuthRefreshWritePhase::Claim,
        )
        .await;
        pause_at_refresh_phase(
            &mut failure_phases,
            &failure_resume,
            &competing_writer,
            OAuthRefreshWritePhase::RequestStart,
        )
        .await;
        pause_at_refresh_phase(
            &mut failure_phases,
            &failure_resume,
            &competing_writer,
            OAuthRefreshWritePhase::Abort,
        )
        .await;
        let failure_response = tokio::time::timeout(Duration::from_secs(10), failure_task)
            .await
            .expect("OAuth refresh abort must complete after its phase releases")
            .unwrap();
        *state.db.oauth_refresh_write_phase_seam.lock().await = None;
        assert_eq!(failure_response.status(), StatusCode::BAD_GATEWAY);
        let failed_replays: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM credential_rotation_replays WHERE idempotency_key = $1 AND response_ciphertext IS NULL",
        )
        .bind("oauth-refresh-write-admission-failure")
        .fetch_one(&state.db.pool)
        .await
        .unwrap();
        assert_eq!(failed_replays, 1);
        let failed_leases: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM upstream_oauth_refresh_leases WHERE account_id = $1 AND request_started_at IS NOT NULL AND pending_credential_ciphertext IS NULL",
        )
        .bind(failed.id.to_string())
        .fetch_one(&state.db.pool)
        .await
        .unwrap();
        assert_eq!(failed_leases, 1);
        let same_key = state
            .db
            .begin_upstream_oauth_refresh(
                failed.id,
                "oauth-refresh-write-admission-failure",
                state.config.key_pepper.as_bytes(),
            )
            .await
            .unwrap_err();
        assert!(same_key.to_string().contains("outcome is unknown"));
        sqlx::query(
            "UPDATE upstream_oauth_refresh_leases SET lease_expires_at = 0 WHERE account_id = $1",
        )
        .bind(failed.id.to_string())
        .execute(&state.db.pool)
        .await
        .unwrap();
        let expired_takeover = state
            .db
            .begin_upstream_oauth_refresh(
                failed.id,
                "oauth-refresh-expired-takeover",
                state.config.key_pepper.as_bytes(),
            )
            .await
            .unwrap_err();
        assert!(expired_takeover.to_string().contains("outcome is unknown"));
        assert_eq!(oauth_server.received_requests().await.unwrap().len(), 2);
    }

    async fn assert_consumed_refresh_disconnect_is_not_replayed(oauth_driver: &str) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let refresh_url = format!("http://{}/oauth/refresh", listener.local_addr().unwrap());
        let attempts = Arc::new(AtomicUsize::new(0));
        let server_attempts = attempts.clone();
        let (shutdown, shutdown_rx) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            tokio::pin!(shutdown_rx);
            loop {
                tokio::select! {
                    biased;
                    _ = &mut shutdown_rx => break,
                    accepted = listener.accept() => {
                        let (mut stream, _) = accepted.unwrap();
                        let request = http1_request::read_bounded_http1_request(&mut stream)
                            .await
                            .unwrap();
                        assert_eq!(request.method, "POST");
                        assert_eq!(request.path, "/oauth/refresh");
                        assert_eq!(request.body.as_slice(), b"{}");
                        server_attempts.fetch_add(1, Ordering::SeqCst);
                        drop(stream);
                    }
                }
            }
        });

        let directory = tempfile::tempdir().unwrap();
        let database_url = format!(
            "sqlite://{}?mode=rwc",
            directory
                .path()
                .join(format!("{oauth_driver}-refresh-disconnect.db"))
                .display()
        );
        let mut state = AppState::initialize(Config::for_test(database_url))
            .await
            .unwrap();
        let driver = if oauth_driver == "provider_adapter" {
            polling_fixture::register(&mut state, refresh_url.strip_suffix("/refresh").unwrap());
            "fixture-polling"
        } else {
            "http-json"
        };
        let account = state
            .db
            .create_upstream_account(
                CreateUpstreamAccountInput {
                    tenant_external_id: "oauth-refresh-disconnect".into(),
                    name: format!("{oauth_driver}-refresh-disconnect"),
                    driver: driver.into(),
                    config: json!({
                        "base_url": "https://api.example.test",
                        "network_scope": "public"
                    }),
                    credential: UpstreamCredential::OAuth {
                        access_token: "access-before-disconnect".into(),
                        refresh_token: Some("refresh-once".into()),
                        expires_at: Some(0),
                        header: "authorization".into(),
                        prefix: "Bearer ".into(),
                        adapter_state: None,
                        proxy_url: None,
                        proxy_network_scope: None,
                    },
                    oauth_session_id: Some(Uuid::from_u128(3)),
                    oauth_driver: Some(oauth_driver.into()),
                    oauth_refresh_url: Some(refresh_url),
                },
                state.config.key_pepper.as_bytes(),
            )
            .await
            .unwrap();
        let router = api::router_for_role(state.clone(), RuntimeRole::Control);
        let refresh_request = |key: &str| {
            Request::post(format!(
                "/internal/v1/upstreams/{}/oauth/refresh",
                account.id
            ))
            .header(header::AUTHORIZATION, "Bearer test-service-token")
            .header("idempotency-key", key)
            .body(Body::empty())
            .unwrap()
        };
        let first = router
            .clone()
            .oneshot(refresh_request("oauth-refresh-disconnect-first"))
            .await
            .unwrap();
        assert_eq!(first.status(), StatusCode::BAD_GATEWAY);

        sqlx::query(
            "UPDATE upstream_oauth_refresh_leases SET lease_expires_at = 0 WHERE account_id = $1",
        )
        .bind(account.id.to_string())
        .execute(&state.db.pool)
        .await
        .unwrap();
        let second = router
            .oneshot(refresh_request("oauth-refresh-disconnect-second"))
            .await
            .unwrap();
        assert_eq!(second.status(), StatusCode::CONFLICT);
        let second_body: Value =
            serde_json::from_slice(&to_bytes(second.into_body(), 1024 * 1024).await.unwrap())
                .unwrap();
        assert!(
            second_body["error"]["message_en"]
                .as_str()
                .is_some_and(|message| message.contains("outcome is unknown"))
        );
        shutdown.send(()).unwrap();
        server.await.unwrap();
        assert_eq!(
            attempts.load(Ordering::SeqCst),
            1,
            "an accepted refresh-token POST must not be replayed, including after lease expiry"
        );
        let candidates = state
            .db
            .list_managed_oauth_refresh_candidates(unix_millis(), 20)
            .await
            .unwrap();
        assert!(candidates.iter().all(|(id, _)| *id != account.id));
    }

    #[tokio::test]
    async fn cursor_refresh_disconnect_is_not_replayed_and_remains_outcome_unknown() {
        assert_consumed_refresh_disconnect_is_not_replayed("cursor").await;
    }

    #[tokio::test]
    async fn provider_adapter_refresh_disconnect_is_not_replayed_and_remains_outcome_unknown() {
        assert_consumed_refresh_disconnect_is_not_replayed("provider_adapter").await;
    }
}
