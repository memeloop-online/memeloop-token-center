use super::super::*;
use super::*;
use crate::provider::{UpstreamAccountNotes, UpstreamDeletionReadiness};
use sqlx::{Any, Executor};

pub struct CreateUpstreamAccountInput<C = UpstreamCredential> {
    pub tenant_external_id: String,
    pub name: String,
    pub driver: String,
    pub config: serde_json::Value,
    pub credential: C,
    pub oauth_session_id: Option<Uuid>,
    /// Core-owned OAuth lifecycle metadata; never embedded in provider config.
    pub oauth_driver: Option<String>,
    pub oauth_refresh_url: Option<String>,
}

pub struct BatchUpstreamAccountCredential {
    pub account_id: Uuid,
    pub result: Result<(UpstreamAccountView, UpstreamCredential), AppError>,
}

pub(crate) struct UpstreamAccountCredentialSnapshot {
    pub(crate) account: UpstreamAccountView,
    pub(crate) credential: UpstreamCredential,
    pub(crate) credential_active: bool,
    pub(crate) oauth_driver: Option<String>,
    pub(crate) oauth_refresh_url: Option<String>,
}

#[derive(Clone, Debug)]
pub struct UpdateUpstreamAccountInput {
    pub name: String,
    pub config: serde_json::Value,
    pub expected_updated_at: i64,
    pub expected_credential_generation: Option<i64>,
    pub credential: Option<UpstreamCredential>,
}

#[derive(Debug, serde::Serialize)]
pub struct UpstreamProviderNameUpdate {
    pub id: Uuid,
    pub tenant_id: Uuid,
    pub tenant_external_id: String,
    pub name: String,
    pub updated_at: i64,
}

impl Database {
    pub async fn create_upstream_account(
        &self,
        input: CreateUpstreamAccountInput,
        key_material: &[u8],
    ) -> Result<UpstreamAccountView, AppError> {
        self.create_upstream_account_with_transport(input, None, key_material)
            .await
    }

    pub(crate) async fn create_upstream_account_with_transport(
        &self,
        input: CreateUpstreamAccountInput,
        transport_group: Option<&crate::db::transport_proxy_management::OAuthGroupSnapshot>,
        key_material: &[u8],
    ) -> Result<UpstreamAccountView, AppError> {
        self.insert_upstream_account(input, transport_group, None, key_material)
            .await
    }

    pub(crate) async fn create_device_account(
        &self,
        input: CreateUpstreamAccountInput,
        catalog: &crate::provider::ProviderCatalog,
        key_material: &[u8],
    ) -> Result<UpstreamAccountView, AppError> {
        self.insert_upstream_account(input, None, Some(catalog), key_material)
            .await
    }

    pub(crate) async fn create_pending_http_api_key(
        &self,
        tenant_external_id: String,
        name: String,
        config: serde_json::Value,
        key_material: &[u8],
    ) -> Result<UpstreamAccountView, AppError> {
        self.insert_upstream_account(
            CreateUpstreamAccountInput {
                tenant_external_id,
                name,
                driver: "http-json".into(),
                config,
                credential: None::<UpstreamCredential>,
                oauth_session_id: None,
                oauth_driver: None,
                oauth_refresh_url: None,
            },
            None,
            None,
            key_material,
        )
        .await
    }

    async fn insert_upstream_account(
        &self,
        mut input: CreateUpstreamAccountInput<impl Into<Option<UpstreamCredential>>>,
        transport_group: Option<&crate::db::transport_proxy_management::OAuthGroupSnapshot>,
        device_catalog: Option<&crate::provider::ProviderCatalog>,
        key_material: &[u8],
    ) -> Result<UpstreamAccountView, AppError> {
        let credential = input.credential.into();
        validate_upstream_account_name(&input.name)?;
        if input
            .config
            .get(super::super::transport_proxy_management::CONFIG_KEY)
            .is_some()
        {
            return Err(AppError::BadRequest(
                "transport proxy binding is managed separately".into(),
            ));
        }
        let _ = validate_config(&input.config)?;
        if input.driver == crate::oauth::codex_device::PROVIDER_DRIVER
            && let Some((proxy_url, proxy_scope)) =
                credential.as_ref().and_then(UpstreamCredential::proxy)
        {
            if proxy_scope != crate::network::OutboundScope::Private {
                return Err(AppError::BadRequest(
                    "OpenAI Codex proxy endpoint is outside the approved private network".into(),
                ));
            }
            crate::provider::validate_codex_proxy_url(proxy_url)?;
        }
        let now = unix_millis();
        let account_id = Uuid::now_v7();
        let credential = if let Some(catalog) = device_catalog {
            let current = credential
                .as_ref()
                .ok_or_else(|| AppError::internal("missing_device_credential"))?;
            crate::oauth::refresh_recipe::reject_supplied_binding(current)?;
            let bound = crate::oauth::refresh_recipe::adopt_device_recipe(
                catalog,
                account_id,
                input.oauth_driver.as_deref().unwrap_or_default(),
                input.oauth_refresh_url.as_deref().unwrap_or_default(),
                current,
            )?
            .ok_or_else(|| AppError::internal("missing_device_binding"))?;
            Some(bound)
        } else {
            credential
        };
        let mut config_json = serde_json::to_string(&input.config)
            .map_err(|_| AppError::internal("accounts_create_upstream_account_with_transport_1"))?;
        let credential_ciphertext = credential
            .as_ref()
            .map(|c| seal_credential(c, key_material))
            .transpose()?;
        // Generation zero has no credential row. Credential-dependent readers
        // cannot select it, even before the first successful rotation.
        let (status, generation, auth_kind) = match &credential {
            Some(c) => ("active", 1_i64, c.auth_kind()),
            None => ("disabled", 0, "api_key"),
        };
        let credential_expires_at = credential.as_ref().and_then(UpstreamCredential::expires_at);
        let can_reauthorize = upstream_can_reauthorize(
            &input.driver,
            auth_kind,
            input.oauth_session_id.is_some().then_some("present"),
            input.oauth_driver.as_deref(),
        );
        let mut tx = self.begin_write_transaction().await?;
        if let Some(snapshot) = transport_group {
            let current = credential.as_ref().ok_or(AppError::Forbidden)?;
            if snapshot.tenant_external_id != input.tenant_external_id
                || input.oauth_driver.as_deref() != Some(crate::oauth::authorization_code::FLOW)
                || !crate::oauth::authorization_code::supports_managed_transport(current)
                || current.proxy()
                    != Some((
                        snapshot.proxy_url.as_str(),
                        crate::network::OutboundScope::Private,
                    ))
            {
                return Err(AppError::BadRequest(
                    "invalid OAuth transport group binding".into(),
                ));
            }
            crate::db::transport_proxy_management::lock_oauth_transport_group(&mut tx).await?;
            self.validate_oauth_transport_group_tx(&mut tx, snapshot, key_material)
                .await?;
        }

        let tenant_id =
            crate::db::tenants::resolve_tenant_id(&mut tx, &input.tenant_external_id, now, true)
                .await?;
        if input.driver == crate::oauth::managed::kimi::PROVIDER_DRIVER {
            super::native_oauth_imports::lock_native_oauth_import_tenant(
                self.backend,
                &mut tx,
                &tenant_id,
            )
            .await?;
        }
        if let Some(session_id) = input.oauth_session_id {
            let existing = sqlx::query(
                crate::db::routing::route_sql!("SELECT a.id, a.tenant_id, t.external_id AS tenant_external_id, a.name, a.notes, a.driver, a.auth_kind, a.config_json, a.status, a.credential_generation, a.oauth_session_id, a.oauth_driver, a.oauth_refresh_url, a.created_at, a.updated_at, c.expires_at, (SELECT COUNT(DISTINCT candidate.model_route_id) FROM ", " candidate JOIN model_routes counted_route ON counted_route.tenant_id = candidate.tenant_id AND counted_route.id = candidate.model_route_id AND counted_route.archived_at IS NULL WHERE candidate.tenant_id = a.tenant_id AND candidate.upstream_account_id = a.id) AS route_count FROM upstream_accounts a JOIN tenants t ON t.id = a.tenant_id JOIN upstream_credentials c ON c.upstream_account_id = a.id AND c.generation = a.credential_generation WHERE a.oauth_session_id = $1"),
            )
            .bind(session_id.to_string())
            .fetch_optional(&mut *tx)
            .await?;
            if let Some(existing) = existing {
                tx.commit().await?;
                return upstream_account_view(existing);
            }
        }
        if sqlx::query("SELECT id FROM upstream_accounts WHERE tenant_id = $1 AND name = $2")
            .bind(&tenant_id)
            .bind(input.name.trim())
            .fetch_optional(&mut *tx)
            .await?
            .is_some()
        {
            return Err(AppError::Conflict(
                "another upstream provider already uses this name".into(),
            ));
        }
        sqlx::query(
            "INSERT INTO upstream_accounts (id, tenant_id, name, driver, auth_kind, config_json, status, credential_generation, oauth_session_id, oauth_driver, oauth_refresh_url, created_at, updated_at) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)",
        )
        .bind(account_id.to_string())
        .bind(&tenant_id)
        .bind(input.name.trim())
        .bind(&input.driver)
        .bind(auth_kind)
        .bind(config_json)
        .bind(status)
        .bind(generation)
        .bind(input.oauth_session_id.map(|id| id.to_string()))
        .bind(&input.oauth_driver)
        .bind(&input.oauth_refresh_url)
        .bind(now)
        .bind(now)
        .execute(&mut *tx)
        .await?;
        if let Some(credential_ciphertext) = credential_ciphertext {
            sqlx::query(
            "INSERT INTO upstream_credentials (id, upstream_account_id, generation, credential_ciphertext, expires_at, created_at) VALUES ($1, $2, 1, $3, $4, $5)",
        )
        .bind(Uuid::now_v7().to_string())
        .bind(account_id.to_string())
        .bind(credential_ciphertext)
        .bind(credential_expires_at)
        .bind(now)
        .execute(&mut *tx)
        .await?;
        }
        if let Some(snapshot) = transport_group {
            let stamp = self
                .install_oauth_transport_group_tx(&mut tx, account_id, snapshot, key_material)
                .await?;
            input
                .config
                .as_object_mut()
                .ok_or(AppError::internal("accounts_site_1"))?
                .insert(
                    crate::db::transport_proxy_management::CONFIG_KEY.into(),
                    serde_json::to_value(stamp)
                        .map_err(|_| AppError::internal("accounts_site_1"))?,
                );
            config_json = input.config.to_string();
            sqlx::query("UPDATE upstream_accounts SET config_json = $1 WHERE id = $2")
                .bind(config_json)
                .bind(account_id.to_string())
                .execute(&mut *tx)
                .await?;
        }
        tx.commit().await?;

        let mut view = UpstreamAccountView {
            id: account_id,
            tenant_id: parse_uuid(tenant_id)?,
            tenant_external_id: Some(input.tenant_external_id.clone()),
            name: input.name.trim().to_owned(),
            driver: input.driver.clone(),
            auth_kind: auth_kind.to_owned(),
            connection_method: upstream_connection_method(&input.driver, auth_kind),
            notes: None,
            credential_generation: generation,
            status: status.to_owned(),
            config: input.config,
            credential_expires_at,
            has_proxy: false,
            proxy_scheme: None,
            proxy_remote_dns: false,
            proxy_label: None,
            proxy_fingerprint: None,
            can_update_transport_proxy: credential
                .as_ref()
                .is_some_and(UpstreamCredential::supports_transport_proxy),
            import_source_identity_hash: None,
            import_source_document_sha256: None,
            can_refresh: auth_kind == "oauth"
                && input.oauth_session_id.is_some()
                && input.oauth_refresh_url.is_some(),
            can_rotate: auth_kind != "none",
            can_reauthorize,
            route_count: 0,
            created_at: now,
            updated_at: now,
        };
        if let Some(credential) = credential {
            view.attach_proxy_metadata(&credential, key_material)?;
        }
        Ok(view)
    }
    pub async fn upstream_account_with_credential(
        &self,
        account_id: Uuid,
        key_material: &[u8],
    ) -> Result<(UpstreamAccountView, UpstreamCredential), AppError> {
        let row = sqlx::query(
            crate::db::routing::route_sql!("SELECT a.id, a.tenant_id, t.external_id AS tenant_external_id, a.name, a.notes, a.driver, a.auth_kind, a.config_json, a.status, a.credential_generation, a.oauth_session_id, a.oauth_driver, a.oauth_refresh_url, a.created_at, a.updated_at, c.expires_at, c.credential_ciphertext, (SELECT COUNT(DISTINCT candidate.model_route_id) FROM ", " candidate JOIN model_routes counted_route ON counted_route.tenant_id = candidate.tenant_id AND counted_route.id = candidate.model_route_id AND counted_route.archived_at IS NULL WHERE candidate.tenant_id = a.tenant_id AND candidate.upstream_account_id = a.id) AS route_count FROM upstream_accounts a JOIN tenants t ON t.id = a.tenant_id JOIN upstream_credentials c ON c.upstream_account_id = a.id AND c.generation = a.credential_generation AND c.revoked_at IS NULL WHERE a.id = $1"),
        )
        .bind(account_id.to_string())
        .fetch_optional(&self.pool)
        .await?
        .ok_or(AppError::NotFound)?;
        let ciphertext: String = row.try_get("credential_ciphertext")?;
        let credential = open_credential(&ciphertext, key_material)?;
        let mut account = upstream_account_view(row)?;
        account.config = credential.hydrate_provider_adapter_config(account.config)?;
        Ok((account, credential))
    }

    fn selected_accounts(&self) -> &'static str {
        match self.backend {
            DatabaseBackend::PostgreSql => {
                "SELECT selected.item FROM jsonb_array_elements_text(CAST($2 AS jsonb)) AS selected(item)"
            }
            DatabaseBackend::Sqlite => "SELECT value FROM json_each($2)",
        }
    }

    /// Check the full direct membership before disclosing any driver. Never
    /// fetch credentials just to validate a route's protocol.
    pub(crate) async fn route_account_drivers(
        &self,
        tenant: &str,
        ids: &[Uuid],
    ) -> Result<Vec<String>, AppError> {
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        let query = format!(
            "SELECT a.driver FROM upstream_accounts a JOIN tenants t ON t.id=a.tenant_id
             WHERE t.external_id=$1 AND a.id IN ({}) ORDER BY a.driver",
            self.selected_accounts()
        );
        let mut drivers = sqlx::query_scalar::<_, String>(sqlx::AssertSqlSafe(query))
            .bind(tenant)
            .bind(serde_json::to_string(ids).map_err(|_| AppError::internal("route_account_ids"))?)
            .fetch_all(&self.pool)
            .await?;
        if drivers.len() != ids.len() {
            return Err(AppError::Forbidden);
        }
        drivers.dedup();
        Ok(drivers)
    }

    /// Loads one bounded operator page of accounts and current credentials in
    /// one statement. The optional tenant is taken from the authenticated
    /// service scope; callers never supply a second tenant selector in the
    /// batch body.
    pub async fn upstream_accounts_with_credentials_batch(
        &self,
        account_ids: &[Uuid],
        tenant_external_id: Option<&str>,
        key_material: &[u8],
    ) -> Result<Vec<BatchUpstreamAccountCredential>, AppError> {
        if account_ids.is_empty() {
            return Ok(Vec::new());
        }
        let account_ids = serde_json::to_string(account_ids).map_err(|_| {
            AppError::internal("accounts_upstream_accounts_with_credentials_batch_1")
        })?;
        let statement = format!(
            crate::db::routing::route_sql!(
                "SELECT a.id, a.tenant_id, t.external_id AS tenant_external_id, a.name, a.notes, a.driver, a.auth_kind, a.config_json, a.status, a.credential_generation, a.oauth_session_id, a.oauth_driver, a.oauth_refresh_url, a.created_at, a.updated_at, c.expires_at, c.credential_ciphertext, (SELECT COUNT(DISTINCT candidate.model_route_id) FROM ",
                " candidate JOIN model_routes counted_route ON counted_route.tenant_id = candidate.tenant_id AND counted_route.id = candidate.model_route_id AND counted_route.archived_at IS NULL WHERE candidate.tenant_id = a.tenant_id AND candidate.upstream_account_id = a.id) AS route_count FROM upstream_accounts a JOIN tenants t ON t.id = a.tenant_id LEFT JOIN upstream_credentials c ON c.upstream_account_id = a.id AND c.generation = a.credential_generation AND c.revoked_at IS NULL WHERE ($1 = '' OR t.external_id = $1) AND a.id IN ({selected_accounts}) ORDER BY a.id"
            ),
            selected_accounts = self.selected_accounts()
        );
        // `selected_accounts` is chosen solely from these two audited static
        // fragments above; every caller-controlled value remains a bind.
        let rows = sqlx::query(sqlx::AssertSqlSafe(statement))
            .bind(tenant_external_id.unwrap_or_default())
            .bind(account_ids)
            .fetch_all(&self.pool)
            .await?;
        rows.into_iter()
            .map(|row| {
                let account_id = parse_uuid(row.try_get("id")?)?;
                let ciphertext: Option<String> = row.try_get("credential_ciphertext")?;
                let result = upstream_account_view(row).and_then(|mut account| {
                    ciphertext.ok_or(AppError::NotFound).and_then(|ciphertext| {
                        let credential = open_credential(&ciphertext, key_material)?;
                        account.config =
                            credential.hydrate_provider_adapter_config(account.config)?;
                        Ok((account, credential))
                    })
                });
                Ok(BatchUpstreamAccountCredential { account_id, result })
            })
            .collect()
    }

    /// Control-plane read of the current generation, including a locally
    /// revoked OAuth credential retained for stable-identity reauthorization.
    /// Callers must inspect the boolean before treating it as routable.
    pub async fn upstream_account_with_current_credential(
        &self,
        account_id: Uuid,
        key_material: &[u8],
    ) -> Result<
        (
            UpstreamAccountView,
            UpstreamCredential,
            bool,
            Option<String>,
        ),
        AppError,
    > {
        let snapshot = self
            .upstream_account_credential_snapshot(account_id, key_material)
            .await?;
        Ok((
            snapshot.account,
            snapshot.credential,
            snapshot.credential_active,
            snapshot.oauth_driver,
        ))
    }

    pub(crate) async fn upstream_account_credential_snapshot(
        &self,
        account_id: Uuid,
        key_material: &[u8],
    ) -> Result<UpstreamAccountCredentialSnapshot, AppError> {
        let row = sqlx::query(
            crate::db::routing::route_sql!("SELECT a.id, a.tenant_id, t.external_id AS tenant_external_id, a.name, a.notes, a.driver, a.auth_kind, a.config_json, a.status, a.credential_generation, a.oauth_session_id, a.oauth_driver, a.oauth_refresh_url, a.created_at, a.updated_at, c.expires_at, c.credential_ciphertext, c.revoked_at, (SELECT COUNT(DISTINCT candidate.model_route_id) FROM ", " candidate JOIN model_routes counted_route ON counted_route.tenant_id = candidate.tenant_id AND counted_route.id = candidate.model_route_id AND counted_route.archived_at IS NULL WHERE candidate.tenant_id = a.tenant_id AND candidate.upstream_account_id = a.id) AS route_count FROM upstream_accounts a JOIN tenants t ON t.id = a.tenant_id JOIN upstream_credentials c ON c.upstream_account_id = a.id AND c.generation = a.credential_generation WHERE a.id = $1"),
        )
        .bind(account_id.to_string())
        .fetch_optional(&self.pool)
        .await?
        .ok_or(AppError::NotFound)?;
        let ciphertext: String = row.try_get("credential_ciphertext")?;
        let active = row.try_get::<Option<i64>, _>("revoked_at")?.is_none();
        let oauth_driver = row.try_get("oauth_driver")?;
        let oauth_refresh_url = row.try_get("oauth_refresh_url")?;
        let credential = open_credential(&ciphertext, key_material)?;
        let mut view = upstream_account_view(row)?;
        view.config = credential.hydrate_provider_adapter_config(view.config)?;
        view.can_update_transport_proxy = active && credential.supports_transport_proxy();
        Ok(UpstreamAccountCredentialSnapshot {
            account: view,
            credential,
            credential_active: active,
            oauth_driver,
            oauth_refresh_url,
        })
    }

    /// Reads the encrypted identity-bearing OAuth credential for a
    /// reauthorization comparison. Unlike inference lookup, this deliberately
    /// includes a locally revoked current generation so a disconnected stable
    /// account cannot be rebound to a different external identity.
    pub async fn upstream_oauth_identity_credential(
        &self,
        account_id: Uuid,
        key_material: &[u8],
    ) -> Result<UpstreamCredential, AppError> {
        let row = sqlx::query(
            "SELECT c.credential_ciphertext FROM upstream_accounts a JOIN upstream_credentials c ON c.upstream_account_id = a.id AND c.generation = a.credential_generation WHERE a.id = $1 AND a.auth_kind = 'oauth'",
        )
        .bind(account_id.to_string())
        .fetch_optional(&self.pool)
        .await?
        .ok_or(AppError::NotFound)?;
        let ciphertext: String = row.try_get("credential_ciphertext")?;
        open_credential(&ciphertext, key_material)
    }
    pub async fn rename_upstream_account(
        &self,
        account_id: Uuid,
        tenant_external_id: &str,
        name: &str,
        expected_updated_at: i64,
    ) -> Result<UpstreamProviderNameUpdate, AppError> {
        validate_upstream_account_name(name)?;
        let name = name.trim();
        let mut tx = self.begin_write_transaction().await?;
        let select = match self.backend {
            DatabaseBackend::PostgreSql => {
                "SELECT a.tenant_id, a.updated_at FROM upstream_accounts a JOIN tenants t ON t.id = a.tenant_id WHERE a.id = $1 AND t.external_id = $2 FOR UPDATE OF a"
            }
            DatabaseBackend::Sqlite => {
                "SELECT a.tenant_id, a.updated_at FROM upstream_accounts a JOIN tenants t ON t.id = a.tenant_id WHERE a.id = $1 AND t.external_id = $2"
            }
        };
        let current = sqlx::query(select)
            .bind(account_id.to_string())
            .bind(tenant_external_id)
            .fetch_optional(&mut *tx)
            .await?
            .ok_or(AppError::NotFound)?;
        let tenant_id: String = current.try_get("tenant_id")?;
        let receipt_tenant_id = Uuid::parse_str(&tenant_id)
            .map_err(|_| AppError::internal("accounts_rename_upstream_account_1"))?;
        let current_updated_at: i64 = current.try_get("updated_at")?;
        if current_updated_at != expected_updated_at {
            return Err(AppError::Conflict(
                "reload the upstream provider before saving it again".into(),
            ));
        }
        if sqlx::query(
            "SELECT id FROM upstream_accounts WHERE tenant_id = $1 AND name = $2 AND id <> $3",
        )
        .bind(&tenant_id)
        .bind(name)
        .bind(account_id.to_string())
        .fetch_optional(&mut *tx)
        .await?
        .is_some()
        {
            return Err(AppError::Conflict(
                "another upstream provider already uses this name".into(),
            ));
        }
        let updated_at = unix_millis().max(current_updated_at.saturating_add(1));
        let changed = sqlx::query(
            "UPDATE upstream_accounts SET name = $1, updated_at = $2 WHERE id = $3 AND tenant_id = $4 AND updated_at = $5",
        )
        .bind(name)
        .bind(updated_at)
        .bind(account_id.to_string())
        .bind(&tenant_id)
        .bind(expected_updated_at)
        .execute(&mut *tx)
        .await
        .map_err(|error| {
            if error
                .as_database_error()
                .is_some_and(|error| error.is_unique_violation())
            {
                AppError::Conflict("another upstream provider already uses this name".into())
            } else {
                AppError::from(error)
            }
        })?;
        if changed.rows_affected() != 1 {
            return Err(AppError::Conflict(
                "reload the upstream provider before saving it again".into(),
            ));
        }
        let receipt = UpstreamProviderNameUpdate {
            id: account_id,
            tenant_id: receipt_tenant_id,
            tenant_external_id: tenant_external_id.to_owned(),
            name: name.to_owned(),
            updated_at,
        };
        tx.commit().await?;
        Ok(receipt)
    }

    pub async fn get_upstream_account_notes(
        &self,
        account_id: Uuid,
        tenant_external_id: &str,
    ) -> Result<UpstreamAccountNotes, AppError> {
        let row = sqlx::query(
            "SELECT a.notes, a.updated_at FROM upstream_accounts a JOIN tenants t ON t.id = a.tenant_id WHERE a.id = $1 AND t.external_id = $2",
        )
        .bind(account_id.to_string())
        .bind(tenant_external_id)
        .fetch_optional(&self.pool)
        .await?
        .ok_or(AppError::NotFound)?;
        Ok(UpstreamAccountNotes {
            id: account_id,
            notes: row.try_get("notes")?,
            notes_format: "markdown",
            updated_at: row.try_get("updated_at")?,
        })
    }

    pub async fn update_upstream_account_notes(
        &self,
        account_id: Uuid,
        tenant_external_id: &str,
        notes: Option<String>,
        expected_updated_at: i64,
    ) -> Result<UpstreamAccountNotes, AppError> {
        let notes = validate_upstream_account_notes(notes)?;
        let mut tx = self.begin_write_transaction().await?;
        let select = match self.backend {
            DatabaseBackend::PostgreSql => {
                "SELECT a.updated_at FROM upstream_accounts a JOIN tenants t ON t.id = a.tenant_id WHERE a.id = $1 AND t.external_id = $2 FOR UPDATE OF a"
            }
            DatabaseBackend::Sqlite => {
                "SELECT a.updated_at FROM upstream_accounts a JOIN tenants t ON t.id = a.tenant_id WHERE a.id = $1 AND t.external_id = $2"
            }
        };
        let current = sqlx::query(select)
            .bind(account_id.to_string())
            .bind(tenant_external_id)
            .fetch_optional(&mut *tx)
            .await?
            .ok_or(AppError::NotFound)?;
        let current_updated_at: i64 = current.try_get("updated_at")?;
        if current_updated_at != expected_updated_at {
            return Err(AppError::Conflict(
                "reload the upstream provider before saving its notes again".into(),
            ));
        }
        let updated_at = unix_millis().max(current_updated_at.saturating_add(1));
        let changed = sqlx::query(
            "UPDATE upstream_accounts SET notes = $1, updated_at = $2 WHERE id = $3 AND updated_at = $4",
        )
        .bind(&notes)
        .bind(updated_at)
        .bind(account_id.to_string())
        .bind(expected_updated_at)
        .execute(&mut *tx)
        .await?;
        if changed.rows_affected() != 1 {
            return Err(AppError::Conflict(
                "reload the upstream provider before saving its notes again".into(),
            ));
        }
        tx.commit().await?;
        Ok(UpstreamAccountNotes {
            id: account_id,
            notes,
            notes_format: "markdown",
            updated_at,
        })
    }

    pub async fn update_upstream_account(
        &self,
        account_id: Uuid,
        tenant_external_id: &str,
        input: UpdateUpstreamAccountInput,
        key_material: &[u8],
    ) -> Result<UpstreamAccountView, AppError> {
        self.update_account_with_digest_migration(
            account_id,
            tenant_external_id,
            input,
            key_material,
            None,
        )
        .await
    }

    pub(crate) async fn update_account_with_digest_migration(
        &self,
        account_id: Uuid,
        tenant_external_id: &str,
        mut input: UpdateUpstreamAccountInput,
        key_material: &[u8],
        migrate_from: Option<&str>,
    ) -> Result<UpstreamAccountView, AppError> {
        validate_upstream_account_name(&input.name)?;
        let credential_ciphertext = input
            .credential
            .as_ref()
            .map(|credential| seal_credential(credential, key_material))
            .transpose()?;
        let mut tx = self.begin_write_transaction().await?;
        let select = match self.backend {
            DatabaseBackend::PostgreSql => {
                crate::db::routing::route_sql!(
                    "SELECT a.id, a.tenant_id, t.external_id AS tenant_external_id, a.name, a.notes, a.driver, a.auth_kind, a.config_json, a.status, a.credential_generation, a.oauth_session_id, a.oauth_driver, a.oauth_refresh_url, a.created_at, a.updated_at, c.expires_at, (SELECT COUNT(DISTINCT candidate.model_route_id) FROM ",
                    " candidate JOIN model_routes counted_route ON counted_route.tenant_id = candidate.tenant_id AND counted_route.id = candidate.model_route_id AND counted_route.archived_at IS NULL WHERE candidate.tenant_id = a.tenant_id AND candidate.upstream_account_id = a.id) AS route_count FROM upstream_accounts a JOIN tenants t ON t.id = a.tenant_id LEFT JOIN upstream_credentials c ON c.upstream_account_id = a.id AND c.generation = a.credential_generation AND c.revoked_at IS NULL WHERE a.id = $1 AND t.external_id = $2 FOR UPDATE OF a"
                )
            }
            DatabaseBackend::Sqlite => {
                crate::db::routing::route_sql!(
                    "SELECT a.id, a.tenant_id, t.external_id AS tenant_external_id, a.name, a.notes, a.driver, a.auth_kind, a.config_json, a.status, a.credential_generation, a.oauth_session_id, a.oauth_driver, a.oauth_refresh_url, a.created_at, a.updated_at, c.expires_at, (SELECT COUNT(DISTINCT candidate.model_route_id) FROM ",
                    " candidate JOIN model_routes counted_route ON counted_route.tenant_id = candidate.tenant_id AND counted_route.id = candidate.model_route_id AND counted_route.archived_at IS NULL WHERE candidate.tenant_id = a.tenant_id AND candidate.upstream_account_id = a.id) AS route_count FROM upstream_accounts a JOIN tenants t ON t.id = a.tenant_id LEFT JOIN upstream_credentials c ON c.upstream_account_id = a.id AND c.generation = a.credential_generation AND c.revoked_at IS NULL WHERE a.id = $1 AND t.external_id = $2"
                )
            }
        };
        let current = sqlx::query(select)
            .bind(account_id.to_string())
            .bind(tenant_external_id)
            .fetch_optional(&mut *tx)
            .await?
            .ok_or(AppError::NotFound)?;
        let current_view = upstream_account_view(current)?;
        let stamp_key = super::super::transport_proxy_management::CONFIG_KEY;
        if let Some(stamp) = current_view.config.get(stamp_key) {
            input
                .config
                .as_object_mut()
                .ok_or(AppError::internal("accounts_update_upstream_account_1"))?
                .insert(stamp_key.into(), stamp.clone());
        } else if input.config.get(stamp_key).is_some() {
            return Err(AppError::BadRequest(
                "transport proxy binding is managed separately".into(),
            ));
        }
        let config_json = serde_json::to_string(&input.config)
            .map_err(|_| AppError::internal("accounts_update_upstream_account_1"))?;
        #[cfg(test)]
        self.pause_oauth_refresh_write_phase(
            account_id,
            super::super::OAuthRefreshWritePhase::ProviderConfigUpdate,
        )
        .await;
        let unchanged = current_view.name == input.name.trim()
            && current_view.config == input.config
            && credential_ciphertext.is_none();
        let checks_credential_generation =
            input.expected_credential_generation.is_some() || credential_ciphertext.is_some();
        if current_view.updated_at != input.expected_updated_at
            && (!unchanged || checks_credential_generation)
        {
            return Err(AppError::Conflict(
                "reload the upstream provider before saving it again".into(),
            ));
        }
        if checks_credential_generation
            && input.expected_credential_generation != Some(current_view.credential_generation)
        {
            return Err(AppError::Conflict(
                "upstream credential changed while saving provider configuration; retry".into(),
            ));
        }
        if unchanged {
            tx.commit().await?;
            return Ok(current_view);
        }
        let duplicate = sqlx::query(
            "SELECT id FROM upstream_accounts WHERE tenant_id = $1 AND name = $2 AND id <> $3",
        )
        .bind(current_view.tenant_id.to_string())
        .bind(input.name.trim())
        .bind(account_id.to_string())
        .fetch_optional(&mut *tx)
        .await?
        .is_some();
        if duplicate {
            return Err(AppError::Conflict(
                "another upstream provider already uses this name".into(),
            ));
        }
        let now = unix_millis();
        let updated_at = now.max(current_view.updated_at.saturating_add(1));
        let mut credential_generation = current_view.credential_generation;
        if let (Some(source), Some(replacement)) = (migrate_from, input.credential.as_ref()) {
            // A digest migration is metadata-only. Never reuse a generation for
            // caller-supplied secrets or allow a claimed refresh to restore an old grant.
            // The dispatch fence checks ownership, not expiry. Retire only an
            // expired, unsent claim under the account lock so its old owner
            // cannot dispatch after the metadata-only migration commits.
            sqlx::query(
                "DELETE FROM upstream_oauth_refresh_leases WHERE account_id = $1 AND credential_generation = $2 AND lease_expires_at <= $3 AND request_started_at IS NULL AND pending_credential_ciphertext IS NULL",
            )
            .bind(account_id.to_string())
            .bind(credential_generation)
            .bind(now)
            .execute(&mut *tx).await?;
            let busy = sqlx::query(
                "SELECT 1 FROM upstream_oauth_refresh_leases WHERE account_id = $1 AND credential_generation = $2",
            )
            .bind(account_id.to_string())
            .bind(credential_generation)
            .fetch_optional(&mut *tx).await?.is_some();
            if busy {
                return Err(AppError::Conflict(
                    "drain OAuth refresh before migrating its package".into(),
                ));
            }
            let previous: String = sqlx::query_scalar(
                "SELECT credential_ciphertext FROM upstream_credentials WHERE upstream_account_id = $1 AND generation = $2 AND revoked_at IS NULL",
            )
            .bind(account_id.to_string())
            .bind(credential_generation)
            .fetch_optional(&mut *tx).await?.ok_or(AppError::NotFound)?;
            let mut stored = open_credential(&previous, key_material)?;
            use crate::oauth::refresh_recipe::{BINDING_KEY, binding};
            let conflict = || AppError::Conflict("OAuth package migration source changed".into());
            let old = binding(stored.adapter_state())?.ok_or_else(conflict)?;
            let new = binding(replacement.adapter_state())?.ok_or_else(conflict)?;
            if old.package_digest != source
                || old.account_id != account_id
                || new.account_id != account_id
                || old.package_id != new.package_id
                || old.recipe_id != new.recipe_id
            {
                return Err(conflict());
            }
            let UpstreamCredential::OAuth {
                adapter_state: Some(state),
                ..
            } = &mut stored
            else {
                return Err(conflict());
            };
            state[BINDING_KEY]["package_digest"] = serde_json::Value::String(new.package_digest);
            let changed = sqlx::query(
                "UPDATE upstream_credentials SET credential_ciphertext = $1 WHERE upstream_account_id = $2 AND generation = $3 AND revoked_at IS NULL AND credential_ciphertext = $4",
            )
            .bind(seal_credential(&stored, key_material)?)
            .bind(account_id.to_string())
            .bind(credential_generation)
            .bind(previous)
            .execute(&mut *tx).await?;
            if changed.rows_affected() != 1 {
                return Err(conflict());
            }
        } else if let Some(ciphertext) = credential_ciphertext {
            let refresh_in_flight = sqlx::query(
                "SELECT 1 FROM upstream_oauth_refresh_leases WHERE account_id = $1 AND credential_generation = $2 AND (request_started_at IS NOT NULL OR pending_credential_ciphertext IS NOT NULL)",
            )
            .bind(account_id.to_string())
            .bind(current_view.credential_generation)
            .fetch_optional(&mut *tx)
            .await?
            .is_some();
            if refresh_in_flight {
                return Err(AppError::Conflict(
                    "OAuth refresh is in progress; retry the provider configuration update".into(),
                ));
            }
            credential_generation = current_view.credential_generation.saturating_add(1);
            let revoked = sqlx::query(
                "UPDATE upstream_credentials SET revoked_at = $1 WHERE upstream_account_id = $2 AND generation = $3 AND revoked_at IS NULL",
            )
            .bind(now)
            .bind(account_id.to_string())
            .bind(current_view.credential_generation)
            .execute(&mut *tx)
            .await?;
            if revoked.rows_affected() != 1 {
                return Err(AppError::Conflict(
                    "upstream credential changed while saving provider configuration; retry".into(),
                ));
            }
            sqlx::query(
                "INSERT INTO upstream_credentials (id, upstream_account_id, generation, credential_ciphertext, expires_at, created_at) VALUES ($1, $2, $3, $4, $5, $6)",
            )
            .bind(Uuid::now_v7().to_string())
            .bind(account_id.to_string())
            .bind(credential_generation)
            .bind(ciphertext)
            .bind(input.credential.as_ref().and_then(UpstreamCredential::expires_at))
            .bind(now)
            .execute(&mut *tx)
            .await?;
        }
        let changed = sqlx::query(
            "UPDATE upstream_accounts SET name = $1, config_json = $2, credential_generation = $3, updated_at = $4 WHERE id = $5 AND tenant_id = $6 AND updated_at = $7 AND credential_generation = $8",
        )
        .bind(input.name.trim())
        .bind(config_json)
        .bind(credential_generation)
        .bind(updated_at)
        .bind(account_id.to_string())
        .bind(current_view.tenant_id.to_string())
        .bind(input.expected_updated_at)
        .bind(current_view.credential_generation)
        .execute(&mut *tx)
        .await?;
        if changed.rows_affected() != 1 {
            return Err(AppError::Conflict(
                "reload the upstream provider before saving it again".into(),
            ));
        }
        tx.commit().await?;
        Ok(UpstreamAccountView {
            name: input.name.trim().to_owned(),
            config: input.config,
            credential_generation,
            updated_at,
            ..current_view
        })
    }
    #[cfg(all(test, feature = "experimental-plugin-revisions"))]
    pub(crate) async fn expire_refresh_migration_fixture(&self, account_id: Uuid) {
        let changed = sqlx::query(
            "UPDATE upstream_oauth_refresh_leases SET lease_expires_at = 0 WHERE account_id = $1",
        )
        .bind(account_id.to_string())
        .execute(&self.pool)
        .await
        .unwrap();
        assert_eq!(changed.rows_affected(), 1);
    }

    pub async fn set_upstream_account_status(
        &self,
        account_id: Uuid,
        tenant_external_id: &str,
        status: &str,
        expected_updated_at: i64,
    ) -> Result<UpstreamAccountView, AppError> {
        if !matches!(status, "active" | "disabled") {
            return Err(AppError::BadRequest(
                "upstream provider status must be active or disabled".into(),
            ));
        }
        let mut tx = self.begin_write_transaction().await?;
        let current = sqlx::query(
            crate::db::routing::route_sql!("SELECT a.id, a.tenant_id, t.external_id AS tenant_external_id, a.name, a.notes, a.driver, a.auth_kind, a.config_json, a.status, a.credential_generation, a.oauth_session_id, a.oauth_driver, a.oauth_refresh_url, a.created_at, a.updated_at, c.expires_at, (SELECT COUNT(DISTINCT candidate.model_route_id) FROM ", " candidate JOIN model_routes counted_route ON counted_route.tenant_id = candidate.tenant_id AND counted_route.id = candidate.model_route_id AND counted_route.archived_at IS NULL WHERE candidate.tenant_id = a.tenant_id AND candidate.upstream_account_id = a.id) AS route_count FROM upstream_accounts a JOIN tenants t ON t.id = a.tenant_id LEFT JOIN upstream_credentials c ON c.upstream_account_id = a.id AND c.generation = a.credential_generation AND c.revoked_at IS NULL WHERE a.id = $1 AND t.external_id = $2"),
        )
        .bind(account_id.to_string())
        .bind(tenant_external_id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(AppError::NotFound)?;
        let mut view = upstream_account_view(current)?;
        if view.status == status {
            tx.commit().await?;
            return Ok(view);
        }
        if status == "active" && view.credential_generation == 0 {
            return Err(AppError::Conflict(
                "set an API key before enabling this upstream".into(),
            ));
        }
        if view.updated_at != expected_updated_at {
            return Err(AppError::Conflict(
                "reload the upstream provider before changing its status".into(),
            ));
        }
        let updated_at = unix_millis().max(view.updated_at.saturating_add(1));
        let changed = sqlx::query(
            "UPDATE upstream_accounts SET status = $1, updated_at = $2 WHERE id = $3 AND tenant_id = $4 AND updated_at = $5",
        )
        .bind(status)
        .bind(updated_at)
        .bind(account_id.to_string())
        .bind(view.tenant_id.to_string())
        .bind(expected_updated_at)
        .execute(&mut *tx)
        .await?;
        if changed.rows_affected() != 1 {
            return Err(AppError::Conflict(
                "reload the upstream provider before changing its status".into(),
            ));
        }
        tx.commit().await?;
        view.status = status.to_owned();
        view.updated_at = updated_at;
        Ok(view)
    }

    /// Read the actual deletion constraints for one upstream identity. This is
    /// deliberately a read-only preview: DELETE repeats these checks in its
    /// transaction so a concurrent relation write cannot turn this result into
    /// permission to remove the account. Request and generation counts remain
    /// visible as immutable facts, but do not retain the live account entity:
    /// DELETE snapshots its safe metadata before physical removal.
    pub async fn upstream_deletion_readiness(
        &self,
        account_id: Uuid,
        tenant_external_id: &str,
    ) -> Result<UpstreamDeletionReadiness, AppError> {
        let account = sqlx::query(
            "SELECT a.tenant_id, a.status FROM upstream_accounts a JOIN tenants t ON t.id = a.tenant_id WHERE a.id = $1 AND t.external_id = $2",
        )
        .bind(account_id.to_string())
        .bind(tenant_external_id)
        .fetch_optional(&self.pool)
        .await?
        .ok_or(AppError::NotFound)?;
        let tenant_id: String = account.try_get("tenant_id")?;
        let (
            model_route_count,
            request_history_count,
            generation_history_count,
            imported_for_audit,
        ) = upstream_deletion_dependency_counts(&self.pool, &tenant_id, account_id).await?;
        let requires_disabled = account.try_get::<String, _>("status")? != "disabled";
        let can_delete = !requires_disabled && model_route_count == 0 && !imported_for_audit;
        Ok(UpstreamDeletionReadiness {
            requires_disabled,
            model_route_count,
            request_history_count,
            generation_history_count,
            imported_for_audit,
            can_delete,
        })
    }

    pub async fn delete_upstream_account(
        &self,
        account_id: Uuid,
        tenant_external_id: &str,
        expected_updated_at: i64,
    ) -> Result<(), AppError> {
        let mut tx = self.begin_write_transaction().await?;
        let account = sqlx::query(
            "SELECT a.tenant_id, a.status, a.updated_at FROM upstream_accounts a JOIN tenants t ON t.id = a.tenant_id WHERE a.id = $1 AND t.external_id = $2",
        )
        .bind(account_id.to_string())
        .bind(tenant_external_id)
        .fetch_optional(&mut *tx)
        .await?;
        let Some(account) = account else {
            tx.commit().await?;
            return Ok(());
        };
        if account.try_get::<String, _>("status")? != "disabled" {
            return Err(AppError::Conflict(
                "disable the upstream provider before deleting it".into(),
            ));
        }
        if account.try_get::<i64, _>("updated_at")? != expected_updated_at {
            return Err(AppError::Conflict(
                "reload the upstream provider before deleting it".into(),
            ));
        }
        let tenant_id: String = account.try_get("tenant_id")?;
        let (has_model_routes, imported_for_audit) =
            upstream_deletion_blockers(&mut *tx, &tenant_id, account_id).await?;
        if imported_for_audit {
            return Err(AppError::Conflict(
                "imported upstream providers are retained for audit and cannot be deleted".into(),
            ));
        }
        if has_model_routes {
            return Err(AppError::Conflict(
                "the upstream provider still has model routes and must be retained".into(),
            ));
        }
        let deleted_at = unix_millis();
        let snapshotted = sqlx::query(
            "INSERT INTO deleted_upstream_account_snapshots (upstream_account_id, tenant_id, name, driver, auth_kind, credential_generation, created_at, deleted_at) SELECT id, tenant_id, name, driver, auth_kind, credential_generation, created_at, $1 FROM upstream_accounts WHERE id = $2 AND tenant_id = $3 AND status = 'disabled' AND updated_at = $4 ON CONFLICT(upstream_account_id) DO NOTHING",
        )
        .bind(deleted_at)
        .bind(account_id.to_string())
        .bind(&tenant_id)
        .bind(expected_updated_at)
        .execute(&mut *tx)
        .await?;
        if snapshotted.rows_affected() != 1 {
            return Err(AppError::Conflict(
                "reload the upstream provider before deleting it".into(),
            ));
        }
        sqlx::query("DELETE FROM upstream_credentials WHERE upstream_account_id = $1")
            .bind(account_id.to_string())
            .execute(&mut *tx)
            .await?;
        sqlx::query(
            "DELETE FROM credential_rotation_replays WHERE resource_id = $1 AND resource_kind IN ($2, $3, $4)",
        )
        .bind(account_id.to_string())
        .bind(UPSTREAM_CREDENTIAL_ROTATION_RESOURCE)
        .bind(UPSTREAM_OAUTH_REFRESH_RESOURCE)
        .bind(UPSTREAM_TRANSPORT_PROXY_ROTATION_RESOURCE)
        .execute(&mut *tx)
        .await?;
        let deleted = sqlx::query(sqlx::AssertSqlSafe(format!(
            "DELETE FROM upstream_accounts WHERE id = $1 AND tenant_id = $2 AND status = 'disabled' AND updated_at = $3 AND NOT EXISTS (SELECT 1 FROM {route_reference}) AND NOT ({import_reference})",
            route_reference = UPSTREAM_MODEL_ROUTE_REFERENCE_SQL,
            import_reference = UPSTREAM_IMPORT_REFERENCE_EXISTS_SQL,
        )))
        .bind(account_id.to_string())
        .bind(tenant_id)
        .bind(expected_updated_at)
        .execute(&mut *tx)
        .await?;
        if deleted.rows_affected() != 1 {
            return Err(AppError::Conflict(
                "reload the upstream provider before deleting it".into(),
            ));
        }
        tx.commit().await?;
        Ok(())
    }
    pub async fn list_upstream_accounts(
        &self,
        tenant_external_id: &str,
    ) -> Result<Vec<UpstreamAccountView>, AppError> {
        self.list_upstream_accounts_page(Some(tenant_external_id), None, None, 100)
            .await
    }

    pub async fn list_upstream_accounts_page(
        &self,
        tenant_external_id: Option<&str>,
        before_created_at: Option<i64>,
        before_id: Option<Uuid>,
        limit: i64,
    ) -> Result<Vec<UpstreamAccountView>, AppError> {
        let before_created_at = before_created_at.unwrap_or(i64::MAX);
        let before_id = before_id
            .map(|value| value.to_string())
            .unwrap_or_else(|| "ffffffff-ffff-ffff-ffff-ffffffffffff".to_owned());
        // Select the keyset page before attaching credential state and route
        // counts. Both are high-cardinality relations in a production control
        // plane; allowing either to drive the global list can turn a 100-row
        // public page into an unbounded join under concurrent reads. Route
        // references are deliberately restricted to the selected page.
        // Reuse the resolver's eligibility view for group inclusion/exclusion
        // and model-catalog evidence, deduplicating multiple paths to a route.
        //
        // The scoped tenant scalar keeps the tenant-created cursor index usable,
        // and the final tenant join preserves the visible-tenant semantics of
        // the previous query.
        let rows = sqlx::query(
            crate::db::routing::route_sql!(r#"
            WITH page AS MATERIALIZED (
                SELECT a.id, a.tenant_id, a.name, a.notes, a.driver, a.auth_kind,
                       a.config_json, a.status, a.credential_generation,
                       a.oauth_session_id, a.oauth_driver, a.oauth_refresh_url,
                       a.created_at, a.updated_at
                FROM upstream_accounts a
                WHERE EXISTS (
                    SELECT 1
                    FROM tenants visible_tenant
                    WHERE visible_tenant.id = a.tenant_id
                )
                  AND (
                    $1 = '' OR a.tenant_id = (
                        SELECT scoped_tenant.id
                        FROM tenants scoped_tenant
                        WHERE scoped_tenant.external_id = $1
                    )
                  )
                  AND (a.created_at < $2 OR (a.created_at = $2 AND a.id < $3))
                ORDER BY a.created_at DESC, a.id DESC
                LIMIT $4
            ), page_route_references AS MATERIALIZED (
                SELECT DISTINCT association.tenant_id, association.model_route_id,
                       association.upstream_account_id
                FROM "#, r#" association
                JOIN model_routes counted_route
                  ON counted_route.tenant_id = association.tenant_id
                 AND counted_route.id = association.model_route_id
                 AND counted_route.archived_at IS NULL
                JOIN page account
                  ON account.tenant_id = association.tenant_id
                 AND account.id = association.upstream_account_id
            ), page_route_counts AS MATERIALIZED (
                SELECT tenant_id, upstream_account_id, COUNT(*) AS route_count
                FROM page_route_references
                GROUP BY tenant_id, upstream_account_id
            )
            SELECT a.id, a.tenant_id, t.external_id AS tenant_external_id,
                   a.name, a.notes, a.driver, a.auth_kind, a.config_json, a.status,
                   a.credential_generation, a.oauth_session_id, a.oauth_driver,
                   a.oauth_refresh_url, a.created_at, a.updated_at, c.expires_at,
                   COALESCE(receipt.source_identity_hash, source_binding.source_identity_hash) AS import_source_identity_hash,
                   COALESCE(receipt.source_document_sha256, source_binding.source_document_sha256) AS import_source_document_sha256,
                   COALESCE(route_counts.route_count, 0) AS route_count
            FROM page a
            JOIN tenants t ON t.id = a.tenant_id
            LEFT JOIN upstream_credentials c
              ON c.upstream_account_id = a.id
             AND c.generation = a.credential_generation
             AND c.revoked_at IS NULL
            LEFT JOIN native_oauth_import_receipts receipt
              ON receipt.tenant_id = a.tenant_id
             AND receipt.upstream_account_id = a.id
            LEFT JOIN page_route_counts route_counts
              ON route_counts.tenant_id = a.tenant_id
             AND route_counts.upstream_account_id = a.id
            LEFT JOIN native_oauth_source_bindings source_binding
              ON source_binding.tenant_id = a.tenant_id
             AND source_binding.upstream_account_id = a.id
            ORDER BY a.created_at DESC, a.id DESC
            "#),
        )
        .bind(tenant_external_id.unwrap_or_default())
        .bind(before_created_at)
        .bind(before_id)
        .bind(control_page_limit(limit))
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter().map(upstream_account_view).collect()
    }

    /// Control-plane list view with proxy metadata derived from the encrypted
    /// current credential. Only the sanitized, keyed summary reaches callers.
    pub async fn list_upstream_accounts_page_with_transport(
        &self,
        tenant_external_id: Option<&str>,
        before_created_at: Option<i64>,
        before_id: Option<Uuid>,
        limit: i64,
        key_material: &[u8],
    ) -> Result<Vec<UpstreamAccountView>, AppError> {
        self.list_upstream_accounts_with_transport_projection(
            tenant_external_id,
            before_created_at,
            before_id,
            limit,
            key_material,
            |_, _, _, _| {},
        )
        .await
    }

    /// Project additional control-plane capabilities while the current
    /// credential is open, without returning credentials or rereading accounts.
    pub(crate) async fn list_upstream_accounts_with_transport_projection(
        &self,
        tenant_external_id: Option<&str>,
        before_created_at: Option<i64>,
        before_id: Option<Uuid>,
        limit: i64,
        key_material: &[u8],
        mut project: impl FnMut(
            &mut UpstreamAccountView,
            &UpstreamCredential,
            Option<&str>,
            Option<&str>,
        ),
    ) -> Result<Vec<UpstreamAccountView>, AppError> {
        let before_created_at = before_created_at.unwrap_or(i64::MAX);
        let before_id = before_id
            .map(|value| value.to_string())
            .unwrap_or_else(|| "ffffffff-ffff-ffff-ffff-ffffffffffff".to_owned());
        let rows = sqlx::query(
            crate::db::routing::route_sql!(r#"
            WITH page AS MATERIALIZED (
                SELECT a.id, a.tenant_id, a.name, a.notes, a.driver, a.auth_kind,
                       a.config_json, a.status, a.credential_generation,
                       a.oauth_session_id, a.oauth_driver, a.oauth_refresh_url,
                       a.created_at, a.updated_at
                FROM upstream_accounts a
                WHERE EXISTS (SELECT 1 FROM tenants visible_tenant WHERE visible_tenant.id = a.tenant_id)
                  AND ($1 = '' OR a.tenant_id = (SELECT scoped_tenant.id FROM tenants scoped_tenant WHERE scoped_tenant.external_id = $1))
                  AND (a.created_at < $2 OR (a.created_at = $2 AND a.id < $3))
                ORDER BY a.created_at DESC, a.id DESC
                LIMIT $4
            ), page_route_references AS MATERIALIZED (
                SELECT DISTINCT association.tenant_id, association.model_route_id, association.upstream_account_id
                FROM "#, r#" association
                JOIN model_routes counted_route
                  ON counted_route.tenant_id = association.tenant_id
                 AND counted_route.id = association.model_route_id
                 AND counted_route.archived_at IS NULL
                JOIN page account ON account.tenant_id = association.tenant_id AND account.id = association.upstream_account_id
            ), page_route_counts AS MATERIALIZED (
                SELECT tenant_id, upstream_account_id, COUNT(*) AS route_count
                FROM page_route_references
                GROUP BY tenant_id, upstream_account_id
            )
            SELECT a.id, a.tenant_id, t.external_id AS tenant_external_id,
                   a.name, a.notes, a.driver, a.auth_kind, a.config_json, a.status,
                   a.credential_generation, a.oauth_session_id, a.oauth_driver,
                   a.oauth_refresh_url, a.created_at, a.updated_at, c.expires_at,
                   c.credential_ciphertext,
                   COALESCE(receipt.source_identity_hash, source_binding.source_identity_hash) AS import_source_identity_hash,
                   COALESCE(receipt.source_document_sha256, source_binding.source_document_sha256) AS import_source_document_sha256,
                   COALESCE(route_counts.route_count, 0) AS route_count
            FROM page a
            JOIN tenants t ON t.id = a.tenant_id
            LEFT JOIN upstream_credentials c
              ON c.upstream_account_id = a.id
             AND c.generation = a.credential_generation
             AND c.revoked_at IS NULL
            LEFT JOIN native_oauth_import_receipts receipt
              ON receipt.tenant_id = a.tenant_id
             AND receipt.upstream_account_id = a.id
            LEFT JOIN page_route_counts route_counts
              ON route_counts.tenant_id = a.tenant_id
             AND route_counts.upstream_account_id = a.id
            LEFT JOIN native_oauth_source_bindings source_binding
              ON source_binding.tenant_id = a.tenant_id
             AND source_binding.upstream_account_id = a.id
            ORDER BY a.created_at DESC, a.id DESC
            "#),
        )
        .bind(tenant_external_id.unwrap_or_default())
        .bind(before_created_at)
        .bind(before_id)
        .bind(control_page_limit(limit))
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter()
            .map(|row| {
                let flow: Option<String> = row.try_get("oauth_driver")?;
                let refresh_url: Option<String> = row.try_get("oauth_refresh_url")?;
                project_account_transport(row, key_material, |account, credential| {
                    project(account, credential, flow.as_deref(), refresh_url.as_deref());
                })
            })
            .collect()
    }
    /// Lists every upstream account for a global operator. Tenant-scoped
    /// operators must use `list_upstream_accounts` so the authorization scope
    /// remains visible at the call site.
    pub async fn list_all_upstream_accounts(&self) -> Result<Vec<UpstreamAccountView>, AppError> {
        self.list_upstream_accounts_page(None, None, None, 100)
            .await
    }
    pub async fn require_upstream_tenant(
        &self,
        account_id: Uuid,
        tenant_external_id: &str,
    ) -> Result<(), AppError> {
        let exists = sqlx::query(
            "SELECT a.id FROM upstream_accounts a JOIN tenants t ON t.id = a.tenant_id WHERE a.id = $1 AND t.external_id = $2",
        )
        .bind(account_id.to_string())
        .bind(tenant_external_id)
        .fetch_optional(&self.pool)
        .await?
        .is_some();
        exists.then_some(()).ok_or(AppError::Forbidden)
    }
    pub async fn upstream_account_for_reauthorization(
        &self,
        account_id: Uuid,
        tenant_external_id: &str,
    ) -> Result<UpstreamAccountView, AppError> {
        let row = sqlx::query(
            crate::db::routing::route_sql!("SELECT a.id, a.tenant_id, t.external_id AS tenant_external_id, a.name, a.notes, a.driver, a.auth_kind, a.config_json, a.status, a.credential_generation, a.oauth_session_id, a.oauth_driver, a.oauth_refresh_url, a.created_at, a.updated_at, c.expires_at, (SELECT COUNT(DISTINCT candidate.model_route_id) FROM ", " candidate JOIN model_routes counted_route ON counted_route.tenant_id = candidate.tenant_id AND counted_route.id = candidate.model_route_id AND counted_route.archived_at IS NULL WHERE candidate.tenant_id = a.tenant_id AND candidate.upstream_account_id = a.id) AS route_count FROM upstream_accounts a JOIN tenants t ON t.id = a.tenant_id LEFT JOIN upstream_credentials c ON c.upstream_account_id = a.id AND c.generation = a.credential_generation AND c.revoked_at IS NULL WHERE a.id = $1 AND t.external_id = $2"),
        )
        .bind(account_id.to_string())
        .bind(tenant_external_id)
        .fetch_optional(&self.pool)
        .await?
        .ok_or(AppError::Forbidden)?;
        upstream_account_view(row)
    }
    pub(crate) async fn upstream_rotation_target(
        &self,
        account_id: Uuid,
    ) -> Result<(String, Option<serde_json::Value>), AppError> {
        let row = sqlx::query(
            "SELECT driver, CASE WHEN driver = 'http-json' AND auth_kind = 'api_key' AND status = 'disabled' AND credential_generation = 0 THEN config_json END AS pending_config FROM upstream_accounts WHERE id = $1",
        )
        .bind(account_id.to_string())
        .fetch_optional(&self.pool)
        .await?
        .ok_or(AppError::NotFound)?;
        let pending = row
            .try_get::<Option<String>, _>("pending_config")?
            .map(|config| serde_json::from_str(&config))
            .transpose()
            .map_err(|_| AppError::internal("invalid_pending_upstream_config"))?;
        Ok((row.try_get("driver")?, pending))
    }

    pub async fn upstream_driver(&self, account_id: Uuid) -> Result<String, AppError> {
        sqlx::query("SELECT driver FROM upstream_accounts WHERE id = $1")
            .bind(account_id.to_string())
            .fetch_optional(&self.pool)
            .await?
            .ok_or(AppError::NotFound)?
            .try_get("driver")
            .map_err(AppError::from)
    }
}

const UPSTREAM_MODEL_ROUTE_REFERENCE_SQL: &str = "model_routes r WHERE r.tenant_id = $2 AND (r.upstream_account_id = $1 OR EXISTS (SELECT 1 FROM model_route_upstream_accounts association WHERE association.tenant_id = r.tenant_id AND association.model_route_id = r.id AND association.upstream_account_id = $1))";

const UPSTREAM_IMPORT_REFERENCE_EXISTS_SQL: &str = "EXISTS (SELECT 1 FROM upstream_account_imports imported WHERE imported.tenant_id = $2 AND imported.upstream_account_id = $1) OR EXISTS (SELECT 1 FROM native_oauth_import_receipts imported WHERE imported.tenant_id = $2 AND imported.upstream_account_id = $1) OR EXISTS (SELECT 1 FROM native_oauth_source_bindings imported WHERE imported.tenant_id = $2 AND imported.upstream_account_id = $1)";

async fn upstream_deletion_dependency_counts<'e, E>(
    executor: E,
    tenant_id: &str,
    account_id: Uuid,
) -> Result<(i64, i64, i64, bool), AppError>
where
    E: Executor<'e, Database = Any>,
{
    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT (SELECT COUNT(*) FROM {route_reference}) AS model_route_count, (SELECT COUNT(*) FROM request_records history WHERE history.tenant_id = $2 AND history.upstream_account_id = $1) AS request_history_count, (SELECT COUNT(*) FROM generation_jobs history WHERE history.tenant_id = $2 AND history.upstream_account_id = $1) AS generation_history_count, CAST(CASE WHEN {import_reference} THEN 1 ELSE 0 END AS BIGINT) AS imported_for_audit",
        route_reference = UPSTREAM_MODEL_ROUTE_REFERENCE_SQL,
        import_reference = UPSTREAM_IMPORT_REFERENCE_EXISTS_SQL,
    )))
    .bind(account_id.to_string())
    .bind(tenant_id)
    .fetch_one(executor)
    .await?;
    Ok((
        row.try_get("model_route_count")?,
        row.try_get("request_history_count")?,
        row.try_get("generation_history_count")?,
        row.try_get::<i64, _>("imported_for_audit")? != 0,
    ))
}

async fn upstream_deletion_blockers<'e, E>(
    executor: E,
    tenant_id: &str,
    account_id: Uuid,
) -> Result<(bool, bool), AppError>
where
    E: Executor<'e, Database = Any>,
{
    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT CAST(CASE WHEN EXISTS (SELECT 1 FROM {route_reference}) THEN 1 ELSE 0 END AS BIGINT) AS has_model_routes, CAST(CASE WHEN {import_reference} THEN 1 ELSE 0 END AS BIGINT) AS imported_for_audit",
        route_reference = UPSTREAM_MODEL_ROUTE_REFERENCE_SQL,
        import_reference = UPSTREAM_IMPORT_REFERENCE_EXISTS_SQL,
    )))
    .bind(account_id.to_string())
    .bind(tenant_id)
    .fetch_one(executor)
    .await?;
    Ok((
        row.try_get::<i64, _>("has_model_routes")? != 0,
        row.try_get::<i64, _>("imported_for_audit")? != 0,
    ))
}

fn validate_upstream_account_notes(notes: Option<String>) -> Result<Option<String>, AppError> {
    let Some(notes) = notes else { return Ok(None) };
    if notes.trim().is_empty() {
        return Ok(None);
    }
    if notes.chars().count() > 16_384 || notes.len() > 65_536 {
        return Err(AppError::BadRequest(
            "upstream notes must fit within 16,384 characters and 65,536 UTF-8 bytes".into(),
        ));
    }
    if notes
        .chars()
        .any(|character| character.is_control() && !matches!(character, '\n' | '\r' | '\t'))
    {
        return Err(AppError::BadRequest(
            "upstream notes contain an unsupported control character".into(),
        ));
    }
    Ok(Some(notes))
}

pub(super) fn upstream_account_view(
    row: sqlx::any::AnyRow,
) -> Result<UpstreamAccountView, AppError> {
    let config_json: String = row.try_get("config_json")?;
    let driver: String = row.try_get("driver")?;
    let auth_kind: String = row.try_get("auth_kind")?;
    let oauth_session_id = row
        .try_get::<Option<String>, _>("oauth_session_id")
        .ok()
        .flatten();
    let oauth_driver = row
        .try_get::<Option<String>, _>("oauth_driver")
        .ok()
        .flatten();
    let managed_oauth = oauth_session_id.is_some()
        && row
            .try_get::<Option<String>, _>("oauth_refresh_url")
            .ok()
            .flatten()
            .is_some();
    let can_refresh = auth_kind == "oauth" && managed_oauth;
    let can_rotate = auth_kind != "none";
    let can_reauthorize = oauth_driver.as_deref() != Some(crate::oauth::authorization_code::FLOW)
        && upstream_can_reauthorize(
            &driver,
            &auth_kind,
            oauth_session_id.as_deref(),
            oauth_driver.as_deref(),
        );
    let can_update_transport_proxy = auth_kind == "oauth";
    Ok(UpstreamAccountView {
        id: parse_uuid(row.try_get("id")?)?,
        tenant_id: parse_uuid(row.try_get("tenant_id")?)?,
        tenant_external_id: row.try_get("tenant_external_id").ok(),
        name: row.try_get("name")?,
        connection_method: upstream_connection_method(&driver, &auth_kind),
        notes: row.try_get("notes")?,
        driver,
        auth_kind,
        credential_generation: row.try_get("credential_generation")?,
        status: row.try_get("status")?,
        config: serde_json::from_str(&config_json)
            .map_err(|_| AppError::internal("accounts_upstream_account_view_1"))?,
        credential_expires_at: row.try_get("expires_at")?,
        has_proxy: false,
        proxy_scheme: None,
        proxy_remote_dns: false,
        proxy_label: None,
        proxy_fingerprint: None,
        can_update_transport_proxy,
        import_source_identity_hash: row
            .try_get::<Option<String>, _>("import_source_identity_hash")
            .ok()
            .flatten(),
        import_source_document_sha256: row
            .try_get::<Option<String>, _>("import_source_document_sha256")
            .ok()
            .flatten(),
        can_refresh,
        can_rotate,
        can_reauthorize,
        route_count: row.try_get("route_count")?,
        created_at: row.try_get("created_at")?,
        updated_at: row.try_get("updated_at")?,
    })
}

pub(super) fn upstream_account_view_with_transport(
    row: sqlx::any::AnyRow,
    key_material: &[u8],
) -> Result<UpstreamAccountView, AppError> {
    project_account_transport(row, key_material, |_, _| {})
}

fn project_account_transport(
    row: sqlx::any::AnyRow,
    key_material: &[u8],
    project: impl FnOnce(&mut UpstreamAccountView, &UpstreamCredential),
) -> Result<UpstreamAccountView, AppError> {
    let ciphertext: Option<String> = row.try_get("credential_ciphertext")?;
    let mut view = upstream_account_view(row)?;
    if let Some(ciphertext) = ciphertext {
        let credential = open_credential(&ciphertext, key_material)?;
        view.attach_proxy_metadata(&credential, key_material)?;
        project(&mut view, &credential);
    } else {
        view.can_update_transport_proxy = false;
    }
    Ok(view)
}
pub(super) fn validate_upstream_account_name(name: &str) -> Result<(), AppError> {
    let name = name.trim();
    if name.is_empty() || name.len() > 200 || name.chars().any(char::is_control) {
        return Err(AppError::BadRequest(
            "upstream provider name must contain 1 to 200 non-control characters".into(),
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    const PEPPER: &[u8] = b"account-write-admission-pepper-32b";
    const TENANT: &str = "account-write-admission";

    #[tokio::test]
    async fn name_only_edit_and_config_edit_serialize_on_the_account_revision() {
        let directory = tempfile::tempdir().unwrap();
        let database_url = format!(
            "sqlite://{}?mode=rwc",
            directory.path().join("rename-config-race.db").display()
        );
        let renamer = Database::connect_with_max(&database_url, 1).await.unwrap();
        renamer.migrate().await.unwrap();
        let editor = Database::connect_with_max(&database_url, 1).await.unwrap();
        let original = renamer
            .create_upstream_account(
                CreateUpstreamAccountInput {
                    tenant_external_id: TENANT.into(),
                    name: "original".into(),
                    driver: "http-json".into(),
                    config: serde_json::json!({"base_url": "http://127.0.0.1:1"}),
                    credential: UpstreamCredential::None,
                    oauth_session_id: None,
                    oauth_driver: None,
                    oauth_refresh_url: None,
                },
                PEPPER,
            )
            .await
            .unwrap();
        let changed_config = serde_json::json!({
            "base_url": "http://127.0.0.1:2", "timeout_seconds": 30
        });
        let (renamed, edited) = tokio::join!(
            renamer.rename_upstream_account(original.id, TENANT, "renamed", original.updated_at),
            editor.update_upstream_account(
                original.id,
                TENANT,
                UpdateUpstreamAccountInput {
                    name: original.name.clone(),
                    config: changed_config.clone(),
                    expected_updated_at: original.updated_at,
                    expected_credential_generation: None,
                    credential: None,
                },
                PEPPER,
            ),
        );
        let current = renamer
            .upstream_account_for_reauthorization(original.id, TENANT)
            .await
            .unwrap();
        match (renamed, edited) {
            (Ok(renamed), Err(AppError::Conflict(_))) => {
                assert_eq!(current.name, renamed.name);
                assert_eq!(current.config, original.config);
            }
            (Err(AppError::Conflict(_)), Ok(edited)) => {
                assert_eq!(current.name, original.name);
                assert_eq!(current.config, edited.config);
                assert_eq!(current.config, changed_config);
            }
            _ => panic!("exactly one competing edit must win the account revision"),
        }
        assert_eq!(
            current.credential_generation,
            original.credential_generation
        );
        assert!(current.updated_at > original.updated_at);
        let renamed = renamer
            .rename_upstream_account(original.id, TENANT, "latest name", current.updated_at)
            .await
            .unwrap();
        assert_eq!(
            serde_json::to_value(&renamed).unwrap(),
            serde_json::json!({
                "id": original.id,
                "tenant_id": original.tenant_id,
                "tenant_external_id": TENANT,
                "name": "latest name",
                "updated_at": renamed.updated_at,
            })
        );
        let after = renamer
            .upstream_account_for_reauthorization(original.id, TENANT)
            .await
            .unwrap();
        let mut expected = current.clone();
        expected.name = renamed.name.clone();
        expected.updated_at = renamed.updated_at;
        assert_eq!(
            serde_json::to_value(after).unwrap(),
            serde_json::to_value(expected).unwrap()
        );
        assert!(renamed.updated_at > current.updated_at);
    }

    #[tokio::test]
    async fn name_only_edit_needs_no_configuration_read() {
        let directory = tempfile::tempdir().unwrap();
        let database_url = format!(
            "sqlite://{}?mode=rwc",
            directory.path().join("rename-no-fields.db").display()
        );
        let database = Database::connect(&database_url).await.unwrap();
        database.migrate().await.unwrap();
        let original = database
            .create_upstream_account(
                CreateUpstreamAccountInput {
                    tenant_external_id: TENANT.into(),
                    name: "original".into(),
                    driver: "http-json".into(),
                    config: serde_json::json!({"base_url": "http://127.0.0.1:1"}),
                    credential: UpstreamCredential::None,
                    oauth_session_id: None,
                    oauth_driver: None,
                    oauth_refresh_url: None,
                },
                PEPPER,
            )
            .await
            .unwrap();
        sqlx::query("UPDATE upstream_accounts SET config_json = 'invalid-json' WHERE id = $1")
            .bind(original.id.to_string())
            .execute(&database.pool)
            .await
            .unwrap();
        let receipt = database
            .rename_upstream_account(original.id, TENANT, "committed", original.updated_at)
            .await
            .unwrap();
        assert_eq!(
            serde_json::to_value(&receipt).unwrap(),
            serde_json::json!({
                "id": original.id,
                "tenant_id": original.tenant_id,
                "tenant_external_id": TENANT,
                "name": "committed",
                "updated_at": receipt.updated_at,
            })
        );
        let row = sqlx::query(
            "SELECT name, updated_at, config_json FROM upstream_accounts WHERE id = $1",
        )
        .bind(original.id.to_string())
        .fetch_one(&database.pool)
        .await
        .unwrap();
        assert_eq!(row.try_get::<String, _>("name").unwrap(), receipt.name);
        assert_eq!(
            row.try_get::<i64, _>("updated_at").unwrap(),
            receipt.updated_at
        );
        assert_eq!(
            row.try_get::<String, _>("config_json").unwrap(),
            "invalid-json"
        );
        assert!(receipt.updated_at > original.updated_at);
    }

    #[tokio::test]
    async fn sqlite_account_update_reserves_the_writer_before_reading_current_state() {
        let directory = tempfile::tempdir().expect("account write-admission directory");
        let database_url = format!(
            "sqlite://{}?mode=rwc",
            directory.path().join("accounts.db").display()
        );
        let writer = Database::connect_with_max(&database_url, 1)
            .await
            .expect("connect account fixture writer");
        writer.migrate().await.expect("migrate account fixture");
        let account = writer
            .create_upstream_account(
                CreateUpstreamAccountInput {
                    tenant_external_id: TENANT.to_owned(),
                    name: "write-admission-upstream".to_owned(),
                    driver: "http-json".to_owned(),
                    config: serde_json::json!({"base_url": "http://127.0.0.1:1"}),
                    credential: UpstreamCredential::None,
                    oauth_session_id: None,
                    oauth_driver: None,
                    oauth_refresh_url: None,
                },
                PEPPER,
            )
            .await
            .expect("create account fixture");

        let contender = Database::connect_with_max(&database_url, 1)
            .await
            .expect("connect account mutation contender");
        sqlx::query("PRAGMA busy_timeout = 0")
            .execute(&contender.pool)
            .await
            .expect("disable SQLite busy waiting on the contender");

        let mut blocker = writer
            .begin_write_transaction()
            .await
            .expect("reserve the SQLite writer");
        let changed =
            sqlx::query("UPDATE upstream_accounts SET name = $1 WHERE id = $2 AND updated_at = $3")
                .bind("uncommitted-upstream-name")
                .bind(account.id.to_string())
                .bind(account.updated_at)
                .execute(&mut *blocker)
                .await
                .expect("hold an uncommitted account mutation");
        assert_eq!(changed.rows_affected(), 1);

        let result = contender
            .update_upstream_account(
                account.id,
                TENANT,
                UpdateUpstreamAccountInput {
                    name: account.name.clone(),
                    config: account.config.clone(),
                    expected_updated_at: account.updated_at,
                    expected_credential_generation: None,
                    credential: None,
                },
                PEPPER,
            )
            .await;
        assert!(
            matches!(result, Err(AppError::Internal { .. })),
            "the real no-op mutation must encounter the competing writer at BEGIN IMMEDIATE"
        );

        blocker
            .rollback()
            .await
            .expect("release the account fixture writer");
        let unchanged = contender
            .update_upstream_account(
                account.id,
                TENANT,
                UpdateUpstreamAccountInput {
                    name: account.name.clone(),
                    config: account.config.clone(),
                    expected_updated_at: account.updated_at,
                    expected_credential_generation: None,
                    credential: None,
                },
                PEPPER,
            )
            .await
            .expect("the same valid no-op mutation succeeds without contention");
        assert_eq!(unchanged.updated_at, account.updated_at);
    }

    #[tokio::test]
    async fn provider_secret_patch_rotates_immutably_and_merges_with_latest_public_config() {
        let directory = tempfile::tempdir().expect("provider secret patch directory");
        let database_url = format!(
            "sqlite://{}?mode=rwc",
            directory.path().join("provider-secret-patch.db").display()
        );
        let database = Database::connect(&database_url)
            .await
            .expect("connect provider secret patch database");
        database.migrate().await.expect("migrate database");
        let credential = |access: &str, secret: &str| {
            UpstreamCredential::OAuth {
                access_token: access.into(),
                refresh_token: Some("synthetic-refresh".into()),
                expires_at: Some(i64::MAX),
                header: "authorization".into(),
                prefix: "Bearer ".into(),
                adapter_state: Some(serde_json::json!({
                    "authorization_code": {"client_id": "fixture"}
                })),
                proxy_url: None,
                proxy_network_scope: None,
            }
            .with_provider_adapter_secret_patch(&serde_json::json!([
                {"path":["client_secret"],"value":secret}
            ]))
            .unwrap()
        };
        let account = database
            .create_upstream_account(
                CreateUpstreamAccountInput {
                    tenant_external_id: TENANT.into(),
                    name: "provider-secret-patch".into(),
                    driver: "http-json".into(),
                    config: serde_json::json!({
                        "base_url":"https://provider.example/api",
                        "label":"before"
                    }),
                    credential: credential("access-v1", "secret-v1"),
                    oauth_session_id: Some(Uuid::now_v7()),
                    oauth_driver: Some("provider_adapter".into()),
                    oauth_refresh_url: Some("https://provider.example/refresh".into()),
                },
                PEPPER,
            )
            .await
            .expect("create provider account");
        let original_ciphertext: String = sqlx::query_scalar(
            "SELECT credential_ciphertext FROM upstream_credentials WHERE upstream_account_id = $1 AND generation = 1",
        )
        .bind(account.id.to_string())
        .fetch_one(&database.pool)
        .await
        .unwrap();
        let refresh_race = database
            .create_upstream_account(
                CreateUpstreamAccountInput {
                    tenant_external_id: TENANT.into(),
                    name: "provider-secret-refresh-race".into(),
                    driver: "http-json".into(),
                    config: serde_json::json!({
                        "base_url":"https://provider.example/api",
                        "label":"before"
                    }),
                    credential: credential("access-v1", "secret-v1"),
                    oauth_session_id: Some(Uuid::now_v7()),
                    oauth_driver: Some("provider_adapter".into()),
                    oauth_refresh_url: Some("https://provider.example/refresh".into()),
                },
                PEPPER,
            )
            .await
            .expect("create refresh race account");
        assert!(
            database
                .begin_upstream_oauth_refresh(refresh_race.id, "refresh-race", PEPPER)
                .await
                .unwrap()
                .is_none()
        );
        database
            .mark_upstream_oauth_refresh_request_started(refresh_race.id, "refresh-race")
            .await
            .unwrap();
        let blocked = database
            .update_upstream_account(
                refresh_race.id,
                TENANT,
                UpdateUpstreamAccountInput {
                    name: refresh_race.name.clone(),
                    config: serde_json::json!({
                        "base_url":"https://provider.example/api",
                        "label":"after"
                    }),
                    expected_updated_at: refresh_race.updated_at,
                    expected_credential_generation: Some(1),
                    credential: Some(credential("access-v1", "secret-v2")),
                },
                PEPPER,
            )
            .await;
        assert!(matches!(blocked, Err(AppError::Conflict(_))));
        let refreshed = database
            .rotate_upstream_credential(
                account.id,
                credential("access-v2", "secret-v1"),
                "refresh-finished",
                PEPPER,
            )
            .await
            .unwrap();
        let public_only = database
            .update_upstream_account(
                account.id,
                TENANT,
                UpdateUpstreamAccountInput {
                    name: account.name.clone(),
                    config: serde_json::json!({
                        "base_url":"https://provider.example/api",
                        "label":"public-only"
                    }),
                    expected_updated_at: refreshed.updated_at,
                    expected_credential_generation: None,
                    credential: None,
                },
                PEPPER,
            )
            .await
            .unwrap();
        assert_eq!(public_only.credential_generation, 2);
        let updated = database
            .update_upstream_account(
                account.id,
                TENANT,
                UpdateUpstreamAccountInput {
                    name: account.name.clone(),
                    config: serde_json::json!({
                        "base_url":"https://provider.example/api",
                        "label":"after"
                    }),
                    expected_updated_at: public_only.updated_at,
                    expected_credential_generation: Some(2),
                    credential: Some(credential("access-v2", "secret-v2")),
                },
                PEPPER,
            )
            .await
            .expect("update provider secret patch");
        assert_eq!(updated.credential_generation, 3);
        let raw_config: String =
            sqlx::query_scalar("SELECT config_json FROM upstream_accounts WHERE id = $1")
                .bind(account.id.to_string())
                .fetch_one(&database.pool)
                .await
                .unwrap();
        assert!(!raw_config.contains("secret-v"));
        let retained_v1: String = sqlx::query_scalar(
            "SELECT credential_ciphertext FROM upstream_credentials WHERE upstream_account_id = $1 AND generation = 1",
        )
        .bind(account.id.to_string())
        .fetch_one(&database.pool)
        .await
        .unwrap();
        assert_eq!(retained_v1, original_ciphertext);
        let (hydrated, installed) = database
            .upstream_account_with_credential(account.id, PEPPER)
            .await
            .unwrap();
        assert_eq!(hydrated.config["label"], "after");
        assert_eq!(hydrated.config["client_secret"], "secret-v2");
        assert!(matches!(
            installed,
            UpstreamCredential::OAuth { access_token, .. } if access_token == "access-v2"
        ));
    }
}
