use std::collections::BTreeSet;

use super::super::*;
use crate::db::routing::{
    bump_credential_grant_revisions, bump_route_grant_revisions, lock_reverse_routes,
};
use crate::plain_json::{decode_json, encode_json};

const KEY_ROTATION_RESOURCE: &str = "key";
const CLOUD_PRINCIPAL_PROVISIONING_PREFIX: &str = "memeloop-cloud-principal:";

pub struct CreateKeyInput {
    pub tenant_external_id: String,
    pub principal_external_id: String,
    pub alias: String,
    pub currency: String,
    pub policy: KeyPolicy,
    pub initial_balance: Decimal,
    pub idempotency_key: Option<String>,
}

#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
pub struct ProvisionedCloudCredential {
    pub key_id: Uuid,
    pub account_id: Uuid,
    pub alias: String,
    pub currency: String,
    pub credential_generation: i64,
    pub fingerprint: String,
    /// Present only while the encrypted one-time provisioning response is
    /// retained. Stable IDs remain replayable after the secret expires.
    pub key: Option<String>,
}

pub(crate) struct CloudCredentialProvisioningInput<'a> {
    pub tenant_external_id: &'a str,
    pub principal_external_id: &'a str,
    pub currency: &'a str,
    pub provisioning_idempotency_key: &'a str,
    pub create_if_missing: bool,
    pub pepper: &'a [u8],
    pub now: i64,
}

impl Database {
    // Only identities minted here can skip dependency fan-out. Never accept
    // an ID from provisioning, import, replay or a client-supplied field.
    pub(in crate::db) async fn fresh_credential_id(
        tx: &mut Transaction<'_, Any>,
        table: &'static str,
    ) -> Result<Uuid, AppError> {
        let id = Uuid::now_v7();
        if tx.as_mut().backend_name() == "PostgreSQL" {
            // The AFTER INSERT trigger consumes this exact table/ID pair.
            // A no-op conflict or older catalog cannot leak it to another tx.
            sqlx::query("SELECT pg_catalog.set_config('mtc.fresh_credential', $1, true)")
                .bind(format!("{table}:{id}"))
                .execute(&mut **tx)
                .await?;
        }
        Ok(id)
    }

    /// Ensures the stable MemeLoop Cloud credential identity exists without
    /// changing its policy, routing, entitlement, or credit balance.
    pub async fn ensure_cloud_credential(
        &self,
        tenant_external_id: &str,
        principal_external_id: &str,
        currency: &str,
        provisioning_idempotency_key: &str,
        pepper: &[u8],
    ) -> Result<ProvisionedCloudCredential, AppError> {
        let now = unix_millis();
        let mut tx = self.begin_write_transaction().await?;
        let (_, credential) = self
            .provision_or_load_cloud_credential_in_transaction(
                &mut tx,
                CloudCredentialProvisioningInput {
                    tenant_external_id,
                    principal_external_id,
                    currency,
                    provisioning_idempotency_key,
                    create_if_missing: true,
                    pepper,
                    now,
                },
            )
            .await?;
        tx.commit().await?;
        Ok(credential)
    }

    pub(crate) async fn provision_or_load_cloud_credential_in_transaction(
        &self,
        tx: &mut Transaction<'_, Any>,
        input: CloudCredentialProvisioningInput<'_>,
    ) -> Result<(String, ProvisionedCloudCredential), AppError> {
        let CloudCredentialProvisioningInput {
            tenant_external_id,
            principal_external_id,
            currency,
            provisioning_idempotency_key,
            create_if_missing,
            pepper,
            now,
        } = input;
        validate_currency(currency)?;
        validate_idempotency_key(provisioning_idempotency_key, "provisioning identity")?;
        if !provisioning_idempotency_key.starts_with(CLOUD_PRINCIPAL_PROVISIONING_PREFIX) {
            return Err(AppError::BadRequest(
                "MemeLoop Cloud provisioning identity must use its reserved namespace".into(),
            ));
        }
        let bootstrap = CreateKeyInput {
            tenant_external_id: tenant_external_id.to_owned(),
            principal_external_id: principal_external_id.to_owned(),
            alias: "MemeLoop Cloud".to_owned(),
            currency: currency.to_owned(),
            policy: KeyPolicy::default(),
            initial_balance: Decimal::ZERO,
            idempotency_key: Some(provisioning_idempotency_key.to_owned()),
        };
        validate_key_input(&bootstrap)?;
        let provisioning_request_hash = cloud_credential_provisioning_request_hash(
            tenant_external_id,
            principal_external_id,
            currency,
        )?;
        if matches!(self.backend, DatabaseBackend::PostgreSql) {
            sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 734627102948312))")
                .bind(format!(
                    "{}:{provisioning_idempotency_key}",
                    tenant_external_id.trim()
                ))
                .execute(&mut **tx)
                .await?;
        }

        let tenant_id = crate::db::tenants::resolve_credential_tenant_id(
            tx,
            tenant_external_id.trim(),
            now,
            create_if_missing,
        )
        .await?;

        let existing = sqlx::query(
            "SELECT k.id, k.account_id, k.alias, k.currency, k.status, k.credential_generation, k.provisioning_request_hash, k.issued_key_ciphertext, p.external_id AS principal_external_id, (SELECT c.fingerprint FROM key_credentials c WHERE c.key_id = k.id AND c.generation = k.credential_generation ORDER BY (c.revoked_at IS NULL) DESC, c.id LIMIT 1) AS fingerprint, CASE WHEN EXISTS (SELECT 1 FROM key_credentials c WHERE c.key_id = k.id AND c.generation = k.credential_generation AND c.revoked_at IS NULL) THEN 1 ELSE 0 END AS generation_active FROM key_records k JOIN principals p ON p.id = k.principal_id WHERE k.tenant_id = $1 AND k.provisioning_idempotency_key = $2",
        )
        .bind(&tenant_id)
        .bind(provisioning_idempotency_key)
        .fetch_optional(&mut **tx)
        .await?;
        if let Some(row) = existing {
            return Ok((
                tenant_id,
                provisioned_cloud_credential_from_stable_row(
                    row,
                    principal_external_id.trim(),
                    currency,
                    &provisioning_request_hash,
                    pepper,
                )?,
            ));
        }
        if !create_if_missing {
            return Err(AppError::NotFound);
        }

        let principal_id = Self::fresh_credential_id(tx, "principals").await?;
        sqlx::query(
            "INSERT INTO principals (id, tenant_id, external_id, created_at) VALUES ($1, $2, $3, $4) ON CONFLICT(tenant_id, external_id) DO NOTHING",
        )
        .bind(principal_id.to_string())
        .bind(&tenant_id)
        .bind(principal_external_id.trim())
        .bind(now)
        .execute(&mut **tx)
        .await?;
        let principal_id: String =
            sqlx::query("SELECT id FROM principals WHERE tenant_id = $1 AND external_id = $2")
                .bind(&tenant_id)
                .bind(principal_external_id.trim())
                .fetch_one(&mut **tx)
                .await?
                .try_get("id")?;
        let account_id = Uuid::now_v7();
        let key_id = Self::fresh_credential_id(tx, "key_records").await?;
        let issued = crypto::issue_credential(key_id, pepper);
        let issued_key = IssuedKey {
            key_id,
            account_id,
            alias: "MemeLoop Cloud".to_owned(),
            currency: currency.to_uppercase(),
            credential_generation: 1,
            key: issued.secret.clone(),
            fingerprint: issued.fingerprint.clone(),
        };
        let issued_key_ciphertext = encode_json(&issued_key)?;
        sqlx::query(
            "INSERT INTO credit_accounts (id, tenant_id, principal_id, currency, available_micros, reserved_micros, created_at, updated_at) VALUES ($1, $2, $3, $4, 0, 0, $5, $6)",
        )
        .bind(account_id.to_string())
        .bind(&tenant_id)
        .bind(&principal_id)
        .bind(currency.to_uppercase())
        .bind(now)
        .bind(now)
        .execute(&mut **tx)
        .await?;
        sqlx::query(
            "INSERT INTO account_usage_state (account_id, settled_lifetime_micros, updated_at) VALUES ($1, 0, $2)",
        )
        .bind(account_id.to_string())
        .bind(now)
        .execute(&mut **tx)
        .await?;
        sqlx::query(
            "INSERT INTO key_records (id, tenant_id, principal_id, account_id, alias, currency, policy_json, status, credential_generation, provisioning_idempotency_key, provisioning_request_hash, issued_key_ciphertext, created_at, updated_at, creation_source) VALUES ($1, $2, $3, $4, 'MemeLoop Cloud', $5, $6, 'active', 1, $7, $8, $9, $10, $11, 'api')",
        )
        .bind(key_id.to_string())
        .bind(&tenant_id)
        .bind(&principal_id)
        .bind(account_id.to_string())
        .bind(currency.to_uppercase())
        .bind(serde_json::to_string(&KeyPolicy::default()).map_err(|_| AppError::internal("keys_site_1"))?)
        .bind(provisioning_idempotency_key)
        .bind(provisioning_request_hash)
        .bind(issued_key_ciphertext)
        .bind(now)
        .bind(now)
        .execute(&mut **tx)
        .await?;
        sqlx::query(
            "INSERT INTO key_budget_state (key_id, settled_lifetime_micros, reserved_micros, updated_at) VALUES ($1, 0, 0, $2)",
        )
        .bind(key_id.to_string())
        .bind(now)
        .execute(&mut **tx)
        .await?;
        insert_credential(tx, &issued, 1, now).await?;
        Ok((
            tenant_id,
            ProvisionedCloudCredential {
                key_id,
                account_id,
                alias: issued_key.alias,
                currency: issued_key.currency,
                credential_generation: 1,
                fingerprint: issued_key.fingerprint,
                key: Some(issued_key.key),
            },
        ))
    }

    pub async fn list_managed_keys(
        &self,
        tenant_external_id: Option<&str>,
        principal_external_id: Option<&str>,
    ) -> Result<Vec<ManagedKeyView>, AppError> {
        self.list_managed_keys_page(tenant_external_id, principal_external_id, None, 500, None)
            .await
    }

    /// Lists stable credential identities using an exclusive descending
    /// `(created_at, key_id)` cursor. The cursor is deliberately composed only
    /// from public response fields, so a caller reconciling a timed-out create
    /// never needs the one-time secret to continue scanning.
    pub async fn list_managed_keys_page(
        &self,
        tenant_external_id: Option<&str>,
        principal_external_id: Option<&str>,
        key_id: Option<Uuid>,
        limit: i64,
        before: Option<(i64, Uuid)>,
    ) -> Result<Vec<ManagedKeyView>, AppError> {
        self.list_managed_keys_filtered_page(
            tenant_external_id,
            principal_external_id,
            key_id,
            limit,
            before,
            None,
            None,
            None,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn list_managed_keys_filtered_page(
        &self,
        tenant_external_id: Option<&str>,
        principal_external_id: Option<&str>,
        key_id: Option<Uuid>,
        limit: i64,
        before: Option<(i64, Uuid)>,
        search: Option<&str>,
        status: Option<&str>,
        creation_source: Option<&str>,
    ) -> Result<Vec<ManagedKeyView>, AppError> {
        // Escape SQL wildcards: operator search is literal, not a LIKE DSL.
        let search = search
            .unwrap_or_default()
            .replace('!', "!!")
            .replace('%', "!%")
            .replace('_', "!_");
        let search = format!("%{search}%");
        let (before_created_at, before_id) = before
            .map(|(created_at, id)| (created_at, id.to_string()))
            .unwrap_or_else(|| (i64::MAX, "ffffffff-ffff-ffff-ffff-ffffffffffff".to_owned()));
        let rows = if let Some(key_id) = key_id {
            // Keep exact UUID resolution on the primary-key path. The
            // surrounding tenant/principal predicates still enforce the
            // caller's management scope, and cursor semantics remain intact.
            sqlx::query(
                "SELECT k.id, k.account_id, t.external_id AS tenant_external_id, p.external_id AS principal_external_id, k.alias, k.currency, k.status, k.creation_source, k.archived_at, k.credential_generation, (SELECT c.fingerprint FROM key_credentials c WHERE c.key_id = k.id AND c.generation = k.credential_generation AND c.revoked_at IS NULL ORDER BY c.id LIMIT 1) AS fingerprint, CASE WHEN k.status = 'active' AND EXISTS (SELECT 1 FROM key_credentials credential WHERE credential.key_id = k.id AND credential.generation = k.credential_generation AND credential.revoked_at IS NULL AND credential.secret_plaintext IS NOT NULL) THEN 1 ELSE 0 END AS credential_copy_available, k.created_at, k.updated_at, k.policy_json, a.available_micros, a.reserved_micros FROM key_records k JOIN tenants t ON t.id = k.tenant_id JOIN principals p ON p.id = k.principal_id JOIN credit_accounts a ON a.id = k.account_id WHERE k.id = $1 AND ($2 = '' OR t.external_id = $2) AND ($3 = '' OR p.external_id = $3) AND (k.created_at < $4 OR (k.created_at = $4 AND k.id < $5)) AND (LOWER(k.alias) LIKE LOWER($7) ESCAPE '!' OR LOWER(p.external_id) LIKE LOWER($7) ESCAPE '!') AND ($8 = '' OR k.status = $8) AND k.archived_at IS NULL AND ($9 = '' OR k.creation_source = $9) ORDER BY k.created_at DESC, k.id DESC LIMIT $6",
            )
            .bind(key_id.to_string())
            .bind(tenant_external_id.unwrap_or_default())
            .bind(principal_external_id.unwrap_or_default())
            .bind(before_created_at)
            .bind(&before_id)
            .bind(limit)
            .bind(&search)
            .bind(status.unwrap_or_default())
            .bind(creation_source.unwrap_or_default())
            .fetch_all(&self.pool)
            .await?
        } else {
            sqlx::query(
                "SELECT k.id, k.account_id, t.external_id AS tenant_external_id, p.external_id AS principal_external_id, k.alias, k.currency, k.status, k.creation_source, k.archived_at, k.credential_generation, (SELECT c.fingerprint FROM key_credentials c WHERE c.key_id = k.id AND c.generation = k.credential_generation AND c.revoked_at IS NULL ORDER BY c.id LIMIT 1) AS fingerprint, CASE WHEN k.status = 'active' AND EXISTS (SELECT 1 FROM key_credentials credential WHERE credential.key_id = k.id AND credential.generation = k.credential_generation AND credential.revoked_at IS NULL AND credential.secret_plaintext IS NOT NULL) THEN 1 ELSE 0 END AS credential_copy_available, k.created_at, k.updated_at, k.policy_json, a.available_micros, a.reserved_micros FROM key_records k JOIN tenants t ON t.id = k.tenant_id JOIN principals p ON p.id = k.principal_id JOIN credit_accounts a ON a.id = k.account_id WHERE ($1 = '' OR t.external_id = $1) AND ($2 = '' OR p.external_id = $2) AND (k.created_at < $3 OR (k.created_at = $3 AND k.id < $4)) AND (LOWER(k.alias) LIKE LOWER($6) ESCAPE '!' OR LOWER(p.external_id) LIKE LOWER($6) ESCAPE '!') AND ($7 = '' OR k.status = $7) AND k.archived_at IS NULL AND ($8 = '' OR k.creation_source = $8) ORDER BY k.created_at DESC, k.id DESC LIMIT $5",
            )
            .bind(tenant_external_id.unwrap_or_default())
            .bind(principal_external_id.unwrap_or_default())
            .bind(before_created_at)
            .bind(&before_id)
            .bind(limit)
            .bind(&search)
            .bind(status.unwrap_or_default())
            .bind(creation_source.unwrap_or_default())
            .fetch_all(&self.pool)
            .await?
        };
        rows.into_iter().map(managed_key_view).collect()
    }
    pub async fn set_key_status(&self, key_id: Uuid, status: &str) -> Result<String, AppError> {
        if !matches!(status, "active" | "suspended" | "revoked") {
            return Err(AppError::BadRequest(
                "credential status must be active, suspended, or revoked".into(),
            ));
        }
        let mut transaction = self.begin_write_transaction().await?;
        let current =
            sqlx::query("SELECT status, credential_generation FROM key_records WHERE id = $1")
                .bind(key_id.to_string())
                .fetch_optional(&mut *transaction)
                .await?
                .ok_or(AppError::NotFound)?;
        if current.try_get::<String, _>("status")? == "revoked" && status != "revoked" {
            return Err(AppError::BadRequest(
                "a revoked credential cannot be reactivated".into(),
            ));
        }
        let changed = sqlx::query(
            "UPDATE key_records SET status = $1, updated_at = $2 WHERE id = $3 AND NOT (status = 'revoked' AND $4 <> 'revoked')",
        )
        .bind(status)
        .bind(unix_millis())
        .bind(key_id.to_string())
        .bind(status)
        .execute(&mut *transaction)
        .await?;
        if changed.rows_affected() != 1 {
            return Err(AppError::NotFound);
        }
        if status == "revoked" {
            let now = unix_millis();
            sqlx::query(
                "UPDATE key_credentials SET revoked_at = $1, secret_plaintext = NULL WHERE key_id = $2 AND revoked_at IS NULL",
            )
            .bind(now)
            .bind(key_id.to_string())
            .execute(&mut *transaction)
            .await?;
        }
        transaction.commit().await?;
        Ok(status.to_owned())
    }
    pub async fn create_key(
        &self,
        input: CreateKeyInput,
        pepper: &[u8],
    ) -> Result<IssuedKey, AppError> {
        self.create_key_with_routing(input, &[], &[], pepper).await
    }

    pub async fn create_key_with_routing(
        &self,
        input: CreateKeyInput,
        route_ids: &[Uuid],
        route_group_ids: &[Uuid],
        pepper: &[u8],
    ) -> Result<IssuedKey, AppError> {
        self.create_key_with_source(input, route_ids, route_group_ids, pepper, "api")
            .await
    }

    pub async fn create_key_with_source(
        &self,
        input: CreateKeyInput,
        route_ids: &[Uuid],
        route_group_ids: &[Uuid],
        pepper: &[u8],
        creation_source: &str,
    ) -> Result<IssuedKey, AppError> {
        if !matches!(creation_source, "manual" | "api") {
            return Err(AppError::BadRequest(
                "creation_source must be manual or api".into(),
            ));
        }
        validate_currency(&input.currency)?;
        validate_key_input(&input)?;
        let idempotency_key = input
            .idempotency_key
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty());
        if input.idempotency_key.is_some() && idempotency_key.is_none() {
            return Err(AppError::BadRequest(
                "Idempotency-Key cannot be empty".into(),
            ));
        }
        if idempotency_key.is_some_and(|value| {
            value.len() > 200 || !value.bytes().all(|byte| byte.is_ascii_graphic())
        }) {
            return Err(AppError::BadRequest(
                "Idempotency-Key must be at most 200 visible ASCII characters".into(),
            ));
        }
        if idempotency_key
            .is_some_and(|value| value.starts_with(CLOUD_PRINCIPAL_PROVISIONING_PREFIX))
        {
            return Err(AppError::BadRequest(
                "Idempotency-Key uses a reserved provisioning namespace".into(),
            ));
        }
        let provisioning_request_hash = idempotency_key.map(|_| {
            let mut canonical = serde_json::json!({
                "tenant_external_id": input.tenant_external_id.trim(),
                "principal_external_id": input.principal_external_id.trim(),
                "alias": input.alias.trim(),
                "currency": input.currency.to_uppercase(),
                "policy": input.policy,
                "initial_balance": input.initial_balance.normalize().to_string()
                ,"route_ids": route_ids
                ,"route_group_ids": route_group_ids
            });
            // Preserve existing API idempotency hashes. Explicit manual
            // creation is a different request, never a metadata rewrite.
            if creation_source != "api" {
                canonical["creation_source"] = creation_source.into();
            }
            let canonical = serde_json::to_vec(&canonical)
                .expect("key provisioning request is JSON serializable");
            format!("{:x}", Sha256::digest(canonical))
        });
        let now = unix_millis();
        let account_id = Uuid::now_v7();
        let policy_json = serde_json::to_string(&input.policy)
            .map_err(|_| AppError::internal("keys_create_key_with_source_1"))?;
        let initial_balance_micros = decimal_to_micros(input.initial_balance)?;
        let write_started = std::time::Instant::now();
        let mut tx = self.begin_write_transaction().await?;

        if let Some(idempotency_key) = idempotency_key {
            if matches!(self.backend, DatabaseBackend::PostgreSql) {
                sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 734627102948312))")
                    .bind(format!(
                        "{}:{idempotency_key}",
                        input.tenant_external_id.trim()
                    ))
                    .execute(&mut *tx)
                    .await?;
            }
            let existing = sqlx::query(
                "SELECT k.provisioning_request_hash, k.issued_key_ciphertext FROM key_records k JOIN tenants t ON t.id = k.tenant_id WHERE k.provisioning_idempotency_key = $1 AND t.external_id = $2",
            )
            .bind(idempotency_key)
            .bind(input.tenant_external_id.trim())
            .fetch_optional(&mut *tx)
            .await?;
            if let Some(existing) = existing {
                let existing_hash: Option<String> =
                    existing.try_get("provisioning_request_hash")?;
                if existing_hash.as_deref() != provisioning_request_hash.as_deref() {
                    return Err(AppError::BadRequest(
                        "Idempotency-Key was already used with a different key request".into(),
                    ));
                }
                let ciphertext: Option<String> = existing.try_get("issued_key_ciphertext")?;
                let issued = decode_json(ciphertext.as_deref().ok_or_else(|| {
                        AppError::BadRequest(
                            "idempotent key provisioning response is no longer available; rotate the key"
                                .into(),
                        )
                    })?)?;
                tx.commit().await?;
                return Ok(issued);
            }
        }

        let tenant_id = crate::db::tenants::resolve_credential_tenant_id(
            &mut tx,
            &input.tenant_external_id,
            now,
            true,
        )
        .await?;

        let principal_id = Self::fresh_credential_id(&mut tx, "principals").await?;
        sqlx::query(
            "INSERT INTO principals (id, tenant_id, external_id, created_at) VALUES ($1, $2, $3, $4) ON CONFLICT(tenant_id, external_id) DO NOTHING",
        )
        .bind(principal_id.to_string())
        .bind(&tenant_id)
        .bind(&input.principal_external_id)
        .bind(now)
        .execute(&mut *tx)
        .await?;
        let principal_id: String =
            sqlx::query("SELECT id FROM principals WHERE tenant_id = $1 AND external_id = $2")
                .bind(&tenant_id)
                .bind(&input.principal_external_id)
                .fetch_one(&mut *tx)
                .await?
                .try_get("id")?;

        sqlx::query(
            "INSERT INTO credit_accounts (id, tenant_id, principal_id, currency, available_micros, reserved_micros, created_at, updated_at) VALUES ($1, $2, $3, $4, $5, 0, $6, $7)",
        )
        .bind(account_id.to_string())
        .bind(&tenant_id)
        .bind(&principal_id)
        .bind(input.currency.to_uppercase())
        .bind(initial_balance_micros)
        .bind(now)
        .bind(now)
        .execute(&mut *tx)
        .await?;

        sqlx::query(
            "INSERT INTO account_usage_state (account_id, settled_lifetime_micros, updated_at) VALUES ($1, 0, $2)",
        )
        .bind(account_id.to_string())
        .bind(now)
        .execute(&mut *tx)
        .await?;

        let key_id = Self::fresh_credential_id(&mut tx, "key_records").await?;
        let issued = crypto::issue_credential(key_id, pepper);
        let issued_key = IssuedKey {
            key_id,
            account_id,
            alias: input.alias.clone(),
            currency: input.currency.to_uppercase(),
            credential_generation: 1,
            key: issued.secret.clone(),
            fingerprint: issued.fingerprint.clone(),
        };
        let issued_key_ciphertext = idempotency_key
            .map(|_| encode_json(&issued_key))
            .transpose()?;
        let inserted = sqlx::query(
            "INSERT INTO key_records (id, tenant_id, principal_id, account_id, alias, currency, policy_json, status, credential_generation, provisioning_idempotency_key, provisioning_request_hash, issued_key_ciphertext, created_at, updated_at, creation_source) VALUES ($1, $2, $3, $4, $5, $6, $7, 'active', 1, $8, $9, $10, $11, $12, $13)",
        )
        .bind(key_id.to_string())
        .bind(&tenant_id)
        .bind(&principal_id)
        .bind(account_id.to_string())
        .bind(&input.alias)
        .bind(input.currency.to_uppercase())
        .bind(policy_json)
        .bind(idempotency_key)
        .bind(provisioning_request_hash)
        .bind(issued_key_ciphertext)
        .bind(now)
        .bind(now)
        .bind(creation_source)
        .execute(&mut *tx)
        .await?;

        sqlx::query(
            "INSERT INTO key_budget_state (key_id, settled_lifetime_micros, reserved_micros, updated_at) VALUES ($1, 0, 0, $2)",
        )
        .bind(key_id.to_string())
        .bind(now)
        .execute(&mut *tx)
        .await?;

        // Only migration/import callers can populate this hidden field. The
        // public DTO has no model-name allowlist, so all new public credentials
        // reach this branch with an empty compatibility snapshot.
        let legacy_allowed_models = (route_ids.is_empty() && route_group_ids.is_empty())
            .then_some(input.policy.allowed_models.as_slice());
        replace_key_routing_grants_in_transaction(
            &mut tx,
            &tenant_id,
            key_id,
            route_ids,
            route_group_ids,
            legacy_allowed_models,
            now,
        )
        .await?;

        insert_credential(&mut tx, &issued, 1, now).await?;
        if initial_balance_micros != 0 {
            sqlx::query(
                "INSERT INTO ledger_entries (id, account_id, key_id, kind, amount_micros, currency, source, created_at) VALUES ($1, $2, $3, 'grant', $4, $5, 'initial', $6)",
            )
            .bind(Uuid::now_v7().to_string())
            .bind(account_id.to_string())
            .bind(key_id.to_string())
            .bind(initial_balance_micros)
            .bind(input.currency.to_uppercase())
            .bind(now)
            .execute(&mut *tx)
            .await?;
        } else if input.policy.weekly_budget.is_some() {
            crate::db::billing::sync_weekly_budget(&mut tx, key_id, now).await?;
        }

        tx.commit().await?;
        // The idempotent read above also commits, but never reaches this point.
        if inserted.rows_affected() == 1 {
            self.observe_committed_write(write_started);
        }
        Ok(issued_key)
    }
    pub async fn update_key_policy(
        &self,
        key_id: Uuid,
        policy: KeyPolicy,
    ) -> Result<KeyPolicy, AppError> {
        validate_key_policy(&policy)?;
        let policy_json = serde_json::to_string(&policy)
            .map_err(|_| AppError::internal("keys_update_key_policy_1"))?;
        let mut tx = self.begin_write_transaction().await?;
        let now = unix_millis();
        let result = sqlx::query(
            "UPDATE key_records SET policy_json = $1, updated_at = $2 WHERE id = $3 AND status = 'active'",
        )
        .bind(policy_json)
        .bind(now)
        .bind(key_id.to_string())
        .execute(&mut *tx)
        .await?;
        if result.rows_affected() == 0 {
            return Err(AppError::NotFound);
        }
        crate::db::billing::sync_weekly_budget(&mut tx, key_id, now).await?;
        tx.commit().await?;
        Ok(policy)
    }

    pub async fn rotate_key(
        &self,
        key_id: Uuid,
        idempotency_key: &str,
        pepper: &[u8],
    ) -> Result<IssuedKey, AppError> {
        validate_idempotency_key(idempotency_key, "Idempotency-Key")?;
        let idempotency_key = idempotency_key.trim();
        let now = unix_millis();
        let request_hash = credential_rotation_request_hash(KEY_ROTATION_RESOURCE, key_id);
        let expires_at = now.saturating_add(CREDENTIAL_ROTATION_REPLAY_TTL_MILLIS);
        let mut tx = self.begin_write_transaction().await?;
        // Share deletion's identity-first lock order. A committed deletion
        // must fence both new rotations and previously issued replay secrets.
        let select = match self.backend {
            DatabaseBackend::PostgreSql => {
                "SELECT account_id, alias, currency, credential_generation, status FROM key_records WHERE id = $1 FOR UPDATE"
            }
            DatabaseBackend::Sqlite => {
                "SELECT account_id, alias, currency, credential_generation, status FROM key_records WHERE id = $1"
            }
        };
        let row = sqlx::query(select)
            .bind(key_id.to_string())
            .fetch_optional(&mut *tx)
            .await?
            .ok_or(AppError::NotFound)?;
        let status: String = row.try_get("status")?;
        if status != "active" {
            return Err(AppError::Forbidden);
        }
        if let Some(replay) = claim_credential_rotation(
            &mut tx,
            KEY_ROTATION_RESOURCE,
            key_id,
            idempotency_key,
            &request_hash,
            now,
            expires_at,
        )
        .await?
        {
            let issued = open_rotation_replay(replay, now)?;
            tx.commit().await?;
            return Ok(issued);
        }

        let generation: i64 = row.try_get::<i64, _>("credential_generation")? + 1;
        let account_id: String = row.try_get("account_id")?;
        let alias: String = row.try_get("alias")?;
        let currency: String = row.try_get("currency")?;
        let issued = crypto::issue_credential(key_id, pepper);

        sqlx::query(
            "UPDATE key_credentials SET revoked_at = $1, secret_plaintext = NULL WHERE key_id = $2 AND revoked_at IS NULL",
        )
        .bind(now)
        .bind(key_id.to_string())
        .execute(&mut *tx)
        .await?;
        insert_credential(&mut tx, &issued, generation, now).await?;
        sqlx::query(
            "UPDATE key_records SET credential_generation = $1, updated_at = $2 WHERE id = $3",
        )
        .bind(generation)
        .bind(now)
        .bind(key_id.to_string())
        .execute(&mut *tx)
        .await?;
        let response = IssuedKey {
            key_id,
            account_id: Uuid::parse_str(&account_id)
                .map_err(|_| AppError::internal("keys_rotate_key_1"))?,
            alias,
            currency,
            credential_generation: generation,
            key: issued.secret,
            fingerprint: issued.fingerprint,
        };
        store_credential_rotation_response(
            &mut tx,
            idempotency_key,
            &response,
            KEY_ROTATION_RESOURCE,
            key_id,
            &request_hash,
            expires_at,
        )
        .await?;
        tx.commit().await?;
        Ok(response)
    }

    pub async fn authenticate_key(
        &self,
        value: &str,
        pepper: &[u8],
    ) -> Result<AuthenticatedKey, AppError> {
        if value.len() < 16 || value.len() > 512 || value.contains(['\0', '\r', '\n']) {
            return Err(AppError::Unauthorized);
        }
        let (secret_hash, _) = crypto::hash_credential(value, pepper);
        let started = tokio::time::Instant::now();
        let connection = self.acquire_request_connection("authenticate_key").await;
        let acquire_elapsed = started.elapsed();
        if let Err(error) = &connection {
            self.observe_key_authentication("acquire", acquire_elapsed, None, Some(error));
        }
        let mut connection = connection?;
        let started = tokio::time::Instant::now();
        let row = sqlx::query(
            "SELECT k.id AS key_id, k.tenant_id, k.principal_id, k.account_id, k.alias, k.currency, k.policy_json, k.status, c.generation, c.secret_hash FROM key_credentials c JOIN key_records k ON k.id = c.key_id AND k.credential_generation = c.generation JOIN tenants t ON t.id = k.tenant_id AND t.status = 'active' WHERE c.secret_hash = $1 AND c.revoked_at IS NULL",
        )
        .bind(secret_hash)
        .fetch_optional(&mut *connection)
        .await;
        let elapsed = started.elapsed();
        connection.finish();
        self.observe_key_authentication(
            "query",
            acquire_elapsed,
            Some(elapsed),
            row.as_ref().err(),
        );
        let row = row?.ok_or(AppError::Unauthorized)?;
        super::authenticated_key_from_row(row, value, pepper)
    }

    fn observe_key_authentication(
        &self,
        phase: &'static str,
        acquire_elapsed: std::time::Duration,
        query_elapsed: Option<std::time::Duration>,
        error: Option<&sqlx::Error>,
    ) {
        let pool_size = self.pool.size();
        let pool_idle = self.pool.num_idle();
        let acquire_elapsed_ms = acquire_elapsed.as_millis() as u64;
        let query_elapsed_ms = query_elapsed.map(|elapsed| elapsed.as_millis() as u64);
        if let Some(error) = error {
            tracing::warn!(
                operation = "authenticate_key",
                pool_role = self.pool_role,
                phase,
                outcome = "failed",
                error_kind = crate::error::sqlx_error_kind(error),
                acquire_elapsed_ms,
                query_elapsed_ms,
                pool_max = self.pool.options().get_max_connections(),
                pool_size,
                pool_idle,
                pool_in_use = (pool_size as usize).saturating_sub(pool_idle),
                acquire_timeout_ms = self.pool.options().get_acquire_timeout().as_millis() as u64,
                "client key authentication database observation"
            );
        } else {
            tracing::debug!(
                operation = "authenticate_key",
                pool_role = self.pool_role,
                phase,
                outcome = "completed",
                acquire_elapsed_ms,
                query_elapsed_ms,
                pool_max = self.pool.options().get_max_connections(),
                pool_size,
                pool_idle,
                pool_in_use = (pool_size as usize).saturating_sub(pool_idle),
                "client key authentication database observation"
            );
        }
    }
    pub async fn key_view(&self, key: &AuthenticatedKey) -> Result<KeyView, AppError> {
        let row = sqlx::query(
            "SELECT k.created_at, a.available_micros FROM key_records k JOIN credit_accounts a ON a.id = k.account_id WHERE k.id = $1",
        )
        .bind(key.key_id.to_string())
        .fetch_one(&self.pool)
        .await?;
        Ok(KeyView {
            key_id: key.key_id,
            alias: key.alias.clone(),
            currency: key.currency.clone(),
            credential_generation: key.credential_generation,
            created_at: row.try_get("created_at")?,
            policy: key.policy.clone(),
            available_balance: micros_to_decimal_string(row.try_get("available_micros")?),
        })
    }
    pub async fn rename_key(&self, key_id: Uuid, alias: &str) -> Result<KeyAliasView, AppError> {
        let alias = alias.trim();
        validate_key_alias(alias)?;
        let updated_at = unix_millis();
        let updated =
            sqlx::query("UPDATE key_records SET alias = $1, updated_at = $2 WHERE id = $3")
                .bind(alias)
                .bind(updated_at)
                .bind(key_id.to_string())
                .execute(&self.pool)
                .await?;
        if updated.rows_affected() != 1 {
            return Err(AppError::NotFound);
        }
        Ok(KeyAliasView {
            key_id,
            alias: alias.to_owned(),
            updated_at,
        })
    }
    pub async fn key_limit_snapshot(&self, key_id: Uuid) -> Result<KeyLimitSnapshot, AppError> {
        let captured_at = unix_millis();
        let key_id_string = key_id.to_string();
        let context = sqlx::query(
            "SELECT k.currency, k.policy_json, a.available_micros, a.reserved_micros AS account_reserved_micros, COALESCE(s.settled_lifetime_micros, 0) AS settled_lifetime_micros, COALESCE(s.reserved_micros, 0) AS key_reserved_micros FROM key_records k JOIN credit_accounts a ON a.id = k.account_id LEFT JOIN key_budget_state s ON s.key_id = k.id WHERE k.id = $1",
        )
        .bind(&key_id_string)
        .fetch_optional(&self.pool)
        .await?
        .ok_or(AppError::NotFound)?;
        let policy_json: String = context.try_get("policy_json")?;
        let policy: KeyPolicy = serde_json::from_str(&policy_json)
            .map_err(|_| AppError::internal("keys_key_limit_snapshot_1"))?;
        let key_reserved_micros: i64 = context.try_get("key_reserved_micros")?;
        let settled_lifetime_micros: i64 = context.try_get("settled_lifetime_micros")?;
        let daily_settled: i64 = sqlx::query(
            "SELECT COALESCE((SELECT settled_micros FROM key_budget_daily_rollups WHERE key_id = $1 AND day_bucket = $2), 0) AS amount",
        )
        .bind(&key_id_string)
        .bind(captured_at / 86_400_000)
        .fetch_one(&self.pool)
        .await?
        .try_get("amount")?;
        let weekly_cutoff = captured_at.saturating_sub(7 * 86_400_000);
        let weekly = sqlx::query(
            "WITH current_week AS (
                SELECT c.consumed_micros,c.period_end,
                       c.funded_micros-c.consumed_micros-a.available_micros AS held
                FROM subscription_entitlements e JOIN credit_accounts a ON a.id=e.account_id
                JOIN entitlement_cycles c ON c.id=e.current_cycle_id
                WHERE e.account_id=(SELECT account_id FROM key_records WHERE id=$1)
                AND e.provider='weekly-budget' AND e.status='active' AND e.external_subscription_id=$1
             ) SELECT CAST(COALESCE((SELECT consumed_micros FROM current_week), SUM(amount_micros), 0) AS BIGINT) AS amount,
                      MIN(settled_at) AS oldest, (SELECT period_end FROM current_week) AS period_end,
                      (SELECT held FROM current_week) AS held
               FROM key_budget_usage_events WHERE key_id=$1 AND settled_at >= $2
               AND NOT EXISTS (SELECT 1 FROM current_week)",
        )
        .bind(&key_id_string)
        .bind(weekly_cutoff)
        .fetch_one(&self.pool)
        .await?;
        let weekly_settled: i64 = weekly.try_get("amount")?;
        let weekly_oldest: Option<i64> = weekly.try_get("oldest")?;
        let window_start = captured_at / 60_000 * 60_000;
        let rate = sqlx::query(
            "SELECT requests, tokens FROM rate_limit_windows WHERE key_id = $1 AND window_start = $2",
        )
        .bind(&key_id_string)
        .bind(window_start)
        .fetch_optional(&self.pool)
        .await?;
        let requests_used = rate
            .as_ref()
            .map(|row| row.try_get::<i64, _>("requests"))
            .transpose()?
            .unwrap_or(0)
            .max(0) as u64;
        let tokens_used = rate
            .as_ref()
            .map(|row| row.try_get::<i64, _>("tokens"))
            .transpose()?
            .unwrap_or(0)
            .max(0) as u64;
        let active = sqlx::query(KEY_ACTIVE_REQUESTS_SQL)
            .bind(&key_id_string)
            .fetch_one(&self.pool)
            .await?
            .try_get::<i64, _>("active")?
            .max(0) as u64;
        let rpm_limit = policy.requests_per_minute.map(u64::from);
        let tpm_limit = policy.tokens_per_minute;
        let concurrency_limit = policy.max_concurrency.map(u64::from);
        Ok(KeyLimitSnapshot {
            key_id,
            captured_at,
            currency: context.try_get("currency")?,
            available_balance: micros_to_decimal_string(context.try_get("available_micros")?),
            reserved_balance: micros_to_decimal_string(context.try_get("account_reserved_micros")?),
            rpm: KeyRateLimitSnapshot {
                limit: rpm_limit,
                used: requests_used,
                remaining: rpm_limit.map(|limit| limit.saturating_sub(requests_used)),
                reset_at: rpm_limit.map(|_| window_start + 60_000),
            },
            tpm: KeyRateLimitSnapshot {
                limit: tpm_limit,
                used: tokens_used,
                remaining: tpm_limit.map(|limit| limit.saturating_sub(tokens_used)),
                reset_at: tpm_limit.map(|_| window_start + 60_000),
            },
            concurrency: KeyConcurrencySnapshot {
                limit: policy.max_concurrency,
                active,
                remaining: concurrency_limit.map(|limit| limit.saturating_sub(active)),
            },
            daily_budget: key_budget_snapshot(
                policy.daily_budget.as_deref(),
                daily_settled,
                key_reserved_micros,
                Some((captured_at / 86_400_000 + 1) * 86_400_000),
            )?,
            weekly_budget: key_budget_snapshot(
                policy.weekly_budget.as_deref(),
                weekly_settled,
                weekly
                    .try_get::<Option<i64>, _>("held")?
                    .unwrap_or(key_reserved_micros),
                weekly
                    .try_get::<Option<i64>, _>("period_end")?
                    .or_else(|| weekly_oldest.map(|oldest| oldest.saturating_add(7 * 86_400_000))),
            )?,
            lifetime_budget: key_budget_snapshot(
                policy.lifetime_budget.as_deref(),
                settled_lifetime_micros,
                key_reserved_micros,
                None,
            )?,
        })
    }
    pub async fn require_key_tenant(
        &self,
        key_id: Uuid,
        tenant_external_id: &str,
    ) -> Result<(), AppError> {
        let exists = sqlx::query(
            "SELECT k.id FROM key_records k JOIN tenants t ON t.id = k.tenant_id WHERE k.id = $1 AND t.external_id = $2",
        )
        .bind(key_id.to_string())
        .bind(tenant_external_id)
        .fetch_optional(&self.pool)
        .await?
        .is_some();
        exists.then_some(()).ok_or(AppError::Forbidden)
    }
    pub async fn expire_key_provisioning_responses(&self, limit: i64) -> Result<u64, AppError> {
        let cutoff = unix_millis().saturating_sub(24 * 60 * 60 * 1_000);
        let now = unix_millis();
        let mut transaction = self.pool.begin().await?;
        let provisioning = sqlx::query(
            "UPDATE key_records SET issued_key_ciphertext = NULL WHERE id IN (SELECT id FROM key_records WHERE issued_key_ciphertext IS NOT NULL AND created_at < $1 ORDER BY created_at, id LIMIT $2)",
        )
        .bind(cutoff)
        .bind(limit)
        .execute(&mut *transaction)
        .await?;
        let rotations = sqlx::query(
            "UPDATE credential_rotation_replays SET response_ciphertext = NULL WHERE idempotency_key IN (SELECT idempotency_key FROM credential_rotation_replays WHERE response_ciphertext IS NOT NULL AND expires_at <= $1 ORDER BY expires_at, idempotency_key LIMIT $2)",
        )
        .bind(now)
        .bind(limit)
        .execute(&mut *transaction)
        .await?;
        transaction.commit().await?;
        Ok(provisioning
            .rows_affected()
            .saturating_add(rotations.rows_affected()))
    }
}

pub(crate) async fn replace_key_routing_grants_in_transaction(
    tx: &mut Transaction<'_, Any>,
    tenant_id: &str,
    key_id: Uuid,
    route_ids: &[Uuid],
    route_group_ids: &[Uuid],
    legacy_allowed_models: Option<&[String]>,
    now: i64,
) -> Result<(), AppError> {
    let mut routes = route_ids.iter().copied().collect::<BTreeSet<_>>();
    let groups = route_group_ids.iter().copied().collect::<BTreeSet<_>>();
    if routes.len() > 500 || groups.len() > 500 {
        return Err(AppError::BadRequest(
            "credential routing grants cannot exceed 500 routes or route groups".into(),
        ));
    }
    let key_exists = sqlx::query("SELECT id FROM key_records WHERE tenant_id = $1 AND id = $2")
        .bind(tenant_id)
        .bind(key_id.to_string())
        .fetch_optional(&mut **tx)
        .await?
        .is_some();
    if !key_exists {
        return Err(AppError::NotFound);
    }

    if let Some(allowed_models) = legacy_allowed_models {
        let allowed = allowed_models
            .iter()
            .map(|model| model.trim().to_owned())
            .collect::<BTreeSet<_>>();
        let rows = if allowed.contains("*") {
            sqlx::query("SELECT id FROM model_routes WHERE archived_at IS NULL AND tenant_id = $1 ORDER BY id")
                .bind(tenant_id)
                .fetch_all(&mut **tx)
                .await?
        } else if allowed.is_empty() {
            Vec::new()
        } else {
            let mut sql =
                "SELECT id FROM model_routes WHERE archived_at IS NULL AND tenant_id = $1 AND public_model IN (".to_owned();
            for index in 0..allowed.len() {
                if index != 0 {
                    sql.push_str(", ");
                }
                sql.push('$');
                sql.push_str(&(index + 2).to_string());
            }
            sql.push_str(") ORDER BY id");
            let mut query = sqlx::query(sqlx::AssertSqlSafe(sql)).bind(tenant_id);
            for model in allowed {
                query = query.bind(model);
            }
            query.fetch_all(&mut **tx).await?
        };
        for row in rows {
            routes.insert(parse_uuid(row.try_get("id")?)?);
        }
    }
    let requested = routes.iter().copied().collect::<Vec<_>>();
    lock_reverse_routes(tx, tenant_id, key_id, false, &requested).await?;
    require_grant_members(tx, "model_routes", tenant_id, &routes).await?;
    require_grant_members(tx, "route_groups", tenant_id, &groups).await?;
    let old_route_rows = sqlx::query(
        "SELECT model_route_id FROM routing_grants WHERE tenant_id = $1 AND key_id = $2 AND model_route_id IS NOT NULL ORDER BY model_route_id",
    )
    .bind(tenant_id)
    .bind(key_id.to_string())
    .fetch_all(&mut **tx)
    .await?;
    let mut affected_routes = old_route_rows
        .into_iter()
        .map(|row| parse_uuid(row.try_get("model_route_id")?))
        .collect::<Result<BTreeSet<_>, AppError>>()?;
    affected_routes.extend(routes.iter().copied());

    sqlx::query("DELETE FROM routing_grants WHERE tenant_id = $1 AND key_id = $2")
        .bind(tenant_id)
        .bind(key_id.to_string())
        .execute(&mut **tx)
        .await?;
    for chunk in routes.iter().collect::<Vec<_>>().chunks(200) {
        let mut sql = "INSERT INTO routing_grants (tenant_id, key_id, model_route_id, route_group_id, created_at) VALUES ".to_owned();
        for index in 0..chunk.len() {
            if index != 0 {
                sql.push_str(", ");
            }
            let offset = index * 4;
            sql.push_str(&format!(
                "(${}, ${}, ${}, NULL, ${})",
                offset + 1,
                offset + 2,
                offset + 3,
                offset + 4
            ));
        }
        let mut query = sqlx::query(sqlx::AssertSqlSafe(sql));
        for route_id in chunk {
            query = query
                .bind(tenant_id)
                .bind(key_id.to_string())
                .bind(route_id.to_string())
                .bind(now);
        }
        query.execute(&mut **tx).await?;
    }
    for chunk in groups.iter().collect::<Vec<_>>().chunks(200) {
        let mut sql = "INSERT INTO routing_grants (tenant_id, key_id, model_route_id, route_group_id, created_at) VALUES ".to_owned();
        for index in 0..chunk.len() {
            if index != 0 {
                sql.push_str(", ");
            }
            let offset = index * 4;
            sql.push_str(&format!(
                "(${}, ${}, NULL, ${}, ${})",
                offset + 1,
                offset + 2,
                offset + 3,
                offset + 4
            ));
        }
        let mut query = sqlx::query(sqlx::AssertSqlSafe(sql));
        for group_id in chunk {
            query = query
                .bind(tenant_id)
                .bind(key_id.to_string())
                .bind(group_id.to_string())
                .bind(now);
        }
        query.execute(&mut **tx).await?;
    }
    bump_credential_grant_revisions(tx, tenant_id, &[key_id]).await?;
    bump_route_grant_revisions(
        tx,
        tenant_id,
        &affected_routes.into_iter().collect::<Vec<_>>(),
    )
    .await?;
    Ok(())
}

async fn require_grant_members(
    tx: &mut Transaction<'_, Any>,
    table: &str,
    tenant_id: &str,
    ids: &BTreeSet<Uuid>,
) -> Result<(), AppError> {
    if ids.is_empty() {
        return Ok(());
    }
    let prefix = match table {
        "model_routes" => {
            "SELECT COUNT(*) AS found FROM model_routes WHERE archived_at IS NULL AND tenant_id = "
        }
        "route_groups" => "SELECT COUNT(*) AS found FROM route_groups WHERE tenant_id = ",
        _ => return Err(AppError::internal("keys_require_grant_members_1")),
    };
    let mut sql = prefix.to_owned();
    sql.push_str("$1 AND id IN (");
    for index in 0..ids.len() {
        if index != 0 {
            sql.push_str(", ");
        }
        sql.push('$');
        sql.push_str(&(index + 2).to_string());
    }
    sql.push(')');
    let mut query = sqlx::query(sqlx::AssertSqlSafe(sql)).bind(tenant_id);
    for id in ids {
        query = query.bind(id.to_string());
    }
    let found: i64 = query.fetch_one(&mut **tx).await?.try_get("found")?;
    if found != ids.len() as i64 {
        return Err(AppError::NotFound);
    }
    Ok(())
}

fn provisioned_cloud_credential_from_stable_row(
    row: AnyRow,
    expected_principal: &str,
    expected_currency: &str,
    expected_request_hash: &str,
    pepper: &[u8],
) -> Result<ProvisionedCloudCredential, AppError> {
    let principal: String = row.try_get("principal_external_id")?;
    let alias: String = row.try_get("alias")?;
    let currency: String = row.try_get("currency")?;
    let provisioning_request_hash: Option<String> = row.try_get("provisioning_request_hash")?;
    if principal != expected_principal
        || alias != "MemeLoop Cloud"
        || !currency.eq_ignore_ascii_case(expected_currency)
        || provisioning_request_hash.as_deref() != Some(expected_request_hash)
    {
        return Err(AppError::Conflict(
            "MemeLoop Cloud principal identity does not match its stable provisioning contract"
                .into(),
        ));
    }
    let key_id = parse_uuid(row.try_get("id")?)?;
    let account_id = parse_uuid(row.try_get("account_id")?)?;
    let fingerprint: Option<String> = row.try_get("fingerprint")?;
    let fingerprint = fingerprint.ok_or(AppError::internal(
        "keys_provisioned_cloud_credential_from_stable_row_1",
    ))?;
    let status: String = row.try_get("status")?;
    let generation: i64 = row.try_get("credential_generation")?;
    let generation_active = row.try_get::<i64, _>("generation_active")? != 0;
    let ciphertext: Option<String> = row.try_get("issued_key_ciphertext")?;
    // Never replay a secret while the stable identity is suspended/revoked or
    // after its generation has been revoked. Financial lifecycle events still
    // receive stable public metadata so cancellation cannot be stranded.
    let key = if status == "active" && generation == 1 && generation_active {
        ciphertext
            .as_deref()
            .map(|ciphertext| {
                let issued = decode_json::<IssuedKey>(ciphertext)?;
                let (_, secret_fingerprint) = crypto::hash_credential(&issued.key, pepper);
                if issued.key_id != key_id
                    || issued.account_id != account_id
                    || issued.alias != alias
                    || issued.currency != currency
                    || issued.credential_generation != generation
                    || issued.fingerprint != fingerprint
                    || secret_fingerprint != fingerprint
                {
                    return Err(AppError::internal(
                        "keys_provisioned_cloud_credential_from_stable_row_2",
                    ));
                }
                Ok(issued.key)
            })
            .transpose()?
    } else {
        None
    };
    Ok(ProvisionedCloudCredential {
        key_id,
        account_id,
        alias,
        currency,
        credential_generation: generation,
        fingerprint,
        key,
    })
}

fn cloud_credential_provisioning_request_hash(
    tenant_external_id: &str,
    principal_external_id: &str,
    currency: &str,
) -> Result<String, AppError> {
    let canonical = serde_json::to_vec(&serde_json::json!({
        "contract": "memeloop-cloud-stable-credential-v1",
        "tenant_external_id": tenant_external_id.trim(),
        "principal_external_id": principal_external_id.trim(),
        "currency": currency.to_uppercase(),
    }))
    .map_err(|_| AppError::internal("keys_cloud_credential_provisioning_request_hash_1"))?;
    Ok(format!("{:x}", Sha256::digest(canonical)))
}

async fn insert_credential(
    tx: &mut sqlx::Transaction<'_, sqlx::Any>,
    issued: &crypto::IssuedCredential,
    generation: i64,
    now: i64,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO key_credentials (id, key_id, generation, secret_hash, fingerprint, secret_plaintext, created_at) VALUES ($1, $2, $3, $4, $5, $6, $7)",
    )
    .bind(issued.credential_id.to_string())
    .bind(issued.key_id.to_string())
    .bind(generation)
    .bind(issued.secret_hash.clone())
    .bind(&issued.fingerprint)
    .bind(&issued.secret)
    .bind(now)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

fn managed_key_view(row: AnyRow) -> Result<ManagedKeyView, AppError> {
    let policy_json: String = row.try_get("policy_json")?;
    Ok(ManagedKeyView {
        key_id: parse_uuid(row.try_get("id")?)?,
        account_id: parse_uuid(row.try_get("account_id")?)?,
        tenant_external_id: row.try_get("tenant_external_id")?,
        principal_external_id: row.try_get("principal_external_id")?,
        alias: row.try_get("alias")?,
        currency: row.try_get("currency")?,
        status: row.try_get("status")?,
        creation_source: row.try_get("creation_source")?,
        archived_at: row.try_get("archived_at")?,
        credential_generation: row.try_get("credential_generation")?,
        fingerprint: row.try_get("fingerprint")?,
        credential_copy_available: row.try_get::<i64, _>("credential_copy_available")? != 0,
        created_at: row.try_get("created_at")?,
        updated_at: row.try_get("updated_at")?,
        policy: serde_json::from_str(&policy_json)
            .map_err(|_| AppError::internal("keys_managed_key_view_1"))?,
        available_balance: micros_to_decimal_string(row.try_get("available_micros")?),
        reserved_balance: micros_to_decimal_string(row.try_get("reserved_micros")?),
    })
}
pub(crate) fn validate_key_policy(policy: &KeyPolicy) -> Result<(), AppError> {
    if policy.requests_per_minute == Some(0)
        || policy.tokens_per_minute == Some(0)
        || policy.max_concurrency == Some(0)
    {
        return Err(AppError::BadRequest(
            "RPM, TPM, and maximum concurrency must be positive".into(),
        ));
    }
    if policy
        .tokens_per_minute
        .is_some_and(|limit| limit > JSON_SAFE_INTEGER_MAX)
    {
        return Err(AppError::BadRequest(format!(
            "TPM must not exceed the JSON safe integer maximum {JSON_SAFE_INTEGER_MAX}"
        )));
    }
    for value in [
        policy.daily_budget.as_deref(),
        policy.weekly_budget.as_deref(),
        policy.lifetime_budget.as_deref(),
    ]
    .into_iter()
    .flatten()
    {
        let decimal = Decimal::from_str_exact(value)
            .map_err(|_| AppError::BadRequest("key budgets must be decimal strings".into()))?;
        if decimal.is_sign_negative() {
            return Err(AppError::BadRequest(
                "key budgets cannot be negative".into(),
            ));
        }
        decimal_to_micros(decimal)?;
    }
    Ok(())
}
fn validate_key_input(input: &CreateKeyInput) -> Result<(), AppError> {
    for (field, value) in [
        ("tenant_external_id", input.tenant_external_id.as_str()),
        (
            "principal_external_id",
            input.principal_external_id.as_str(),
        ),
        ("alias", input.alias.as_str()),
    ] {
        let value = value.trim();
        if value.is_empty() || value.chars().count() > 200 || value.chars().any(char::is_control) {
            return Err(AppError::BadRequest(format!(
                "{field} must contain 1 to 200 non-control characters"
            )));
        }
    }
    validate_key_policy(&input.policy)
}
fn validate_key_alias(alias: &str) -> Result<(), AppError> {
    if alias.is_empty() || alias.chars().count() > 200 || alias.chars().any(char::is_control) {
        return Err(AppError::BadRequest(
            "alias must contain 1 to 200 non-control characters".into(),
        ));
    }
    Ok(())
}
fn key_budget_snapshot(
    configured: Option<&str>,
    settled_micros: i64,
    reserved_micros: i64,
    reset_at: Option<i64>,
) -> Result<KeyBudgetSnapshot, AppError> {
    let limit_micros = configured
        .map(|value| {
            Decimal::from_str_exact(value)
                .map_err(|_| AppError::internal("keys_key_budget_snapshot_1"))
                .and_then(decimal_to_micros)
        })
        .transpose()?;
    Ok(KeyBudgetSnapshot {
        limit: configured.map(str::to_owned),
        settled: micros_to_decimal_string(settled_micros.max(0)),
        reserved: micros_to_decimal_string(reserved_micros.max(0)),
        remaining: limit_micros.map(|limit| {
            micros_to_decimal_string(
                limit
                    .saturating_sub(settled_micros)
                    .saturating_sub(reserved_micros)
                    .max(0),
            )
        }),
        reset_at: configured.and(reset_at),
    })
}

#[cfg(test)]
#[path = "key_authentication_tests.rs"]
mod key_authentication_tests;

#[cfg(test)]
mod tests {
    use super::super::super::*;

    #[test]
    fn optional_policy_validation_keeps_zero_and_tpm_overflow_invalid() {
        validate_key_policy(&KeyPolicy::default()).unwrap();
        for policy in [
            KeyPolicy {
                requests_per_minute: Some(0),
                ..KeyPolicy::default()
            },
            KeyPolicy {
                tokens_per_minute: Some(0),
                ..KeyPolicy::default()
            },
            KeyPolicy {
                max_concurrency: Some(0),
                ..KeyPolicy::default()
            },
            KeyPolicy {
                tokens_per_minute: Some(JSON_SAFE_INTEGER_MAX + 1),
                ..KeyPolicy::default()
            },
        ] {
            assert!(matches!(
                validate_key_policy(&policy),
                Err(AppError::BadRequest(_))
            ));
        }
        validate_key_policy(&KeyPolicy {
            requests_per_minute: Some(u32::MAX),
            tokens_per_minute: Some(JSON_SAFE_INTEGER_MAX),
            max_concurrency: Some(u32::MAX),
            ..KeyPolicy::default()
        })
        .unwrap();
    }

    #[tokio::test]
    async fn direct_copy_checks_scope_tenant_hash_and_revocation() {
        let directory = tempfile::tempdir().unwrap();
        let database = Database::connect(&format!(
            "sqlite://{}?mode=rwc",
            directory.path().join("direct-copy.db").display()
        ))
        .await
        .unwrap();
        database.migrate().await.unwrap();
        let pepper = b"direct copy test pepper longer than thirty-two bytes";
        let issued = database
            .create_key(
                CreateKeyInput {
                    tenant_external_id: "direct-copy".into(),
                    principal_external_id: "member".into(),
                    alias: "copyable".into(),
                    currency: "USD".into(),
                    policy: KeyPolicy::default(),
                    initial_balance: Decimal::ZERO,
                    idempotency_key: None,
                },
                pepper,
            )
            .await
            .unwrap();
        let listed = database
            .list_managed_keys(Some("direct-copy"), Some("member"))
            .await
            .unwrap();
        assert!(listed[0].credential_copy_available);
        assert!(matches!(
            database
                .copy_key_credential(issued.key_id, pepper, None, false)
                .await,
            Err(AppError::Forbidden)
        ));
        assert!(matches!(
            database
                .copy_key_credential(issued.key_id, pepper, Some("foreign"), true)
                .await,
            Err(AppError::Forbidden)
        ));
        for _ in 0..3 {
            let copied = database
                .copy_key_credential(issued.key_id, pepper, Some("direct-copy"), true)
                .await
                .unwrap();
            assert!(copied.key == issued.key);
            assert_eq!(copied.credential_generation, 1);
        }
        sqlx::query("UPDATE key_credentials SET secret_plaintext = 'wrong-original-value' WHERE key_id = $1")
            .bind(issued.key_id.to_string()).execute(&database.pool).await.unwrap();
        assert!(matches!(
            database
                .copy_key_credential(issued.key_id, pepper, None, true)
                .await,
            Err(AppError::Internal { .. })
        ));
        database
            .store_key_credential_plaintext(issued.key_id, &issued.key, pepper)
            .await
            .unwrap();
        let repaired = database
            .copy_key_credential(issued.key_id, pepper, None, true)
            .await
            .unwrap();
        assert!(repaired.key == issued.key);
        sqlx::query("UPDATE key_credentials SET secret_plaintext = NULL WHERE key_id = $1")
            .bind(issued.key_id.to_string())
            .execute(&database.pool)
            .await
            .unwrap();
        assert!(matches!(
            database
                .copy_key_credential(issued.key_id, pepper, None, true)
                .await,
            Err(AppError::NotFound)
        ));
        assert!(matches!(
            database
                .store_key_credential_plaintext(issued.key_id, "wrong-original-value", pepper)
                .await,
            Err(AppError::BadRequest(_))
        ));
        database
            .store_key_credential_plaintext(issued.key_id, &issued.key, pepper)
            .await
            .unwrap();
        let copied = database
            .copy_key_credential(issued.key_id, pepper, None, true)
            .await
            .unwrap();
        assert!(copied.key == issued.key);
        database
            .set_key_status(issued.key_id, "revoked")
            .await
            .unwrap();
        assert!(matches!(
            database
                .copy_key_credential(issued.key_id, pepper, None, true)
                .await,
            Err(AppError::Forbidden)
        ));
        let plaintext: Option<String> =
            sqlx::query_scalar("SELECT secret_plaintext FROM key_credentials WHERE key_id = $1")
                .bind(issued.key_id.to_string())
                .fetch_one(&database.pool)
                .await
                .unwrap();
        assert!(plaintext.is_none());
    }

    #[tokio::test]
    async fn sqlite_key_rotation_is_concurrent_idempotent_and_resource_bound() {
        let directory = tempfile::tempdir().unwrap();
        let database_url = format!(
            "sqlite://{}?mode=rwc",
            directory.path().join("key-rotation.db").display()
        );
        let database = Database::connect_with_max(&database_url, 8).await.unwrap();
        database.migrate().await.unwrap();
        let pepper: &'static [u8] = b"a rotation credential pepper longer than thirty-two bytes";
        let issued = database
            .create_key(
                CreateKeyInput {
                    tenant_external_id: "tenant".to_owned(),
                    principal_external_id: "member".to_owned(),
                    alias: "stable-identity".to_owned(),
                    currency: "USD".to_owned(),
                    policy: KeyPolicy {
                        allowed_models: vec!["codex-test".to_owned()],
                        ..KeyPolicy::default()
                    },
                    initial_balance: Decimal::ONE,
                    idempotency_key: None,
                },
                pepper,
            )
            .await
            .unwrap();

        let barrier = std::sync::Arc::new(tokio::sync::Barrier::new(8));
        let key_id = issued.key_id;
        let mut tasks = Vec::new();
        for _ in 0..8 {
            let database = database.clone();
            let barrier = barrier.clone();
            tasks.push(tokio::spawn(async move {
                barrier.wait().await;
                database
                    .rotate_key(key_id, "same-key-rotation", pepper)
                    .await
            }));
        }
        let mut rotated = Vec::new();
        for task in tasks {
            rotated.push(task.await.unwrap().unwrap());
        }
        assert!(rotated.iter().all(|value| {
            value.key_id == issued.key_id
                && value.account_id == issued.account_id
                && value.credential_generation == 2
                && value.key == rotated[0].key
        }));
        assert!(matches!(
            database.authenticate_key(&issued.key, pepper).await,
            Err(AppError::Unauthorized)
        ));
        let authenticated = database
            .authenticate_key(&rotated[0].key, pepper)
            .await
            .unwrap();
        assert_eq!(authenticated.account_id, issued.account_id);
        assert_eq!(authenticated.policy.requests_per_minute, None);
        assert_eq!(
            database
                .copy_key_credential(issued.key_id, pepper, None, true)
                .await
                .unwrap()
                .key,
            rotated[0].key
        );

        let service = database
            .create_service_token(
                CreateServiceTokenInput {
                    name: "resource-binding-test".to_owned(),
                    scopes: vec!["keys:write".to_owned()],
                    tenant_external_id: None,
                },
                pepper,
            )
            .await
            .unwrap();
        assert!(matches!(
            database
                .rotate_service_token(service.service_id, "same-key-rotation", pepper)
                .await,
            Err(AppError::BadRequest(_))
        ));

        let replay_row = sqlx::query(
            "SELECT request_hash, response_ciphertext FROM credential_rotation_replays WHERE idempotency_key = $1",
        )
        .bind("same-key-rotation")
        .fetch_one(&database.pool)
        .await
        .unwrap();
        let request_hash: String = replay_row.try_get("request_hash").unwrap();
        let ciphertext: String = replay_row.try_get("response_ciphertext").unwrap();
        assert_eq!(request_hash.len(), 64);
        let replay: serde_json::Value = serde_json::from_str(&ciphertext).unwrap();
        assert_eq!(replay["key"].as_str(), Some(rotated[0].key.as_str()));

        sqlx::query(
            "UPDATE credential_rotation_replays SET expires_at = $1 WHERE idempotency_key = $2",
        )
        .bind(unix_millis().saturating_sub(1))
        .bind("same-key-rotation")
        .execute(&database.pool)
        .await
        .unwrap();
        database
            .expire_key_provisioning_responses(100)
            .await
            .unwrap();
        let expired: Option<String> = sqlx::query(
            "SELECT response_ciphertext FROM credential_rotation_replays WHERE idempotency_key = $1",
        )
        .bind("same-key-rotation")
        .fetch_one(&database.pool)
        .await
        .unwrap()
        .try_get("response_ciphertext")
        .unwrap();
        assert!(expired.is_none());
        assert!(matches!(
            database
                .rotate_key(issued.key_id, "same-key-rotation", pepper)
                .await,
            Err(AppError::BadRequest(_))
        ));
        let generation: i64 =
            sqlx::query("SELECT credential_generation FROM key_records WHERE id = $1")
                .bind(issued.key_id.to_string())
                .fetch_one(&database.pool)
                .await
                .unwrap()
                .try_get("credential_generation")
                .unwrap();
        assert_eq!(generation, 2);
    }
    #[tokio::test]
    async fn key_provisioning_replays_one_stored_response_for_an_idempotency_key() {
        let directory = tempfile::tempdir().unwrap();
        let database_url = format!(
            "sqlite://{}?mode=rwc",
            directory.path().join("key-idempotency.db").display()
        );
        let database = Database::connect(&database_url).await.unwrap();
        database.migrate().await.unwrap();
        let pepper = b"a downstream key pepper longer than thirty-two bytes";
        let request = |alias: &str| CreateKeyInput {
            tenant_external_id: "tenant".to_owned(),
            principal_external_id: "member".to_owned(),
            alias: alias.to_owned(),
            currency: "USD".to_owned(),
            policy: KeyPolicy::default(),
            initial_balance: Decimal::ONE,
            idempotency_key: Some("registration-event-1".to_owned()),
        };

        // Fail after the key row is inserted but before its grant can commit.
        sqlx::query("CREATE TRIGGER fail_initial_grant BEFORE INSERT ON ledger_entries BEGIN SELECT RAISE(ABORT,'grant fault'); END")
            .execute(&database.pool).await.unwrap();
        assert!(
            database
                .create_key(request("primary"), pepper)
                .await
                .is_err()
        );
        assert!(database.last_confirmed_write().is_none());
        sqlx::query("DROP TRIGGER fail_initial_grant")
            .execute(&database.pool)
            .await
            .unwrap();
        let first = database
            .create_key(request("primary"), pepper)
            .await
            .unwrap();
        let confirmed = database.last_confirmed_write().unwrap();
        let replay = database
            .create_key(request("primary"), pepper)
            .await
            .unwrap();
        assert_eq!(replay.key_id, first.key_id);
        assert_eq!(replay.account_id, first.account_id);
        assert_eq!(replay.key, first.key);
        assert!(matches!(
            database.create_key(request("different"), pepper).await,
            Err(AppError::BadRequest(_))
        ));
        assert_eq!(database.last_confirmed_write(), Some(confirmed));
        // Neither a late notification for the old write nor a successful
        // idempotent replay proves recovery after a failed readiness probe.
        database.invalidate_write_evidence();
        database.observe_committed_write(confirmed);
        let replay = database
            .create_key(request("primary"), pepper)
            .await
            .unwrap();
        assert_eq!(replay.key_id, first.key_id);
        assert!(database.last_confirmed_write().is_none());

        let count: i64 = sqlx::query("SELECT COUNT(*) AS count FROM key_records")
            .fetch_one(&database.pool)
            .await
            .unwrap()
            .try_get("count")
            .unwrap();
        assert_eq!(count, 1);
        let ciphertext: String =
            sqlx::query("SELECT issued_key_ciphertext FROM key_records WHERE id = $1")
                .bind(first.key_id.to_string())
                .fetch_one(&database.pool)
                .await
                .unwrap()
                .try_get("issued_key_ciphertext")
                .unwrap();
        let replay: serde_json::Value = serde_json::from_str(&ciphertext).unwrap();
        assert_eq!(replay["key"].as_str(), Some(first.key.as_str()));

        let other_tenant = database
            .create_key(
                CreateKeyInput {
                    tenant_external_id: "other-tenant".to_owned(),
                    principal_external_id: "member".to_owned(),
                    alias: "primary".to_owned(),
                    currency: "USD".to_owned(),
                    policy: KeyPolicy::default(),
                    initial_balance: Decimal::ONE,
                    idempotency_key: Some("registration-event-1".to_owned()),
                },
                pepper,
            )
            .await
            .unwrap();
        assert_ne!(other_tenant.key_id, first.key_id);
        assert!(database.last_confirmed_write().is_some());
    }

    #[tokio::test]
    async fn prepaid_weekly_budget_funds_only_zero_balance_and_refills_once() {
        let directory = tempfile::tempdir().unwrap();
        let database_url = format!(
            "sqlite://{}?mode=rwc",
            directory.path().join("weekly-budget.db").display()
        );
        let database = Database::connect(&database_url).await.unwrap();
        database.migrate().await.unwrap();
        let pepper = b"a downstream key pepper longer than thirty-two bytes";
        let policy = |limit: &str| KeyPolicy {
            enforcement_mode: EnforcementMode::Prepaid,
            weekly_budget: Some(limit.to_owned()),
            ..KeyPolicy::default()
        };
        let request = |alias: &str, initial_balance| CreateKeyInput {
            tenant_external_id: "tenant".to_owned(),
            principal_external_id: "member".to_owned(),
            alias: alias.to_owned(),
            currency: "USD".to_owned(),
            policy: policy("100"),
            initial_balance,
            idempotency_key: None,
        };
        let available = async |id| {
            database
                .key_limit_snapshot(id)
                .await
                .unwrap()
                .available_balance
        };
        let issued = database
            .create_key(request("weekly", Decimal::ZERO), pepper)
            .await
            .unwrap();
        let id = issued.key_id;
        assert_eq!(available(id).await, "100");
        assert!(matches!(
            database
                .grant(
                    issued.account_id,
                    Decimal::ONE,
                    "external",
                    "weekly-external-grant"
                )
                .await,
            Err(AppError::Conflict(_))
        ));
        database.update_key_policy(id, policy("7")).await.unwrap();
        assert_eq!(available(id).await, "7");

        // Leave a partial balance so a no-op and an additive refill both fail.
        let key = database
            .authenticate_key(&issued.key, pepper)
            .await
            .unwrap();
        let price = database
            .upsert_model_price("weekly", "USD", Decimal::ZERO, Decimal::ONE)
            .await
            .unwrap();
        let reservation = database
            .reserve_usage(&key, &price, 0, 5_000_000)
            .await
            .unwrap();
        let later = unix_millis() + 8 * 86_400_000;
        assert_eq!(database.renew_weekly_budgets(later).await.unwrap(), 0);
        // The reserved subscription fills the first page but cannot renew.
        let second = database
            .create_key(request("second-weekly", Decimal::ZERO), pepper)
            .await
            .unwrap();
        assert_eq!(
            database
                .renew_weekly_budgets_paged::<1>(later)
                .await
                .unwrap(),
            1
        );
        database
            .settle_usage(&reservation, 0, 5_000_000)
            .await
            .unwrap();
        assert_eq!(available(id).await, "2");
        assert_eq!(database.renew_weekly_budgets(later).await.unwrap(), 1);
        assert_eq!(available(id).await, "7");
        assert_eq!(
            database
                .key_limit_snapshot(id)
                .await
                .unwrap()
                .weekly_budget
                .settled,
            "0"
        );
        assert_eq!(database.renew_weekly_budgets(later).await.unwrap(), 0);
        assert_eq!(available(id).await, "7");

        // The first renewal removes its row from the due set. The next page
        // must still reach the second key in this tick, not skip it via OFFSET.
        let next = later + 8 * 86_400_000;
        assert_eq!(
            database
                .renew_weekly_budgets_paged::<1>(next)
                .await
                .unwrap(),
            2
        );
        assert_eq!(database.renew_weekly_budgets(next).await.unwrap(), 0);
        assert_eq!(available(id).await, "7");
        assert_eq!(available(second.key_id).await, "100");

        // A terminal with unknown usage must retain its full backing without
        // blocking renewal, even when its eventual charge is smaller.
        for (alias, clear) in [("late-week", false), ("late-cleared", true)] {
            let delayed = database
                .create_key(request(alias, Decimal::ZERO), pepper)
                .await
                .unwrap();
            let late_key = database
                .authenticate_key(&delayed.key, pepper)
                .await
                .unwrap();
            let hold = database
                .reserve_usage(&late_key, &price, 0, 5_000_000)
                .await
                .unwrap();
            let rid = Uuid::now_v7().to_string();
            sqlx::query("INSERT INTO pending_proxy_settlements
            (request_id,tenant_id,key_id,account_id,reservation_id,owner_token,fence,contract_digest,contract_json,state,unknown_reason,created_at,updated_at)
            VALUES($1,$2,$3,$4,$5,'owner','fence','digest','{}','pending','authoritative_usage_unavailable',1,1)")
            .bind(&rid).bind(late_key.tenant_id.to_string()).bind(delayed.key_id.to_string())
            .bind(delayed.account_id.to_string()).bind(hold.id.to_string()).execute(&database.pool).await.unwrap();
            assert_eq!(database.renew_weekly_budgets(later).await.unwrap(), 0);
            sqlx::query("INSERT INTO proxy_operational_terminals
            (request_id,request_created_at,tenant_id,key_id,account_id,reservation_id,owner_token,fence,contract_digest,receipt_id,operational_digest,status_code,completed_at,duration_ms,response_object,recorded_at)
            SELECT request_id,created_at,tenant_id,key_id,account_id,reservation_id,owner_token,fence,contract_digest,'receipt','proof',499,2,1,'response',2
            FROM pending_proxy_settlements WHERE request_id=$1")
            .bind(&rid).execute(&database.pool).await.unwrap();
            assert_eq!(database.renew_weekly_budgets(later).await.unwrap(), 1);
            assert_eq!(database.renew_weekly_budgets(later).await.unwrap(), 0);
            let limits = database.key_limit_snapshot(delayed.key_id).await.unwrap();
            assert_eq!(limits.available_balance, "100");
            assert_eq!(limits.weekly_budget.reserved, "0");
            assert_eq!(limits.reserved_balance, "5");
            assert_eq!(limits.concurrency.active, 0);
            if clear {
                let mut cleared = policy("100");
                cleared.weekly_budget = None;
                database
                    .update_key_policy(delayed.key_id, cleared)
                    .await
                    .unwrap();
            }
            // An operational terminal isn't a usage receipt. The standalone
            // writer must still reject settlement of this pending request.
            assert!(matches!(
                database.settle_usage(&hold, 0, 2_000_000).await,
                Err(AppError::Conflict(_))
            ));
            // Exercise the ledger operation under the receipt transaction,
            // including replay after the weekly policy has been cleared.
            let usage = crate::db::TokenUsage {
                output_tokens: 2_000_000,
                ..Default::default()
            };
            for _ in 0..2 {
                let mut tx = database.begin_write_transaction().await.unwrap();
                let charge =
                    crate::db::settle_token_usage_in_transaction(&mut tx, &hold, &usage, later)
                        .await
                        .unwrap();
                tx.commit().await.unwrap();
                assert_eq!(charge, 2_000_000);
                let limits = database.key_limit_snapshot(delayed.key_id).await.unwrap();
                assert_eq!(limits.available_balance, if clear { "0" } else { "100" });
                assert_eq!(limits.reserved_balance, "0");
                if !clear {
                    assert_eq!(limits.weekly_budget.settled, "0");
                }
                assert_eq!(limits.lifetime_budget.settled, "2");
            }
        }

        let funded = database
            .create_key(request("funded", Decimal::TWO), pepper)
            .await
            .unwrap();
        assert_eq!(available(funded.key_id).await, "2");
        database
            .update_key_policy(funded.key_id, policy("7"))
            .await
            .unwrap();
        assert_eq!(available(funded.key_id).await, "2");

        let mut existing = request("existing", Decimal::ZERO);
        existing.policy.weekly_budget = None;
        let existing = database.create_key(existing, pepper).await.unwrap();
        for _ in 0..2 {
            database
                .update_key_policy(existing.key_id, policy("7"))
                .await
                .unwrap();
            assert_eq!(available(existing.key_id).await, "7");
        }
    }

    #[tokio::test]
    async fn alias_and_limit_snapshot_keep_stable_identity_and_authoritative_concurrency() {
        let directory = tempfile::tempdir().unwrap();
        let database_url = format!(
            "sqlite://{}?mode=rwc",
            directory.path().join("credential-limits.db").display()
        );
        let database = Database::connect(&database_url).await.unwrap();
        database.migrate().await.unwrap();
        let pepper = b"credential limits pepper longer than thirty-two bytes";
        let issued = database
            .create_key(
                CreateKeyInput {
                    tenant_external_id: "credential-limits".to_owned(),
                    principal_external_id: "member".to_owned(),
                    alias: "before".to_owned(),
                    currency: "USD".to_owned(),
                    policy: KeyPolicy {
                        requests_per_minute: Some(3),
                        tokens_per_minute: Some(1_000),
                        max_concurrency: Some(1),
                        daily_budget: Some("0.01".to_owned()),
                        weekly_budget: Some("0.02".to_owned()),
                        lifetime_budget: Some("0.03".to_owned()),
                        ..KeyPolicy::default()
                    },
                    initial_balance: Decimal::TWO,
                    idempotency_key: None,
                },
                pepper,
            )
            .await
            .unwrap();
        let before = database
            .authenticate_key(&issued.key, pepper)
            .await
            .unwrap();
        let renamed = database
            .rename_key(issued.key_id, "  after  ")
            .await
            .unwrap();
        assert_eq!(renamed.key_id, issued.key_id);
        assert_eq!(renamed.alias, "after");
        let after = database
            .authenticate_key(&issued.key, pepper)
            .await
            .unwrap();
        assert_eq!(after.key_id, before.key_id);
        assert_eq!(after.account_id, before.account_id);
        assert_eq!(after.credential_generation, before.credential_generation);
        assert_eq!(
            serde_json::to_value(&after.policy).unwrap(),
            serde_json::to_value(&before.policy).unwrap()
        );
        assert_eq!(after.alias, "after");

        let price = database
            .upsert_model_price("credential-limits", "USD", Decimal::ZERO, Decimal::ONE)
            .await
            .unwrap();
        let reservation = database
            .reserve_usage(&after, &price, 0, 100)
            .await
            .unwrap();

        let snapshot = database.key_limit_snapshot(issued.key_id).await.unwrap();
        assert_eq!(snapshot.key_id, issued.key_id);
        assert_eq!(snapshot.available_balance, "1.9999");
        assert_eq!(snapshot.reserved_balance, "0.0001");
        assert_eq!(snapshot.rpm.limit, Some(3));
        assert_eq!(snapshot.rpm.used, 1);
        assert_eq!(snapshot.tpm.limit, Some(1_000));
        assert_eq!(snapshot.tpm.used, 100);
        assert_eq!(snapshot.concurrency.limit, Some(1));
        assert_eq!(snapshot.concurrency.active, 1);
        assert_eq!(snapshot.concurrency.remaining, Some(0));
        assert_eq!(snapshot.daily_budget.limit.as_deref(), Some("0.01"));
        assert_eq!(snapshot.daily_budget.settled, "0");
        assert_eq!(snapshot.daily_budget.reserved, "0.0001");
        assert_eq!(snapshot.daily_budget.remaining.as_deref(), Some("0.0099"));
        assert!(matches!(
            database.reserve_usage(&after, &price, 0, 100).await,
            Err(AppError::LimitExceeded {
                reason: LimitReason::ConcurrencyExhausted,
                retry_after_seconds: Some(1),
            })
        ));

        database.settle_usage(&reservation, 0, 100).await.unwrap();
        let settled = database.key_limit_snapshot(issued.key_id).await.unwrap();
        assert_eq!(settled.concurrency.active, 0);
        assert_eq!(settled.concurrency.remaining, Some(1));
        assert_eq!(settled.daily_budget.settled, "0.0001");
        assert_eq!(settled.daily_budget.reserved, "0");
        let next = database
            .reserve_usage(&after, &price, 0, 100)
            .await
            .unwrap();
        database.settle_usage(&next, 0, 100).await.unwrap();
    }
}
