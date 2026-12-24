use super::super::*;

const SERVICE_TOKEN_ROTATION_RESOURCE: &str = "service_token";

// Managed credentials deliberately use an exact, versioned capability set.
// The bootstrap credential is the only principal that owns `*`; accepting a
// wildcard or an unknown value here would let a stored credential bypass the
// public service-token schema or silently acquire authority from a future
// release that introduces a matching scope.
const SUPPORTED_SERVICE_SCOPES: &[&str] = &[
    "credits:read",
    "credits:write",
    "entitlements:read",
    "entitlements:write",
    "filter_assistant:execute",
    "generations:quarantine:read",
    "generations:reconcile",
    "generations:write",
    "keys:read",
    "keys:write",
    "metrics:read",
    "oauth:write",
    "plugins:read",
    "plugins:write",
    "prices:read",
    "prices:write",
    "providers:read",
    "providers:write",
    "requests:read",
    "settlements:adjust",
    "routes:read",
    "routes:write",
    "schemas:read",
    "service_tokens:read",
    "service_tokens:write",
    "tenants:read",
    "tenants:write",
    "upstreams:import:write",
];

#[derive(Serialize, Deserialize)]
struct StoredIssuedServiceToken {
    service_id: Uuid,
    name: String,
    credential_generation: i64,
    token: String,
    fingerprint: String,
    scopes: Vec<String>,
    tenant_external_id: Option<String>,
}

impl From<&IssuedServiceToken> for StoredIssuedServiceToken {
    fn from(value: &IssuedServiceToken) -> Self {
        Self {
            service_id: value.service_id,
            name: value.name.clone(),
            credential_generation: value.credential_generation,
            token: value.token.clone(),
            fingerprint: value.fingerprint.clone(),
            scopes: value.scopes.clone(),
            tenant_external_id: value.tenant_external_id.clone(),
        }
    }
}

impl From<StoredIssuedServiceToken> for IssuedServiceToken {
    fn from(value: StoredIssuedServiceToken) -> Self {
        Self {
            service_id: value.service_id,
            name: value.name,
            credential_generation: value.credential_generation,
            token: value.token,
            fingerprint: value.fingerprint,
            scopes: value.scopes,
            tenant_external_id: value.tenant_external_id,
        }
    }
}

pub struct CreateServiceTokenInput {
    pub name: String,
    pub scopes: Vec<String>,
    pub tenant_external_id: Option<String>,
}

impl Database {
    pub async fn list_service_tokens(&self) -> Result<Vec<ServiceTokenView>, AppError> {
        self.list_service_tokens_page(None, None, 100).await
    }

    pub async fn list_service_tokens_page(
        &self,
        before_created_at: Option<i64>,
        before_id: Option<Uuid>,
        limit: i64,
    ) -> Result<Vec<ServiceTokenView>, AppError> {
        let before_created_at = before_created_at.unwrap_or(i64::MAX);
        let before_id = before_id
            .map(|value| value.to_string())
            .unwrap_or_else(|| "ffffffff-ffff-ffff-ffff-ffffffffffff".to_owned());
        // Select the keyset page before joining credential payloads.  In
        // particular, this keeps a high-cardinality credential table from
        // becoming the driving relation for the ordered list query: control
        // reads stay bounded by the public page limit even while a pool is
        // serving concurrent list requests.
        let rows = sqlx::query(
            "WITH page AS MATERIALIZED (
                SELECT p.id, p.name, p.status, p.credential_generation, p.created_at, p.updated_at
                FROM service_principals p
                WHERE (p.created_at < $1 OR (p.created_at = $1 AND p.id < $2))
                  AND EXISTS (SELECT 1 FROM service_credentials c WHERE c.service_principal_id = p.id AND c.generation = p.credential_generation)
                  AND (p.status <> 'revoked' OR NOT EXISTS (
                      SELECT 1 FROM operator_human_grants g WHERE g.principal_id = p.id
                  ))
                ORDER BY p.created_at DESC, p.id DESC LIMIT $3
            )
            SELECT p.id, p.name, p.status, p.credential_generation, p.created_at, p.updated_at,
                   c.fingerprint, CASE WHEN c.secret_plaintext IS NOT NULL THEN 1 ELSE 0 END AS credential_copy_available,
                   c.scopes_json, c.tenant_external_id
            FROM page p JOIN service_credentials c ON c.service_principal_id = p.id AND c.generation = p.credential_generation
            ORDER BY p.created_at DESC, p.id DESC",
        )
        .bind(before_created_at)
        .bind(before_id)
        .bind(control_page_limit(limit))
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter().map(service_token_view).collect()
    }

    pub async fn set_service_token_status(
        &self,
        service_id: Uuid,
        status: &str,
    ) -> Result<String, AppError> {
        if !matches!(status, "active" | "suspended" | "revoked") {
            return Err(AppError::BadRequest(
                "service credential status must be active, suspended, or revoked".into(),
            ));
        }
        let mut transaction = self.begin_write_transaction().await?;
        let current = sqlx::query("SELECT status FROM service_principals WHERE id = $1")
            .bind(service_id.to_string())
            .fetch_optional(&mut *transaction)
            .await?
            .ok_or(AppError::NotFound)?;
        if current.try_get::<String, _>("status")? == "revoked" && status != "revoked" {
            return Err(AppError::BadRequest(
                "a revoked service credential cannot be reactivated".into(),
            ));
        }
        let changed = sqlx::query(
            "UPDATE service_principals SET status = $1, updated_at = $2 WHERE id = $3 AND NOT (status = 'revoked' AND $4 <> 'revoked')",
        )
        .bind(status)
        .bind(unix_millis())
        .bind(service_id.to_string())
        .bind(status)
        .execute(&mut *transaction)
        .await?;
        if changed.rows_affected() != 1 {
            return Err(AppError::NotFound);
        }
        if status == "revoked" {
            sqlx::query(
                "UPDATE service_credentials SET revoked_at = $1, secret_plaintext = NULL WHERE service_principal_id = $2 AND revoked_at IS NULL",
            )
            .bind(unix_millis())
            .bind(service_id.to_string())
            .execute(&mut *transaction)
            .await?;
        }
        transaction.commit().await?;
        Ok(status.to_owned())
    }

    pub async fn create_service_token(
        &self,
        input: CreateServiceTokenInput,
        pepper: &[u8],
    ) -> Result<IssuedServiceToken, AppError> {
        validate_service_token_input(&input)?;
        let now = unix_millis();
        let service_id = Uuid::now_v7();
        let issued = crypto::issue_service_credential(service_id, pepper);
        let scopes_json = serde_json::to_string(&input.scopes)
            .map_err(|_| AppError::internal("service_tokens_create_service_token_1"))?;
        let mut transaction = self.pool.begin().await?;
        sqlx::query(
            "INSERT INTO service_principals (id, name, status, credential_generation, created_at, updated_at) VALUES ($1, $2, 'active', 1, $3, $4)",
        )
        .bind(service_id.to_string())
        .bind(input.name.trim())
        .bind(now)
        .bind(now)
        .execute(&mut *transaction)
        .await?;
        sqlx::query(
            "INSERT INTO service_credentials (id, service_principal_id, generation, secret_hash, fingerprint, secret_plaintext, scopes_json, tenant_external_id, created_at) VALUES ($1, $2, 1, $3, $4, $5, $6, $7, $8)",
        )
        .bind(issued.credential_id.to_string())
        .bind(service_id.to_string())
        .bind(&issued.secret_hash)
        .bind(&issued.fingerprint)
        .bind(&issued.secret)
        .bind(scopes_json)
        .bind(&input.tenant_external_id)
        .bind(now)
        .execute(&mut *transaction)
        .await?;
        transaction.commit().await?;
        Ok(IssuedServiceToken {
            service_id,
            name: input.name.trim().to_owned(),
            credential_generation: 1,
            token: issued.secret,
            fingerprint: issued.fingerprint,
            scopes: input.scopes,
            tenant_external_id: input.tenant_external_id,
        })
    }

    pub async fn rotate_service_token(
        &self,
        service_id: Uuid,
        idempotency_key: &str,
        pepper: &[u8],
    ) -> Result<IssuedServiceToken, AppError> {
        validate_idempotency_key(idempotency_key, "Idempotency-Key")?;
        let idempotency_key = idempotency_key.trim();
        let now = unix_millis();
        let request_hash =
            credential_rotation_request_hash(SERVICE_TOKEN_ROTATION_RESOURCE, service_id);
        let expires_at = now.saturating_add(CREDENTIAL_ROTATION_REPLAY_TTL_MILLIS);
        let mut transaction = self.pool.begin().await?;
        if let Some(replay) = claim_credential_rotation(
            &mut transaction,
            SERVICE_TOKEN_ROTATION_RESOURCE,
            service_id,
            idempotency_key,
            &request_hash,
            now,
            expires_at,
        )
        .await?
        {
            let issued = open_rotation_replay::<StoredIssuedServiceToken>(replay, now)?;
            transaction.commit().await?;
            return Ok(issued.into());
        }

        let select = match self.backend {
            DatabaseBackend::PostgreSql => {
                "SELECT p.name, p.status, p.credential_generation, c.scopes_json, c.tenant_external_id FROM service_principals p JOIN service_credentials c ON c.service_principal_id = p.id AND c.generation = p.credential_generation AND c.revoked_at IS NULL WHERE p.id = $1 FOR UPDATE OF p"
            }
            DatabaseBackend::Sqlite => {
                "SELECT p.name, p.status, p.credential_generation, c.scopes_json, c.tenant_external_id FROM service_principals p JOIN service_credentials c ON c.service_principal_id = p.id AND c.generation = p.credential_generation AND c.revoked_at IS NULL WHERE p.id = $1"
            }
        };
        let row = sqlx::query(select)
            .bind(service_id.to_string())
            .fetch_optional(&mut *transaction)
            .await?
            .ok_or(AppError::NotFound)?;
        if row.try_get::<String, _>("status")? != "active" {
            return Err(AppError::Forbidden);
        }
        let generation = row.try_get::<i64, _>("credential_generation")? + 1;
        let scopes_json: String = row.try_get("scopes_json")?;
        let scopes: Vec<String> = serde_json::from_str(&scopes_json)
            .map_err(|_| AppError::internal("service_tokens_rotate_service_token_1"))?;
        validate_service_scopes(&scopes)?;
        let tenant_external_id: Option<String> = row.try_get("tenant_external_id")?;
        let name: String = row.try_get("name")?;
        let issued = crypto::issue_service_credential(service_id, pepper);
        sqlx::query(
            "UPDATE service_credentials SET revoked_at = $1, secret_plaintext = NULL WHERE service_principal_id = $2 AND revoked_at IS NULL",
        )
        .bind(now)
        .bind(service_id.to_string())
        .execute(&mut *transaction)
        .await?;
        sqlx::query(
            "INSERT INTO service_credentials (id, service_principal_id, generation, secret_hash, fingerprint, secret_plaintext, scopes_json, tenant_external_id, created_at) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)",
        )
        .bind(issued.credential_id.to_string())
        .bind(service_id.to_string())
        .bind(generation)
        .bind(&issued.secret_hash)
        .bind(&issued.fingerprint)
        .bind(&issued.secret)
        .bind(scopes_json)
        .bind(&tenant_external_id)
        .bind(now)
        .execute(&mut *transaction)
        .await?;
        sqlx::query(
            "UPDATE service_principals SET credential_generation = $1, updated_at = $2 WHERE id = $3",
        )
        .bind(generation)
        .bind(now)
        .bind(service_id.to_string())
        .execute(&mut *transaction)
        .await?;
        let response = IssuedServiceToken {
            service_id,
            name,
            credential_generation: generation,
            token: issued.secret,
            fingerprint: issued.fingerprint,
            scopes,
            tenant_external_id,
        };
        store_credential_rotation_response(
            &mut transaction,
            idempotency_key,
            &StoredIssuedServiceToken::from(&response),
            SERVICE_TOKEN_ROTATION_RESOURCE,
            service_id,
            &request_hash,
            expires_at,
        )
        .await?;
        transaction.commit().await?;
        Ok(response)
    }

    /// Returns a current service credential only to the global control-plane
    /// authorization enforced by the API handler. Hash-only historical tokens
    /// are intentionally unavailable rather than replaced or fabricated.
    pub async fn copy_service_token(
        &self,
        service_id: Uuid,
        pepper: &[u8],
    ) -> Result<CopiedServiceCredential, AppError> {
        let row = sqlx::query(
            "SELECT p.status, p.credential_generation, c.secret_hash, c.secret_plaintext FROM service_principals p JOIN service_credentials c ON c.service_principal_id = p.id AND c.generation = p.credential_generation AND c.revoked_at IS NULL WHERE p.id = $1",
        )
        .bind(service_id.to_string())
        .fetch_optional(&self.pool)
        .await?
        .ok_or(AppError::NotFound)?;
        if row.try_get::<String, _>("status")? != "active" {
            return Err(AppError::Forbidden);
        }
        let token: Option<String> = row.try_get("secret_plaintext")?;
        let token = token.ok_or(AppError::NotFound)?;
        let expected: Vec<u8> = row.try_get("secret_hash")?;
        if !crypto::verify_credential(&token, pepper, &expected) {
            return Err(AppError::internal("service_tokens_copy_service_token_1"));
        }
        Ok(CopiedServiceCredential {
            service_id,
            credential_generation: row.try_get("credential_generation")?,
            token,
        })
    }

    #[cfg(test)]
    pub(crate) async fn authenticate_operator_identity(
        &self,
        issuer: &str,
        subject: &str,
    ) -> Result<AuthenticatedService, AppError> {
        let (identity, _, _) = self.bound_operator_identity(issuer, subject).await?;
        Ok(identity)
    }

    #[cfg(test)]
    pub(crate) async fn bound_operator_identity(
        &self,
        issuer: &str,
        subject: &str,
    ) -> Result<(AuthenticatedService, String, String), AppError> {
        let row = sqlx::query(
            "SELECT p.id, p.name, l.link_id, p.credential_generation, c.scopes_json, c.tenant_external_id FROM operator_identity_links l JOIN service_principals p ON p.id = l.service_principal_id AND p.status = 'active' JOIN service_credentials c ON c.service_principal_id = p.id AND c.generation = p.credential_generation AND c.revoked_at IS NULL LEFT JOIN tenants t ON t.external_id = c.tenant_external_id WHERE l.issuer = $1 AND l.subject = $2 AND (c.tenant_external_id IS NULL OR t.status = 'active')",
        )
        .bind(issuer)
        .bind(subject)
        .fetch_optional(&self.pool)
        .await?
        .ok_or(AppError::Forbidden)?;
        let payload: String = row.try_get("scopes_json")?;
        let scopes: Vec<String> =
            serde_json::from_str(&payload).map_err(|_| AppError::Forbidden)?;
        validate_service_scopes(&scopes).map_err(|_| AppError::Forbidden)?;
        let identity = AuthenticatedService {
            service_id: Some(parse_uuid(row.try_get("id")?)?),
            credential_generation: Some(row.try_get("credential_generation")?),
            scopes,
            tenant_external_id: row.try_get("tenant_external_id")?,
        };
        Ok((identity, row.try_get("name")?, row.try_get("link_id")?))
    }

    #[cfg(test)]
    pub(crate) async fn link_operator_identity(
        &self,
        issuer: &str,
        subject: &str,
        principal: Uuid,
    ) -> Result<(), AppError> {
        // Identity links are deliberately non-overwriting. An administrator
        // must revoke the old link explicitly before binding a different person.
        let result = sqlx::query(
            "INSERT INTO operator_identity_links(issuer, subject, service_principal_id, link_id) SELECT $1, $2, id, $4 FROM service_principals WHERE id = $3 AND status = 'active' ON CONFLICT DO NOTHING",
        )
        .bind(issuer)
        .bind(subject)
        .bind(principal.to_string())
        .bind(Uuid::now_v7().to_string())
        .execute(&self.pool)
        .await?;
        if result.rows_affected() == 0 {
            return Err(AppError::BadRequest(
                "The principal is unavailable or already linked".into(),
            ));
        }
        Ok(())
    }

    #[cfg(test)]
    pub(crate) async fn unlink_operator_identity(
        &self,
        issuer: &str,
        subject: &str,
    ) -> Result<(), AppError> {
        sqlx::query("DELETE FROM operator_identity_links WHERE issuer = $1 AND subject = $2")
            .bind(issuer)
            .bind(subject)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    pub async fn authenticate_service_token(
        &self,
        value: &str,
        pepper: &[u8],
    ) -> Result<AuthenticatedService, AppError> {
        let parsed = crypto::parse_service_credential(value).ok_or(AppError::Unauthorized)?;
        let row = sqlx::query(
            "SELECT p.status, p.credential_generation, c.secret_hash, c.scopes_json, c.tenant_external_id FROM service_principals p JOIN service_credentials c ON c.service_principal_id = p.id AND c.generation = p.credential_generation AND c.revoked_at IS NULL LEFT JOIN tenants t ON t.external_id = c.tenant_external_id WHERE p.id = $1 AND (c.tenant_external_id IS NULL OR t.status = 'active')",
        )
        .bind(parsed.key_id.to_string())
        .fetch_optional(&self.pool)
        .await?
        .ok_or(AppError::Unauthorized)?;
        let expected: Vec<u8> = row.try_get("secret_hash")?;
        if row.try_get::<String, _>("status")? != "active"
            || !crypto::verify_credential(value, pepper, &expected)
        {
            return Err(AppError::Unauthorized);
        }
        let scopes_json: String = row.try_get("scopes_json")?;
        let scopes: Vec<String> =
            serde_json::from_str(&scopes_json).map_err(|_| AppError::Unauthorized)?;
        // Existing rows are untrusted input too. Fail closed instead of
        // allowing a legacy wildcard/unknown scope to become authoritative.
        if validate_service_scopes(&scopes).is_err() {
            return Err(AppError::Unauthorized);
        }
        Ok(AuthenticatedService {
            service_id: Some(parsed.key_id),
            credential_generation: Some(row.try_get("credential_generation")?),
            scopes,
            tenant_external_id: row.try_get("tenant_external_id")?,
        })
    }
}

fn service_token_view(row: AnyRow) -> Result<ServiceTokenView, AppError> {
    let scopes_json: String = row.try_get("scopes_json")?;
    Ok(ServiceTokenView {
        service_id: parse_uuid(row.try_get("id")?)?,
        name: row.try_get("name")?,
        status: row.try_get("status")?,
        credential_generation: row.try_get("credential_generation")?,
        fingerprint: row.try_get("fingerprint")?,
        credential_copy_available: row.try_get::<i64, _>("credential_copy_available")? != 0
            && row.try_get::<String, _>("status")? == "active",
        scopes: serde_json::from_str(&scopes_json)
            .map_err(|_| AppError::internal("service_tokens_service_token_view_1"))?,
        tenant_external_id: row.try_get("tenant_external_id")?,
        created_at: row.try_get("created_at")?,
        updated_at: row.try_get("updated_at")?,
    })
}

fn validate_service_token_input(input: &CreateServiceTokenInput) -> Result<(), AppError> {
    if input.name.trim().is_empty() || input.name.len() > 120 {
        return Err(AppError::BadRequest(
            "service token name must contain 1 to 120 characters".into(),
        ));
    }
    validate_service_scopes(&input.scopes)?;
    if input
        .tenant_external_id
        .as_deref()
        .is_some_and(|tenant| tenant.trim().is_empty() || tenant.len() > 200)
    {
        return Err(AppError::BadRequest(
            "tenant_external_id must contain 1 to 200 characters".into(),
        ));
    }
    Ok(())
}

pub(crate) fn validate_service_scopes(scopes: &[String]) -> Result<(), AppError> {
    if scopes.is_empty() || scopes.len() > SUPPORTED_SERVICE_SCOPES.len() {
        return Err(AppError::BadRequest(
            "service token must contain a bounded set of supported scopes".into(),
        ));
    }
    let mut unique = std::collections::BTreeSet::new();
    if scopes.iter().any(|scope| {
        !SUPPORTED_SERVICE_SCOPES.contains(&scope.as_str()) || !unique.insert(scope.as_str())
    }) {
        return Err(AppError::BadRequest(
            "service token scopes must be unique supported exact scopes".into(),
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::super::super::*;
    use super::SUPPORTED_SERVICE_SCOPES;

    #[tokio::test]
    async fn operator_binding_keeps_exact_scopes_and_can_be_revoked() {
        let directory = tempfile::tempdir().unwrap();
        let database = Database::connect(&format!(
            "sqlite://{}?mode=rwc",
            directory.path().join("operator-link.db").display()
        ))
        .await
        .unwrap();
        database.migrate().await.unwrap();
        let principal = database
            .create_service_token(
                CreateServiceTokenInput {
                    name: "operator-bind-test".into(),
                    scopes: vec!["tenants:read".into()],
                    tenant_external_id: None,
                },
                b"fixture pepper - not an application credential",
            )
            .await
            .unwrap();
        let issuer = "https://id.example.test/application/o/token-operator/";
        let subject = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
        assert!(
            database
                .authenticate_operator_identity(issuer, subject)
                .await
                .is_err()
        );
        database
            .link_operator_identity(issuer, subject, principal.service_id)
            .await
            .unwrap();
        let login = database
            .authenticate_operator_identity(issuer, subject)
            .await
            .unwrap();
        assert_eq!(login.service_id, Some(principal.service_id));
        assert!(login.allows("tenants:read"));
        assert!(!login.allows("tenants:write"));
        assert!(
            database
                .authenticate_operator_identity("https://other.example.test/", subject)
                .await
                .is_err()
        );
        assert!(
            database
                .link_operator_identity(issuer, "other", principal.service_id)
                .await
                .is_err()
        );
        database
            .unlink_operator_identity(issuer, subject)
            .await
            .unwrap();
        assert!(
            database
                .authenticate_operator_identity(issuer, subject)
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn service_copy_verifies_the_stored_original_and_active_generation() {
        let directory = tempfile::tempdir().unwrap();
        let database = Database::connect(&format!(
            "sqlite://{}?mode=rwc",
            directory.path().join("service-copy.db").display()
        ))
        .await
        .unwrap();
        database.migrate().await.unwrap();
        let pepper = b"service copy test pepper longer than thirty-two bytes";
        let issued = database
            .create_service_token(
                CreateServiceTokenInput {
                    name: "copy-test".into(),
                    scopes: vec!["keys:write".into()],
                    tenant_external_id: None,
                },
                pepper,
            )
            .await
            .unwrap();
        let copied = database
            .copy_service_token(issued.service_id, pepper)
            .await
            .unwrap();
        assert!(copied.token == issued.token);
        assert_eq!(copied.credential_generation, 1);
        assert!(matches!(
            database
                .copy_service_token(issued.service_id, b"wrong pepper")
                .await,
            Err(AppError::Internal { .. })
        ));
        sqlx::query("UPDATE service_credentials SET secret_plaintext = 'incorrect-original-value' WHERE service_principal_id = $1")
            .bind(issued.service_id.to_string()).execute(&database.pool).await.unwrap();
        assert!(matches!(
            database.copy_service_token(issued.service_id, pepper).await,
            Err(AppError::Internal { .. })
        ));
        sqlx::query("UPDATE service_credentials SET secret_plaintext = NULL WHERE service_principal_id = $1")
            .bind(issued.service_id.to_string()).execute(&database.pool).await.unwrap();
        assert!(matches!(
            database.copy_service_token(issued.service_id, pepper).await,
            Err(AppError::NotFound)
        ));
        database
            .set_service_token_status(issued.service_id, "revoked")
            .await
            .unwrap();
        assert!(matches!(
            database.copy_service_token(issued.service_id, pepper).await,
            Err(AppError::NotFound)
        ));
    }

    #[test]
    fn managed_service_scope_allowlist_matches_the_public_json_schema() {
        let schema: serde_json::Value =
            serde_json::from_str(include_str!("../../../schemas/service-token.schema.json"))
                .unwrap();
        let schema_scopes = schema
            .pointer("/properties/scopes/items/enum")
            .and_then(serde_json::Value::as_array)
            .unwrap()
            .iter()
            .map(|scope| scope.as_str().unwrap())
            .collect::<std::collections::BTreeSet<_>>();
        let runtime_scopes = SUPPORTED_SERVICE_SCOPES
            .iter()
            .copied()
            .collect::<std::collections::BTreeSet<_>>();
        assert_eq!(schema_scopes, runtime_scopes);
    }

    #[tokio::test]
    async fn service_token_rotation_preserves_identity_and_revokes_old_generation() {
        let directory = tempfile::tempdir().unwrap();
        let database_url = format!(
            "sqlite://{}?mode=rwc",
            directory.path().join("service-token.db").display()
        );
        let database = Database::connect(&database_url).await.unwrap();
        database.migrate().await.unwrap();
        database.create_tenant("memeloop", None).await.unwrap();
        let pepper = b"a service credential pepper longer than thirty-two bytes";
        let first = database
            .create_service_token(
                CreateServiceTokenInput {
                    name: "memeloop-web".to_owned(),
                    scopes: vec!["keys:write".to_owned(), "credits:write".to_owned()],
                    tenant_external_id: Some("memeloop".to_owned()),
                },
                pepper,
            )
            .await
            .unwrap();
        let authenticated = database
            .authenticate_service_token(&first.token, pepper)
            .await
            .unwrap();
        assert_eq!(authenticated.service_id, Some(first.service_id));
        assert_eq!(authenticated.credential_generation, Some(1));
        assert!(authenticated.allows("keys:write"));
        assert!(!authenticated.allows("prices:write"));

        let rotated = database
            .rotate_service_token(first.service_id, "rotate-service-token-1", pepper)
            .await
            .unwrap();
        let replay = database
            .rotate_service_token(first.service_id, "rotate-service-token-1", pepper)
            .await
            .unwrap();
        assert_eq!(rotated.service_id, first.service_id);
        assert_eq!(rotated.credential_generation, 2);
        assert_eq!(replay.credential_generation, 2);
        assert_eq!(replay.token, rotated.token);
        assert!(matches!(
            database
                .authenticate_service_token(&first.token, pepper)
                .await,
            Err(AppError::Unauthorized)
        ));
        let current = database
            .authenticate_service_token(&rotated.token, pepper)
            .await
            .unwrap();
        assert_eq!(current.credential_generation, Some(2));
        assert_eq!(
            authenticated.credential_generation,
            Some(1),
            "an in-flight authentication receipt must not silently become the replacement credential"
        );
    }

    #[tokio::test]
    async fn managed_service_tokens_reject_wildcard_unknown_and_duplicate_scopes() {
        let directory = tempfile::tempdir().unwrap();
        let database_url = format!(
            "sqlite://{}?mode=rwc",
            directory.path().join("service-token-scope.db").display()
        );
        let database = Database::connect(&database_url).await.unwrap();
        database.migrate().await.unwrap();
        let pepper = b"a service credential pepper longer than thirty-two bytes";

        for scopes in [
            vec!["*".to_owned()],
            vec!["keys:*".to_owned()],
            vec!["future:admin".to_owned()],
            vec!["keys:read".to_owned(), "keys:read".to_owned()],
        ] {
            assert!(matches!(
                database
                    .create_service_token(
                        CreateServiceTokenInput {
                            name: "rejected-scope".to_owned(),
                            scopes,
                            tenant_external_id: None,
                        },
                        pepper,
                    )
                    .await,
                Err(AppError::BadRequest(_))
            ));
        }

        let supported = database
            .create_service_token(
                CreateServiceTokenInput {
                    name: "bounded-operator".to_owned(),
                    scopes: vec!["keys:read".to_owned(), "routes:read".to_owned()],
                    tenant_external_id: None,
                },
                pepper,
            )
            .await
            .unwrap();
        assert!(
            database
                .authenticate_service_token(&supported.token, pepper)
                .await
                .is_ok()
        );

        sqlx::query(
            "UPDATE service_credentials SET scopes_json = '[\"*\"]' WHERE service_principal_id = $1",
        )
        .bind(supported.service_id.to_string())
        .execute(&database.pool)
        .await
        .unwrap();
        assert!(matches!(
            database
                .authenticate_service_token(&supported.token, pepper)
                .await,
            Err(AppError::Unauthorized)
        ));
        assert!(matches!(
            database
                .rotate_service_token(supported.service_id, "reject-stored-wildcard", pepper)
                .await,
            Err(AppError::BadRequest(_))
        ));
    }

    #[tokio::test]
    async fn service_token_pages_are_bounded_and_keyset_disjoint() {
        let directory = tempfile::tempdir().unwrap();
        let database_url = format!(
            "sqlite://{}?mode=rwc",
            directory.path().join("service-token-pages.db").display()
        );
        let database = Database::connect(&database_url).await.unwrap();
        database.migrate().await.unwrap();
        let pepper = b"a service credential pepper longer than thirty-two bytes";
        for name in ["page-a", "page-b", "page-c"] {
            database
                .create_service_token(
                    CreateServiceTokenInput {
                        name: name.to_owned(),
                        scopes: vec!["requests:read".to_owned()],
                        tenant_external_id: None,
                    },
                    pepper,
                )
                .await
                .unwrap();
        }

        let first = database
            .list_service_tokens_page(None, None, 2)
            .await
            .unwrap();
        assert_eq!(first.len(), 2);
        let cursor = first.last().unwrap();
        let second = database
            .list_service_tokens_page(Some(cursor.created_at), Some(cursor.service_id), 2)
            .await
            .unwrap();
        assert_eq!(second.len(), 1);
        assert!(first.iter().all(|left| {
            second
                .iter()
                .all(|right| left.service_id != right.service_id)
        }));
    }

    #[tokio::test]
    async fn service_token_page_is_bounded_under_concurrent_credential_reads() {
        let directory = tempfile::tempdir().unwrap();
        let database_url = format!(
            "sqlite://{}?mode=rwc",
            directory
                .path()
                .join("service-token-concurrency.db")
                .display()
        );
        // The memory acceptance fixture deliberately uses a two-connection
        // SQLite pool. Keep this small regression fixture on that same pool
        // shape so a credential-table join cannot turn concurrent control
        // reads into an internal error.
        let database = Database::connect_with_max(&database_url, 2).await.unwrap();
        database.migrate().await.unwrap();
        let mut transaction = database.pool.begin().await.unwrap();
        for index in 1..=256_u128 {
            let principal_id = Uuid::from_u128(index);
            let credential_id = Uuid::from_u128((1_u128 << 64) | index);
            let created_at = index as i64;
            sqlx::query(
                "INSERT INTO service_principals (id, name, status, credential_generation, created_at, updated_at) VALUES ($1, $2, 'active', 1, $3, $3)",
            )
            .bind(principal_id.to_string())
            .bind(format!("concurrent-page-{index:03}"))
            .bind(created_at)
            .execute(&mut *transaction)
            .await
            .unwrap();
            sqlx::query(
                "INSERT INTO service_credentials (id, service_principal_id, generation, secret_hash, fingerprint, scopes_json, tenant_external_id, created_at) VALUES ($1, $2, 1, $3, $4, '[\"requests:read\"]', NULL, $5)",
            )
            .bind(credential_id.to_string())
            .bind(principal_id.to_string())
            .bind(vec![0_u8])
            .bind(format!("concurrent-fingerprint-{index:03}"))
            .bind(created_at)
            .execute(&mut *transaction)
            .await
            .unwrap();
        }
        transaction.commit().await.unwrap();

        let pages = futures_util::future::try_join_all(
            (0..16).map(|_| database.list_service_tokens_page(None, None, 1_000_000)),
        )
        .await
        .unwrap();
        assert_eq!(pages.len(), 16);
        assert!(pages.iter().all(|page| page.len() == 100));
        assert!(pages.iter().all(|page| {
            page.iter()
                .all(|service| service.name.starts_with("concurrent-page-"))
        }));
    }
}
