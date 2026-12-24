//! Interactive grants share the principal anchor but never the machine credential.
use super::*;

#[derive(Clone, Copy)]
pub(crate) enum OperatorGrantSelector<'a> {
    Subject(&'a str),
    Group(&'a str),
    Role(&'a str),
}

impl<'a> OperatorGrantSelector<'a> {
    fn parts(self) -> (&'static str, &'a str) {
        match self {
            Self::Subject(id) => ("subject", id),
            Self::Group(id) => ("group", id),
            Self::Role(id) => ("role", id),
        }
    }
}

impl Database {
    pub(crate) async fn create_operator_human_grant(
        &self,
        issuer: &str,
        selector: OperatorGrantSelector<'_>,
        principal_id: Uuid,
        scopes: &[String],
        tenant: Option<&str>,
    ) -> Result<Uuid, AppError> {
        validate_service_scopes(scopes)?;
        let (kind, id) = selector.parts();
        if id.is_empty() || id.len() > 255 || id.chars().any(char::is_control) {
            return Err(AppError::BadRequest(
                "Invalid operator grant selector".into(),
            ));
        }
        let grant_id = Uuid::now_v7();
        let scopes_json = serde_json::to_string(scopes)
            .map_err(|_| AppError::internal("operator_grant_scopes"))?;
        let result = sqlx::query(
            "INSERT INTO operator_human_grants(grant_id, issuer, selector_kind, selector_id, principal_id, scopes_json, tenant_external_id) SELECT $1, $2, $3, $4, p.id, $5, $6 FROM service_principals p WHERE p.id = $7 AND ($6 IS NULL OR EXISTS (SELECT 1 FROM tenants WHERE external_id = $6 AND status = 'active')) ON CONFLICT DO NOTHING",
        )
        .bind(grant_id.to_string())
        .bind(issuer)
        .bind(kind)
        .bind(id)
        .bind(scopes_json)
        .bind(tenant)
        .bind(principal_id.to_string())
        .execute(&self.pool)
        .await?;
        if result.rows_affected() != 1 {
            return Err(AppError::Conflict(
                "The operator grant already exists or its target is unavailable".into(),
            ));
        }
        Ok(grant_id)
    }

    #[cfg(test)]
    pub(crate) async fn read_operator_human_grant(
        &self,
        issuer: &str,
        selector: OperatorGrantSelector<'_>,
    ) -> Result<Option<(Uuid, AuthenticatedService, String)>, AppError> {
        self.read_matching_operator_human_grant(issuer, &[selector])
            .await
    }

    pub(crate) async fn read_matching_operator_human_grant(
        &self,
        issuer: &str,
        selectors: &[OperatorGrantSelector<'_>],
    ) -> Result<Option<(Uuid, AuthenticatedService, String)>, AppError> {
        if selectors.is_empty() {
            return Ok(None);
        }
        let selectors: Vec<_> = selectors.iter().map(|selector| selector.parts()).collect();
        let selectors_json = serde_json::to_string(&selectors)
            .map_err(|_| AppError::internal("operator_grant_selectors"))?;
        let statement = match self.backend {
            DatabaseBackend::PostgreSql => {
                "SELECT g.grant_id, g.principal_id, g.scopes_json, g.tenant_external_id, p.name FROM operator_human_grants g JOIN service_principals p ON p.id = g.principal_id LEFT JOIN tenants t ON t.external_id = g.tenant_external_id WHERE (g.tenant_external_id IS NULL OR t.status = 'active') AND g.issuer = $1 AND EXISTS (SELECT 1 FROM jsonb_array_elements(CAST($2 AS TEXT)::jsonb) AS selector(parts) WHERE g.selector_kind = (selector.parts ->> 0) AND g.selector_id = (selector.parts ->> 1)) LIMIT 2"
            }
            DatabaseBackend::Sqlite => {
                "SELECT g.grant_id, g.principal_id, g.scopes_json, g.tenant_external_id, p.name FROM operator_human_grants g JOIN service_principals p ON p.id = g.principal_id LEFT JOIN tenants t ON t.external_id = g.tenant_external_id WHERE (g.tenant_external_id IS NULL OR t.status = 'active') AND g.issuer = $1 AND EXISTS (SELECT 1 FROM json_each($2) AS selector WHERE g.selector_kind = json_extract(selector.value, '$[0]') AND g.selector_id = json_extract(selector.value, '$[1]')) LIMIT 2"
            }
        };
        let mut rows = sqlx::query(statement)
            .bind(issuer)
            .bind(selectors_json)
            .fetch_all(&self.pool)
            .await?;
        if rows.len() > 1 {
            return Err(AppError::Forbidden);
        }
        let row = rows.pop();
        row.map(|row| {
            let payload: String = row.try_get("scopes_json")?;
            let scopes: Vec<String> =
                serde_json::from_str(&payload).map_err(|_| AppError::Forbidden)?;
            validate_service_scopes(&scopes).map_err(|_| AppError::Forbidden)?;
            Ok((
                parse_uuid(row.try_get("grant_id")?)?,
                AuthenticatedService {
                    service_id: Some(parse_uuid(row.try_get("principal_id")?)?),
                    credential_generation: None,
                    scopes,
                    tenant_external_id: row.try_get("tenant_external_id")?,
                },
                row.try_get("name")?,
            ))
        })
        .transpose()
    }

    pub(crate) async fn revoke_operator_human_grant(
        &self,
        issuer: &str,
        selector: OperatorGrantSelector<'_>,
    ) -> Result<(), AppError> {
        let (kind, id) = selector.parts();
        sqlx::query("DELETE FROM operator_human_grants WHERE issuer = $1 AND selector_kind = $2 AND selector_id = $3")
            .bind(issuer)
            .bind(kind)
            .bind(id)
            .execute(&self.pool)
            .await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn human_grants_and_machine_token_rotation_or_revocation_are_independent() {
        let directory = tempfile::tempdir().unwrap();
        let database = Database::connect(&format!(
            "sqlite://{}?mode=rwc",
            directory.path().join("operator-grants.db").display()
        ))
        .await
        .unwrap();
        database.migrate().await.unwrap();
        database.create_tenant("human-team", None).await.unwrap();
        let pepper = b"fixture pepper with more than thirty-two bytes";
        let machine = database
            .create_service_token(
                CreateServiceTokenInput {
                    name: "Shared identity".to_owned(),
                    scopes: vec!["keys:read".to_owned()],
                    tenant_external_id: None,
                },
                pepper,
            )
            .await
            .unwrap();
        let issuer = "https://issuer.example.test/";
        let scopes = vec!["requests:read".to_owned()];
        let selector = OperatorGrantSelector::Group("stable-group-id");
        let grant = database
            .create_operator_human_grant(
                issuer,
                selector,
                machine.service_id,
                &scopes,
                Some("human-team"),
            )
            .await
            .unwrap();
        let rotated = database
            .rotate_service_token(machine.service_id, "test-machine-rotation", pepper)
            .await
            .unwrap();
        let (current, human, display_name) = database
            .read_operator_human_grant(issuer, selector)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(current, grant);
        assert_eq!(display_name, "Shared identity");
        assert_eq!(human.credential_generation, None);
        assert_eq!(human.service_id, Some(machine.service_id));
        assert_eq!(human.tenant_external_id.as_deref(), Some("human-team"));
        assert!(human.allows("requests:read"));
        assert!(!human.allows("keys:read"));
        for wrong_kind in [
            OperatorGrantSelector::Subject("stable-group-id"),
            OperatorGrantSelector::Role("stable-group-id"),
        ] {
            assert!(
                database
                    .read_operator_human_grant(issuer, wrong_kind)
                    .await
                    .unwrap()
                    .is_none()
            );
        }
        database
            .revoke_operator_human_grant(issuer, selector)
            .await
            .unwrap();
        assert!(
            database
                .read_operator_human_grant(issuer, selector)
                .await
                .unwrap()
                .is_none()
        );
        let current_machine = database
            .authenticate_service_token(&rotated.token, pepper)
            .await
            .unwrap();
        assert!(current_machine.allows("keys:read"));
        assert!(!current_machine.allows("requests:read"));
        let new_grant = database
            .create_operator_human_grant(
                issuer,
                selector,
                machine.service_id,
                &scopes,
                Some("human-team"),
            )
            .await
            .unwrap();
        assert_ne!(
            new_grant, grant,
            "regrant cannot revive an existing session"
        );
        assert_eq!(database.list_service_tokens().await.unwrap().len(), 1);
        database
            .set_service_token_status(machine.service_id, "revoked")
            .await
            .unwrap();
        assert!(database.list_service_tokens().await.unwrap().is_empty());
        let (current, human, _) = database
            .read_operator_human_grant(issuer, selector)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(current, new_grant);
        assert!(human.allows("requests:read"));
    }
}
