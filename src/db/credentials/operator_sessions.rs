use super::*;

impl Database {
    #[cfg(test)]
    pub(crate) async fn operator_identity_link_id(
        &self,
        issuer: &str,
        subject: &str,
    ) -> Result<String, AppError> {
        sqlx::query_scalar(
            "SELECT link_id FROM operator_identity_links WHERE issuer=$1 AND subject=$2",
        )
        .bind(issuer)
        .bind(subject)
        .fetch_optional(&self.pool)
        .await?
        .ok_or(AppError::Unauthorized)
    }
    pub(crate) async fn cleanup_operator_sessions(&self, now: i64) -> Result<u64, AppError> {
        Ok(sqlx::query("DELETE FROM operator_browser_sessions WHERE token_hash IN (SELECT token_hash FROM operator_browser_sessions WHERE expires_at <= $1 ORDER BY expires_at LIMIT 100)")
            .bind(now).execute(&self.pool).await?.rows_affected())
    }

    pub(crate) async fn save_operator_session(
        &self,
        key: &str,
        payload: &str,
        expires: i64,
    ) -> Result<(), AppError> {
        let started = std::time::Instant::now();
        let inserted = sqlx::query("INSERT INTO operator_browser_sessions(token_hash,payload,expires_at) VALUES ($1,$2,$3)")
            .bind(key).bind(payload).bind(expires).execute(&self.pool).await?;
        if inserted.rows_affected() == 1 {
            self.observe_committed_write(started);
        }
        Ok(())
    }
    pub(crate) async fn read_operator_session(
        &self,
        key: &str,
        now: i64,
        consume: bool,
    ) -> Result<String, AppError> {
        let query = if consume {
            "DELETE FROM operator_browser_sessions WHERE token_hash=$1 AND expires_at>$2 RETURNING payload"
        } else {
            "SELECT payload FROM operator_browser_sessions WHERE token_hash=$1 AND expires_at>$2"
        };
        sqlx::query_scalar(query)
            .bind(key)
            .bind(now)
            .fetch_optional(&self.pool)
            .await?
            .ok_or(AppError::Unauthorized)
    }
    pub(crate) async fn delete_operator_session(&self, key: &str) -> Result<(), AppError> {
        sqlx::query("DELETE FROM operator_browser_sessions WHERE token_hash=$1")
            .bind(key)
            .execute(&self.pool)
            .await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn relinking_never_reuses_a_revoked_binding_id() {
        let directory = tempfile::tempdir().unwrap();
        let db = Database::connect(&format!(
            "sqlite://{}?mode=rwc",
            directory.path().join("operator-session.db").display()
        ))
        .await
        .unwrap();
        db.migrate().await.unwrap();
        let principal = db
            .create_service_token(
                CreateServiceTokenInput {
                    name: "link fixture".into(),
                    scopes: vec!["tenants:read".into()],
                    tenant_external_id: None,
                },
                b"fixture pepper, not a deployed application credential",
            )
            .await
            .unwrap();
        let issuer = "https://issuer.example.test/";
        let subject = "opaque-subject";
        db.link_operator_identity(issuer, subject, principal.service_id)
            .await
            .unwrap();
        let first = db.operator_identity_link_id(issuer, subject).await.unwrap();
        db.unlink_operator_identity(issuer, subject).await.unwrap();
        assert!(db.operator_identity_link_id(issuer, subject).await.is_err());
        db.link_operator_identity(issuer, subject, principal.service_id)
            .await
            .unwrap();
        assert_ne!(
            first,
            db.operator_identity_link_id(issuer, subject).await.unwrap()
        );
    }
    #[tokio::test]
    async fn expired_flows_are_cleaned_in_bounded_batches_without_logout() {
        let directory = tempfile::tempdir().unwrap();
        let db = Database::connect(&format!(
            "sqlite://{}?mode=rwc",
            directory.path().join("operator-session.db").display()
        ))
        .await
        .unwrap();
        db.migrate().await.unwrap();
        for index in 0..105 {
            db.save_operator_session(&format!("flow:{index}"), "payload", 10)
                .await
                .unwrap();
        }
        db.save_operator_session("flow:live", "payload", 100)
            .await
            .unwrap();
        assert_eq!(db.cleanup_operator_sessions(11).await.unwrap(), 100);
        assert_eq!(db.cleanup_operator_sessions(11).await.unwrap(), 5);
        assert_eq!(
            db.read_operator_session("flow:live", 11, false)
                .await
                .unwrap(),
            "payload"
        );
    }
    #[tokio::test]
    async fn flow_consumption_expiry_and_session_revocation_are_enforced() {
        let directory = tempfile::tempdir().unwrap();
        let db = Database::connect(&format!(
            "sqlite://{}?mode=rwc",
            directory.path().join("operator-session.db").display()
        ))
        .await
        .unwrap();
        db.migrate().await.unwrap();
        db.save_operator_session("flow:test", "payload", 100)
            .await
            .unwrap();
        assert_eq!(
            db.read_operator_session("flow:test", 99, true)
                .await
                .unwrap(),
            "payload"
        );
        assert!(
            db.read_operator_session("flow:test", 99, true)
                .await
                .is_err()
        );
        db.save_operator_session("session:test", "payload", 100)
            .await
            .unwrap();
        assert!(
            db.read_operator_session("session:test", 100, false)
                .await
                .is_err()
        );
        db.save_operator_session("session:live", "payload", i64::MAX)
            .await
            .unwrap();
        db.delete_operator_session("session:live").await.unwrap();
        assert!(
            db.read_operator_session("session:live", 99, false)
                .await
                .is_err()
        );
    }
}
