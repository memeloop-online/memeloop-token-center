use super::*;

impl Database {
    pub(crate) async fn save_operator_session(
        &self,
        key: &str,
        payload: &str,
        expires: i64,
    ) -> Result<(), AppError> {
        sqlx::query("INSERT INTO operator_browser_sessions(token_hash,payload,expires_at) VALUES ($1,$2,$3)")
            .bind(key).bind(payload).bind(expires).execute(&self.pool).await?;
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
        sqlx::query(
            "DELETE FROM operator_browser_sessions WHERE token_hash=$1 OR expires_at <= $2",
        )
        .bind(key)
        .bind((crate::db::unix_millis() / 1000))
        .execute(&self.pool)
        .await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn flow_consumption_expiry_and_session_revocation_are_enforced() {
        let db = Database::connect("sqlite::memory:").await.unwrap();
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
