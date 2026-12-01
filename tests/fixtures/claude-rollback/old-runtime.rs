// Included only in the fixed old checkout by disposable GHA acceptance.
#[cfg(test)]
mod claude_cross_process_rollback {
    use super::*;
    #[tokio::test]
    async fn old_runtime_reads_and_refreshes_new_runtime_credential() {
        use wiremock::{
            Mock, MockServer, ResponseTemplate,
            matchers::{method, path},
        };
        let root = std::path::PathBuf::from(std::env::var("MTC_CLAUDE_ROLLBACK_DIR").unwrap());
        let id: Uuid = std::fs::read_to_string(root.join("account-id"))
            .unwrap()
            .parse()
            .unwrap();
        let db = Database::connect(&format!(
            "sqlite://{}?mode=rwc",
            root.join("legacy.db").display()
        ))
        .await
        .unwrap();
        let key = b"legacy synthetic fixture encryption";
        let (before, credential) = db.upstream_account_with_credential(id, key).await.unwrap();
        assert_eq!(before.driver, "anthropic-claude");
        assert_eq!(before.credential_generation, 2);
        let identity = claude_account_id(&credential).unwrap();
        let server = MockServer::start().await;
        Mock::given(method("POST")).and(path("/token"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({"access_token":"old-runtime-refreshed","refresh_token":"old-runtime-rotated","expires_in":3600})))
            .expect(1).mount(&server).await;
        assert!(
            db.begin_upstream_oauth_refresh(id, "old-runtime-rollback", key)
                .await
                .unwrap()
                .is_none()
        );
        let guard = crate::oauth::DurableOAuthRefreshRequestGuard::new(
            &db,
            id,
            "old-runtime-rollback",
            before.credential_generation,
        );
        let mut endpoints = ClaudeEndpoints::production();
        endpoints.token = format!("{}/token", server.uri());
        let refreshed = refresh_claude_credential_at(
            &reqwest::Client::new(),
            &credential,
            3000,
            true,
            &endpoints,
            &guard,
        )
        .await
        .unwrap();
        assert_eq!(claude_account_id(&refreshed).unwrap(), identity);
        let after = db
            .finish_upstream_oauth_refresh(id, refreshed, "old-runtime-rollback", key)
            .await
            .unwrap();
        assert_eq!(after.id, id);
        assert_eq!(after.driver, before.driver);
        assert_eq!(after.credential_generation, 3);
        assert!(
            db.begin_upstream_oauth_refresh(id, "old-runtime-rollback", key)
                .await
                .unwrap()
                .is_some()
        );
    }
}
