//! Exercise the packaged adapter, keeping its HTTPS declarations and identity
//! issuer intact. Only the transport, in this test's task, goes to wiremock.
use super::*;
use crate::db::{CreateUpstreamAccountInput, ReauthorizeUpstreamAccountInput};
use wiremock::{
    Mock, MockServer, ResponseTemplate,
    matchers::{body_json, body_partial_json, header, method, path},
};

tokio::task_local! { static MOCK_ORIGIN: String; }

pub(super) fn transport(endpoint: &str, loopback: bool) -> (String, bool) {
    MOCK_ORIGIN
        .try_with(|origin| {
            let path = match endpoint {
                "https://platform.claude.com/v1/oauth/token" => "/v1/oauth/token",
                "https://platform.claude.com/v1/oauth/token/revoke" => "/v1/oauth/token/revoke",
                "https://api.anthropic.com/api/oauth/profile" => "/api/oauth/profile",
                _ => panic!("unexpected OAuth destination"),
            };
            (format!("{origin}{path}"), true)
        })
        .unwrap_or_else(|_| (endpoint.to_owned(), loopback))
}

const DRIVER: &str = "anthropic-claude";
const LEGACY: &str = "anthropic_claude_manual_pkce";
const TENANT: &str = "contract-tenant";
const KEY: &[u8] = b"fixture-secret-material-for-contract";
const CLIENT: &str = "9d1c250a-e61b-44d9-88ed-5944d1962f5e";

pub(crate) async fn exercise(db: &Database, catalog: &crate::provider::ProviderCatalog) {
    let server = MockServer::start().await;
    let adapter = catalog.legacy_adapter(DRIVER, LEGACY).unwrap();
    let contract = Contract {
        server: &server,
        db,
        adapter,
        http: reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .unwrap(),
    };
    MOCK_ORIGIN.scope(server.uri(), async {
        let (new, owner) = contract.login("first", Uuid::now_v7(), None).await;
        let fresh = db.create_upstream_account(CreateUpstreamAccountInput {
            tenant_external_id: new.tenant_external_id, name: new.account_name, driver: new.provider_driver,
            config: new.provider_config.clone(), credential: new.credential, oauth_session_id: Some(new.session_id),
            oauth_driver: Some(FLOW.into()), oauth_refresh_url: Some(new.refresh_url),
        }, KEY).await.unwrap();
        db.finish_oauth_login_session(new.session_id, owner, fresh.id, crate::db::unix_millis()).await.unwrap();
        contract.disconnect(&fresh, "first-refresh", 503).await;

        let identity = Uuid::now_v7();
        let old = UpstreamCredential::OAuth {
            access_token:"old".into(), refresh_token:Some("old-refresh".into()), expires_at:Some(i64::MAX),
            header:"authorization".into(), prefix:"Bearer ".into(), proxy_url:None, proxy_network_scope:None,
            adapter_state:Some(json!({"schema":"anthropic-claude-oauth-v1","account_id":identity})),
        };
        let account = db.create_upstream_account(CreateUpstreamAccountInput {
            tenant_external_id:TENANT.into(), name:"existing".into(), driver:DRIVER.into(),
            config:new.provider_config, credential:old.clone(), oauth_session_id:Some(Uuid::now_v7()),
            oauth_driver:Some(LEGACY.into()), oauth_refresh_url:Some(adapter.refresh_url.clone()),
        }, KEY).await.unwrap();
        let (lifecycle, url) = db.upstream_oauth_lifecycle(account.id).await.unwrap();
        let adopted = adopt_legacy(&old,adapter,DRIVER,&lifecycle,&url).unwrap();
        Mock::given(method("POST")).and(path("/v1/oauth/token"))
            .and(body_json(json!({"grant_type":"refresh_token","refresh_token":"old-refresh","client_id":CLIENT})))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "access_token":"renewed", "refresh_token":"rotated", "expires_in":3600
            }))).expect(1).mount(&server).await;
        let operation = "old-refresh-operation";
        assert!(db.begin_upstream_oauth_refresh(account.id, operation, KEY).await.unwrap().is_none());
        let guard = crate::oauth::DurableOAuthRefreshRequestGuard::new(db, account.id, operation, account.credential_generation);
        let renewed = refresh(&contract.http,&adopted,adapter,crate::db::unix_millis(),false,&guard).await.unwrap();
        assert_eq!(renewed.adapter_state(),adopted.adapter_state());
        let committed = db.finish_upstream_oauth_refresh(account.id,renewed,operation,KEY).await.unwrap();
        assert_eq!(committed.credential_generation,account.credential_generation+1);
        assert_eq!(db.begin_upstream_oauth_refresh(account.id,operation,KEY).await.unwrap().unwrap().credential_generation,committed.credential_generation);

        for (code, profile) in [("mismatch",Uuid::now_v7()),("same",identity)] {
            let (login,owner) = contract.login(code,profile,Some(&committed)).await;
            let target = login.reauthorize.unwrap();
            let result = db.reauthorize_upstream_account(target.account_id,ReauthorizeUpstreamAccountInput {
                tenant_external_id:login.tenant_external_id, driver:login.provider_driver,
                expected_updated_at:target.expected_updated_at, expected_credential_generation:target.expected_credential_generation,
                oauth_session_id:login.session_id, oauth_driver:FLOW.into(), oauth_refresh_url:Some(login.refresh_url),
                provider_config:None, credential:login.credential,
            },KEY).await;
            if profile != identity {
                assert!(matches!(result,Err(AppError::Conflict(message)) if message.contains("identity")));
                let unchanged = db.upstream_account_for_reauthorization(account.id,TENANT).await.unwrap();
                assert_eq!(unchanged.credential_generation,committed.credential_generation);
                assert_eq!(unchanged.updated_at,committed.updated_at);
                continue;
            }
            let updated = result.unwrap();
            assert_eq!(updated.id,account.id);
            assert_eq!(updated.credential_generation,account.credential_generation+2);
            assert_eq!(db.upstream_oauth_lifecycle(account.id).await.unwrap(),(FLOW.into(),adapter.refresh_url.clone()));
            db.finish_oauth_login_session(login.session_id,owner,account.id,crate::db::unix_millis()).await.unwrap();
            contract.disconnect(&updated,"same-refresh",204).await;
        }
    }).await;
    server.verify().await;
}

struct Contract<'a> {
    server: &'a MockServer,
    db: &'a Database,
    adapter: &'a OAuthAdapterContribution,
    http: reqwest::Client,
}

impl Contract<'_> {
    async fn login(
        &self,
        code: &str,
        identity: Uuid,
        target: Option<&crate::provider::UpstreamAccountView>,
    ) -> (ReadyLogin, Uuid) {
        let now = crate::db::unix_millis();
        let started = start(self.db, StartInput {
            transport_group: None,
            reauthorize: target.map(|account| crate::oauth::OAuthReauthorizationTarget {
                account_id: account.id,
                expected_updated_at: account.updated_at,
                expected_credential_generation: account.credential_generation,
            }),
            application_plugin_revision: Some(7),
            tenant_external_id: TENANT.into(),
            account_name: target.map_or("new", |account| account.name.as_str()).into(),
            provider_driver: DRIVER.into(),
            provider_config: json!({"base_url":"https://api.anthropic.com","network_scope":"public"}),
            operator_service_id: None,
            client: default_client(DRIVER, self.adapter).unwrap(),
            adapter: self.adapter.clone(),
            proxy_url: None,
            proxy_network_scope: None,
        }, KEY, now).await.unwrap();
        assert!(
            started
                .login_url
                .starts_with("https://claude.com/cai/oauth/authorize?code=true&")
        );
        let query = Url::parse(&started.login_url)
            .unwrap()
            .query_pairs()
            .into_owned()
            .collect::<std::collections::BTreeMap<_, _>>();
        assert_eq!(query["client_id"], CLIENT);
        assert_eq!(query["code_challenge_method"], "S256");
        assert_eq!(
            query["redirect_uri"],
            "https://platform.claude.com/oauth/code/callback"
        );
        let state = &query["state"];
        let before = self.server.received_requests().await.unwrap().len();
        assert!(matches!(
            complete(
                self.db,
                &self.http,
                &started.session_token,
                "code#wrong",
                Some(TENANT),
                None,
                KEY,
                now + 1,
                false
            )
            .await,
            Err(AppError::BadRequest(_))
        ));
        assert_eq!(self.server.received_requests().await.unwrap().len(), before);
        Mock::given(method("POST"))
            .and(path("/v1/oauth/token"))
            .and(header("content-type", "application/json"))
            .and(body_partial_json(
                json!({"grant_type":"authorization_code","client_id":CLIENT,
                "redirect_uri":query["redirect_uri"],"code":code,"state":state}),
            ))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "access_token":code, "refresh_token":format!("{code}-refresh"), "expires_in":3600
            })))
            .expect(1)
            .mount(self.server)
            .await;
        let CompleteResult::Ready { login, lease_owner } = complete(
            self.db,
            &self.http,
            &started.session_token,
            &format!("{code}#{state}"),
            Some(TENANT),
            None,
            KEY,
            now + 3000,
            false,
        )
        .await
        .unwrap() else {
            panic!("expected login")
        };
        let mut login = *login;
        let requests = self.server.received_requests().await.unwrap();
        let body: Value = serde_json::from_slice(&requests[before].body).unwrap();
        assert_eq!(
            URL_SAFE_NO_PAD.encode(Sha256::digest(
                body["code_verifier"].as_str().unwrap().as_bytes()
            )),
            query["code_challenge"]
        );
        assert!(body.get("client_secret").is_none());
        Mock::given(method("GET"))
            .and(path("/api/oauth/profile"))
            .and(header("authorization", format!("Bearer {code}")))
            .and(header("anthropic-beta", "oauth-2025-04-20"))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(json!({"account":{"uuid":identity}})),
            )
            .expect(1)
            .mount(self.server)
            .await;
        bind_declared_identity(
            &self.http,
            &mut login.credential,
            self.adapter.identity.as_ref().unwrap(),
            &login.provider_config,
        )
        .await
        .unwrap();
        assert_eq!(
            login.credential.adapter_state().unwrap()["authorization_code"]["provider_identity"]["id"],
            identity.to_string()
        );
        (login, lease_owner)
    }

    async fn disconnect(
        &self,
        account: &crate::provider::UpstreamAccountView,
        token: &str,
        status: u16,
    ) {
        let (local, lifecycle, credential) = self
            .db
            .disconnect_upstream_oauth(account.id, TENANT, account.updated_at, KEY)
            .await
            .unwrap();
        assert_eq!(local.status, "disabled");
        assert_eq!(lifecycle, FLOW);
        Mock::given(method("POST"))
            .and(path("/v1/oauth/token/revoke"))
            .and(body_json(
                json!({"client_id":CLIENT,"token":token,"token_type_hint":"refresh_token"}),
            ))
            .respond_with(ResponseTemplate::new(status))
            .expect(1)
            .mount(self.server)
            .await;
        let mut drift = self.adapter.clone();
        drift.authorization_code.as_mut().unwrap().revocation_url =
            Some("https://other.example/revoke".into());
        assert!(
            revoke(&self.http, &credential, &drift, false)
                .await
                .is_none()
        );
        let outcome = revoke(&self.http, &credential, self.adapter, false)
            .await
            .unwrap();
        assert_eq!(outcome["attempted"], true);
        assert_eq!(outcome["status_code"], status);
        assert_eq!(outcome["revoked"], status == 204);
        assert_eq!(
            self.db
                .upstream_account_for_reauthorization(account.id, TENANT)
                .await
                .unwrap()
                .status,
            "disabled"
        );
    }
}
