//! Bounded clients keyed by the immutable account transport snapshot.
use std::{collections::VecDeque, sync::Mutex};

mod dispatch;
pub(crate) use dispatch::{DispatchError, DispatchPermit};

use sha2::{Digest, Sha256};

use crate::provider::{CodexTransportPolicy, ResolvedUpstream};

#[derive(Hash, PartialEq, Eq)]
struct ClientKey {
    control: bool,
    settings_revision: u64,
    account_id: uuid::Uuid,
    revision: i64,
    selection_generation: i64,
    proxy_fingerprint: [u8; 32],
    timeouts: [u64; 3],
    http_protocol: crate::provider::CodexHttpProtocol,
}

impl ClientKey {
    fn new(route: &ResolvedUpstream, policy: CodexTransportPolicy) -> Self {
        Self::for_account(
            route.account_id,
            route.transport_revision,
            &route.credential,
            policy,
        )
    }

    fn for_account(
        account_id: uuid::Uuid,
        revision: i64,
        credential: &crate::provider::UpstreamCredential,
        policy: CodexTransportPolicy,
    ) -> Self {
        Self {
            control: false,
            settings_revision: 0,
            account_id,
            revision,
            selection_generation: 0,
            proxy_fingerprint: proxy_fingerprint(credential),
            http_protocol: policy.http_protocol,
            timeouts: [
                policy.connect_timeout_millis.unwrap_or(0),
                policy.read_timeout_millis.unwrap_or(0),
                policy.request_timeout_millis,
            ],
        }
    }
}

fn proxy_fingerprint(credential: &crate::provider::UpstreamCredential) -> [u8; 32] {
    Sha256::digest(credential.proxy().map_or("", |(url, _)| url).as_bytes()).into()
}

#[derive(Default)]
pub(crate) struct CodexClients {
    http_clients: std::sync::Arc<crate::http_settings::HttpClientFactory>,
    clients: Mutex<VecDeque<(ClientKey, CachedClient)>>,
    dispatch: dispatch::DispatchLanes,
    #[cfg(test)]
    test_client: Mutex<Option<reqwest::Client>>,
}

#[derive(Clone)]
struct CachedClient {
    client: reqwest::Client,
    instance_id: uuid::Uuid,
}

pub(crate) struct ClientSnapshot {
    pub(crate) client: reqwest::Client,
    pub(crate) instance_id: uuid::Uuid,
    pub(crate) cache_hit: bool,
    proxy_fingerprint: Option<[u8; 32]>,
}

impl ClientSnapshot {
    pub(crate) fn matches_selected_proxy(
        &self,
        credential: &crate::provider::UpstreamCredential,
    ) -> Option<bool> {
        self.proxy_fingerprint
            .map(|cached| cached == proxy_fingerprint(credential))
    }
}

impl CodexClients {
    pub(crate) fn control_snapshot(
        &self,
        account_id: uuid::Uuid,
        revision: i64,
        policy: CodexTransportPolicy,
        proxy_url: Option<&str>,
    ) -> Result<reqwest::Client, &'static str> {
        self.client(
            ClientKey {
                control: true,
                settings_revision: 0,
                account_id,
                revision,
                selection_generation: 0,
                proxy_fingerprint: Sha256::digest(proxy_url.unwrap_or("").as_bytes()).into(),
                timeouts: [
                    policy.connect_timeout_millis.unwrap_or(0),
                    policy.read_timeout_millis.unwrap_or(0),
                    policy.request_timeout_millis,
                ],
                http_protocol: policy.http_protocol,
            },
            policy,
            proxy_url,
        )
    }

    pub(crate) fn with_http_clients(
        http_clients: std::sync::Arc<crate::http_settings::HttpClientFactory>,
    ) -> Self {
        Self {
            http_clients,
            ..Self::default()
        }
    }

    pub(crate) async fn acquire_dispatch(
        &self,
        route: &ResolvedUpstream,
        metrics: &crate::metrics::Metrics,
    ) -> Result<DispatchPermit, DispatchError> {
        self.dispatch.acquire(route, metrics).await
    }

    pub(crate) fn transport_snapshot(
        &self,
        route: &ResolvedUpstream,
        selection_generation: i64,
    ) -> Result<reqwest::Client, &'static str> {
        self.transport_snapshot_with_diagnostics(route, selection_generation)
            .map(|snapshot| snapshot.client)
    }

    pub(crate) fn transport_snapshot_with_diagnostics(
        &self,
        route: &ResolvedUpstream,
        selection_generation: i64,
    ) -> Result<ClientSnapshot, &'static str> {
        self.transport_snapshot_for_protocol(route, selection_generation, false)
    }

    pub(crate) fn transport_snapshot_for_protocol(
        &self,
        route: &ResolvedUpstream,
        selection_generation: i64,
        websocket: bool,
    ) -> Result<ClientSnapshot, &'static str> {
        #[cfg(test)]
        if let Some(client) = self
            .test_client
            .lock()
            .map_err(|_| "transport_client_unavailable")?
            .as_ref()
        {
            return Ok(ClientSnapshot {
                client: client.clone(),
                instance_id: uuid::Uuid::nil(),
                cache_hit: false,
                proxy_fingerprint: None,
            });
        }
        let mut policy = CodexTransportPolicy::parse(route.config.get("transport_policy"))?;
        if websocket {
            policy.http_protocol = crate::provider::CodexHttpProtocol::Http1Only;
        }
        let mut key = ClientKey::new(route, policy);
        key.selection_generation = selection_generation;
        self.client_snapshot(key, policy, route.credential.proxy().map(|(url, _)| url))
    }

    #[cfg(test)]
    pub(crate) fn install_test_client(&self, client: reqwest::Client) {
        *self.test_client.lock().unwrap() = Some(client);
    }

    /// Control-plane reads share the generation transport's TLS profile and cache.
    pub(crate) fn account_transport_snapshot(
        &self,
        account: &crate::provider::UpstreamAccountView,
        credential: &crate::provider::UpstreamCredential,
        selection_generation: i64,
    ) -> Result<reqwest::Client, &'static str> {
        let policy = CodexTransportPolicy::parse(account.config.get("transport_policy"))?;
        let mut key = ClientKey::for_account(account.id, account.updated_at, credential, policy);
        key.selection_generation = selection_generation;
        self.client(key, policy, credential.proxy().map(|(url, _)| url))
    }

    fn client(
        &self,
        key: ClientKey,
        policy: CodexTransportPolicy,
        proxy_url: Option<&str>,
    ) -> Result<reqwest::Client, &'static str> {
        self.client_snapshot(key, policy, proxy_url)
            .map(|snapshot| snapshot.client)
    }

    fn client_snapshot(
        &self,
        mut key: ClientKey,
        policy: CodexTransportPolicy,
        proxy_url: Option<&str>,
    ) -> Result<ClientSnapshot, &'static str> {
        let settings = self.http_clients.snapshot();
        key.settings_revision = settings.document.revision;
        let mut clients = self
            .clients
            .lock()
            .map_err(|_| "transport_client_unavailable")?;
        if let Some(position) = clients.iter().position(|(cached, _)| cached == &key) {
            let entry = clients.remove(position).expect("cache position exists");
            let snapshot = ClientSnapshot {
                client: entry.1.client.clone(),
                instance_id: entry.1.instance_id,
                cache_hit: true,
                proxy_fingerprint: Some(entry.0.proxy_fingerprint),
            };
            clients.push_back(entry);
            return Ok(snapshot);
        }
        let client = crate::simple_http::configured_codex_builder(
            &settings,
            policy,
            crate::simple_http::CODEX_HTTP2_KEEP_ALIVE_INTERVAL,
            proxy_url,
        )
        .and_then(|builder| builder.build())
        .map_err(|_| "transport_client_unavailable")?;
        // Eviction never changes clients already held by in-flight requests.
        clients.retain(|(cached, _)| {
            cached.account_id != key.account_id
                || cached.control != key.control
                || (cached.settings_revision == key.settings_revision
                    && cached.revision == key.revision
                    && cached.http_protocol == key.http_protocol
                    && cached.timeouts == key.timeouts)
        });
        if clients.len() >= 64 {
            clients.pop_front();
        }
        let instance_id = uuid::Uuid::now_v7();
        let proxy_fingerprint = key.proxy_fingerprint;
        clients.push_back((
            key,
            CachedClient {
                client: client.clone(),
                instance_id,
            },
        ));
        Ok(ClientSnapshot {
            client,
            instance_id,
            cache_hit: false,
            proxy_fingerprint: Some(proxy_fingerprint),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::provider::UpstreamCredential;

    #[tokio::test]
    async fn http2_reset_never_replays_post_direct_or_through_socks5h() {
        use std::sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        };
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        for use_proxy in [false, true] {
            for reason in [http2::Reason::CANCEL, http2::Reason::REFUSED_STREAM] {
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                let address = listener.local_addr().unwrap();
                let connections = Arc::new(AtomicUsize::new(0));
                let requests = Arc::new(AtomicUsize::new(0));
                let connection_count = connections.clone();
                let request_count = requests.clone();
                let server = tokio::spawn(async move {
                    let mut handlers = tokio::task::JoinSet::new();
                    loop {
                        let (mut socket, _) = listener.accept().await.unwrap();
                        connection_count.fetch_add(1, Ordering::SeqCst);
                        let request_count = request_count.clone();
                        handlers.spawn(async move {
                            if use_proxy {
                                let mut greeting = [0; 2];
                                socket.read_exact(&mut greeting).await.unwrap();
                                assert_eq!(greeting[0], 5);
                                let mut methods = vec![0; usize::from(greeting[1])];
                                socket.read_exact(&mut methods).await.unwrap();
                                socket.write_all(&[5, 0]).await.unwrap();
                                let mut connect = [0; 4];
                                socket.read_exact(&mut connect).await.unwrap();
                                assert_eq!(connect, [5, 1, 0, 3]);
                                let length = socket.read_u8().await.unwrap();
                                let mut destination = vec![0; usize::from(length)];
                                socket.read_exact(&mut destination).await.unwrap();
                                assert_eq!(destination, b"reset.example.test");
                                assert_eq!(socket.read_u16().await.unwrap(), 80);
                                socket
                                    .write_all(&[5, 0, 0, 1, 0, 0, 0, 0, 0, 0])
                                    .await
                                    .unwrap();
                            }
                            let mut connection = http2::server::handshake(socket).await.unwrap();
                            while let Some(Ok((request, mut response))) = connection.accept().await
                            {
                                assert_eq!(request.method(), http::Method::POST);
                                request_count.fetch_add(1, Ordering::SeqCst);
                                response.send_reset(reason);
                            }
                        });
                    }
                });
                let proxy_url = format!("socks5h://{address}");
                let client = crate::codex_http_client_builder_with_proxy(
                    CodexTransportPolicy::default(),
                    crate::CODEX_HTTP2_KEEP_ALIVE_INTERVAL,
                    use_proxy.then_some(proxy_url.as_str()),
                )
                .unwrap()
                .http2_prior_knowledge()
                .build()
                .unwrap();
                let target = if use_proxy {
                    "http://reset.example.test/v1/responses".to_owned()
                } else {
                    format!("http://{address}/v1/responses")
                };
                let request = client
                    .post(target)
                    .version(http::Version::HTTP_2)
                    .body("synthetic generation");
                let result =
                    tokio::time::timeout(std::time::Duration::from_secs(5), request.send()).await;
                server.abort();
                let error = result.expect("reset must terminate promptly").unwrap_err();
                let mut source: Option<&(dyn std::error::Error + 'static)> = Some(&error);
                let mut observed = None;
                while let Some(current) = source {
                    if let Some(frame) = current.downcast_ref::<http2::Error>() {
                        observed = Some((frame.is_reset(), frame.is_remote(), frame.reason()));
                        break;
                    }
                    if let Some(frame) = current.downcast_ref::<h2::Error>() {
                        observed = Some((
                            frame.is_reset(),
                            frame.is_remote(),
                            frame
                                .reason()
                                .map(|reason| http2::Reason::from(u32::from(reason))),
                        ));
                        break;
                    }
                    source = match current
                        .downcast_ref::<std::io::Error>()
                        .and_then(std::io::Error::get_ref)
                    {
                        Some(inner) => Some(inner),
                        None => current.source(),
                    };
                }
                assert_eq!(observed, Some((true, true, Some(reason))));
                assert_eq!(connections.load(Ordering::SeqCst), 1);
                assert_eq!(requests.load(Ordering::SeqCst), 1);
            }
        }
    }

    #[test]
    fn sixty_fifth_client_evicts_only_the_least_recently_used_entry() {
        let clients = CodexClients::default();
        let policy = CodexTransportPolicy::default();
        let key = |id| {
            ClientKey::for_account(
                uuid::Uuid::from_u128(id),
                1,
                &UpstreamCredential::None,
                policy,
            )
        };
        for id in 0..64 {
            clients.client(key(id), policy, None).unwrap();
        }
        clients.client(key(0), policy, None).unwrap();
        clients.client(key(64), policy, None).unwrap();
        let cache = clients.clients.lock().unwrap();
        assert_eq!(cache.len(), 64);
        assert!(cache.iter().any(|(cached, _)| cached == &key(0)));
        assert!(!cache.iter().any(|(cached, _)| cached == &key(1)));
        assert!(cache.iter().any(|(cached, _)| cached == &key(63)));
    }

    #[tokio::test]
    async fn socks_keepalive_reuses_one_handshake_for_two_complete_responses() {
        use std::sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        };
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy = format!("socks5h://{}", listener.local_addr().unwrap());
        let handshakes = Arc::new(AtomicUsize::new(0));
        let count = handshakes.clone();
        let server = tokio::spawn(async move {
            loop {
                let (mut stream, _) = listener.accept().await.unwrap();
                count.fetch_add(1, Ordering::SeqCst);
                tokio::spawn(async move {
                    let mut greeting = [0; 2];
                    stream.read_exact(&mut greeting).await.unwrap();
                    let mut methods = vec![0; usize::from(greeting[1])];
                    stream.read_exact(&mut methods).await.unwrap();
                    stream.write_all(&[5, 0]).await.unwrap();
                    let mut connect = [0; 4];
                    stream.read_exact(&mut connect).await.unwrap();
                    assert_eq!(connect, [5, 1, 0, 3]);
                    let length = stream.read_u8().await.unwrap();
                    let mut destination = vec![0; usize::from(length) + 2];
                    stream.read_exact(&mut destination).await.unwrap();
                    stream
                        .write_all(&[5, 0, 0, 1, 0, 0, 0, 0, 0, 0])
                        .await
                        .unwrap();
                    loop {
                        let mut headers = Vec::new();
                        while !headers.ends_with(b"\r\n\r\n") {
                            let Ok(byte) = stream.read_u8().await else {
                                return;
                            };
                            headers.push(byte);
                            assert!(headers.len() < 16384);
                        }
                        if stream.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: keep-alive\r\n\r\nok").await.is_err() { return; }
                    }
                });
            }
        });
        let clients = CodexClients::default();
        let route = ResolvedUpstream {
            route_id: uuid::Uuid::nil(),
            account_id: uuid::Uuid::nil(),
            transport_revision: 1,
            credential_generation: 1,
            driver: "openai-codex".into(),
            base_url: String::new(),
            config: serde_json::json!({}),
            upstream_model: String::new(),
            credential: UpstreamCredential::ProxiedApiKey {
                value: String::new(),
                header: "authorization".into(),
                prefix: String::new(),
                proxy_url: proxy.clone(),
                proxy_network_scope: crate::network::OutboundScope::Private,
            },
        };
        let result = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            for _ in 0..2 {
                let client = clients.transport_snapshot(&route, 0).unwrap();
                let response = client
                    .get("http://keepalive.example.test/")
                    .send()
                    .await
                    .unwrap();
                assert_eq!(response.bytes().await.unwrap().as_ref(), b"ok");
            }
        })
        .await;
        server.abort();
        result.unwrap();
        assert_eq!(
            handshakes.load(Ordering::SeqCst),
            1,
            "cache snapshots and per-request SOCKS binding must preserve the idle connection pool"
        );
    }

    #[test]
    fn diagnostic_client_identity_tracks_cache_reuse_and_selected_proxy() {
        let clients = CodexClients::default();
        let mut route = ResolvedUpstream {
            route_id: uuid::Uuid::nil(),
            account_id: uuid::Uuid::nil(),
            transport_revision: 1,
            credential_generation: 1,
            driver: "openai-codex".into(),
            base_url: String::new(),
            config: serde_json::json!({}),
            upstream_model: String::new(),
            credential: UpstreamCredential::ProxiedApiKey {
                value: "synthetic-secret".into(),
                header: "authorization".into(),
                prefix: String::new(),
                proxy_url: "socks5h://user:password@10.0.0.1:1080".into(),
                proxy_network_scope: crate::network::OutboundScope::Private,
            },
        };
        let first = clients
            .transport_snapshot_with_diagnostics(&route, 1)
            .unwrap();
        let reused = clients
            .transport_snapshot_with_diagnostics(&route, 1)
            .unwrap();
        assert!(!first.cache_hit);
        assert!(reused.cache_hit);
        assert!(!first.instance_id.is_nil());
        assert_eq!(first.instance_id, reused.instance_id);
        assert_eq!(first.matches_selected_proxy(&route.credential), Some(true));
        route.credential = route
            .credential
            .with_transport_proxy("socks5h://user:password@10.0.0.2:1080".into())
            .unwrap();
        assert_eq!(first.matches_selected_proxy(&route.credential), Some(false));
        let changed_proxy = clients
            .transport_snapshot_with_diagnostics(&route, 1)
            .unwrap();
        assert!(!changed_proxy.cache_hit);
        assert_ne!(first.instance_id, changed_proxy.instance_id);
        assert_eq!(
            changed_proxy.matches_selected_proxy(&route.credential),
            Some(true)
        );
        let changed_epoch = clients
            .transport_snapshot_with_diagnostics(&route, 2)
            .unwrap();
        assert!(!changed_epoch.cache_hit);
        assert_ne!(changed_proxy.instance_id, changed_epoch.instance_id);
        let same_epoch = clients
            .transport_snapshot_with_diagnostics(&route, 2)
            .unwrap();
        assert!(same_epoch.cache_hit);
        assert_eq!(changed_epoch.instance_id, same_epoch.instance_id);
    }

    #[test]
    fn cache_separates_revisions_proxies_and_timeout_snapshots() {
        let mut route = ResolvedUpstream {
            route_id: uuid::Uuid::nil(),
            account_id: uuid::Uuid::nil(),
            transport_revision: 1,
            credential_generation: 1,
            driver: "openai-codex".into(),
            base_url: String::new(),
            config: serde_json::json!({}),
            upstream_model: String::new(),
            credential: UpstreamCredential::None,
        };
        let policy = CodexTransportPolicy::default();
        let first = ClientKey::new(&route, policy);
        let mut changed_selection = ClientKey::new(&route, policy);
        changed_selection.selection_generation = 2;
        assert!(first != changed_selection);
        assert!(
            first
                == ClientKey::for_account(
                    route.account_id,
                    route.transport_revision,
                    &route.credential,
                    policy
                ),
            "directory and generation share the same account client key"
        );
        assert!(first == ClientKey::new(&route, policy));
        let changed_protocol = CodexTransportPolicy {
            http_protocol: crate::provider::CodexHttpProtocol::Http1Only,
            ..policy
        };
        assert!(first != ClientKey::new(&route, changed_protocol));
        route.transport_revision += 1;
        assert!(first != ClientKey::new(&route, policy));
        route.transport_revision -= 1;
        let changed = CodexTransportPolicy {
            connect_timeout_millis: Some(1000),
            ..policy
        };
        assert!(first != ClientKey::new(&route, changed));
        route.credential = UpstreamCredential::ProxiedApiKey {
            value: String::new(),
            header: "authorization".into(),
            prefix: String::new(),
            proxy_url: "socks5h://10.0.0.1:1080".into(),
            proxy_network_scope: crate::network::OutboundScope::Private,
        };
        assert!(first != ClientKey::new(&route, policy));
    }

    #[test]
    fn protocol_change_and_rollback_replace_only_the_account_client() {
        let clients = CodexClients::default();
        let policy = CodexTransportPolicy::default();
        let account = uuid::Uuid::now_v7();
        let unrelated = uuid::Uuid::now_v7();
        let key = |account_id, policy| {
            ClientKey::for_account(account_id, 7, &UpstreamCredential::None, policy)
        };
        let initial = clients
            .client_snapshot(key(account, policy), policy, None)
            .unwrap();
        let other = clients
            .client_snapshot(key(unrelated, policy), policy, None)
            .unwrap();
        let h1 = CodexTransportPolicy {
            http_protocol: crate::provider::CodexHttpProtocol::Http1Only,
            ..policy
        };
        let changed = clients.client_snapshot(key(account, h1), h1, None).unwrap();
        assert!(!changed.cache_hit);
        assert_ne!(initial.instance_id, changed.instance_id);
        let reused = clients.client_snapshot(key(account, h1), h1, None).unwrap();
        assert!(reused.cache_hit);
        assert_eq!(changed.instance_id, reused.instance_id);
        let rollback = clients
            .client_snapshot(key(account, policy), policy, None)
            .unwrap();
        assert!(!rollback.cache_hit);
        assert_ne!(rollback.instance_id, changed.instance_id);
        assert_ne!(rollback.instance_id, initial.instance_id);
        let still_other = clients
            .client_snapshot(key(unrelated, policy), policy, None)
            .unwrap();
        assert!(still_other.cache_hit);
        assert_eq!(other.instance_id, still_other.instance_id);
        assert_eq!(clients.clients.lock().unwrap().len(), 2);
    }
}
