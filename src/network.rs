use std::{
    collections::{BTreeSet, HashMap},
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    sync::{Arc, LazyLock, Mutex, Weak},
};

use futures_util::{
    FutureExt,
    future::{BoxFuture, Shared},
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use url::{Host, Url};

use crate::error::AppError;
use crate::http_settings::{ClientOptions, HttpPurpose, scoped};

/// The network authority attached to an administrator-owned outbound target.
/// Public targets are resolved and pinned for every outbound operation. Private
/// targets may use cluster DNS, but can only enter persisted configuration via
/// a global-operator authorization check in the control API.
#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum OutboundScope {
    #[default]
    Public,
    Private,
}

pub fn scope_from_config(config: &Value) -> OutboundScope {
    if config
        .get("network_scope")
        .and_then(Value::as_str)
        .is_some_and(|value| value == "private")
    {
        OutboundScope::Private
    } else {
        OutboundScope::Public
    }
}

/// Return a client suitable for exactly one outbound operation.
///
/// Public DNS answers are resolved once, rejected unless every address is
/// globally routable, and pinned into reqwest. The URL itself is left intact,
/// so HTTP Host and TLS SNI/certificate verification continue to use the
/// original hostname. Pinned clients explicitly bypass environment proxies;
/// otherwise a proxy could resolve the hostname again and undo this boundary.
pub async fn client_for_url(
    shared_http: &dyn crate::http_settings::HttpClientSource,
    value: &str,
    scope: OutboundScope,
    allow_test_loopback: bool,
) -> Result<reqwest::Client, AppError> {
    let url = checked_http_url(value)?;
    let host = url
        .host()
        .ok_or_else(|| AppError::BadRequest("outbound URL must include a host".into()))?;
    let host_name = match &host {
        Host::Domain(host) => *host,
        Host::Ipv4(address) => {
            return validated_literal_client(
                shared_http,
                IpAddr::V4(*address),
                url.scheme(),
                scope,
                allow_test_loopback,
            );
        }
        Host::Ipv6(address) => {
            return validated_literal_client(
                shared_http,
                IpAddr::V6(*address),
                url.scheme(),
                scope,
                allow_test_loopback,
            );
        }
    };
    let loopback_name = is_loopback_name(host_name);
    let port = url.port_or_known_default().ok_or_else(|| {
        AppError::BadRequest("outbound URL must use a known or explicit port".into())
    })?;
    let addresses = resolve_target(host_name, port, scope).await?;
    let test_loopback = allow_test_loopback
        && loopback_name
        && addresses.iter().all(|address| address.ip().is_loopback());
    validate_addresses(&addresses, scope, test_loopback)?;
    validate_transport_security(url.scheme(), &addresses, scope, test_loopback)?;
    shared_http
        .http_client(ClientOptions {
            pins: &[(host_name, &addresses)],
            ..Default::default()
        })
        .map_err(|_| AppError::internal("network_client_for_url_1"))
}

/// Return a one-operation client that preserves the ordinary URL validation
/// and DNS-pinning boundary but disables reqwest's implicit protocol retries.
/// Use this when the caller cannot prove that replaying the request is safe.
pub(crate) async fn client_for_url_no_retry(
    shared_http: &dyn crate::http_settings::HttpClientSource,
    value: &str,
    scope: OutboundScope,
    allow_test_loopback: bool,
) -> Result<reqwest::Client, AppError> {
    let target = checked_http_url(value)?;
    let (host, addresses, loopback) =
        validated_endpoint(&target, scope, allow_test_loopback).await?;
    validate_transport_security(target.scheme(), &addresses, scope, loopback)?;
    let pins: Vec<_> = host
        .as_deref()
        .map(|host| (host, addresses.as_slice()))
        .into_iter()
        .collect();
    shared_http
        .http_client(ClientOptions {
            pins: &pins,
            no_retry: true,
            ..Default::default()
        })
        .map_err(|_| AppError::internal("network_client_for_url_no_retry_1"))
}

fn validated_literal_client(
    shared_http: &dyn crate::http_settings::HttpClientSource,
    address: IpAddr,
    scheme: &str,
    scope: OutboundScope,
    allow_test_loopback: bool,
) -> Result<reqwest::Client, AppError> {
    let test_loopback = allow_test_loopback && address.is_loopback();
    let addresses = [SocketAddr::new(address, 0)];
    validate_addresses(&addresses, scope, test_loopback)?;
    validate_transport_security(scheme, &addresses, scope, test_loopback)?;
    shared_http
        .http_client(ClientOptions::default())
        .map_err(|_| AppError::internal("network_literal_client"))
}

fn validate_addresses(
    addresses: &[SocketAddr],
    scope: OutboundScope,
    allow_all_loopback: bool,
) -> Result<(), AppError> {
    if addresses.is_empty() {
        return Err(AppError::BadRequest(
            "outbound host returned no addresses".into(),
        ));
    }
    if allow_all_loopback && addresses.iter().all(|address| address.ip().is_loopback()) {
        return Ok(());
    }
    if addresses.iter().all(|address| is_public_ip(address.ip())) {
        return Ok(());
    }
    let all_safe_private = addresses
        .iter()
        .all(|address| is_safe_private_upstream_ip(address.ip()));
    if all_safe_private {
        return match scope {
            OutboundScope::Private => Ok(()),
            OutboundScope::Public => Err(AppError::BadRequest(
                crate::error::PRIVATE_SCOPE_REQUIRED.into(),
            )),
        };
    }
    if addresses
        .iter()
        .any(|address| is_forbidden_outbound_ip(address.ip()))
    {
        return Err(AppError::BadRequest(
            "outbound host resolved to a forbidden address".into(),
        ));
    }
    Err(AppError::BadRequest(
        "outbound host returned mixed public and private addresses".into(),
    ))
}

fn validate_transport_security(
    scheme: &str,
    addresses: &[SocketAddr],
    scope: OutboundScope,
    allow_all_loopback: bool,
) -> Result<(), AppError> {
    let cleartext_is_private = scope == OutboundScope::Private
        && addresses
            .iter()
            .all(|address| is_safe_private_upstream_ip(address.ip()));
    if scheme == "https" || allow_all_loopback || cleartext_is_private {
        return Ok(());
    }
    Err(AppError::BadRequest(
        "outbound URLs must use HTTPS unless every pinned address is explicitly private".into(),
    ))
}

pub async fn client_for_config_url(
    shared_private_client: &dyn crate::http_settings::HttpClientSource,
    value: &str,
    config: &Value,
    proxy: Option<(&str, OutboundScope)>,
    allow_test_loopback: bool,
) -> Result<reqwest::Client, AppError> {
    config_url_client(
        shared_private_client,
        value,
        config,
        proxy,
        allow_test_loopback,
        false,
    )
    .await
}

/// Non-idempotent OAuth/media operations must not be retried by HTTP middleware.
pub async fn client_for_config_url_no_retry(
    shared_private_client: &dyn crate::http_settings::HttpClientSource,
    value: &str,
    config: &Value,
    proxy: Option<(&str, OutboundScope)>,
    allow_test_loopback: bool,
) -> Result<reqwest::Client, AppError> {
    config_url_client(
        shared_private_client,
        value,
        config,
        proxy,
        allow_test_loopback,
        true,
    )
    .await
}

/// Build a no-retry client for a server-owned OAuth endpoint and an optional
/// account-bound remote-DNS proxy. Callers own the provider endpoint allowlist;
/// this layer owns the SOCKS5H transport boundary. When a proxy is present the
/// target hostname is deliberately not resolved locally.
pub(crate) async fn client_for_oauth_url_no_retry(
    shared_http: &dyn crate::http_settings::HttpClientSource,
    value: &str,
    proxy: Option<(&str, OutboundScope)>,
    allow_test_loopback: bool,
) -> Result<reqwest::Client, AppError> {
    let source = scoped(shared_http, HttpPurpose::Oauth);
    let shared_http: &dyn crate::http_settings::HttpClientSource = &source;
    let target = checked_http_url(value)?;
    let Some((proxy_url, proxy_scope)) = proxy else {
        return client_for_url_no_retry(
            shared_http,
            value,
            OutboundScope::Public,
            allow_test_loopback,
        )
        .await;
    };
    if proxy_scope != OutboundScope::Private {
        return Err(AppError::BadRequest(
            "OAuth proxy endpoint is outside the approved private network".into(),
        ));
    }
    if target.scheme() != "https" && !allow_test_loopback {
        return Err(AppError::BadRequest(
            "OAuth endpoints must use HTTPS".into(),
        ));
    }
    let proxy = checked_proxy_url(proxy_url)?;
    let test_loopback = allow_test_loopback
        && proxy
            .host_str()
            .and_then(|host| host.parse::<IpAddr>().ok())
            .is_some_and(|address| address.is_loopback());
    if proxy.scheme() != "socks5h" || (!has_safe_private_ip_literal_host(&proxy) && !test_loopback)
    {
        return Err(AppError::BadRequest(
            "OAuth authorization requires a private IP-literal socks5h proxy with remote DNS"
                .into(),
        ));
    }
    shared_http
        .http_client(ClientOptions {
            proxy_url: Some(proxy_url),
            no_retry: true,
            ..Default::default()
        })
        .map_err(|_| AppError::internal("network_client_for_oauth_url_no_retry_1"))
}

async fn config_url_client(
    shared_private_client: &dyn crate::http_settings::HttpClientSource,
    value: &str,
    config: &Value,
    proxy: Option<(&str, OutboundScope)>,
    allow_test_loopback: bool,
    no_retry: bool,
) -> Result<reqwest::Client, AppError> {
    let target_scope = scope_from_config(config);
    let Some((proxy_url, proxy_scope)) = proxy else {
        if no_retry {
            return client_for_url_no_retry(
                shared_private_client,
                value,
                target_scope,
                allow_test_loopback,
            )
            .await;
        }
        return client_for_url(
            shared_private_client,
            value,
            target_scope,
            allow_test_loopback,
        )
        .await;
    };

    // A proxy is an explicit global-operator trust boundary. `socks5` keeps
    // local DNS resolution and pins the final target before the handshake.
    // `socks5h` delegates connection-time DNS to the trusted proxy and is only
    // accepted when that proxy is an explicit private IP literal. In both
    // modes the target is still resolved and classified here before any
    // request, and the proxy endpoint is independently validated. Environment
    // proxy inheritance is disabled by the base builder.
    let target = checked_http_url(value)?;
    let (target_host, target_addresses, target_test_loopback) =
        validated_endpoint(&target, target_scope, allow_test_loopback).await?;
    validate_transport_security(
        target.scheme(),
        &target_addresses,
        target_scope,
        target_test_loopback,
    )?;

    let proxy = checked_proxy_url(proxy_url)?;
    let proxy_resolves_target = proxy.scheme() == "socks5h";
    let (proxy_host, proxy_addresses, proxy_test_loopback) =
        validated_endpoint(&proxy, proxy_scope, allow_test_loopback).await?;
    if proxy_resolves_target && !has_safe_private_ip_literal_host(&proxy) && !proxy_test_loopback {
        return Err(AppError::BadRequest(
            "remote-DNS SOCKS5 proxies must use an explicitly private IP endpoint".into(),
        ));
    }
    let private_proxy = proxy_scope == OutboundScope::Private
        && proxy_addresses
            .iter()
            .all(|address| is_safe_private_upstream_ip(address.ip()));
    if !private_proxy && !proxy_test_loopback {
        return Err(AppError::BadRequest(
            "upstream SOCKS5 proxies must use an explicitly private endpoint".into(),
        ));
    }

    let mut pins: Vec<(&str, &[SocketAddr])> = Vec::new();
    if !proxy_resolves_target && let Some(host) = target_host.as_deref() {
        pins.push((host, &target_addresses));
    }
    if let Some(host) = proxy_host.as_deref() {
        pins.push((host, &proxy_addresses));
    }
    shared_private_client
        .http_client(ClientOptions {
            proxy_url: Some(proxy_url),
            pins: &pins,
            no_retry,
            ..Default::default()
        })
        .map_err(|_| AppError::internal("network_config_url_client_1"))
}

/// Validate the fixed native Codex target and its remote-DNS proxy without
/// constructing a second HTTP client. The caller uses a shared fingerprinted
/// client and attaches the already validated proxy to the individual request.
///
/// A configured proxy must be an operator-approved private IP-literal
/// `socks5h://` endpoint. Accounts without a proxy use the fixed public HTTPS
/// target directly; the HTTP builders never inherit environment proxies.
pub(crate) async fn validate_codex_transport(
    value: &str,
    config: &Value,
    proxy: Option<(&str, OutboundScope)>,
    allow_test_loopback: bool,
) -> Result<(), AppError> {
    let target_scope = scope_from_config(config);
    let target = checked_http_url(value)?;
    let fixed_production_target = target.scheme() == "https"
        && target.host_str() == Some("chatgpt.com")
        && target.port().is_none();
    if !fixed_production_target && !allow_test_loopback {
        return Err(AppError::BadRequest(
            "OpenAI Codex target must use its fixed public HTTPS endpoint".into(),
        ));
    }
    let Some((proxy_url, proxy_scope)) = proxy else {
        if fixed_production_target {
            return (target_scope == OutboundScope::Public)
                .then_some(())
                .ok_or_else(|| {
                    AppError::BadRequest(
                        "OpenAI Codex target must use its fixed public HTTPS endpoint".into(),
                    )
                });
        }
        let (_, target_addresses, target_test_loopback) =
            validated_endpoint(&target, target_scope, allow_test_loopback).await?;
        validate_transport_security(
            target.scheme(),
            &target_addresses,
            target_scope,
            target_test_loopback,
        )?;
        return target_test_loopback.then_some(()).ok_or_else(|| {
            AppError::BadRequest(
                "OpenAI Codex target must use its fixed public HTTPS endpoint".into(),
            )
        });
    };
    // The product Codex route has an independently enforced fixed public base
    // URL. Do not repeat a local DNS lookup on every inference request: the
    // approved socks5h endpoint owns connection-time DNS by contract.
    if target_scope != OutboundScope::Public
        || (!fixed_production_target && target.scheme() != "https")
    {
        return Err(AppError::BadRequest(
            "OpenAI Codex target must use its fixed public HTTPS endpoint".into(),
        ));
    }
    let proxy = checked_proxy_url(proxy_url)?;
    if proxy.scheme() != "socks5h" || !has_private_codex_proxy_host(&proxy) {
        return Err(AppError::BadRequest(
            "OpenAI Codex requires a private socks5h proxy".into(),
        ));
    }
    if proxy_scope != OutboundScope::Private {
        return Err(AppError::BadRequest(
            "OpenAI Codex proxy endpoint is outside the approved private network".into(),
        ));
    }
    Ok(())
}

/// Mutation-only Codex control transport with no implicit HTTP retry.
pub(crate) async fn client_for_codex_url_without_retries(
    shared_test_client: &dyn crate::http_settings::HttpClientSource,
    value: &str,
    config: &Value,
    proxy: Option<(&str, OutboundScope)>,
    allow_test_loopback: bool,
) -> Result<reqwest::Client, AppError> {
    codex_client_for_url(
        shared_test_client,
        value,
        config,
        proxy,
        allow_test_loopback,
        true,
    )
    .await
}

/// Build the no-retry transport used by the native Codex OAuth lifecycle.
///
/// Production targets are an exact `auth.openai.com` allowlist. A configured
/// account/session proxy owns target DNS; otherwise the fixed target is reached
/// by a direct client that explicitly ignores environment proxy settings.
pub(crate) async fn client_for_codex_oauth_url(
    shared_test_client: &dyn crate::http_settings::HttpClientSource,
    value: &str,
    proxy: Option<(&str, OutboundScope)>,
    allow_test_loopback: bool,
) -> Result<reqwest::Client, AppError> {
    let source = scoped(shared_test_client, HttpPurpose::Oauth);
    let shared_test_client: &dyn crate::http_settings::HttpClientSource = &source;
    let target = checked_http_url(value)?;
    let fixed_production_target = target.scheme() == "https"
        && target.host_str() == Some("auth.openai.com")
        && target.port().is_none()
        && target.query().is_none()
        && matches!(
            target.path(),
            "/api/accounts/deviceauth/usercode"
                | "/api/accounts/deviceauth/token"
                | "/oauth/token"
                | "/.well-known/jwks.json"
        );
    if !fixed_production_target && !allow_test_loopback {
        return Err(AppError::BadRequest(
            "OpenAI Codex OAuth target is not approved".into(),
        ));
    }

    let Some((proxy_url, proxy_scope)) = proxy else {
        if fixed_production_target {
            return pinned_no_retry_public_client(shared_test_client, &target, allow_test_loopback)
                .await;
        }
        let (_, target_addresses, target_test_loopback) =
            validated_endpoint(&target, OutboundScope::Public, allow_test_loopback).await?;
        validate_transport_security(
            target.scheme(),
            &target_addresses,
            OutboundScope::Public,
            target_test_loopback,
        )?;
        if target_test_loopback {
            return shared_test_client
                .http_client(ClientOptions {
                    no_retry: true,
                    ..Default::default()
                })
                .map_err(|_| AppError::internal("network_oauth_test_client"));
        }
        return Err(AppError::BadRequest(
            "OpenAI Codex authorization requires an approved remote-DNS proxy".into(),
        ));
    };

    if proxy_scope != OutboundScope::Private {
        return Err(AppError::BadRequest(
            "OpenAI Codex OAuth proxy endpoint is outside the approved private network".into(),
        ));
    }
    let proxy = checked_proxy_url(proxy_url)?;
    if proxy.scheme() != "socks5h" {
        return Err(AppError::BadRequest(
            "OpenAI Codex authorization requires a remote-DNS SOCKS5 proxy".into(),
        ));
    }
    if !has_private_codex_proxy_host(&proxy) {
        if !allow_test_loopback {
            return Err(AppError::BadRequest(
                "OpenAI Codex authorization requires a private IP-literal socks5h proxy".into(),
            ));
        }
        let (_, _, proxy_test_loopback) =
            validated_endpoint(&proxy, OutboundScope::Private, true).await?;
        if !proxy_test_loopback {
            return Err(AppError::BadRequest(
                "OpenAI Codex authorization requires a private IP-literal socks5h proxy".into(),
            ));
        }
    }
    shared_test_client
        .http_client(ClientOptions {
            proxy_url: Some(proxy_url),
            no_retry: true,
            ..Default::default()
        })
        .map_err(|_| AppError::internal("network_client_for_codex_oauth_url_1"))
}

async fn codex_client_for_url(
    shared_test_client: &dyn crate::http_settings::HttpClientSource,
    value: &str,
    config: &Value,
    proxy: Option<(&str, OutboundScope)>,
    allow_test_loopback: bool,
    no_retry: bool,
) -> Result<reqwest::Client, AppError> {
    validate_codex_transport(value, config, proxy, allow_test_loopback).await?;
    let Some((proxy_url, _)) = proxy else {
        if checked_http_url(value)?.host_str() == Some("chatgpt.com") {
            let target = checked_http_url(value)?;
            return pinned_no_retry_public_client(shared_test_client, &target, allow_test_loopback)
                .await;
        }
        return shared_test_client
            .http_client(ClientOptions::default())
            .map_err(|_| AppError::internal("network_codex_client"));
    };
    shared_test_client
        .http_client(ClientOptions {
            proxy_url: Some(proxy_url),
            no_retry,
            ..Default::default()
        })
        .map_err(|_| AppError::internal("network_codex_client_for_url_1"))
}

async fn pinned_no_retry_public_client(
    source: &dyn crate::http_settings::HttpClientSource,
    target: &Url,
    allow_test_loopback: bool,
) -> Result<reqwest::Client, AppError> {
    let (host, addresses, loopback) =
        validated_endpoint(target, OutboundScope::Public, allow_test_loopback).await?;
    validate_transport_security(target.scheme(), &addresses, OutboundScope::Public, loopback)?;
    let pins: Vec<_> = host
        .as_deref()
        .map(|host| (host, addresses.as_slice()))
        .into_iter()
        .collect();
    source
        .http_client(ClientOptions {
            pins: &pins,
            no_retry: true,
            ..Default::default()
        })
        .map_err(|_| AppError::internal("network_pinned_no_retry_public_client_1"))
}

pub(crate) async fn validate_managed_codex_proxy(value: &str) -> Result<(), AppError> {
    crate::provider::validate_codex_proxy_url(value)?;
    let proxy = checked_proxy_url(value)?;
    validated_endpoint(&proxy, OutboundScope::Private, false)
        .await
        .map(|_| ())
        .map_err(|_| {
            AppError::BadRequest(
                "proxy endpoint is outside the approved private network or unavailable".into(),
            )
        })
}

pub(crate) fn has_private_codex_proxy_host(proxy: &Url) -> bool {
    if has_safe_private_ip_literal_host(proxy) {
        return true;
    }
    let Some(Host::Domain(host)) = proxy.host() else {
        return false;
    };
    let host = host.trim_end_matches('.');
    let Some(service) = host
        .strip_suffix(".svc.cluster.local")
        .or_else(|| host.strip_suffix(".svc"))
    else {
        return false;
    };
    let labels = service.split('.').collect::<Vec<_>>();
    labels.len() == 2
        && labels.iter().all(|label| {
            !label.is_empty()
                && label.len() <= 63
                && !label.starts_with('-')
                && !label.ends_with('-')
                && label
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
        })
}

async fn validated_endpoint(
    url: &Url,
    scope: OutboundScope,
    allow_test_loopback: bool,
) -> Result<(Option<String>, Vec<SocketAddr>, bool), AppError> {
    let host = url
        .host()
        .ok_or_else(|| AppError::BadRequest("outbound URL must include a host".into()))?;
    let port = url
        .port_or_known_default()
        .or_else(|| matches!(url.scheme(), "socks5" | "socks5h").then_some(1080))
        .ok_or_else(|| {
            AppError::BadRequest("outbound URL must use a known or explicit port".into())
        })?;
    let (host_name, addresses, loopback_name) = match host {
        Host::Domain(name) => {
            let values = resolve_target(name, port, scope).await?;
            (Some(name.to_owned()), values, is_loopback_name(name))
        }
        Host::Ipv4(address) => (
            None,
            vec![SocketAddr::new(IpAddr::V4(address), port)],
            address.is_loopback(),
        ),
        Host::Ipv6(address) => (
            None,
            vec![SocketAddr::new(IpAddr::V6(address), port)],
            address.is_loopback(),
        ),
    };
    let test_loopback = allow_test_loopback
        && loopback_name
        && addresses.iter().all(|address| address.ip().is_loopback());
    validate_addresses(&addresses, scope, test_loopback)?;
    Ok((host_name, addresses, test_loopback))
}

pub(crate) fn validate_install_egress_proxy(value: &str) -> Result<(), AppError> {
    let invalid = || AppError::BadRequest("installation egress proxy is invalid".into());
    if value.len() > 2048
        || value
            .bytes()
            .any(|byte| byte.is_ascii_whitespace() || byte < 0x20)
    {
        return Err(invalid());
    }
    let url = Url::parse(value).map_err(|_| invalid())?;
    if url.scheme() != "socks5h"
        || !has_safe_private_ip_literal_host(&url)
        || !matches!(url.port(), Some(1..=65535))
        || !url.username().is_empty()
        || url.password().is_some()
        || !matches!(url.path(), "" | "/")
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err(invalid());
    }
    Ok(())
}

/// Explicit global-operator installer proxies may be public or private. Resolve
/// once and persist the addresses with the operation; consumers must pin these
/// addresses, including on retry. Proxy failure must never cause direct retry.
pub(crate) async fn validate_installer_proxy_endpoint(
    value: &str,
    approved_group: bool,
) -> Result<(Option<String>, Vec<SocketAddr>), AppError> {
    let invalid = || AppError::BadRequest("installation proxy endpoint is invalid".into());
    let url = checked_installer_proxy_url(value)?;
    if approved_group {
        crate::provider::validate_codex_proxy_url(value).map_err(|_| invalid())?;
    }
    let (host, addresses, _) = validated_endpoint(&url, OutboundScope::Private, false).await?;
    if approved_group
        && addresses
            .iter()
            .any(|address| !is_safe_private_upstream_ip(address.ip()))
    {
        return Err(invalid());
    }
    Ok((host, addresses))
}

pub(crate) fn checked_installer_proxy_url(value: &str) -> Result<Url, AppError> {
    let invalid = || AppError::BadRequest("installation proxy endpoint is invalid".into());
    if value.len() > 2048
        || value
            .bytes()
            .any(|byte| byte.is_ascii_whitespace() || byte < 0x20)
    {
        return Err(invalid());
    }
    let url = Url::parse(value).map_err(|_| invalid())?;
    if !matches!(url.scheme(), "http" | "https" | "socks5" | "socks5h")
        || (url.scheme() == "https" && matches!(url.host(), Some(Host::Domain(_))))
        || url.host_str().is_none()
        || url.port() == Some(0)
        || !url.username().is_empty()
        || url.password().is_some()
        || !matches!(url.path(), "" | "/")
        || url.query().is_some()
        || url.fragment().is_some()
        || url.host_str().is_some_and(is_loopback_name)
    {
        return Err(invalid());
    }
    Ok(url)
}

/// An already-resolved installer proxy passed to OCI/cosign transports must
/// use the frozen IP directly, so those transports cannot resolve it again.
pub(crate) fn validate_frozen_installer_proxy(value: &str) -> Result<(), AppError> {
    let url = checked_installer_proxy_url(value)?;
    // url treats SOCKS as a non-special scheme, whose literal IPv4 host can
    // be represented as Host::Domain. Parse the spelling as an IP explicitly.
    let address: IpAddr = url
        .host_str()
        .unwrap_or("")
        .trim_start_matches('[')
        .trim_end_matches(']')
        .parse()
        .map_err(|_| {
            AppError::BadRequest("installation proxy must use its frozen IP address".into())
        })?;
    validate_addresses(
        &[SocketAddr::new(
            address,
            url.port_or_known_default().unwrap_or(1080),
        )],
        OutboundScope::Private,
        false,
    )
}

fn checked_proxy_url(value: &str) -> Result<Url, AppError> {
    if value.len() > 2_048 || value.trim() != value || value.bytes().any(|byte| byte < 0x20) {
        return Err(AppError::BadRequest("upstream proxy URL is invalid".into()));
    }
    let url = Url::parse(value)
        .map_err(|_| AppError::BadRequest("upstream proxy URL is invalid".into()))?;
    if !matches!(url.scheme(), "socks5" | "socks5h")
        || url.host_str().is_none()
        || url.port() == Some(0)
        || (url.path() != "" && url.path() != "/")
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err(AppError::BadRequest("upstream proxy URL is invalid".into()));
    }
    Ok(url)
}

pub fn checked_http_url(value: &str) -> Result<Url, AppError> {
    let url = Url::parse(value)
        .map_err(|_| AppError::BadRequest("outbound target must be a URL".into()))?;
    if !matches!(url.scheme(), "http" | "https") || url.host_str().is_none() {
        return Err(AppError::BadRequest(
            "outbound target must be an HTTP(S) URL".into(),
        ));
    }
    if !url.username().is_empty() || url.password().is_some() || url.fragment().is_some() {
        return Err(AppError::BadRequest(
            "outbound URL cannot contain credentials or a fragment".into(),
        ));
    }
    Ok(url)
}

/// Append an OpenAI-compatible API path to either an origin-style base URL
/// (`https://provider.example`) or an API-base URL whose path already ends in
/// `/v1` (`https://provider.example/openai/v1`). Provider exports commonly use
/// both forms; blindly appending `/v1/...` to the latter produces a valid but
/// incorrect `/v1/v1/...` request.
pub(crate) fn upstream_api_url(base_url: &str, api_path: &str) -> String {
    // Both values have already crossed controlled boundaries: provider base
    // URLs are schema/destination validated before persistence and API paths
    // are static protocol constants. Avoid reparsing the same base URL for
    // every inference request; the hot path should allocate only its result.
    debug_assert!(api_path.starts_with('/'));
    debug_assert!(!api_path.contains(['?', '#']));
    let base = base_url.trim_end_matches('/');
    let suffix = if base.ends_with("/v1") {
        api_path.strip_prefix("/v1").unwrap_or(api_path)
    } else {
        api_path
    };
    format!("{base}{suffix}")
}

const DNS_TIMEOUT_MESSAGE: &str = "outbound DNS lookup timed out";
const DNS_RESOLUTION_MESSAGE: &str = "outbound host could not be resolved";
const DNS_EMPTY_MESSAGE: &str = "outbound host returned no addresses";

/// Only fixed labels may cross the outbound-preparation log boundary. In
/// particular, never forward AppError's free-text payload or Display output:
/// they may contain a destination URL, proxy credentials, or resolver details.
pub(crate) fn preparation_failure_category(error: &AppError) -> &'static str {
    match error {
        AppError::BadRequest(message) if message == DNS_TIMEOUT_MESSAGE => "dns_timeout",
        AppError::BadRequest(message)
            if message == DNS_RESOLUTION_MESSAGE || message == DNS_EMPTY_MESSAGE =>
        {
            "dns_resolution"
        }
        AppError::BadRequest(_) => "destination_rejected",
        AppError::Internal { .. } => "client_build",
        _ => "preparation_failed",
    }
}

fn public_dns_name(host: &str, scope: OutboundScope) -> Option<String> {
    (scope == OutboundScope::Public
        && host.contains('.')
        && !host.ends_with('.')
        && !is_loopback_name(host))
    .then(|| format!("{host}."))
}

async fn resolve_target(
    host: &str,
    port: u16,
    scope: OutboundScope,
) -> Result<Vec<SocketAddr>, AppError> {
    // Skip the pod search list for public DNS. Use the original spelling for
    // local overrides if lookup failed, never after receiving an address.
    if let Some(absolute) = public_dns_name(host, scope)
        && let Ok(addresses) = resolve_host(&absolute, port).await
    {
        return Ok(addresses);
    }
    resolve_host(host, port).await
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum DnsLookupError {
    Resolution,
    Empty,
}

impl DnsLookupError {
    fn into_app_error(self) -> AppError {
        let message = match self {
            Self::Resolution => DNS_RESOLUTION_MESSAGE,
            Self::Empty => DNS_EMPTY_MESSAGE,
        };
        AppError::BadRequest(message.into())
    }
}

type DnsLookupResult = Result<Vec<SocketAddr>, DnsLookupError>;
type SharedDnsLookup = Shared<BoxFuture<'static, DnsLookupResult>>;

struct DnsFlight {
    lookup: SharedDnsLookup,
}

type InFlightDns = HashMap<(String, u16), Weak<DnsFlight>>;

static IN_FLIGHT_DNS: LazyLock<Mutex<InFlightDns>> = LazyLock::new(|| Mutex::new(HashMap::new()));

async fn resolve_host(host: &str, port: u16) -> Result<Vec<SocketAddr>, AppError> {
    let owned = host.to_owned();
    coalesced_dns_lookup(host.to_owned(), port, async move {
        let resolved = tokio::net::lookup_host((owned.as_str(), port))
            .await
            .map_err(|_| DnsLookupError::Resolution)?;
        collect_dns_addresses(resolved)
    })
    .await
    .map_err(DnsLookupError::into_app_error)
}

fn coalesced_dns_lookup<F>(
    host: String,
    port: u16,
    lookup: F,
) -> impl std::future::Future<Output = DnsLookupResult> + Send
where
    F: std::future::Future<Output = DnsLookupResult> + Send + 'static,
{
    let key = (host, port);
    let flight = {
        let mut in_flight = IN_FLIGHT_DNS
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        in_flight.retain(|_, flight| flight.strong_count() > 0);
        if let Some(flight) = in_flight.get(&key).and_then(Weak::upgrade) {
            flight
        } else {
            let lookup: BoxFuture<'static, DnsLookupResult> = Box::pin(lookup);
            let flight = Arc::new(DnsFlight {
                lookup: lookup.shared(),
            });
            in_flight.insert(key, Arc::downgrade(&flight));
            flight
        }
    };
    async move {
        let result = flight.lookup.clone().await;
        // Keep the flight alive until this waiter has consumed the result.
        // The weak table does not extend an abandoned lookup's lifetime.
        drop(flight);
        result
    }
}

fn collect_dns_addresses<I>(resolved: I) -> DnsLookupResult
where
    I: Iterator<Item = SocketAddr>,
{
    let addresses = resolved
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect::<Vec<_>>();
    if addresses.is_empty() {
        return Err(DnsLookupError::Empty);
    }
    Ok(addresses)
}

#[cfg(test)]
async fn resolve_lookup<F, I>(lookup: F) -> Result<Vec<SocketAddr>, AppError>
where
    F: std::future::Future<Output = std::io::Result<I>>,
    I: Iterator<Item = SocketAddr>,
{
    let resolved = lookup
        .await
        .map_err(|_| AppError::BadRequest(DNS_RESOLUTION_MESSAGE.into()))?;
    collect_dns_addresses(resolved).map_err(DnsLookupError::into_app_error)
}

fn is_loopback_name(host: &str) -> bool {
    let normalized = host.trim_end_matches('.').to_ascii_lowercase();
    normalized == "localhost"
        || normalized.ends_with(".localhost")
        || normalized
            .parse::<IpAddr>()
            .is_ok_and(|address| address.is_loopback())
}

pub fn is_public_ip(address: IpAddr) -> bool {
    match address {
        IpAddr::V4(address) => is_public_ipv4(address),
        IpAddr::V6(address) => is_public_ipv6(address),
    }
}

pub(crate) fn is_safe_private_upstream_ip(address: IpAddr) -> bool {
    match address {
        IpAddr::V4(address) => {
            let octets = address.octets();
            let is_tailnet = octets[0] == 100
                && (64..=127).contains(&octets[1])
                // The Tailscale local API / metadata address is never a
                // provider or operator proxy endpoint.
                && octets != [100, 100, 100, 200];
            address.is_private() || is_tailnet
        }
        IpAddr::V6(address) => {
            address.to_ipv4_mapped().is_none() && (address.segments()[0] & 0xfe00) == 0xfc00
        }
    }
}

pub(crate) fn has_safe_private_ip_literal_host(url: &Url) -> bool {
    let Some(host) = url.host_str() else {
        return false;
    };
    let unbracketed = host
        .strip_prefix('[')
        .and_then(|value| value.strip_suffix(']'))
        .unwrap_or(host);
    unbracketed
        .parse::<IpAddr>()
        .is_ok_and(is_safe_private_upstream_ip)
}

fn is_forbidden_outbound_ip(address: IpAddr) -> bool {
    !is_public_ip(address) && !is_safe_private_upstream_ip(address)
}

fn is_public_ipv4(address: Ipv4Addr) -> bool {
    let octets = address.octets();
    !(address.is_private()
        || address.is_loopback()
        || address.is_link_local()
        || address.is_broadcast()
        || address.is_documentation()
        || address.is_unspecified()
        || octets[0] == 0
        || (octets[0] == 100 && (64..=127).contains(&octets[1]))
        || (octets[0] == 192 && octets[1] == 0 && octets[2] == 0)
        || (octets[0] == 192 && octets[1] == 88 && octets[2] == 99)
        || (octets[0] == 198 && matches!(octets[1], 18 | 19))
        || octets[0] >= 224)
}

fn is_public_ipv6(address: Ipv6Addr) -> bool {
    let segments = address.segments();
    if address.is_loopback()
        || address.is_unspecified()
        || (segments[0] & 0xfe00) == 0xfc00
        || (segments[0] & 0xffc0) == 0xfe80
        || (segments[0] & 0xffc0) == 0xfec0
        || (segments[0] & 0xff00) == 0xff00
        || (segments[0] == 0x2001 && segments[1] == 0x0db8)
        || (segments[0] == 0x2001 && segments[1] == 0x0002 && segments[2] == 0)
        || (segments[0] == 0x2001 && (0x0010..=0x002f).contains(&segments[1]))
        || (segments[0] == 0x3fff && segments[1] <= 0x0fff)
    {
        return false;
    }
    if let Some(address) = address.to_ipv4_mapped() {
        return is_public_ipv4(address);
    }
    // Well-known NAT64 and 6to4 embed an IPv4 destination. Do not let either
    // representation tunnel a private/reserved address through the IPv6 check.
    if segments[..6] == [0x0064, 0xff9b, 0, 0, 0, 0] {
        return is_public_ipv4(embedded_ipv4(segments[6], segments[7]));
    }
    if segments[0] == 0x2002 {
        return is_public_ipv4(embedded_ipv4(segments[1], segments[2]));
    }
    // All other currently routable global-unicast IPv6 space is in 2000::/3.
    // Staying conservative here makes future/special allocations opt-in after
    // review instead of silently turning them into an SSRF bypass.
    (segments[0] & 0xe000) == 0x2000
}

fn embedded_ipv4(high: u16, low: u16) -> Ipv4Addr {
    Ipv4Addr::new((high >> 8) as u8, high as u8, (low >> 8) as u8, low as u8)
}

#[cfg(test)]
mod tests {
    #[test]
    fn installation_proxy_rejects_untrusted_urls() {
        for accepted in ["socks5h://100.64.0.2:1080", "socks5h://10.1.2.3:1080"] {
            super::validate_install_egress_proxy(accepted).unwrap();
        }
        for rejected in [
            "http://100.64.0.2:1080",
            "socks5://100.64.0.2:1080",
            "socks5h://127.0.0.1:1080",
            "socks5h://169.254.169.254:1080",
            "socks5h://8.8.8.8:1080",
            "socks5h://proxy.example:1080",
            "socks5h://secret:token@100.64.0.2:1080",
            "socks5h://100.64.0.2",
            "socks5h://100.64.0.2:0",
            "socks5h://100.64.0.2:1080/path",
            "socks5h://100.64.0.2:1080?token=secret",
            "socks5h://100.64.0.2:1080#secret",
        ] {
            assert!(
                matches!(super::validate_install_egress_proxy(rejected), Err(AppError::BadRequest(message)) if message == "installation egress proxy is invalid")
            );
        }
    }

    use super::*;
    use std::{
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
        time::Duration,
    };
    use tokio::{io::AsyncReadExt, net::TcpListener, sync::oneshot};

    #[tokio::test(start_paused = true)]
    async fn dns_lookup_can_complete_after_three_seconds() {
        let public: SocketAddr = "1.1.1.1:443".parse().unwrap();
        let started = tokio::time::Instant::now();
        let addresses = resolve_lookup(async {
            tokio::time::sleep(Duration::from_secs(4)).await;
            Ok(vec![public].into_iter())
        })
        .await
        .unwrap();
        assert_eq!(started.elapsed(), Duration::from_secs(4));
        assert_eq!(addresses, vec![public]);
        assert!(validate_addresses(&addresses, OutboundScope::Public, false).is_ok());
        assert!(
            validate_transport_security("https", &addresses, OutboundScope::Public, false).is_ok()
        );
        assert!(
            validate_transport_security("http", &addresses, OutboundScope::Public, false).is_err()
        );
    }

    #[test]
    fn public_dns_bypasses_search_suffixes_without_changing_private_service_names() {
        use OutboundScope::{Private, Public};
        assert_eq!(
            public_dns_name("api.example.org", Public).as_deref(),
            Some("api.example.org.")
        );
        assert_eq!(public_dns_name("api.example.org.", Public), None);
        assert_eq!(public_dns_name("service.namespace", Private), None);
        assert_eq!(public_dns_name("localhost", Public), None);
    }

    #[tokio::test(start_paused = true)]
    async fn cancelling_dns_resolution_drops_the_owned_lookup_future() {
        let (answers, lookup) =
            oneshot::channel::<std::io::Result<std::vec::IntoIter<SocketAddr>>>();
        let mut resolution = Box::pin(resolve_lookup(async move { lookup.await.unwrap() }));
        assert!(futures_util::poll!(resolution.as_mut()).is_pending());
        tokio::time::advance(Duration::from_secs(4)).await;
        assert!(futures_util::poll!(resolution.as_mut()).is_pending());
        assert!(!answers.is_closed());
        drop(resolution);
        assert!(answers.is_closed());
    }

    #[tokio::test(start_paused = true)]
    async fn concurrent_dns_resolutions_share_one_in_flight_lookup() {
        let public: SocketAddr = "1.1.1.1:443".parse().unwrap();
        let lookups = Arc::new(AtomicUsize::new(0));
        let (answers, lookup) = oneshot::channel::<DnsLookupResult>();
        let lookup_count = lookups.clone();
        let mut first = Box::pin(coalesced_dns_lookup(
            "shared-resolution.example".into(),
            443,
            async move {
                lookup_count.fetch_add(1, Ordering::SeqCst);
                lookup.await.expect("shared DNS sender")
            },
        ));
        assert!(futures_util::poll!(first.as_mut()).is_pending());
        assert_eq!(lookups.load(Ordering::SeqCst), 1);

        let mut second = Box::pin(coalesced_dns_lookup(
            "shared-resolution.example".into(),
            443,
            async { panic!("a concurrent waiter must reuse the owned lookup") },
        ));
        assert!(futures_util::poll!(second.as_mut()).is_pending());
        assert_eq!(lookups.load(Ordering::SeqCst), 1);

        answers.send(Ok(vec![public])).unwrap();
        assert_eq!(first.await.unwrap(), vec![public]);
        assert_eq!(second.await.unwrap(), vec![public]);
    }

    #[tokio::test(start_paused = true)]
    async fn cancelled_dns_waiter_keeps_shared_lookup_alive_for_its_peer() {
        let public: SocketAddr = "1.1.1.1:443".parse().unwrap();
        let (answers, lookup) = oneshot::channel::<DnsLookupResult>();
        let mut cancelled = Box::pin(coalesced_dns_lookup(
            "partly-cancelled-resolution.example".into(),
            443,
            async move { lookup.await.expect("shared DNS sender") },
        ));
        assert!(futures_util::poll!(cancelled.as_mut()).is_pending());
        let mut retained = Box::pin(coalesced_dns_lookup(
            "partly-cancelled-resolution.example".into(),
            443,
            async { panic!("a concurrent waiter must reuse the owned lookup") },
        ));
        assert!(futures_util::poll!(retained.as_mut()).is_pending());

        drop(cancelled);
        assert!(!answers.is_closed());
        answers.send(Ok(vec![public])).unwrap();
        assert_eq!(retained.await.unwrap(), vec![public]);
    }

    #[tokio::test(start_paused = true)]
    async fn cancelling_last_dns_waiter_drops_the_shared_lookup() {
        let (answers, lookup) = oneshot::channel::<DnsLookupResult>();
        let mut first = Box::pin(coalesced_dns_lookup(
            "fully-cancelled-resolution.example".into(),
            443,
            async move { lookup.await.expect("shared DNS sender") },
        ));
        assert!(futures_util::poll!(first.as_mut()).is_pending());
        let mut second = Box::pin(coalesced_dns_lookup(
            "fully-cancelled-resolution.example".into(),
            443,
            async { panic!("a concurrent waiter must reuse the owned lookup") },
        ));
        assert!(futures_util::poll!(second.as_mut()).is_pending());

        drop(first);
        assert!(!answers.is_closed());
        drop(second);
        assert!(answers.is_closed());
    }

    #[tokio::test(start_paused = true)]
    async fn dns_success_deduplicates_answers_without_weakening_validation() {
        let public: SocketAddr = "1.1.1.1:443".parse().unwrap();
        let private: SocketAddr = "10.0.0.1:443".parse().unwrap();
        let addresses = resolve_lookup(async {
            tokio::time::sleep(Duration::from_secs(4)).await;
            Ok(vec![public, private, public].into_iter())
        })
        .await
        .unwrap();
        assert_eq!(addresses, vec![public, private]);
        assert!(validate_addresses(&addresses, OutboundScope::Public, false).is_err());
        assert!(validate_addresses(&addresses, OutboundScope::Private, false).is_err());
    }

    #[tokio::test(start_paused = true)]
    async fn dns_errors_and_empty_answers_are_safely_classified() {
        let error = resolve_lookup(std::future::ready(
            Err::<std::vec::IntoIter<SocketAddr>, _>(std::io::Error::other(
                "https://user:secret@example.test/?token=secret",
            )),
        ))
        .await
        .unwrap_err();
        assert_eq!(preparation_failure_category(&error), "dns_resolution");
        assert!(!error.to_string().contains("secret"));
        let empty = resolve_lookup(std::future::ready(Ok(Vec::new().into_iter())))
            .await
            .unwrap_err();
        assert_eq!(preparation_failure_category(&empty), "dns_resolution");
    }

    #[tokio::test(start_paused = true)]
    async fn resolver_timeout_errors_do_not_expose_resolver_details() {
        let error = resolve_lookup(std::future::ready(
            Err::<std::vec::IntoIter<SocketAddr>, _>(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "https://user:secret@example.test/?token=secret",
            )),
        ))
        .await
        .unwrap_err();
        assert_eq!(preparation_failure_category(&error), "dns_resolution");
        assert!(!error.to_string().contains("secret"));
    }

    #[tokio::test(start_paused = true)]
    async fn delayed_dns_answers_still_reject_forbidden_addresses() {
        for forbidden in [
            "127.0.0.1:443",
            "169.254.169.254:443",
            "100.100.100.200:443",
            "[::ffff:169.254.169.254]:443",
            "[64:ff9b::a9fe:a9fe]:443",
        ] {
            let address: SocketAddr = forbidden.parse().unwrap();
            let addresses = resolve_lookup(async {
                tokio::time::sleep(Duration::from_secs(4)).await;
                Ok(vec![address].into_iter())
            })
            .await
            .unwrap();
            for scope in [OutboundScope::Public, OutboundScope::Private] {
                assert!(validate_addresses(&addresses, scope, false).is_err());
            }
        }
    }

    #[test]
    fn preparation_labels_never_include_free_text() {
        let secret = "https://user:secret@example.test/?token=secret";
        for (error, expected) in [
            (AppError::BadRequest(secret.into()), "destination_rejected"),
            (
                AppError::upstream_with(
                    "upstream_unavailable",
                    crate::error::ErrorFacts::new()
                        .stage("network_preparation_labels_never_include_free_text"),
                ),
                "preparation_failed",
            ),
            (
                AppError::storage("local_storage_failed"),
                "preparation_failed",
            ),
            (
                AppError::internal("network_preparation_labels_never_include_free_text_1"),
                "client_build",
            ),
            (
                AppError::BadRequest(DNS_TIMEOUT_MESSAGE.into()),
                "dns_timeout",
            ),
            (
                AppError::BadRequest(format!("{DNS_TIMEOUT_MESSAGE}: {secret}")),
                "destination_rejected",
            ),
        ] {
            let category = preparation_failure_category(&error);
            assert_eq!(category, expected);
            assert!(!category.contains("secret"));
        }
    }

    #[test]
    fn upstream_api_url_accepts_origin_and_versioned_api_bases() {
        assert_eq!(
            upstream_api_url("https://provider.example", "/v1/images/generations"),
            "https://provider.example/v1/images/generations"
        );
        assert_eq!(
            upstream_api_url("https://provider.example/v1/", "/v1/images/generations"),
            "https://provider.example/v1/images/generations"
        );
        assert_eq!(
            upstream_api_url(
                "https://provider.example/openai/v1",
                "/v1/images/generations"
            ),
            "https://provider.example/openai/v1/images/generations"
        );
    }

    #[test]
    fn private_reserved_and_embedded_addresses_are_not_public() {
        for value in [
            "127.0.0.1",
            "10.0.0.1",
            "100.64.0.1",
            "169.254.169.254",
            "192.0.0.1",
            "192.88.99.1",
            "198.18.0.1",
            "::1",
            "100::1",
            "fc00::1",
            "fe80::1",
            "2001:db8::1",
            "2001:2::1",
            "2001:10::1",
            "3fff::1",
            "::a9fe:a9fe",
            "::ffff:169.254.169.254",
            "64:ff9b::a9fe:a9fe",
            "64:ff9b:1::a9fe:a9fe",
            "2002:7f00:0001::",
        ] {
            assert!(!is_public_ip(value.parse().unwrap()), "{value}");
        }
        assert!(is_public_ip("1.1.1.1".parse().unwrap()));
        assert!(is_public_ip("2606:4700:4700::1111".parse().unwrap()));
        assert!(is_public_ip("64:ff9b::101:101".parse().unwrap()));
        assert!(is_public_ip("2002:0101:0101::".parse().unwrap()));
    }

    #[tokio::test]
    async fn public_http_is_rejected_but_explicit_test_loopback_is_bounded() {
        let shared = crate::build_http_client().unwrap();
        assert!(
            client_for_url(
                &shared,
                "http://127.0.0.1:1234",
                OutboundScope::Public,
                false
            )
            .await
            .is_err()
        );
        assert!(
            client_for_url(
                &shared,
                "http://127.0.0.1:1234",
                OutboundScope::Public,
                true
            )
            .await
            .is_ok()
        );
        assert!(
            client_for_url(&shared, "http://10.0.0.1:1234", OutboundScope::Public, true)
                .await
                .is_err()
        );
        assert!(
            client_for_url(
                &shared,
                "http://1.1.1.1/provider",
                OutboundScope::Private,
                false,
            )
            .await
            .is_err()
        );
    }

    #[tokio::test]
    async fn no_retry_config_client_does_not_replay_an_accepted_post() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let attempts = Arc::new(AtomicUsize::new(0));
        let attempts_for_server = attempts.clone();
        let (shutdown_tx, shutdown_rx) = oneshot::channel();
        let server = tokio::spawn(async move {
            tokio::pin!(shutdown_rx);
            loop {
                tokio::select! {
                    biased;
                    _ = &mut shutdown_rx => break,
                    accepted = listener.accept() => {
                        let (mut stream, _) = accepted.unwrap();
                        attempts_for_server.fetch_add(1, Ordering::SeqCst);
                        let mut request = [0_u8; 4096];
                        let _ = stream.read(&mut request).await;
                        drop(stream);
                    }
                }
            }
        });
        let shared = crate::build_http_client().unwrap();
        let endpoint = format!("http://{address}");
        let config = serde_json::json!({
            "base_url": endpoint,
            "network_scope": "public"
        });
        let client = client_for_config_url_no_retry(
            &shared,
            config["base_url"].as_str().unwrap(),
            &config,
            None,
            true,
        )
        .await
        .unwrap();
        let result = client
            .post(format!("http://{address}/v1/chat/completions"))
            .body("{}")
            .send()
            .await;
        assert!(result.is_err());
        assert_eq!(attempts.load(Ordering::SeqCst), 1);
        let _ = shutdown_tx.send(());
        server.await.unwrap();
    }

    #[tokio::test]
    async fn private_scope_allows_exact_safe_lan_endpoint_but_not_metadata() {
        let shared = crate::build_http_client().unwrap();
        assert!(
            client_for_url(
                &shared,
                "http://10.0.0.1:8188/provider",
                OutboundScope::Private,
                false,
            )
            .await
            .is_ok()
        );
        assert!(
            client_for_url(
                &shared,
                "https://100.64.0.16/provider",
                OutboundScope::Private,
                false,
            )
            .await
            .is_ok()
        );
        for endpoint in [
            "https://169.254.169.254/latest/meta-data",
            "https://100.100.100.200/localapi",
            "https://127.0.0.1/provider",
            "https://[::1]/provider",
            "https://[::ffff:169.254.169.254]/provider",
            "https://[64:ff9b::a9fe:a9fe]/provider",
            "https://[2002:7f00:1::]/provider",
        ] {
            assert!(
                client_for_url(&shared, endpoint, OutboundScope::Private, false)
                    .await
                    .is_err(),
                "private scope accepted {endpoint}"
            );
        }
    }

    #[tokio::test]
    async fn explicit_proxy_validates_target_and_proxy_scopes_independently() {
        let shared = crate::build_http_client().unwrap();
        let config = serde_json::json!({
            "base_url": "https://1.1.1.1/v1",
            "network_scope": "public"
        });
        assert!(
            client_for_config_url(
                &shared,
                "https://1.1.1.1/v1/models",
                &config,
                Some(("socks5://10.20.30.40:1080", OutboundScope::Private)),
                false,
            )
            .await
            .is_ok()
        );
        assert!(
            client_for_config_url(
                &shared,
                "https://1.1.1.1/v1/models",
                &config,
                Some(("socks5h://10.20.30.40:1080", OutboundScope::Private)),
                false,
            )
            .await
            .is_ok()
        );
        assert!(
            client_for_config_url(
                &shared,
                "https://1.1.1.1/v1/models",
                &config,
                Some((
                    "socks5h://proxy.service.cluster.local:1080",
                    OutboundScope::Private,
                )),
                false,
            )
            .await
            .is_err(),
            "a remote-DNS SOCKS proxy endpoint must be an IP literal"
        );
        assert!(
            client_for_config_url(
                &shared,
                "https://1.1.1.1/v1/models",
                &config,
                Some(("socks5h://8.8.8.8:1080", OutboundScope::Private)),
                false,
            )
            .await
            .is_err(),
            "a remote-DNS SOCKS proxy endpoint must be private"
        );
        assert!(
            client_for_config_url(
                &shared,
                "https://1.1.1.1/v1/models",
                &config,
                Some(("socks5://8.8.8.8:1080", OutboundScope::Public)),
                false,
            )
            .await
            .is_err(),
            "a cleartext public SOCKS proxy must fail closed"
        );
        assert!(
            client_for_config_url(
                &shared,
                "https://169.254.169.254/latest/meta-data",
                &config,
                Some(("socks5h://10.20.30.40:1080", OutboundScope::Private)),
                false,
            )
            .await
            .is_err(),
            "an approved proxy must not bypass final-target SSRF checks"
        );
    }

    #[tokio::test]
    async fn codex_transport_accepts_direct_or_private_remote_dns_proxy() {
        let config = serde_json::json!({
            "base_url": "https://chatgpt.com/backend-api/codex",
            "network_scope": "public"
        });
        assert!(
            validate_codex_transport(
                "https://chatgpt.com/backend-api/codex",
                &config,
                None,
                false,
            )
            .await
            .is_ok()
        );
        assert!(
            validate_codex_transport(
                "https://chatgpt.com/backend-api/codex",
                &config,
                Some(("socks5://10.20.30.40:1080", OutboundScope::Private)),
                false,
            )
            .await
            .is_err()
        );
        assert!(
            validate_codex_transport(
                "https://chatgpt.com/backend-api/codex",
                &config,
                Some(("socks5h://10.20.30.40:1080", OutboundScope::Private)),
                false,
            )
            .await
            .is_ok()
        );
        assert!(
            validate_codex_transport(
                "https://chatgpt.com/backend-api/codex",
                &config,
                Some(("socks5h://8.8.8.8:1080", OutboundScope::Private)),
                false,
            )
            .await
            .is_err()
        );
        assert!(
            validate_codex_transport(
                "https://example.com/backend-api/codex",
                &config,
                Some(("socks5h://10.20.30.40:1080", OutboundScope::Private)),
                false,
            )
            .await
            .is_err(),
            "a valid proxy must not make a configurable Codex target routable"
        );
    }

    #[tokio::test]
    async fn codex_oauth_transport_accepts_direct_or_fixed_remote_dns_proxy() {
        let shared = crate::build_http_client().unwrap();
        let endpoint = "https://auth.openai.com/api/accounts/deviceauth/usercode";
        assert!(
            client_for_codex_oauth_url(&shared, endpoint, None, false)
                .await
                .is_ok()
        );
        for proxy in [
            Some(("socks5://10.20.30.40:1080", OutboundScope::Private)),
            Some(("socks5h://10.20.30.40:1080", OutboundScope::Public)),
            Some(("socks5h://proxy.example.test:1080", OutboundScope::Private)),
            Some(("socks5h://8.8.8.8:1080", OutboundScope::Private)),
        ] {
            assert!(
                client_for_codex_oauth_url(&shared, endpoint, proxy, false)
                    .await
                    .is_err()
            );
        }
        assert!(
            client_for_codex_oauth_url(
                &shared,
                endpoint,
                Some(("socks5h://10.20.30.40:1080", OutboundScope::Private)),
                false,
            )
            .await
            .is_ok()
        );
        assert!(
            client_for_codex_oauth_url(
                &shared,
                "https://auth.openai.com/unapproved",
                Some(("socks5h://10.20.30.40:1080", OutboundScope::Private)),
                false,
            )
            .await
            .is_err()
        );
    }

    #[test]
    fn private_scope_requires_uniform_safe_private_answers() {
        let private = [
            "10.0.0.1:443".parse().unwrap(),
            "192.168.1.10:443".parse().unwrap(),
        ];
        assert!(validate_addresses(&private, OutboundScope::Private, false).is_ok());
        assert!(matches!(
            validate_addresses(&private, OutboundScope::Public, false),
            Err(AppError::BadRequest(detail)) if detail == crate::error::PRIVATE_SCOPE_REQUIRED
        ));

        let tailnet = ["100.64.0.16:443".parse().unwrap()];
        assert!(validate_addresses(&tailnet, OutboundScope::Private, false).is_ok());
        assert!(validate_addresses(&tailnet, OutboundScope::Public, false).is_err());
        let tailnet_metadata = ["100.100.100.200:443".parse().unwrap()];
        assert!(validate_addresses(&tailnet_metadata, OutboundScope::Private, false).is_err());

        let addresses = [
            "1.1.1.1:443".parse().unwrap(),
            "10.0.0.1:443".parse().unwrap(),
        ];
        assert!(validate_addresses(&addresses, OutboundScope::Private, false).is_err());
        assert!(validate_addresses(&addresses[..1], OutboundScope::Public, false).is_ok());
        assert!(validate_addresses(&[], OutboundScope::Public, false).is_err());
        assert!(
            validate_transport_security("http", &addresses[..1], OutboundScope::Private, false,)
                .is_err(),
            "private-config public DNS answers must not permit cleartext"
        );
        assert!(
            validate_transport_security("http", &private, OutboundScope::Private, false).is_ok(),
            "explicit private ComfyUI endpoints may use cleartext on the private network"
        );
    }

    #[tokio::test]
    async fn installer_proxy_public_private_and_forbidden_endpoint_contract() {
        for value in [
            "http://8.8.8.8:3128",
            "https://1.1.1.1:443",
            "socks5://8.8.4.4:1080",
            "socks5h://10.20.30.40:1080",
        ] {
            let (_, addresses) = validate_installer_proxy_endpoint(value, false)
                .await
                .unwrap();
            assert_eq!(addresses.len(), 1);
            validate_frozen_installer_proxy(value).unwrap();
        }
        for value in [
            "http://127.0.0.1:3128",
            "http://169.254.169.254:3128",
            "http://100.100.100.200:3128",
            "http://[::1]:3128",
            "http://[fe80::1]:3128",
            "http://user:secret@8.8.8.8:3128",
            "http://8.8.8.8:3128/path",
            "http://8.8.8.8:3128?x=y",
            "http://8.8.8.8:3128#fragment",
            "file:///tmp/proxy",
            "http://localhost:3128",
            "http://8.8.8.8:0",
        ] {
            assert!(
                validate_installer_proxy_endpoint(value, false)
                    .await
                    .is_err(),
                "accepted {value}"
            );
            assert!(validate_frozen_installer_proxy(value).is_err());
        }
        assert!(validate_frozen_installer_proxy("https://proxy.example.org:443").is_err());
        assert!(
            validate_installer_proxy_endpoint("socks5h://8.8.8.8:1080", true)
                .await
                .is_err()
        );
        assert!(
            validate_installer_proxy_endpoint("http://10.20.30.40:3128", true)
                .await
                .is_err()
        );
        assert!(
            validate_installer_proxy_endpoint("socks5h://10.20.30.40:1080", true)
                .await
                .is_ok()
        );
    }

    #[test]
    fn private_scope_never_allows_metadata_or_transition_bypasses() {
        for value in [
            "127.0.0.1",
            "169.254.169.254",
            "::1",
            "fe80::1",
            "::ffff:169.254.169.254",
            "64:ff9b::a9fe:a9fe",
            "2002:7f00:1::",
        ] {
            let addresses = [SocketAddr::new(value.parse().unwrap(), 443)];
            assert!(
                validate_addresses(&addresses, OutboundScope::Private, false).is_err(),
                "private scope accepted {value}"
            );
        }
    }
}
