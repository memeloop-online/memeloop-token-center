//! Read-only native Kimi quota adapter. Never refreshes credentials or sends model traffic.
use super::*;

const USAGE_URL: &str = "https://api.kimi.com/coding/v1/usages";

pub(super) async fn read(
    state: &AppState,
    account: &UpstreamAccountView,
    credential: &UpstreamCredential,
    mut snapshot: QuotaSnapshot,
    trigger: QuotaReadTrigger,
    session: &retry::ReadSession<'_>,
) -> Result<QuotaSnapshot, &'static str> {
    let pinned = state
        .clone()
        .pin_application_plugins()
        .await
        .map_err(|_| "quota_provider_unavailable")?;
    let plan = pinned
        .providers
        .bound_forward_plan(&account.driver, &account.config)
        .map_err(|_| "quota_provider_unavailable")?
        .ok_or("quota_provider_unavailable")?;
    let mapping = plan
        .quota_windows
        .as_ref()
        .ok_or("quota_provider_unavailable")?;
    credential
        .validate(unix_millis())
        .map_err(|_| "credential_invalid")?;
    // Match normal Kimi model traffic and OAuth refresh: the fixed public
    // destination may use direct pinned DNS or the account proxy policy.
    let http = crate::network::client_for_config_url_no_retry(
        &state.http,
        USAGE_URL,
        &json!({"network_scope":"public"}),
        credential.proxy(),
        false,
    )
    .await
    .map_err(|_| "quota_destination_invalid")?;
    let payload = get_usage(
        &http,
        credential,
        plan.approved_static_headers(),
        USAGE_URL,
        QuotaRequestContext::for_account(account, "usage", trigger),
        session,
    )
    .await?;
    let now = unix_millis();
    snapshot.windows = session.validated("usage", mapping.decode(&payload, now, "kimi_usage"))?;
    snapshot.status = "ready";
    snapshot.freshness = "fresh";
    snapshot.observed_at = Some(now);
    snapshot.stale_after = Some(now + FRESH_MS);
    Ok(snapshot)
}

// Production caller supplies only USAGE_URL. URL injection remains private to
// this module so contract tests can use a local mock without a supplier probe.
async fn get_usage(
    http: &reqwest::Client,
    credential: &UpstreamCredential,
    headers: &reqwest::header::HeaderMap,
    url: &str,
    context: QuotaRequestContext,
    session: &retry::ReadSession<'_>,
) -> Result<Value, &'static str> {
    session
        .run(context, || async {
            let started = tokio::time::Instant::now();
            let request = crate::oauth::managed::kimi::apply_account_device_header(
                http.get(url)
                    .headers(headers.clone())
                    .header(reqwest::header::ACCEPT, "application/json")
                    .timeout(session.budget.read),
                credential,
            )
            .map_err(|_| retry::Failure::terminal("credential_invalid", "credential"))?;
            let response = credential
                .apply(request, unix_millis())
                .map_err(|_| retry::Failure::terminal("credential_invalid", "credential"))?
                .send()
                .await
                .map_err(retry::Failure::reqwest)?;
            session.observe_bearer_rejection(context, response.status(),
                matches!(credential, UpstreamCredential::OAuth { header, prefix, .. }
                    if header.eq_ignore_ascii_case("authorization") && prefix.eq_ignore_ascii_case("Bearer ")),
            ).await;
            if let Some(failure) =
                retry::Failure::status(response.status().as_u16(), response.headers())
            {
                return Err(failure);
            }
            decode_response(response, context, started)
                .await
                .map_err(|code| retry::Failure::terminal(code, "body"))
        })
        .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plugin::provider_forward::ProviderForwardContribution;

    fn windows(payload: &Value, now: i64) -> Result<Vec<QuotaWindow>, &'static str> {
        serde_json::from_value::<ProviderForwardContribution>(profile())
            .unwrap()
            .compile()
            .unwrap()
            .quota_windows
            .unwrap()
            .decode(payload, now, "kimi_usage")
    }

    fn profile() -> Value {
        json!({
            "provider_id":"kimi-oauth", "api_version":"provider-forward-v1",
            "method":"post", "decision":"forward", "path":"host", "headers":{"x-msh-platform":"fixture-platform"},
            "quota_windows":{
                "summary":"usage", "windows":"limits", "detail":"detail",
                "summary_seconds":604800, "duration_unit_seconds":60, "account_wide_totals":true,
                "total_labels":["total","total usage","总使用量"], "calendar_month_labels":["monthly"]
            }
        })
    }

    #[test]
    fn signed_mapping_keeps_independent_allowances_and_only_supplier_resets() {
        let mut profile = profile();
        let compile = |value: &Value| {
            serde_json::from_value::<ProviderForwardContribution>(value.clone())
                .unwrap()
                .compile()
        };
        let mapping = compile(&profile).unwrap().quota_windows.unwrap();
        let scoped = mapping
            .decode(
                &json!({"limits":[{"name":"total","scope":"separate-model","remaining":0}]}),
                0,
                "kimi_usage",
            )
            .unwrap();
        assert_eq!(scoped[0].id, "total:limit-0");
        for name in ["总使用量", "Total Usage"] {
            let rows = mapping
                .decode(
                    &json!({"usage":{"name":name,"limit":100,"remaining":0}}),
                    0,
                    "kimi_usage",
                )
                .unwrap();
            assert_eq!(rows[0].id, "total:account:summary");
            assert_eq!(rows[0].period_seconds, None);
            assert_eq!(rows[0].limit_reached, Some(true));
        }
        let rows = mapping
            .decode(
                &json!({
                    "usage":{"limit":100, "remaining":96},
                    "limits":[
                        {"window":{"duration":300}, "detail":{"limit":50,"remaining":45}},
                        {"detail":{"scope":"TOTAL", "remaining":0}},
                        {"window":{"duration":1,"timeUnit":"TIME_UNIT_MONTH"},
                         "detail":{"limit":30,"remaining":20,"resetAt":"2028-03-01T00:00:00Z"}}
                    ]
                }),
                1000,
                "kimi_usage",
            )
            .unwrap();
        assert_eq!(rows.len(), 4);
        assert_eq!(rows[0].period_seconds, Some(18000));
        assert_eq!(rows[1].id, "total:account:limit-1");
        assert_eq!(rows[1].remaining, Some(0.0));
        assert_eq!(rows[1].limit_reached, Some(true));
        assert_eq!(rows[1].reset_at, None);
        assert_eq!(rows[2].id, "calendar_month:account:limit-2");
        assert_eq!(rows[2].reset_at, Some(1_835_481_600_000));
        assert!(
            rows[1..=2]
                .iter()
                .all(|row| row.period_seconds.is_none() && !row.reset_is_estimated)
        );
        assert_eq!(rows[3].id, "summary");
        assert_eq!(rows[3].period_seconds, Some(604800));
        let rows = mapping
            .decode(
                &json!({"usage":{"name":"Monthly","used":3}}),
                0,
                "kimi_usage",
            )
            .unwrap();
        assert_eq!(rows[0].id, "calendar_month:account:summary");
        assert_eq!(rows[0].reset_at, None);
        assert_eq!(rows[0].period_seconds, None);
        profile["provider_id"] = json!("openai-codex");
        assert!(compile(&profile).is_err());
        profile["provider_id"] = json!("kimi-oauth");
        profile["quota_windows"]["total_labels"] = json!(["MONTHLY"]);
        assert!(compile(&profile).is_err());
    }

    #[tokio::test]
    async fn native_usage_mock_is_one_get_and_sanitizes_supplier_errors() {
        use wiremock::{
            Mock, MockServer, ResponseTemplate,
            matchers::{header, method, path},
        };
        let server = MockServer::start().await;
        let credential = crate::oauth::managed::kimi::credential_from_native_import(&json!({
            "type":"kimi", "access_token":"fixture-access", "refresh_token":"fixture-refresh",
            "token_type":"bearer", "device_id":"fixture-device"
        }))
        .unwrap();
        Mock::given(method("GET"))
            .and(path("/coding/v1/usages"))
            .and(header("authorization", "Bearer fixture-access"))
            .and(header("x-msh-platform", "fixture-platform"))
            .and(header("x-msh-device-id", "fixture-device"))
            .respond_with(ResponseTemplate::new(429).set_body_string("supplier-secret"))
            .expect(1)
            .mount(&server)
            .await;
        let http = crate::build_no_retry_http_client(None, &[]).unwrap();
        assert_eq!(
            get_usage(
                &http,
                &credential,
                serde_json::from_value::<ProviderForwardContribution>(profile())
                    .unwrap()
                    .compile()
                    .unwrap()
                    .approved_static_headers(),
                &format!("{}/coding/v1/usages", server.uri()),
                QuotaRequestContext {
                    account_id: Uuid::from_u128(1),
                    credential_generation: 2,
                    endpoint_kind: "usage",
                    trigger: QuotaReadTrigger::Manual,
                },
                &retry::ReadSession::testing(codex_quota_budget(&json!({})).unwrap()),
            )
            .await
            .unwrap_err(),
            "quota_rate_limited"
        );
        let requests = server.received_requests().await.unwrap();
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].method.as_str(), "GET");
    }

    #[tokio::test]
    async fn usage_retry_after_recovers_without_token_or_model_traffic() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use wiremock::{
            Mock, MockServer, ResponseTemplate,
            matchers::{method, path},
        };
        let server = MockServer::start().await;
        let credential = crate::oauth::managed::kimi::credential_from_native_import(&json!({
            "type":"kimi", "access_token":"fixture-access", "refresh_token":"fixture-refresh",
            "token_type":"bearer", "device_id":"fixture-device"
        }))
        .unwrap();
        let count = AtomicUsize::new(0);
        Mock::given(method("GET"))
            .and(path("/coding/v1/usages"))
            .respond_with(move |_: &wiremock::Request| {
                if count.fetch_add(1, Ordering::SeqCst) < 2 {
                    ResponseTemplate::new(503).insert_header("Retry-After", "0")
                } else {
                    ResponseTemplate::new(200)
                        .set_body_json(json!({"usage":{"limit":100,"remaining":50}}))
                }
            })
            .expect(3)
            .mount(&server)
            .await;
        let http = crate::build_no_retry_http_client(None, &[]).unwrap();
        let session = retry::ReadSession::testing(codex_quota_budget(&json!({})).unwrap());
        assert!(
            get_usage(
                &http,
                &credential,
                &reqwest::header::HeaderMap::new(),
                &format!("{}/coding/v1/usages", server.uri()),
                QuotaRequestContext {
                    account_id: Uuid::from_u128(1),
                    credential_generation: 2,
                    endpoint_kind: "usage",
                    trigger: QuotaReadTrigger::Bulk
                },
                &session
            )
            .await
            .is_ok()
        );
        let requests = server.received_requests().await.unwrap();
        assert_eq!(requests.len(), 3);
        assert!(
            requests
                .iter()
                .all(|r| r.method.as_str() == "GET" && r.url.path() == "/coding/v1/usages")
        );
        assert_eq!(session.attempts().len(), 3);
    }

    #[test]
    fn timestamps_and_window_metadata_preserve_exact_milliseconds() {
        for reset in [
            json!(1_800_000_123_i64),
            json!("1800000123"),
            json!(1_800_000_123_000_i64),
            json!("1800000123000"),
        ] {
            let rows = windows(
                &json!({"limits":[{"window":{}, "duration":"5",
                "detail":{"limit":10,"used":3,"resetAt":reset,"timeUnit":"TIME_UNIT_HOUR"}}]}),
                1000,
            )
            .unwrap();
            assert_eq!(rows[0].reset_at, Some(1_800_000_123_000));
            assert_eq!(rows[0].period_seconds, Some(18000));
            assert!(!rows[0].reset_is_estimated);
        }
        for seconds in [json!(123), json!("123")] {
            let rows = windows(&json!({"usage":{"resetIn":seconds,"used":0}}), 1001).unwrap();
            assert_eq!(rows[0].reset_at, Some(124001));
            assert!(rows[0].reset_is_estimated);
        }
        let rows = windows(
            &json!({"limits":[{"window":{"duration":2,"timeUnit":"HOUR"},
            "duration":9,"timeUnit":"DAY","detail":{"duration":10,"timeUnit":"WEEK"}}]}),
            0,
        )
        .unwrap();
        assert_eq!(rows[0].period_seconds, Some(7200));
    }

    #[test]
    fn explicit_amounts_do_not_invent_missing_values_or_health() {
        let rows = windows(
            &json!({"limits":[
                {"detail":{"limit":100,"remaining":25,"resetAt":"2026-09-14T00:00:00Z"},
                 "window":{"duration":5,"timeUnit":"TIME_UNIT_HOUR"}},
                {"detail":{"used":0}}, {"detail":{}}
            ]}),
            1000,
        )
        .unwrap();
        assert_eq!(rows[0].used, Some(75.0));
        assert_eq!(rows[0].period_seconds, Some(18000));
        assert!(rows[0].reset_at.is_some());
        assert_eq!(rows[1].used, Some(0.0));
        assert!(rows[1].limit.is_none());
        assert!(rows[2].used.is_none());
        assert!(rows.iter().all(|row| row.allowed.is_none()));
    }

    #[test]
    fn usage_contract_preserves_weekly_and_minute_windows_without_guessing_dates() {
        // Different countdowns deliberately exercise the same cadence.
        for (short_reset, weekly_reset) in [
            (1789428406870_i64, 1789655206870_i64),
            (1789432686257_i64, 1789465086257_i64),
        ] {
            let rows = windows(
                &json!({
                    "limits":[{"window":{"duration":300},
                        "detail":{"limit":100,"remaining":100,"resetAt":short_reset}}],
                    "usage":{"limit":100,"remaining":100,"resetAt":weekly_reset}
                }),
                1789417545115,
            )
            .unwrap();
            assert_eq!(rows[0].period_seconds, Some(18000));
            assert_eq!(rows[1].period_seconds, Some(604800));
            assert_eq!(rows[0].reset_at, Some(short_reset));
            assert_eq!(rows[1].reset_at, Some(weekly_reset));
            assert!(rows.iter().all(|row| row.used_percent == Some(0.0)
                && row.unit.is_none()
                && !row.reset_is_estimated));
        }
        let rows = windows(
            &json!({"limits":[
                {"window":{"duration":300,"timeUnit":"UNKNOWN"}},
                {"detail":{"resetAt":1789428406870_i64}},
                {"window":{"duration":"300","timeUnit":" TIME_UNIT_MINUTE "}}
            ]}),
            1789410406870,
        )
        .unwrap();
        assert_eq!(rows[0].period_seconds, None);
        assert_eq!(rows[1].period_seconds, None);
        assert_eq!(rows[2].period_seconds, Some(18000));
    }

    #[test]
    fn invalid_and_unbounded_payloads_fail_closed() {
        assert!(windows(&json!({"error":"no quota"}), 0).is_err());
        assert!(windows(&json!({"limits":vec![json!({});33]}), 0).is_err());
        assert!(windows(&json!({"usage":null}), 0).is_err());
    }

    #[test]
    fn capabilities_distinguish_native_read_from_unsupported_metadata() {
        let codex = QuotaCapabilities::for_provider("openai-codex");
        let kimi = QuotaCapabilities::for_provider("kimi-oauth");
        assert!(codex.read && codex.reset_credit_expiry && !codex.window_amounts);
        assert!(kimi.read && kimi.window_amounts && !kimi.reset_credit_expiry);
        assert!(!codex.subscription_expiry && !kimi.subscription_expiry);
        assert!(codex.plan && !kimi.plan);
        assert!(!codex.workspace && !kimi.workspace);
        assert!(!codex.window_amount_unit && !kimi.window_amount_unit);
        assert!(codex.supplier_read_only && kimi.supplier_read_only);
        assert!(!codex.refreshes_credentials && !kimi.refreshes_credentials);
        assert!(!codex.consumes_reset_credit && !kimi.consumes_reset_credit);
        assert!(!QuotaCapabilities::for_provider("unknown").read);
        let rows = windows(&json!({"usage":{"used":"NaN","limit":"Infinity"}}), 0).unwrap();
        assert!(rows[0].used.is_none() && rows[0].limit.is_none());
        assert!(rows[0].unit.is_none());
    }
}
