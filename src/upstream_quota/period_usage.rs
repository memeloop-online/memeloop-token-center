//! A verified read provider projects numeric protobuf fields to an isolated
//! period decoder. Raw responses and the optional plan name stay local.
use super::*;
use crate::connect_read::{
    self, Method,
    proto::{Field, WireValue, fields},
};
use crate::plugin::upstream_read::{Evidence, ReadFields, Source, Usage};

pub(super) async fn read(
    state: &AppState,
    account: &UpstreamAccountView,
    credential: &UpstreamCredential,
    mut snapshot: QuotaSnapshot,
    trigger: QuotaReadTrigger,
) -> Result<QuotaSnapshot, &'static str> {
    let (package, rpc) = state
        .providers
        .connect_reader(&account.driver, &account.config)
        .map_err(|_| "quota_plugin_unavailable")?;
    // The existing quota cache supplies the overall eight-second deadline.
    // Optional plan metadata must not hold a successful quota read until that
    // deadline; failure leaves its name/reset fallback unknown.
    let (usage, plan_info) = tokio::join!(
        connect_read::quota_usage(state, credential, account, trigger),
        tokio::time::timeout(
            Duration::from_secs(3),
            connect_read::unary(state, credential, account, Method::PlanInfo)
        ),
    );
    let usage = usage.map_err(error_code)?;
    let metadata = plan_info
        .ok()
        .and_then(Result::ok)
        .and_then(|bytes| project_metadata(&bytes, &rpc.fields).ok())
        .unwrap_or_default();
    snapshot.windows = decode_windows(
        &state.plugins,
        package,
        &account.driver,
        &rpc.fields,
        &usage,
        metadata.reset_at,
    )
    .await?;
    snapshot.plan_type = metadata.name;
    let now = unix_millis();
    snapshot.status = "ready";
    snapshot.freshness = "fresh";
    snapshot.observed_at = Some(now);
    snapshot.stale_after = Some(now + FRESH_MS);
    Ok(snapshot)
}

async fn decode_windows(
    plugins: &crate::plugin::PluginRuntime,
    package: &str,
    driver: &str,
    mapping: &ReadFields,
    usage: &[u8],
    fallback_reset: Option<i64>,
) -> Result<Vec<QuotaWindow>, &'static str> {
    let evidence = project_usage(usage, fallback_reset, mapping)?;
    let plugins = plugins.clone();
    let package = package.to_owned();
    let driver = driver.to_owned();
    tokio::task::spawn_blocking(move || {
        let decoded = plugins.decode_period_usage(&package, &driver, &evidence)?;
        render(&evidence, decoded)
    })
    .await
    .map_err(|_| "quota_plugin_unavailable")?
}

fn error_code(error: &str) -> &'static str {
    match error {
        "credential_invalid" => "credential_invalid",
        "authentication_failed" => "quota_not_authorized",
        "rate_limited" => "quota_rate_limited",
        "connection_failed" => "quota_transport_failed",
        "destination_invalid" | "redirect_rejected" => "quota_destination_invalid",
        "response_too_large" => "quota_response_too_large",
        "invalid_response" => "quota_invalid_payload",
        _ => "quota_upstream_error",
    }
}

fn decode(bytes: &[u8]) -> Result<Vec<Field<'_>>, &'static str> {
    fields(bytes).map_err(error_code)
}

// Presence is preserved. Even non-optional proto3 scalars absent from the wire
// stay unknown here, rather than converting an absent supplier value into zero.
fn field<'a>(fields: &[Field<'a>], number: u32) -> Result<Option<WireValue<'a>>, &'static str> {
    let mut matching = fields.iter().filter(|field| field.number == number);
    let first = matching.next().map(|field| field.value);
    if matching.next().is_some() {
        return Err("quota_invalid_payload");
    }
    Ok(first)
}

fn message<'a>(fields: &[Field<'a>], number: u32) -> Result<Option<&'a [u8]>, &'static str> {
    match field(fields, number)? {
        None => Ok(None),
        Some(WireValue::Bytes(bytes)) => Ok(Some(bytes)),
        _ => Err("quota_invalid_payload"),
    }
}

fn integer(fields: &[Field<'_>], number: u32) -> Result<Option<u64>, &'static str> {
    match field(fields, number)? {
        None => Ok(None),
        Some(WireValue::Varint(value)) => Ok(Some(value)),
        _ => Err("quota_invalid_payload"),
    }
}

fn instant(fields: &[Field<'_>], number: u32) -> Result<Option<i64>, &'static str> {
    Ok(integer(fields, number)?
        .and_then(|value| i64::try_from(value).ok())
        .filter(|value| *value > 0))
}

fn percent(fields: &[Field<'_>], number: u32) -> Result<Option<f64>, &'static str> {
    match field(fields, number)? {
        None => Ok(None),
        Some(WireValue::Fixed64(bits)) => {
            let value = f64::from_bits(bits);
            Ok((value.is_finite() && value >= 0.0).then_some(value))
        }
        _ => Err("quota_invalid_payload"),
    }
}

#[derive(Default)]
struct Metadata {
    name: Option<String>,
    reset_at: Option<i64>,
}

fn project_metadata(bytes: &[u8], mapping: &ReadFields) -> Result<Metadata, &'static str> {
    let outer = decode(bytes)?;
    let Some(inner) = message(&outer, mapping.plan)? else {
        return Ok(Metadata::default());
    };
    let inner = decode(inner)?;
    let name = message(&inner, mapping.plan_name)?
        .and_then(|bytes| std::str::from_utf8(bytes).ok())
        .filter(|name| {
            !name.trim().is_empty() && name.len() <= 160 && !name.chars().any(char::is_control)
        })
        .map(str::to_owned);
    Ok(Metadata {
        name,
        reset_at: instant(&inner, mapping.plan_end)?,
    })
}

fn row(id: &str, label: &str, reset_at: Option<i64>, used_percent: Option<f64>) -> QuotaWindow {
    QuotaWindow {
        id: id.into(),
        label: label.into(),
        used_percent,
        used: None,
        remaining: None,
        limit: None,
        unit: None,
        reset_at,
        period_seconds: None,
        source: "component_period_usage",
        reset_is_estimated: false,
        allowed: None,
        limit_reached: None,
    }
}

fn project_usage(
    bytes: &[u8],
    fallback_reset: Option<i64>,
    mapping: &ReadFields,
) -> Result<Evidence, &'static str> {
    let outer = decode(bytes)?;
    let Some(plan) = message(&outer, mapping.usage)? else {
        return Err("quota_usage_unavailable");
    };
    let plan = decode(plan)?;
    let mut amounts = Vec::new();
    let mut percentages = Vec::new();
    for &key in &mapping.amounts {
        if let Some(value) = integer(&plan, key)? {
            amounts.push((key, value));
        }
    }
    for &key in &mapping.percentages {
        if let Some(value) = percent(&plan, key)? {
            percentages.push((key, value));
        }
    }
    Ok(Evidence {
        period_end: instant(&outer, mapping.period_end)?.map(|value| value as u64),
        plan_end: fallback_reset.map(|value| value as u64),
        amounts,
        percentages,
    })
}

fn render(fields: &Evidence, usage: Usage) -> Result<Vec<QuotaWindow>, &'static str> {
    const INVALID: &str = "quota_invalid_payload";
    if usage.windows.is_empty()
        || usage.reset_at.is_some_and(|reset| {
            reset <= 0 || ![fields.period_end, fields.plan_end].contains(&Some(reset as u64))
        })
    {
        return Err(INVALID);
    }
    let amount = |key| {
        fields
            .amounts
            .iter()
            .find(|(id, _)| *id == key)
            .map(|(_, value)| *value)
            .ok_or(INVALID)
    };
    let mut result = Vec::new();
    let mut ids = std::collections::HashSet::new();
    for window in &usage.windows {
        if window.id.is_empty()
            || !window
                .id
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'_' | b'-'))
            || !ids.insert(&window.id)
            || window.label.trim().is_empty()
            || window.label.chars().any(char::is_control)
        {
            return Err(INVALID);
        }
        let used = match window.basis {
            Source::Unknown => None,
            Source::Reported(key) => Some(
                fields
                    .percentages
                    .iter()
                    .find(|(id, _)| *id == key)
                    .ok_or(INVALID)?
                    .1,
            ),
            Source::Ratio((numerator, denominator)) => {
                let limit = amount(denominator)?;
                if limit == 0 || numerator == denominator {
                    return Err(INVALID);
                }
                Some(amount(numerator)? as f64 / limit as f64 * 100.0)
            }
        };
        result.push(row(&window.id, &window.label, usage.reset_at, used));
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plugin::upstream_read::Window;

    fn sample() -> ReadFields {
        ReadFields {
            models: 1,
            model_id: 1,
            plan: 1,
            plan_name: 1,
            plan_end: 4,
            period_end: 2,
            usage: 3,
            amounts: vec![2, 5],
            percentages: vec![14, 12, 13],
        }
    }

    fn metadata(bytes: &[u8]) -> Result<Metadata, &'static str> {
        project_metadata(bytes, &sample())
    }

    fn project(bytes: &[u8], reset: Option<i64>) -> Result<Evidence, &'static str> {
        project_usage(bytes, reset, &sample())
    }

    fn window(basis: Source) -> Window {
        Window {
            id: "sample".into(),
            label: "Sample".into(),
            basis,
        }
    }

    fn sample_usage(fields: &Evidence) -> Usage {
        let mut windows = vec![window(Source::Unknown)];
        if let [(2, used), (5, limit)] = fields.amounts.as_slice()
            && i32::try_from(*used).is_ok()
            && *limit > 0
        {
            windows[0].basis = Source::Ratio((2, 5));
        }
        for &(key, _) in &fields.percentages {
            if key == 14 {
                windows[0].basis = Source::Reported(key);
            } else {
                windows.push(Window {
                    id: key.to_string(),
                    ..window(Source::Reported(key))
                });
            }
        }
        Usage {
            reset_at: fields
                .period_end
                .or(fields.plan_end)
                .map(|value| value as i64),
            windows,
        }
    }

    fn windows(
        bytes: &[u8],
        fallback_reset: Option<i64>,
    ) -> Result<Vec<QuotaWindow>, &'static str> {
        let fields = project(bytes, fallback_reset)?;
        render(&fields, sample_usage(&fields))
    }

    // Independently encoded wire fixtures, not generated/vendored client code.
    fn varint(mut value: u64) -> Vec<u8> {
        let mut bytes = Vec::new();
        while value >= 128 {
            bytes.push((value as u8 & 127) | 128);
            value >>= 7;
        }
        bytes.push(value as u8);
        bytes
    }
    fn number(field: u32, value: u64) -> Vec<u8> {
        [varint(u64::from(field) << 3), varint(value)].concat()
    }
    fn bytes(field: u32, value: &[u8]) -> Vec<u8> {
        [
            varint((u64::from(field) << 3) | 2),
            varint(value.len() as u64),
            value.to_vec(),
        ]
        .concat()
    }
    fn double(field: u32, value: f64) -> Vec<u8> {
        [
            varint((u64::from(field) << 3) | 1),
            value.to_le_bytes().to_vec(),
        ]
        .concat()
    }

    #[test]
    fn projected_quota_cannot_add_unknown_windows_or_change_supplier_values() {
        let ratio = project(&bytes(3, &[number(2, 20), number(5, 0)].concat()), None).unwrap();
        let fabricated = Usage {
            windows: vec![window(Source::Ratio((2, 5)))],
            ..sample_usage(&ratio)
        };
        assert!(matches!(
            render(&ratio, fabricated),
            Err("quota_invalid_payload")
        ));
        let plan = [double(14, 0.0), bytes(90, b"discarded")].concat();
        let fields = project(&bytes(3, &plan), None).unwrap();
        for invalid in [
            Usage {
                windows: vec![window(Source::Reported(90))],
                ..sample_usage(&fields)
            },
            Usage {
                windows: vec![],
                ..sample_usage(&fields)
            },
            Usage {
                windows: vec![window(Source::Unknown), window(Source::Reported(14))],
                ..sample_usage(&fields)
            },
            Usage {
                reset_at: Some(1),
                ..sample_usage(&fields)
            },
        ] {
            assert!(matches!(
                render(&fields, invalid),
                Err("quota_invalid_payload")
            ));
        }
    }

    #[tokio::test]
    #[ignore = "requires the external Cursor quota component built by CI"]
    async fn cursor_read_external_component_and_quota_windows() {
        let directory = tempfile::tempdir().unwrap();
        let state = AppState::initialize(crate::config::Config::for_test(format!(
            "sqlite://{}?mode=rwc",
            directory.path().join("period-usage.db").display()
        )))
        .await
        .unwrap();
        let path = std::env::var("MTC_CURSOR_READ_PACKAGE").unwrap();
        let plugins = crate::plugin::PluginRuntime::load(Some(&path), state.db.clone()).unwrap();
        let pin = "mtc-cursor-read";
        let mapping = plugins
            .manifests()
            .remove(0)
            .contributions
            .upstream_read
            .unwrap()
            .connect
            .unwrap()
            .fields;
        let plan = [
            number(1, 999),
            number(2, 15),
            number(5, 60),
            double(12, 0.0),
        ]
        .concat();
        let body = [bytes(3, &plan), bytes(99, b"discarded")].concat();
        let rows = decode_windows(&plugins, pin, "cursor", &mapping, &body, Some(123))
            .await
            .unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].used_percent, Some(25.0));
        assert_eq!(rows[1].used_percent, Some(0.0));
        assert!(rows.iter().all(|row| row.reset_at == Some(123)));
        let rows = decode_windows(&plugins, pin, "cursor", &mapping, &bytes(3, &[]), None)
            .await
            .unwrap();
        assert_eq!(rows.len(), 1);
        assert!(rows[0].used_percent.is_none() && rows[0].reset_at.is_none());
        assert!(matches!(
            decode_windows(&plugins, "missing", "cursor", &mapping, &body, None).await,
            Err("quota_plugin_unavailable")
        ));
    }

    #[test]
    fn explicit_optional_percent_and_exact_reset_take_precedence() {
        let plan = [
            number(1, 999),
            number(2, 50),
            number(5, 200),
            double(14, 60.0),
            double(12, 0.0),
            double(13, 25.0),
        ]
        .concat();
        let current = [
            number(2, 1_800_000_123_456),
            bytes(3, &plan),
            bytes(99, b"ignored"),
        ]
        .concat();
        let rows = windows(&current, Some(1_900_000_000_000)).unwrap();
        assert_eq!(rows.len(), 3);
        assert_eq!(rows[0].used_percent, Some(60.0));
        assert_eq!(rows[1].used_percent, Some(0.0));
        assert_eq!(rows[2].used_percent, Some(25.0));
        assert!(
            rows.iter()
                .all(|row| row.reset_at == Some(1_800_000_123_456)
                    && row.period_seconds.is_none()
                    && !row.reset_is_estimated
                    && row.used.is_none()
                    && row.remaining.is_none()
                    && row.limit.is_none()
                    && row.unit.is_none()
                    && row.allowed.is_none()
                    && row.limit_reached.is_none())
        );
        let fallback = windows(
            &bytes(3, &[number(1, 999), number(2, 50), number(5, 200)].concat()),
            None,
        )
        .unwrap();
        assert_eq!(fallback[0].used_percent, Some(25.0)); // Never total_spend / limit.
    }

    #[test]
    fn missing_zero_invalid_and_enterprise_evidence_remain_distinct() {
        let rows = windows(&bytes(3, &[]), None).unwrap();
        assert_eq!(rows.len(), 1);
        assert!(rows[0].used_percent.is_none() && rows[0].reset_at.is_none());
        for plan in [
            number(5, 200),
            number(2, 50),
            [number(2, 0), number(5, 0)].concat(),
            [number(2, u64::MAX), number(5, 200)].concat(),
            double(14, f64::NAN),
            double(14, f64::INFINITY),
            double(14, -1.0),
        ] {
            assert!(
                windows(&bytes(3, &plan), None).unwrap()[0]
                    .used_percent
                    .is_none()
            );
        }
        let zero = windows(&bytes(3, &[number(2, 0), number(5, 200)].concat()), None).unwrap();
        assert_eq!(zero[0].used_percent, Some(0.0));
        assert!(matches!(windows(&[], None), Err("quota_usage_unavailable")));
        // Spend-limit-only/team responses do not prove personal included quota.
        assert!(matches!(
            windows(&bytes(4, &number(5, 100)), None),
            Err("quota_usage_unavailable")
        ));
    }

    #[test]
    fn optional_plan_info_is_bounded_and_only_supplies_name_and_reset_fallback() {
        let info = bytes(
            1,
            &[
                bytes(1, b"Pro"),
                number(2, 2000),
                number(4, 1_800_000_123_456),
            ]
            .concat(),
        );
        let info = metadata(&info).unwrap();
        assert_eq!(info.name.as_deref(), Some("Pro"));
        let rows = windows(&bytes(3, &double(14, 10.0)), info.reset_at).unwrap();
        assert_eq!(rows[0].reset_at, Some(1_800_000_123_456));
        assert!(rows[0].limit.is_none()); // PlanInfo cents do not prove PlanUsage unit.
        for name in [b"bad\nname".to_vec(), vec![b'x'; 161], vec![255]] {
            assert!(
                metadata(&bytes(1, &bytes(1, &name)))
                    .unwrap()
                    .name
                    .is_none()
            );
        }
        for timestamp in [0, u64::MAX] {
            assert!(
                metadata(&bytes(1, &number(4, timestamp)))
                    .unwrap()
                    .reset_at
                    .is_none()
            );
        }
    }

    #[test]
    fn malformed_wire_and_error_codes_fail_closed_without_echoing_supplier_data() {
        for payload in [
            vec![0],
            number(3, 1),
            bytes(3, &number(14, 1)),
            [bytes(3, &[]), bytes(3, &[])].concat(),
            bytes(3, &[double(14, 1.0), double(14, 2.0)].concat()),
        ] {
            assert!(matches!(
                windows(&payload, None),
                Err("quota_invalid_payload")
            ));
        }
        assert_eq!(error_code("authentication_failed"), "quota_not_authorized");
        assert_eq!(error_code("rate_limited"), "quota_rate_limited");
        assert_eq!(error_code("response_too_large"), "quota_response_too_large");
        assert_eq!(error_code("supplier-secret"), "quota_upstream_error");
    }

    #[test]
    fn cursor_capabilities_do_not_claim_reset_money_units_or_subscription_expiry() {
        let capabilities = QuotaCapabilities::for_reader("cursor", true);
        assert!(capabilities.read && capabilities.plan && capabilities.window_percent);
        assert!(capabilities.supplier_read_only && !capabilities.refreshes_credentials);
        assert!(!capabilities.window_amounts && !capabilities.window_amount_unit);
        assert!(
            !capabilities.reset_credit_expiry
                && !capabilities.subscription_expiry
                && !capabilities.consumes_reset_credit
        );
        let account: UpstreamAccountView = serde_json::from_value(json!({
            "id":Uuid::from_u128(1),"tenant_id":Uuid::from_u128(2),"name":"fixture",
            "driver":"cursor","auth_kind":"oauth","connection_method":"native_oauth",
            "credential_generation":1,"status":"active","config":{},"can_refresh":false,
            "can_rotate":false,"can_reauthorize":false,"route_count":0,"created_at":0,"updated_at":10
        })).unwrap();
        let snapshot = QuotaSnapshot::empty(&account, "fixture", None);
        assert!(
            !snapshot.reset_capability.implementation_available
                && !snapshot.reset_capability.prepare_available
        );
        assert_eq!(
            snapshot.reset_capability.reason,
            "quota_reset_not_supported"
        );
        assert!(snapshot.credits.balance.is_none() && snapshot.subscription_active_until.is_none());
    }
}
