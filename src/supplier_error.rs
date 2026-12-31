use serde::{Deserialize, Serialize};

mod reason;
pub(crate) use reason::SafeReason;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct SupplierError {
    pub code: String,
    pub message: String,
    #[serde(default)]
    pub category: String,
    #[serde(default)]
    pub retryable: bool,
    #[serde(default)]
    pub action: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider_code: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider_message: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider_details: Option<serde_json::Value>,
}

#[derive(Deserialize)]
struct InlineEnvelope {
    error: InlineError,
}

#[derive(Deserialize)]
struct InlineError {
    #[serde(rename = "type")]
    error_type: String,
    code: String,
    message: String,
    #[serde(default)]
    mtc_safe_reason: Option<String>,
    #[serde(default)]
    mtc_provider_code: Option<String>,
    #[serde(default)]
    mtc_provider_message: Option<String>,
    #[serde(default)]
    mtc_provider_details: Option<serde_json::Value>,
}

impl SafeReason {
    pub(crate) fn from_supplier(code: Option<&str>, message: Option<&str>) -> Option<Self> {
        let code_reason = code.and_then(Self::from_code);
        let message_reason = message.and_then(|message| match message {
            "当前账号没有可用套餐" | "No active plan" | "No available plan" => {
                Some(Self::NoActivePlan)
            }
            "Quota exhausted"
            | "Quota exhausted for this account"
            | "Insufficient quota"
            | "用户额度不足" => Some(Self::InsufficientQuota),
            "Invalid API key" | "Invalid authentication credentials" => {
                Some(Self::AuthenticationInvalid)
            }
            "API key expired" | "Authentication token expired" => Some(Self::AuthenticationExpired),
            "Rate limit exceeded" | "Too many requests" => Some(Self::RateLimited),
            "Model unavailable" | "Unsupported model" | "Model not found" => {
                Some(Self::ModelUnavailable)
            }
            _ => None,
        });
        match (code_reason, message_reason) {
            (Some(code), Some(message)) if code != message => None,
            (Some(reason), _) | (_, Some(reason)) => Some(reason),
            _ => None,
        }
    }

    fn supplier_error(self) -> SupplierError {
        SupplierError {
            code: self.code().to_owned(),
            message: self.message().to_owned(),
            category: self.category().to_owned(),
            retryable: self.retryable(),
            action: self.action().to_owned(),
            provider_code: None,
            provider_message: None,
            provider_details: None,
        }
    }
}

/// The stream terminal records this existing safe reason without changing its
/// archive locator. New HTTP rejections use a separate fixed-vocabulary object;
/// this parser also validates the legacy fields during migration.
pub(crate) fn supplier_error_from_record(
    inline: Option<&str>,
    status_code: Option<i64>,
    error_code: Option<&str>,
) -> Option<SupplierError> {
    supplier_error_from_inline_json(inline).or_else(|| {
        status_code
            .filter(|status| *status >= 400)
            .and_then(|_| error_code.and_then(SafeReason::from_code))
            .map(SafeReason::supplier_error)
    })
}

pub fn supplier_error_from_inline_json(value: Option<&str>) -> Option<SupplierError> {
    let value = value?;
    let raw = value.strip_prefix("inline-json:")?;
    let envelope: InlineEnvelope = serde_json::from_str(raw).ok()?;
    let error = envelope.error;
    if error.error_type != "upstream_error" {
        return None;
    }
    let reason = error
        .mtc_safe_reason
        .as_deref()
        .and_then(SafeReason::from_marker);
    let mut supplier = reason
        .map(SafeReason::supplier_error)
        .unwrap_or_else(|| SupplierError {
            code: error.code,
            message: error.message,
            category: "upstream".to_owned(),
            retryable: false,
            action: "inspect_upstream_error".to_owned(),
            provider_code: None,
            provider_message: None,
            provider_details: None,
        });
    supplier.provider_code = error.mtc_provider_code;
    supplier.provider_message = error.mtc_provider_message;
    supplier.provider_details = error.mtc_provider_details;
    Some(supplier)
}

/// Classification supplements provider details; an unfamiliar code is still an
/// observable upstream error, even when we have no recovery advice for it.
pub(crate) fn exact_overload_code(value: &serde_json::Value) -> bool {
    fn error(value: &serde_json::Value) -> Option<&serde_json::Value> {
        value
            .pointer("/response/error")
            .filter(|error| !error.is_null())
            .or_else(|| value.get("error"))
    }
    let Some(projected_error) = error(value) else {
        return false;
    };
    let exact = |error: &serde_json::Value| {
        error.get("code").and_then(serde_json::Value::as_str) == Some("server_is_overloaded")
    };
    // The Responses sanitizer projects aliases and message classifications to
    // canonical codes. Its preserved provider envelope, when present, must
    // independently carry the exact code: the projected code is not evidence.
    exact(projected_error)
        && projected_error
            .get("mtc_provider_details")
            .is_none_or(|original| {
                error(original).is_some_and(exact)
                    && reason_from_value(original) == Some(SafeReason::ServerOverloaded)
            })
        && reason_from_value(value) == Some(SafeReason::ServerOverloaded)
}

pub(crate) fn reason_from_value(value: &serde_json::Value) -> Option<SafeReason> {
    let error = value
        .pointer("/response/error")
        .filter(|error| !error.is_null())
        .or_else(|| value.get("error"))
        .unwrap_or(value);
    let object = error.as_object()?;
    if object.contains_key("message") && object.contains_key("msg") {
        return None;
    }
    SafeReason::from_supplier(
        object.get("code").and_then(serde_json::Value::as_str),
        object
            .get("message")
            .or_else(|| object.get("msg"))
            .and_then(serde_json::Value::as_str),
    )
}

fn credential_key(key: &str) -> bool {
    let normalized = key.to_ascii_lowercase().replace(['-', '_'], "");
    matches!(
        normalized.as_str(),
        "token"
            | "accesstoken"
            | "refreshtoken"
            | "idtoken"
            | "apikey"
            | "authorization"
            | "proxyauthorization"
            | "password"
            | "secret"
            | "clientsecret"
            | "credential"
            | "credentials"
            | "cookie"
            | "setcookie"
            | "signature"
            | "sig"
    ) || normalized.starts_with("xamz")
        || normalized.starts_with("xgoog")
}

fn collect_inline_authorization(text: &str, secrets: &mut Vec<String>) {
    let lower = text.to_ascii_lowercase();
    for header in ["authorization:", "proxy-authorization:"] {
        for (start, _) in lower.match_indices(header) {
            if start > 0
                && (lower.as_bytes()[start - 1].is_ascii_alphanumeric()
                    || lower.as_bytes()[start - 1] == b'-')
            {
                continue;
            }
            let rest = text[start + header.len()..].trim_start();
            let Some(split) = rest.find(char::is_whitespace) else {
                continue;
            };
            let scheme = &rest[..split];
            if !scheme.eq_ignore_ascii_case("bearer") && !scheme.eq_ignore_ascii_case("basic") {
                continue;
            }
            // RFC token68: punctuation surrounding a quoted diagnostic is
            // not part of the credential. Padding is allowed only at its end.
            let value = rest[split..].trim_start();
            let body_len = value
                .bytes()
                .take_while(|byte| {
                    byte.is_ascii_alphanumeric()
                        || matches!(byte, b'-' | b'.' | b'_' | b'~' | b'+' | b'/')
                })
                .count();
            let padding_len = value[body_len..]
                .bytes()
                .take_while(|byte| *byte == b'=')
                .count();
            let credential = if body_len == 0 {
                ""
            } else {
                &value[..body_len + padding_len]
            };
            if !credential.is_empty() {
                secrets.push(credential.to_owned());
            }
        }
    }
}

// Only explicit key=value assignments contribute secrets; ordinary prose and
// longer identifiers containing a credential word remain untouched.
fn collect_inline_assignments(text: &str, secrets: &mut Vec<String>) {
    let bytes = text.as_bytes();
    let mut at = 0;
    while at < bytes.len() {
        if !bytes[at].is_ascii_alphabetic()
            || (at > 0
                && (bytes[at - 1].is_ascii_alphanumeric() || matches!(bytes[at - 1], b'_' | b'-')))
        {
            at += 1;
            continue;
        }
        let start = at;
        while at < bytes.len()
            && (bytes[at].is_ascii_alphanumeric() || matches!(bytes[at], b'_' | b'-'))
        {
            at += 1;
        }
        let key = &text[start..at];
        while at < bytes.len() && bytes[at].is_ascii_whitespace() {
            at += 1;
        }
        if at == bytes.len() || bytes[at] != b'=' || !credential_key(key) {
            continue;
        }
        at += 1;
        while at < bytes.len() && bytes[at].is_ascii_whitespace() {
            at += 1;
        }
        let quote = bytes
            .get(at)
            .copied()
            .filter(|byte| matches!(byte, b'\'' | b'"'));
        if quote.is_some() {
            at += 1;
        }
        let value_start = at;
        while at < bytes.len() {
            if let Some(quote) = quote {
                if bytes[at] == b'\\' && at + 1 < bytes.len() {
                    // A quoted escape belongs to the value, including an
                    // escaped delimiter; it cannot expose a trailing suffix.
                    at += 2;
                    continue;
                }
                if bytes[at] == quote {
                    break;
                }
            } else if bytes[at].is_ascii_whitespace()
                || matches!(
                    bytes[at],
                    b';' | b',' | b'&' | b'"' | b'\'' | b')' | b']' | b'}'
                )
            {
                break;
            }
            at += 1;
        }
        if at > value_start {
            // Truncated quoted diagnostics still explicitly identify a secret.
            let secret = &text[value_start..at];
            secrets.push(secret.to_owned());
            if let Some(quote) = quote {
                let decoded = secret
                    .replace(
                        &format!("\\{}", char::from(quote)),
                        &char::from(quote).to_string(),
                    )
                    .replace("\\\\", "\\");
                if decoded != secret {
                    secrets.push(decoded);
                }
            }
        }
    }
}

fn collect_credentials(value: &serde_json::Value, secrets: &mut Vec<String>) {
    match value {
        serde_json::Value::Object(fields) => {
            for (key, value) in fields {
                if credential_key(key)
                    && let Some(secret) = value.as_str().filter(|secret| !secret.is_empty())
                {
                    secrets.push(secret.to_owned());
                    if matches!(
                        key.to_ascii_lowercase().replace(['-', '_'], "").as_str(),
                        "authorization" | "proxyauthorization"
                    ) && let Some((scheme, credential)) = secret.split_once(' ')
                        && (scheme.eq_ignore_ascii_case("bearer")
                            || scheme.eq_ignore_ascii_case("basic"))
                        && !credential.trim().is_empty()
                    {
                        secrets.push(credential.trim().to_owned());
                    }
                }
                collect_credentials(value, secrets);
            }
        }
        serde_json::Value::Array(values) => {
            for value in values {
                collect_credentials(value, secrets);
            }
        }
        serde_json::Value::String(text) => {
            collect_inline_authorization(text, secrets);
            collect_inline_assignments(text, secrets);
            if let Ok(parsed) = url::Url::parse(text)
                && matches!(parsed.scheme(), "http" | "https")
            {
                if let Some(password) = parsed.password().filter(|v| !v.is_empty()) {
                    secrets.push(password.to_owned());
                    secrets.push(
                        percent_encoding::percent_decode_str(password)
                            .decode_utf8_lossy()
                            .into_owned(),
                    );
                }
                for (key, value) in parsed.query_pairs() {
                    if credential_key(&key) && !value.is_empty() {
                        secrets.push(value.into_owned());
                    }
                }
            }
        }
        _ => {}
    }
}

/// Remove explicit credentials, retaining provider explanations and extensions.
fn redact_credential_fields(value: &mut serde_json::Value, secrets: &[String]) {
    match value {
        serde_json::Value::Object(fields) => {
            fields.retain(|key, _| !credential_key(key));
            for value in fields.values_mut() {
                redact_credential_fields(value, secrets);
            }
        }
        serde_json::Value::Array(values) => {
            for value in values {
                redact_credential_fields(value, secrets);
            }
        }
        serde_json::Value::String(text) => {
            if let Ok(mut parsed) = url::Url::parse(text)
                && matches!(parsed.scheme(), "http" | "https")
            {
                let pairs: Vec<(String, String)> = parsed
                    .query_pairs()
                    .filter(|(key, _)| !credential_key(key))
                    .map(|(key, value)| (key.into_owned(), value.into_owned()))
                    .collect();
                if pairs.len() != parsed.query_pairs().count()
                    || !parsed.username().is_empty()
                    || parsed.password().is_some()
                {
                    let _ = parsed.set_username("");
                    let _ = parsed.set_password(None);
                    parsed.set_query(None);
                    if !pairs.is_empty() {
                        parsed.query_pairs_mut().extend_pairs(pairs);
                    }
                    *text = parsed.into();
                }
            }
            for secret in secrets {
                // Replace exact credential tokens; boundaries avoid corrupting ordinary words.
                let mut result = String::new();
                let mut cursor = 0;
                for (offset, _) in text.match_indices(secret) {
                    let end = offset + secret.len();
                    let boundary = |c: char| !c.is_alphanumeric() && c != '_';
                    if text[..offset].chars().next_back().is_none_or(boundary)
                        && text[end..].chars().next().is_none_or(boundary)
                    {
                        result.push_str(&text[cursor..offset]);
                        result.push_str("[redacted]");
                        cursor = end;
                    }
                }
                result.push_str(&text[cursor..]);
                *text = result;
            }
        }
        _ => {}
    }
}

/// Preserve the provider's explanation while attaching optional classification.
/// Protocol adapters use these fields instead of maintaining allowlists.
pub(crate) fn upstream_error_value(value: &serde_json::Value) -> serde_json::Value {
    use serde_json::{Value, json};
    let mut redacted = value.clone();
    let mut secrets = Vec::new();
    collect_credentials(value, &mut secrets);
    secrets.sort_by_key(|secret| std::cmp::Reverse(secret.len()));
    secrets.dedup();
    redact_credential_fields(&mut redacted, &secrets);
    let value = &redacted;
    let error = value
        .pointer("/response/error")
        .filter(|error| !error.is_null())
        .or_else(|| value.get("error"))
        .unwrap_or(value);
    let code = error.get("code").and_then(|code| match code {
        Value::String(code) => Some(code.clone()),
        Value::Number(code) => Some(code.to_string()),
        _ => None,
    });
    let message = error
        .get("message")
        .or_else(|| error.get("msg"))
        .and_then(Value::as_str)
        .or_else(|| error.as_str())
        .map(str::to_owned)
        .unwrap_or_else(|| error.to_string());
    let reason = reason_from_value(value);
    let mut projected = json!({
        "type": "upstream_error",
        "code": reason.map(SafeReason::client_code).or(code.as_deref()).unwrap_or("upstream_rejected"),
        "message": message,
        "mtc_provider_message": message,
        "mtc_provider_details": value,
    });
    if let Some(code) = code {
        projected["mtc_provider_code"] = json!(code);
    }
    if let Some(reason) = reason {
        projected["mtc_safe_reason"] = json!(reason.code());
    }
    projected
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn supplier_aliases_classify_without_treating_private_messages_as_reasons() {
        use SafeReason::*;
        let check = |code: &str, message: &str, expected| {
            let envelope = json!({"error":{"code":code,"message":message}});
            assert_eq!(reason_from_value(&envelope), expected, "{code}");
        };
        check(
            "insufficient_quota",
            "Quota exhausted for this account",
            Some(InsufficientQuota),
        );
        check(
            "insufficient_user_quota",
            "用户额度不足, 剩余额度: ＄-0.000160 (request id: quota-fixture)",
            Some(InsufficientQuota),
        );
        check(
            "insufficient_user_quota",
            "用户额度不足",
            Some(InsufficientQuota),
        );
        check(
            "api_key_expired",
            "private credential fragment%2Fcanary",
            Some(AuthenticationExpired),
        );
        for code in ["rate_limit_exceeded", "ModelAccountTpmRateLimitExceeded"] {
            check(code, "private header-canary", Some(RateLimited));
        }
        for message in ["private model-canary", "Unsupported model"] {
            check("unsupported_model", message, Some(ModelUnavailable));
        }
        check("model_not_found", "Model not found", Some(ModelUnavailable));
        check("processing_error", "private model-canary", None);
        check("api_key_expired", "Unsupported model", None);
    }

    #[test]
    fn unknown_code_is_preserved_unless_it_echoes_an_explicit_credential() {
        let ordinary = json!({"error": {"code": "future_code", "message": "ordinary detail"}});
        let projected = upstream_error_value(&ordinary);
        assert_eq!(projected["code"], "future_code");
        assert_eq!(projected["mtc_provider_code"], "future_code");
        assert_eq!(projected["mtc_provider_details"], ordinary);

        let source = json!({"error": {"code": "synthetic-credential",
            "token": "synthetic-credential", "message": "ordinary detail synthetic-credential"}});
        let projected = upstream_error_value(&source);
        assert_eq!(projected["code"], "[redacted]");
        assert_eq!(projected["mtc_provider_code"], "[redacted]");
        assert_eq!(projected["message"], "ordinary detail [redacted]");
        assert_eq!(
            projected["mtc_provider_details"]["error"]["code"],
            "[redacted]"
        );
        assert!(!projected.to_string().contains("synthetic-credential"));
        assert!(
            projected["mtc_provider_details"]["error"]
                .get("token")
                .is_none()
        );
    }

    #[test]
    fn inline_credentials_are_collected_without_a_structured_secret() {
        let raw = json!({"error": {
            "message": "token=inline-canary; ordinary detail",
            "detail": "API-Key = 'quoted canary'; format=json; retry=2",
            "echo": "inline-canary and quoted canary"
        }});
        let projected = upstream_error_value(&raw);
        assert_eq!(projected["message"], "token=[redacted]; ordinary detail");
        let rendered = projected.to_string();
        assert!(!rendered.contains("inline-canary"));
        assert!(!rendered.contains("quoted canary"));
        assert!(rendered.contains("format=json; retry=2"));
        assert_eq!(
            raw["error"]["message"],
            "token=inline-canary; ordinary detail"
        );
    }

    #[test]
    fn quoted_inline_credentials_redact_escaped_and_truncated_echoes() {
        for (message, raw_secret, decoded_secret) in [
            (r#"token="synthetic"#, "synthetic", "synthetic"),
            (
                r#"token="synthetic\"suffix"; ordinary detail"#,
                r#"synthetic\"suffix"#,
                "synthetic\"suffix",
            ),
            (
                r#"token='synthetic\'suffix"#,
                r"synthetic\'suffix",
                "synthetic'suffix",
            ),
        ] {
            let raw = json!({"error": {
                "message": message,
                "echo": format!("{raw_secret} / {decoded_secret} / {raw_secret}")
            }});
            let projected = upstream_error_value(&raw);
            let details = &projected["mtc_provider_details"]["error"];
            for text in [
                projected["message"].as_str().unwrap(),
                details["echo"].as_str().unwrap(),
            ] {
                assert!(!text.contains(raw_secret));
                assert!(!text.contains(decoded_secret));
                assert!(!text.contains("suffix"));
            }
            assert_eq!(raw["error"]["message"], message);
        }
    }

    #[test]
    fn ordinary_words_and_noncredential_assignments_are_preserved() {
        let raw = json!({"error": {"message":
            "token count exceeded; tokenizer=ordinary; mytoken=ordinary; format=json; note='token prose'"}});
        let projected = upstream_error_value(&raw);
        assert_eq!(projected["message"], raw["error"]["message"]);
    }

    #[test]
    fn credential_echoes_include_authorization_payload_and_decoded_password() {
        let raw = json!({"error": {"authorization": "Bearer actual-secret", "url": "https://user:private%2Dpassword@provider.invalid/result", "message": "explanation actual-secret private-password"}});
        let projected = upstream_error_value(&raw);
        assert_eq!(projected["message"], "explanation [redacted] [redacted]");
        assert_eq!(
            projected["mtc_provider_details"]["error"]["url"],
            "https://provider.invalid/result"
        );
        for secret in ["actual-secret", "private-password", "private%2Dpassword"] {
            assert!(!projected.to_string().contains(secret));
        }
    }

    #[test]
    fn credential_filter_handles_url_and_known_secret_echoes() {
        let raw = json!({"error": {
            "message": "provider explanation token=actual-credential; ordinary words stay",
            "token": "actual-credential",
            "extension": "echo actual-credential",
            "url": "https://user:private-password@provider.invalid/result?Refresh%5FToken=encoded-secret&Authorization=query-secret&format=png"
        }});
        let projected = upstream_error_value(&raw);
        assert_eq!(
            projected["message"],
            "provider explanation token=[redacted]; ordinary words stay"
        );
        let rendered = projected.to_string();
        for secret in [
            "actual-credential",
            "private-password",
            "encoded-secret",
            "query-secret",
            "user:",
        ] {
            assert!(!rendered.contains(secret));
        }
        assert_eq!(
            projected["mtc_provider_details"]["error"]["url"],
            "https://provider.invalid/result?format=png"
        );
    }

    #[test]
    fn shared_redaction_preserves_explanation_and_removes_credentials() {
        let value = json!({"error": {"message": "provider explanation", "token": "credential-fixture", "extension": "x".repeat(140_000), "nested": [{"authorization": "Bearer private", "signed_url": "https://provider.invalid/result?token=signed-secret&format=png"}]}});
        let projected = upstream_error_value(&value);
        assert_eq!(projected["message"], "provider explanation");
        assert_eq!(
            projected["mtc_provider_details"]["error"]["extension"],
            "x".repeat(140_000)
        );
        let rendered = projected.to_string();
        for secret in ["credential-fixture", "Bearer private", "signed-secret"] {
            assert!(!rendered.contains(secret));
        }
        assert!(rendered.contains("format=png"));
    }

    #[test]
    fn record_details_above_old_inline_limit_preserve_unknown_fields() {
        let raw = json!({"error":{"code":"provider_future_code","message":"complete", "param":"input", "extension":"x".repeat(140_000)}});
        let projected = upstream_error_value(&raw);
        let stored = format!("inline-json:{}", json!({"error":projected}));
        let supplier = supplier_error_from_inline_json(Some(&stored)).unwrap();
        assert_eq!(supplier.provider_details, Some(raw));
        assert_eq!(
            supplier.provider_code.as_deref(),
            Some("provider_future_code")
        );
    }

    #[test]
    fn known_and_unknown_details_survive_http_stream_and_record_formatting() {
        for (code, message, category) in [
            (
                "misalignment_policy_violation",
                "This request was blocked by our safety systems. Reason: Potentially unintended activity.",
                "policy",
            ),
            (
                "insufficient_user_quota",
                "用户额度不足, 剩余额度: -0.000160 (request id: quota-fixture)",
                "quota",
            ),
            (
                "subscription_required",
                "当前账号没有可用套餐，请完成订购或续费后重试。",
                "quota",
            ),
            (
                "new_provider_code",
                "Unsupported tool schema: tools[3].parameters",
                "upstream",
            ),
        ] {
            for value in [
                json!({"error": {"code":code,"message":message}}),
                json!({"response": {"error": {"code":code,"message":message}}}),
                json!({"code":code,"message":message}),
            ] {
                let error = upstream_error_value(&value);
                assert_eq!(error["message"], message);
                assert_eq!(error["mtc_provider_code"], code);
                let inline = format!("inline-json:{}", json!({"error": error}));
                let record =
                    supplier_error_from_record(Some(&inline), Some(502), Some("http_502")).unwrap();
                assert_eq!(record.provider_message.as_deref(), Some(message));
                assert_eq!(record.provider_code.as_deref(), Some(code));
                assert_eq!(record.category, category);
                assert!(!record.retryable);
            }
        }
    }

    #[test]
    fn inline_summary_round_trips_escaped_supplier_text() {
        let raw = br#"{"error":{"code":"invalid_api_key"}}"#;
        let source: serde_json::Value = serde_json::from_slice(raw).unwrap();
        let projected = upstream_error_value(&source);
        let inline = format!("inline-json:{}", json!({"error": projected}));
        let summary = supplier_error_from_record(Some(&inline), Some(403), Some("http_403"))
            .expect("the serialized code-only rejection must retain its summary");
        assert_eq!(summary.code, "authentication_invalid");
        assert_eq!(
            summary.provider_message.as_deref(),
            Some(r#"{"code":"invalid_api_key"}"#)
        );
        assert_eq!(summary.provider_details, Some(source));
        assert_eq!(
            serde_json::to_vec(&summary.provider_details.unwrap())
                .unwrap()
                .as_slice(),
            raw
        );

        let code = "future\"code\nsecond line";
        let message = "Provider said \"retry\"\nwhen ready";
        let source = json!({"error": {"code": code, "message": message}});
        let original = source.clone();
        let projected = upstream_error_value(&source);
        let inline = format!("inline-json:{}", json!({"error": projected}));
        let summary = supplier_error_from_inline_json(Some(&inline)).unwrap();
        assert_eq!(summary.code, code);
        assert_eq!(summary.message, message);
        assert_eq!(summary.provider_code.as_deref(), Some(code));
        assert_eq!(summary.provider_message.as_deref(), Some(message));
        assert_eq!(summary.provider_details, Some(original.clone()));
        assert_eq!(source, original);
        assert!(
            supplier_error_from_inline_json(Some(
                r#"inline-json:{"error":{"type":"upstream_error","code":"invalid_api_key","message":12}}"#
            ))
            .is_none()
        );
    }

    #[test]
    fn legacy_native_envelopes_and_additive_fields_remain_readable() {
        let inline = r#"inline-json:{"error":{"type":"upstream_error","code":"no_active_plan","message":"当前账号没有可用套餐","mtc_safe_reason":"no_active_plan","future_field":true}}"#;
        let error = supplier_error_from_inline_json(Some(inline)).unwrap();
        assert_eq!(error.action, "check_plan");
        assert!(error.provider_message.is_none());
        assert!(supplier_error_from_record(None, Some(200), Some("no_active_plan")).is_none());
    }

    #[test]
    fn classification_does_not_erase_conflicting_provider_details() {
        let value = json!({"error":{"code":"context_length_exceeded","message":"Quota exhausted"}});
        assert_eq!(reason_from_value(&value), None);
        let error = upstream_error_value(&value);
        assert_eq!(error["code"], "context_length_exceeded");
        assert_eq!(error["message"], "Quota exhausted");
    }
}

#[cfg(test)]
mod inline_auth_tests {
    #[test]
    fn surrounded_token68_is_redacted_from_every_echo() {
        for (scheme, secret) in [("Bearer", "abc123-._~+/=="), ("Basic", "YWJjMTIz==")] {
            for (left, right) in [("(", ")"), ("[", "]"), ("{", "}")] {
                let source = serde_json::json!({"error":{
                    "code":"unknown_provider_code",
                    "message":format!("capacity {left}Authorization: {scheme} {secret}{right}; retry later"),
                    "extension":{"echo":secret,"explanation":"ordinary explanation"}
                }});
                let original = source.clone();
                let projected = super::upstream_error_value(&source);
                let text = projected.to_string();
                assert!(!text.contains(secret), "{scheme} {left}{right}");
                assert!(text.contains("retry later"));
                assert!(text.contains("ordinary explanation"));
                assert_eq!(source, original);
                assert_eq!(
                    projected["mtc_provider_details"]["error"]["extension"]["echo"],
                    "[redacted]"
                );
            }
        }
    }

    #[test]
    fn message_only_credentials_are_removed_from_all_outputs_without_changing_source() {
        for code in ["server_overloaded", "unknown_provider_code"] {
            for header in [
                "Authorization: Bearer synthetic-bearer",
                "Proxy-Authorization: Basic c3ludGhldGlj",
                "authorization: bearer other-secret",
            ] {
                let source = serde_json::json!({"error":{"code":code,"message":format!("capacity; {header}; please retry later"),"extension":"ordinary explanation"}});
                let original = source.clone();
                let projected = super::upstream_error_value(&source);
                let text = projected.to_string();
                for secret in ["synthetic-bearer", "c3ludGhldGlj", "other-secret"] {
                    assert!(!text.contains(secret));
                }
                assert!(text.contains("please retry later"));
                assert!(text.contains("ordinary explanation"));
                assert_eq!(source, original);
                assert_eq!(projected["mtc_provider_code"], code);
            }
        }
    }
}
