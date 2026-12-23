//! Supplier admission authority is established at the real HTTP boundary,
//! before protocol translation or prefix readers can erase response origin.

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(in crate::api::proxy) enum SupplierAdmissionAuthority {
    ReplayableCodex,
    CodexStatusOnly,
    HttpJsonQueue,
    DirectDeepSeek,
}

impl SupplierAdmissionAuthority {
    pub(super) fn from_urls(
        driver: &str,
        auth_kind: &str,
        sent: &url::Url,
        received: &url::Url,
    ) -> Option<Self> {
        let direct = |url: &url::Url| {
            url.scheme() == "https"
                && url.host_str() == Some("api.deepseek.com")
                && url.port_or_known_default() == Some(443)
                && url.username().is_empty()
                && url.password().is_none()
                && url.query().is_none()
                && url.fragment().is_none()
                && matches!(url.path(), "/chat/completions" | "/v1/chat/completions")
        };
        (driver == "http-json"
            && auth_kind == "api_key"
            && direct(sent)
            && direct(received)
            && sent == received)
            .then_some(Self::DirectDeepSeek)
    }
}

#[cfg(test)]
mod tests {
    use super::SupplierAdmissionAuthority;
    #[test]
    fn direct_deepseek_authority_requires_real_official_generation_target() {
        let official = url::Url::parse("https://api.deepseek.com/v1/chat/completions").unwrap();
        assert_eq!(
            SupplierAdmissionAuthority::from_urls("http-json", "api_key", &official, &official),
            Some(SupplierAdmissionAuthority::DirectDeepSeek)
        );
        for target in [
            "https://relay.invalid/v1/chat/completions",
            "https://api.deepseek.com.evil.invalid/v1/chat/completions",
            "http://api.deepseek.com/v1/chat/completions",
            "https://user@api.deepseek.com/v1/chat/completions",
            "https://api.deepseek.com:8443/v1/chat/completions",
            "https://api.deepseek.com/models",
            "https://api.deepseek.com/v1/chat/completions?relay=1",
        ] {
            let target = url::Url::parse(target).unwrap();
            assert_eq!(
                SupplierAdmissionAuthority::from_urls("http-json", "api_key", &target, &official),
                None
            );
            assert_eq!(
                SupplierAdmissionAuthority::from_urls("http-json", "api_key", &official, &target),
                None
            );
        }
        for (driver, auth) in [
            ("openai-codex", "oauth"),
            ("http-json", "oauth"),
            ("kimi-oauth", "api_key"),
        ] {
            assert_eq!(
                SupplierAdmissionAuthority::from_urls(driver, auth, &official, &official),
                None
            );
        }
    }
}
