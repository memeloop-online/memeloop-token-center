use base64::{Engine, engine::general_purpose::STANDARD};

pub(super) fn apply(body: Vec<u8>) -> Vec<u8> {
    let name = std::env::var("MTC_SITE_NAME").unwrap_or_default();
    let icon = std::env::var("MTC_SITE_ICON_PNG_BASE64").unwrap_or_default();
    let landing = std::env::var("MTC_SITE_LANDING_HTML").unwrap_or_default();
    if name.is_empty() && icon.is_empty() && landing.is_empty() {
        return body;
    }
    let html = match String::from_utf8(body) {
        Ok(html) => html,
        Err(error) => return error.into_bytes(),
    };
    render(html, name.trim(), icon.trim(), &landing).into_bytes()
}

fn escape(value: &str) -> String {
    value
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
}

fn render(mut html: String, name: &str, icon: &str, landing: &str) -> String {
    if !icon.is_empty()
        && STANDARD
            .decode(icon)
            .is_ok_and(|bytes| bytes.starts_with(b"\x89PNG\r\n\x1a\n"))
    {
        let url = format!("data:image/png;base64,{icon}");
        html = html
            .replace("/ui-assets/token-center-icon-32.png", &url)
            .replace("/ui-assets/token-center-icon-180.png", &url);
    }
    let mut metadata = String::new();
    if !name.is_empty() {
        let name = escape(name);
        html = html.replace(
            "<title>Memeloop Token Center</title>",
            &format!("<title>{name}</title>"),
        );
        metadata.push_str(&format!(
            r#"<meta name="application-name" content="{name}">"#
        ));
    }
    if !landing.is_empty() {
        metadata.push_str(&format!(
            r#"<meta name="mtc-landing-html" content="{}">"#,
            escape(landing)
        ));
    }
    if let Some(index) = html.find("</head>") {
        html.insert_str(index, &metadata);
    }
    html
}

#[cfg(test)]
mod tests {
    use super::*;

    const INDEX: &str = include_str!("../../../web/index.html");

    #[test]
    fn defaults_and_invalid_icons_keep_the_original_document() {
        for icon in ["", "not-base64", "YWJj"] {
            assert_eq!(render(INDEX.into(), "", icon, ""), INDEX);
        }
    }

    #[test]
    fn brand_values_are_text_and_both_icons_follow_the_same_source() {
        let icon = STANDARD.encode(include_bytes!(
            "../../../web/public/token-center-icon-32.png"
        ));
        let html = render(
            INDEX.into(),
            "A & B </title>",
            &icon,
            r#""/><script>bad()</script>"#,
        );
        assert!(html.contains("<title>A &amp; B &lt;/title&gt;</title>"));
        assert!(html.contains(r#"name="application-name" content="A &amp; B &lt;/title&gt;""#));
        assert!(html.contains(r#"name="mtc-landing-html" content="&quot;/&gt;&lt;script&gt;"#));
        assert!(!html.contains("<script>bad()"));
        assert_eq!(
            html.matches(&format!("data:image/png;base64,{icon}"))
                .count(),
            2
        );
        assert!(!html.contains("token-center-icon-"));
    }
}
