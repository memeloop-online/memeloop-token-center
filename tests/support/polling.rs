use memeloop_token_center::AppState;
use serde_json::json;

pub fn register(state: &mut AppState, origin: &str) {
    let mut provider = state.providers.get("http-json").unwrap().clone();
    provider.id = "fixture-polling".into();
    provider.source = "plugin:test@1.0.0".into();
    provider.oauth_adapter = Some(serde_json::from_value(json!({
        "api_version":"oauth-adapter-v1", "flow_kind":"polling_pkce",
        "login_url":format!("{origin}/login"),
        "poll_url":format!("{origin}/poll"),
        "refresh_url":format!("{origin}/refresh"),
        "polling":serde_json::from_str::<serde_json::Value>(include_str!("../fixtures/polling-wire.json")).unwrap()
    })).unwrap());
    state.providers.extend([provider]).unwrap();
}
