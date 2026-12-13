use super::is_driver;

// Public, listable, API-enabled V2 profiles from openai/codex@55a27cd7bb29,
// codex-rs/models-manager/models.json. No instructions or account data.
// A profile provides metadata only, never an authorization or route.
#[derive(Clone, Copy)]
pub(in crate::api) struct Profile {
    pub min_minor: u64,
    pub window: u64,
    pub inputs: &'static [&'static str],
    pub default_effort: &'static str,
}

pub(in crate::api) fn profile(driver: &str, model: &str) -> Option<Profile> {
    if !is_driver(driver) {
        return None;
    }
    const IMAGE: &[&str] = &["text", "image"];
    const AUDIO: &[&str] = &["text", "image", "audio"];
    let (min_minor, window, inputs, default_effort) = match model {
        "gpt-6.3-astra" => (177, 272_000, AUDIO, "low"),
        "gpt-6.2-sol" => (166, 500_000, IMAGE, "low"),
        "gpt-6.2-astra" => (166, 272_000, IMAGE, "low"),
        "gpt-6-astra" => (153, 272_000, IMAGE, "low"),
        "gpt-6.1-sol" | "gpt-6.1-terra" => (153, 500_000, IMAGE, "low"),
        "gpt-6-sol" | "gpt-6-luna" => (155, 272_000, IMAGE, "medium"),
        "gpt-5.6-sol" => (144, 272_000, IMAGE, "low"),
        "gpt-5.6-terra" => (144, 272_000, IMAGE, "medium"),
        _ => return None,
    };
    Some(Profile {
        min_minor,
        window,
        inputs,
        default_effort,
    })
}
