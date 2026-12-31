use std::path::PathBuf;

pub fn template() -> Option<PathBuf> {
    let root = PathBuf::from(std::env::var_os("RUNNER_TEMP")?);
    let id = std::env::var("NEXTEST_RUN_ID").ok()?;
    Some(root.join(format!("proxy-schema-{id}")).join("schema.db"))
}

/// The library publishes a closed, empty schema atomically. An integration
/// test scheduled before publication still takes the normal migration path.
pub fn fixture_url(path: PathBuf) -> String {
    assert!(!path.exists(), "fixtures must start with a fresh path");
    if let Some(seed) = template().filter(|seed| seed.is_file()) {
        std::fs::copy(seed, &path).unwrap();
    }
    format!("sqlite://{}?mode=rwc", path.display())
}
