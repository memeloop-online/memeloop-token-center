use std::process::Command;

const DATABASE_CANARY: &str = "MTC_CANARY_DATABASE_PASSWORD_7f6ddbbc";

#[test]
fn server_migration_stderr_never_contains_database_configuration() {
    let output = Command::new(env!("CARGO_BIN_EXE_memeloop-token-center"))
        .arg("migrate")
        .env("MTC_KEY_PEPPER", "k".repeat(32))
        .env("MTC_SERVICE_TOKEN", "s".repeat(32))
        .env(
            "MTC_DATABASE_URL",
            format!("postgres://user:{DATABASE_CANARY}@[invalid/database"),
        )
        .output()
        .unwrap();

    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(!stderr.contains(DATABASE_CANARY), "{stderr}");
    assert!(!stdout.contains(DATABASE_CANARY), "{stdout}");
    assert!(
        stderr.contains("database_connect_failed") || stdout.contains("database_connect_failed"),
        "stdout={stdout}; stderr={stderr}"
    );
}

#[test]
fn request_copy_verification_never_echoes_inputs_or_accepts_a_failed_check() {
    for id in [DATABASE_CANARY, "501746f7-3501-4566-b2bf-d7be33ea30bd"] {
        let output = Command::new(env!("CARGO_BIN_EXE_memeloop-token-center"))
            .args([
                "verify-request-archive-copy",
                "--manifest",
                DATABASE_CANARY,
                "--manifest-sha256",
                &"0".repeat(64),
                "--request-id",
                id,
                "--expected-revision",
                "1",
            ])
            .env("RUST_LOG", "trace")
            .env("MTC_KEY_PEPPER", "k".repeat(32))
            .env("MTC_SERVICE_TOKEN", "s".repeat(32))
            .env("MTC_DATABASE_URL", "postgres://[invalid")
            .output()
            .unwrap();
        assert!(!output.status.success());
        assert!(output.stderr.is_empty());
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&output.stdout).unwrap(),
            serde_json::json!({"read_only": true, "request_copy_verified": false})
        );
    }
}
