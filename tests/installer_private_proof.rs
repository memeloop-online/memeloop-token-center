#![cfg(all(target_os = "linux", feature = "installer-proof-harness"))]
use memeloop_token_center::plugin_distribution::{CosignKeylessIdentity, proof_adapter};

#[test]
#[ignore = "requires the pinned real cosign runtime; invoked explicitly by GHA"]
fn fixed_signed_package_uses_real_cli_and_private_parent_challenge() {
    let root = tempfile::tempdir().unwrap();
    let source = "ghcr.io/memeloop-online/claude-code-wire";
    let reference =
        format!("{source}@sha256:3e4160580005b15c9db1e3bd419df79ee65de1d86a8fe1d4ec5aac4c88fe5906");
    let identity = CosignKeylessIdentity {
        issuer: "https://token.actions.githubusercontent.com".into(),
        identity: "https://github.com/memeloop-online/claude-code-wire/.github/workflows/publish-oci.yml@refs/heads/master".into(),
    };
    let (mut parent, child_stdio) = proof_adapter::socketpair().unwrap();
    let mut child = std::process::Command::new(env!("CARGO_BIN_EXE_install-plugin-oci"))
        .env_clear()
        .arg(&reference)
        .arg("--plugin-dir")
        .arg(root.path())
        .args([
            "--allowed-source",
            source,
            "--private-proof-harness",
            "--cosign-certificate-identity",
            &identity.identity,
            "--cosign-certificate-oidc-issuer",
            &identity.issuer,
        ])
        .stdin(child_stdio)
        .stdout(std::process::Stdio::null())
        .spawn()
        .unwrap();
    let result =
        proof_adapter::challenge_and_validate(&mut parent, &reference, &identity, root.path());
    if result.is_err() {
        let _ = child.kill();
    }
    assert!(result.is_ok(), "actual signed CLI private proof failed");
    assert!(child.wait().unwrap().success());
}
