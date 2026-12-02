//! Opt-in acceptance adapter. No production installation path calls this module.
//! Only a parent-owned socketpair endpoint is accepted; stdout and sidecars are never proof.
use super::{CosignKeylessIdentity, InstallPluginOptions, InstalledPlugin};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    io::{Read, Write},
    os::{fd::AsFd, unix::net::UnixStream},
    path::{Path, PathBuf},
    process::Stdio,
};
const LIMIT: usize = 32768;

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Challenge {
    nonce: String,
    reference: String,
}
#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Evidence {
    nonce: String,
    source: String,
    digest: String,
    issuer: String,
    identity: String,
    plugin_id: String,
    tree: BTreeMap<PathBuf, Vec<u8>>,
}
fn read<T: serde::de::DeserializeOwned>(socket: &mut UnixStream) -> std::io::Result<T> {
    let mut length = [0; 4];
    socket.read_exact(&mut length)?;
    let length = u32::from_be_bytes(length) as usize;
    if length > LIMIT {
        return Err(invalid());
    }
    let mut bytes = vec![0; length];
    socket.read_exact(&mut bytes)?;
    serde_json::from_slice(&bytes).map_err(|_| invalid())
}
fn write<T: Serialize>(socket: &mut UnixStream, value: &T) -> std::io::Result<()> {
    let bytes = serde_json::to_vec(value).map_err(|_| invalid())?;
    if bytes.len() > LIMIT {
        return Err(invalid());
    }
    socket.write_all(&(bytes.len() as u32).to_be_bytes())?;
    socket.write_all(&bytes)
}
fn invalid() -> std::io::Error {
    std::io::Error::other("private installer proof rejected")
}
fn bounded(socket: &UnixStream) -> std::io::Result<()> {
    let timeout = Some(std::time::Duration::from_secs(120));
    socket.set_read_timeout(timeout)?;
    socket.set_write_timeout(timeout)
}
/// Safe ownership transfer maps only this socket to fd 0. No arbitrary FD inheritance.
pub fn socketpair() -> std::io::Result<(UnixStream, Stdio)> {
    let (parent, child) = UnixStream::pair()?;
    bounded(&parent)?;
    let owned: std::os::fd::OwnedFd = child.into();
    Ok((parent, Stdio::from(owned)))
}
/// Real installer harness entry: stdin must be the socketpair owned by the parent.
/// Duplicating BorrowedFd creates a CLOEXEC owned descriptor. Cosign replaces stdin
/// with /dev/null and therefore receives neither this duplicate nor the socket fd 0.
pub async fn install_from_parent(
    options: &InstallPluginOptions,
) -> std::io::Result<InstalledPlugin> {
    if options.egress_proxy.is_some()
        || options.egress_proxy_credentials.is_some()
        || options.cosign_keyless.is_none()
    {
        return Err(invalid());
    }
    let owned = std::io::stdin().as_fd().try_clone_to_owned()?;
    let mut socket = UnixStream::from(owned);
    bounded(&socket)?;
    let challenge: Challenge = read(&mut socket)?;
    if uuid::Uuid::parse_str(&challenge.nonce).is_err() || challenge.reference != options.reference
    {
        return Err(invalid());
    }
    let (installed, verified) = super::install_plugin_oci_mode(options, true)
        .await
        .map_err(|_| invalid())?;
    let verified = verified.ok_or_else(invalid)?;
    let evidence = Evidence {
        nonce: challenge.nonce,
        source: verified.source,
        digest: verified.digest,
        issuer: verified.issuer,
        identity: verified.identity,
        plugin_id: installed.id.clone(),
        tree: verified.signed_tree.ok_or_else(invalid)?,
    };
    write(&mut socket, &evidence)?;
    Ok(installed)
}
/// Parent-side acceptance rereads installed bytes. No persistence or admission is performed.
/// Caller must spawn the trusted co-located installer with the paired Stdio endpoint.
pub fn challenge_and_validate(
    socket: &mut UnixStream,
    reference: &str,
    identity: &CosignKeylessIdentity,
    root: &Path,
) -> std::io::Result<()> {
    bounded(socket)?;
    let nonce = uuid::Uuid::new_v4().to_string();
    write(
        socket,
        &Challenge {
            nonce: nonce.clone(),
            reference: reference.to_owned(),
        },
    )?;
    let evidence: Evidence = read(socket)?;
    validate(&evidence, &nonce, reference, identity, root)
}
fn validate(
    evidence: &Evidence,
    nonce: &str,
    reference: &str,
    identity: &CosignKeylessIdentity,
    root: &Path,
) -> std::io::Result<()> {
    let expected = format!("{}@{}", evidence.source, evidence.digest);
    if !super::valid_sha256_digest(&evidence.digest)
        || expected != reference
        || evidence.nonce != nonce
        || evidence.issuer != identity.issuer
        || evidence.identity != identity.identity
        || !identity.valid()
        || evidence.plugin_id.is_empty()
        || Path::new(&evidence.plugin_id).components().count() != 1
        || !matches!(
            Path::new(&evidence.plugin_id).components().next(),
            Some(std::path::Component::Normal(_))
        )
    {
        return Err(invalid());
    }
    let path = root.join(&evidence.plugin_id);
    let manifest = crate::plugin::validate_plugin_package(&path).map_err(|_| invalid())?;
    if manifest.id != evidence.plugin_id
        || super::package_fingerprint(&path).map_err(|_| invalid())? != evidence.tree
    {
        return Err(invalid());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn rejects_forgery_and_redacts_inputs() {
        let root = tempfile::tempdir().unwrap();
        let identity = CosignKeylessIdentity {
            issuer: "https://token.actions.githubusercontent.com".into(),
            identity:
                "https://github.com/example/repo/.github/workflows/publish.yml@refs/heads/master"
                    .into(),
        };
        let mut evidence = Evidence {
            nonce: "secret-challenge".into(),
            source: "ghcr.io/example/plugin".into(),
            digest: format!("sha256:{}", "a".repeat(64)),
            issuer: identity.issuer.clone(),
            identity: identity.identity.clone(),
            plugin_id: "plugin".into(),
            tree: BTreeMap::new(),
        };
        let reference = format!("{}@{}", evidence.source, evidence.digest);
        for (nonce, reference) in [
            ("wrong-peer", reference.clone()),
            (
                "secret-challenge",
                format!("ghcr.io/example/plugin@sha256:{}", "b".repeat(64)),
            ),
        ] {
            let error = validate(&evidence, nonce, &reference, &identity, root.path()).unwrap_err();
            assert_eq!(error.to_string(), "private installer proof rejected");
        }
        evidence.plugin_id = "../escape".into();
        assert!(
            validate(
                &evidence,
                "secret-challenge",
                &reference,
                &identity,
                root.path()
            )
            .is_err()
        );
        let (mut parent, mut child) = UnixStream::pair().unwrap();
        child
            .write_all(&((LIMIT + 1) as u32).to_be_bytes())
            .unwrap();
        assert!(read::<Evidence>(&mut parent).is_err());
    }
    #[test]
    fn parent_rereads_manifest_and_rejects_changed_bytes() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("oci-test");
        std::fs::create_dir(&path).unwrap();
        let manifest = serde_json::json!({"id":"oci-test","version":"1.0.0","wit_version":"0.2.0","wasm":null,"capabilities":[],"contributions":{"providers":[]}});
        std::fs::write(
            path.join("plugin.json"),
            serde_json::to_vec(&manifest).unwrap(),
        )
        .unwrap();
        let identity = CosignKeylessIdentity {
            issuer: "https://token.actions.githubusercontent.com".into(),
            identity:
                "https://github.com/example/repo/.github/workflows/publish.yml@refs/heads/master"
                    .into(),
        };
        let evidence = Evidence {
            nonce: "nonce".into(),
            source: "ghcr.io/example/plugin".into(),
            digest: format!("sha256:{}", "a".repeat(64)),
            issuer: identity.issuer.clone(),
            identity: identity.identity.clone(),
            plugin_id: "oci-test".into(),
            tree: super::super::package_fingerprint(&path).unwrap(),
        };
        let reference = format!("{}@{}", evidence.source, evidence.digest);
        validate(&evidence, "nonce", &reference, &identity, root.path()).unwrap();
        std::fs::write(path.join("plugin.json"), b"changed manifest bytes").unwrap();
        assert!(validate(&evidence, "nonce", &reference, &identity, root.path()).is_err());
    }
    #[test]
    fn socket_descriptor_is_close_on_exec() {
        let (parent, child) = socketpair().unwrap();
        let flags = rustix::io::fcntl_getfd(&parent).unwrap();
        assert!(flags.contains(rustix::io::FdFlags::CLOEXEC));
        drop(child);
    }
}
