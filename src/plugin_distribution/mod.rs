#[cfg(unix)]
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::{
    collections::BTreeSet,
    ffi::OsString,
    io::{self, Write},
    path::{Path, PathBuf},
    pin::Pin,
    process::Stdio,
    task::{Context, Poll},
    time::Duration,
};

use async_trait::async_trait;
use base64::{Engine as _, engine::general_purpose::STANDARD as BASE64_STANDARD};
use oci_client::{
    Reference,
    client::{Client, ClientConfig, ClientProtocol},
    manifest::{OciDescriptor, OciManifest},
    secrets::RegistryAuth,
};
use serde::{Deserialize, Serialize};
use tempfile::{Builder as TempDirBuilder, TempDir};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite};
use uuid::Uuid;

use crate::plugin::{PluginManifest, validate_plugin_package};

mod egress;
#[cfg(all(unix, feature = "installer-proof-harness"))]
pub mod proof_adapter;
pub use egress::InstallProxyCredentials;

pub use crate::plugin_runtime_companions::{COSIGN_VERIFIER_FILENAME, COSIGN_VERIFIER_VERSION};

pub const PLUGIN_ARTIFACT_MEDIA_TYPE: &str = "application/vnd.memeloop.token-center.plugin.v1";
pub const PLUGIN_CONFIG_MEDIA_TYPE: &str =
    "application/vnd.memeloop.token-center.plugin.config.v1+json";
pub const PLUGIN_MANIFEST_MEDIA_TYPE: &str =
    "application/vnd.memeloop.token-center.plugin.manifest.v1+json";
pub const PLUGIN_WASM_MEDIA_TYPE: &str = "application/vnd.wasm.content.layer.v1+wasm";
pub const PLUGIN_ASSET_MEDIA_TYPE: &str = "application/vnd.memeloop.token-center.plugin.asset.v1";
const OCI_TITLE_ANNOTATION: &str = "org.opencontainers.image.title";
const MAX_FILES: usize = 64;
const MAX_PATH_BYTES: usize = 240;
const MAX_MANIFEST_BYTES: u64 = 1024 * 1024;
const MAX_WASM_BYTES: u64 = 64 * 1024 * 1024;
const MAX_ASSET_BYTES: u64 = 8 * 1024 * 1024;
const MAX_CONFIG_BYTES: u64 = 16 * 1024;
const MAX_TOTAL_BYTES: u64 = 80 * 1024 * 1024;
const MAX_PUBLIC_KEYS: usize = 8;
const MAX_PUBLIC_KEY_BYTES: u64 = 64 * 1024;
const MAX_COSIGN_OUTPUT_BYTES: u64 = 64 * 1024;
const COSIGN_TIMEOUT: Duration = Duration::from_secs(60);
// A whole-operation bound prevents drip-fed bodies holding an install lease.
const OCI_OPERATION_TIMEOUT: Duration = Duration::from_secs(120);

#[derive(Clone, Default)]
pub enum RegistryCredentials {
    #[default]
    Anonymous,
    Basic {
        username: String,
        password: String,
    },
    Bearer(String),
}

impl RegistryCredentials {
    fn oci_auth(&self) -> RegistryAuth {
        match self {
            Self::Anonymous => RegistryAuth::Anonymous,
            Self::Basic { username, password } => {
                RegistryAuth::Basic(username.clone(), password.clone())
            }
            Self::Bearer(token) => RegistryAuth::Bearer(token.clone()),
        }
    }
}

#[derive(Clone)]
pub struct InstallPluginOptions {
    pub egress_proxy: Option<String>,
    pub egress_proxy_credentials: Option<InstallProxyCredentials>,
    pub reference: String,
    pub plugin_root: PathBuf,
    pub allowed_sources: BTreeSet<String>,
    pub credentials: RegistryCredentials,
    pub cosign_public_keys: Vec<Vec<u8>>,
    pub cosign_keyless: Option<CosignKeylessIdentity>,
    /// Portable directory publication is safe only inside an unpublished,
    /// attempt-scoped inventory root. Legacy active roots require atomic rename.
    pub allow_portable_publication: bool,
}

pub use crate::plugin::CosignKeylessIdentity;

/// In-process evidence minted only after the pinned keyless verifier succeeds.
/// Never deserialize this type from an installer process or package sidecar.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct VerifiedArtifact {
    source: String,
    digest: String,
    issuer: String,
    identity: String,
    signed_tree: Option<std::collections::BTreeMap<PathBuf, Vec<u8>>>,
}

struct CosignKeylessSignatureVerifier<'a> {
    identity: &'a CosignKeylessIdentity,
    runner: &'a dyn CosignRunner,
}

#[async_trait]
impl SignatureVerifier for CosignKeylessSignatureVerifier<'_> {
    async fn verify(
        &self,
        reference: &str,
        expected_digest: &str,
        credentials: &RegistryCredentials,
    ) -> Result<Option<VerifiedArtifact>, PluginDistributionError> {
        if !self.identity.valid() {
            return Err(PluginDistributionError::SignatureVerification);
        }
        let image: Reference = reference
            .parse()
            .map_err(|_| PluginDistributionError::SignatureVerification)?;
        if !valid_sha256_digest(expected_digest) || image.digest() != Some(expected_digest) {
            return Err(PluginDistributionError::SignatureVerification);
        }
        let workspace = CosignWorkspace::new(image.registry(), credentials, &[])
            .map_err(cosign_workspace_failure)?;
        let version = self
            .runner
            .run(&cosign_version_command(&workspace))
            .await
            .map_err(|_| PluginDistributionError::SignatureVerification)?;
        if !version.success || !cosign_version_matches(&version.stdout) {
            emit_cosign_diagnostic(
                &cosign_version_command(&workspace),
                "version_rejected",
                None,
                None,
            );
            return Err(PluginDistributionError::SignatureVerification);
        }
        let mut command = cosign_base_command(&workspace);
        command.arguments = vec![
            "verify".into(),
            "--certificate-oidc-issuer".into(),
            self.identity.issuer.clone().into(),
            "--certificate-identity".into(),
            self.identity.identity.clone().into(),
            format!(
                "{}/{}@{expected_digest}",
                image.registry(),
                image.repository()
            )
            .into(),
        ];
        // Keep certificate chain, identity, Rekor inclusion, SCT and claims
        // checks enabled. Never inherit COSIGN_* environment overrides.
        let outcome = self
            .runner
            .run(&command)
            .await
            .map_err(|_| PluginDistributionError::SignatureVerification)?;
        if outcome.success {
            Ok(Some(VerifiedArtifact {
                source: format!("{}/{}", image.registry(), image.repository()),
                digest: expected_digest.to_owned(),
                issuer: self.identity.issuer.clone(),
                identity: self.identity.identity.clone(),
                signed_tree: None,
            }))
        } else {
            Err(PluginDistributionError::SignatureVerification)
        }
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct InstalledPlugin {
    pub id: String,
    pub version: String,
    pub digest: String,
    pub source: String,
    pub path: PathBuf,
}

#[derive(Debug, thiserror::Error)]
pub enum PluginDistributionError {
    #[error("plugin reference must be pinned by a sha256 digest")]
    DigestPinRequired,
    #[error("plugin source is not allowed by policy")]
    SourceDenied,
    #[error("installation egress proxy is invalid")]
    InvalidEgressProxy,
    #[error("plugin signature verification failed")]
    SignatureVerification,
    #[error("OCI registry operation failed")]
    Registry,
    #[error("plugin OCI artifact is invalid: {0}")]
    InvalidArtifact(String),
    #[error("plugin package is invalid: {0}")]
    InvalidPackage(String),
    #[error("plugin installation target already exists")]
    TargetExists,
    #[error("plugin installation storage operation failed")]
    Storage,
}

impl PluginDistributionError {
    /// Safe machine category; never includes artifact content or host paths.
    pub fn diagnostic_category(&self) -> &'static str {
        match self {
            Self::DigestPinRequired => "digest_pin",
            Self::SourceDenied | Self::InvalidEgressProxy => "source_policy",
            Self::SignatureVerification => "signature",
            Self::Registry => "registry",
            Self::InvalidArtifact(_) => "artifact",
            Self::InvalidPackage(_) => "package",
            Self::TargetExists => "target_exists",
            Self::Storage => "storage",
        }
    }
}

#[async_trait]
trait SignatureVerifier: Send + Sync {
    async fn verify(
        &self,
        reference: &str,
        expected_digest: &str,
        credentials: &RegistryCredentials,
    ) -> Result<Option<VerifiedArtifact>, PluginDistributionError>;
}

struct CosignPublicKeySignatureVerifier<'a> {
    keys: &'a [Vec<u8>],
    runner: &'a dyn CosignRunner,
}

#[async_trait]
impl SignatureVerifier for CosignPublicKeySignatureVerifier<'_> {
    async fn verify(
        &self,
        reference: &str,
        expected_digest: &str,
        credentials: &RegistryCredentials,
    ) -> Result<Option<VerifiedArtifact>, PluginDistributionError> {
        if self.keys.is_empty() || self.keys.len() > MAX_PUBLIC_KEYS {
            return Err(PluginDistributionError::SignatureVerification);
        }
        if self
            .keys
            .iter()
            .any(|key| key.is_empty() || key.len() as u64 > MAX_PUBLIC_KEY_BYTES)
        {
            return Err(PluginDistributionError::SignatureVerification);
        }
        let image: Reference = reference
            .parse()
            .map_err(|_| PluginDistributionError::SignatureVerification)?;
        if image.digest() != Some(expected_digest) {
            return Err(PluginDistributionError::SignatureVerification);
        }
        let source = format!("{}/{}", image.registry(), image.repository());
        let verified_reference = format!("{source}@{expected_digest}");
        let workspace = CosignWorkspace::new(image.registry(), credentials, self.keys)
            .map_err(cosign_workspace_failure)?;

        let version = self
            .runner
            .run(&cosign_version_command(&workspace))
            .await
            .map_err(|_| PluginDistributionError::SignatureVerification)?;
        if !version.success || !cosign_version_matches(&version.stdout) {
            emit_cosign_diagnostic(
                &cosign_version_command(&workspace),
                "version_rejected",
                None,
                None,
            );
            return Err(PluginDistributionError::SignatureVerification);
        }
        for key_path in &workspace.key_paths {
            let outcome = self
                .runner
                .run(&cosign_verify_command(
                    &workspace,
                    key_path,
                    &verified_reference,
                ))
                .await
                .map_err(|_| PluginDistributionError::SignatureVerification)?;
            if outcome.success {
                return Ok(None);
            }
        }
        Err(PluginDistributionError::SignatureVerification)
    }
}

struct CosignWorkspace {
    directory: TempDir,
    docker_config: PathBuf,
    key_paths: Vec<PathBuf>,
}

fn cosign_workspace_failure(error: io::Error) -> PluginDistributionError {
    eprintln!(
        "{}",
        serde_json::json!({
            "mtc_plugin_install": 1, "stage": "install", "category": "signature",
            "cosign_operation": "workspace", "stderr_class": "workspace_io",
            "errno": error.raw_os_error(),
        })
    );
    PluginDistributionError::SignatureVerification
}

impl CosignWorkspace {
    fn new(
        registry: &str,
        credentials: &RegistryCredentials,
        keys: &[Vec<u8>],
    ) -> io::Result<Self> {
        let directory = TempDirBuilder::new()
            .prefix(".mtc-cosign-")
            .tempdir_in(cosign_temp_parent()?)?;
        restrict_private_directory(directory.path())?;
        let docker_config = directory.path().join("docker");
        std::fs::create_dir(&docker_config)?;
        restrict_private_directory(&docker_config)?;
        let auth = match credentials {
            RegistryCredentials::Anonymous => serde_json::json!({}),
            RegistryCredentials::Basic { username, password } => serde_json::json!({
                "auth": BASE64_STANDARD.encode(format!("{username}:{password}").as_bytes())
            }),
            RegistryCredentials::Bearer(token) => serde_json::json!({"registrytoken": token}),
        };
        let config = serde_json::to_vec(&serde_json::json!({
            "auths": {registry: auth}
        }))?;
        write_private_file(&docker_config.join("config.json"), &config)?;

        let mut key_paths = Vec::with_capacity(keys.len());
        for (index, key) in keys.iter().enumerate() {
            let path = directory.path().join(format!("cosign-{index}.pub"));
            write_private_file(&path, key)?;
            key_paths.push(path);
        }
        Ok(Self {
            directory,
            docker_config,
            key_paths,
        })
    }
}

fn cosign_temp_parent() -> io::Result<PathBuf> {
    #[cfg(unix)]
    {
        Ok(PathBuf::from("/tmp"))
    }
    #[cfg(windows)]
    {
        Ok(std::env::temp_dir())
    }
}

fn restrict_private_directory(path: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700))
    }
    #[cfg(windows)]
    {
        crate::windows_dir::restrict_to_current_user(path)
    }
}

fn write_private_file(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let mut file = create_private_file(path)?;
    file.write_all(bytes)?;
    file.sync_all()
}

fn create_private_file(path: &Path) -> io::Result<std::fs::File> {
    #[cfg(unix)]
    {
        std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(path)
    }
    #[cfg(windows)]
    {
        crate::windows_dir::create_private_file(path)
    }
}

struct CosignCommandSpec {
    arguments: Vec<OsString>,
    environment: Vec<(OsString, OsString)>,
    current_directory: PathBuf,
}

fn cosign_base_command(workspace: &CosignWorkspace) -> CosignCommandSpec {
    CosignCommandSpec {
        arguments: Vec::new(),
        environment: vec![
            (
                OsString::from("DOCKER_CONFIG"),
                workspace.docker_config.clone().into_os_string(),
            ),
            (
                OsString::from("HOME"),
                workspace.directory.path().as_os_str().to_owned(),
            ),
            (
                OsString::from("XDG_CACHE_HOME"),
                workspace.directory.path().as_os_str().to_owned(),
            ),
        ],
        current_directory: workspace.directory.path().to_owned(),
    }
}

fn cosign_version_command(workspace: &CosignWorkspace) -> CosignCommandSpec {
    let mut command = cosign_base_command(workspace);
    command.arguments = vec![OsString::from("version"), OsString::from("--json")];
    command
}

fn cosign_verify_command(
    workspace: &CosignWorkspace,
    key_path: &Path,
    verified_reference: &str,
) -> CosignCommandSpec {
    let mut command = cosign_base_command(workspace);
    command.arguments = vec![
        OsString::from("verify"),
        OsString::from("--key"),
        key_path.as_os_str().to_owned(),
        // Plugin packages use an explicitly provisioned public-key trust root.
        // Do not require a Rekor entry for this offline verification policy.
        OsString::from("--insecure-ignore-tlog"),
        OsString::from(verified_reference),
    ];
    command
}

fn cosign_version_matches(stdout: &[u8]) -> bool {
    let Ok(value) = serde_json::from_slice::<serde_json::Value>(stdout) else {
        return false;
    };
    value.get("gitVersion").and_then(serde_json::Value::as_str) == Some(COSIGN_VERIFIER_VERSION)
}

struct CosignProcessOutput {
    success: bool,
    stdout: Vec<u8>,
}

#[async_trait]
trait CosignRunner: Send + Sync {
    async fn run(&self, command: &CosignCommandSpec) -> io::Result<CosignProcessOutput>;
}

#[derive(Default)]
struct SystemCosignRunner {
    egress_proxy: Option<String>,
}

fn cosign_proxy_command(command: &CosignCommandSpec, proxy: Option<&str>) -> CosignCommandSpec {
    let mut environment = command.environment.clone();
    if let Some(proxy) = proxy {
        for name in ["HTTP_PROXY", "HTTPS_PROXY"] {
            environment.push((name.into(), proxy.into()));
        }
        environment.push(("NO_PROXY".into(), "".into()));
    }
    CosignCommandSpec {
        arguments: command.arguments.clone(),
        environment,
        current_directory: command.current_directory.clone(),
    }
}

/// Prove that this service executable can launch its co-located installer and
/// that the installer can launch and validate its co-located Cosign verifier.
#[cfg(feature = "experimental-plugin-revisions")]
pub async fn verify_plugin_runtime() -> io::Result<()> {
    crate::plugin_runtime_companions::verify_plugin_runtime().await
}

#[async_trait]
impl CosignRunner for SystemCosignRunner {
    async fn run(&self, command: &CosignCommandSpec) -> io::Result<CosignProcessOutput> {
        run_cosign_process(
            &crate::plugin_runtime_companions::cosign_verifier_path()?,
            &cosign_proxy_command(command, self.egress_proxy.as_deref()),
            COSIGN_TIMEOUT,
        )
        .await
    }
}

/// Validate the exact co-located Cosign executable used by signature
/// verification without contacting a registry. Release-package smoke tests use
/// this boundary to prove that an extracted installer resolves its companion.
pub async fn verify_cosign_runtime() -> Result<(), PluginDistributionError> {
    let workspace = CosignWorkspace::new(
        "runtime-check.invalid",
        &RegistryCredentials::Anonymous,
        &[],
    )
    .map_err(|_| PluginDistributionError::SignatureVerification)?;
    let runner = SystemCosignRunner::default();
    let version = runner
        .run(&cosign_version_command(&workspace))
        .await
        .map_err(|_| PluginDistributionError::SignatureVerification)?;
    if !version.success || !cosign_version_matches(&version.stdout) {
        return Err(PluginDistributionError::SignatureVerification);
    }
    let mut verify_help = cosign_base_command(&workspace);
    verify_help.arguments = vec!["verify".into(), "--help".into()];
    if !runner
        .run(&verify_help)
        .await
        .map_err(|_| PluginDistributionError::SignatureVerification)?
        .success
    {
        return Err(PluginDistributionError::SignatureVerification);
    }
    Ok(())
}

async fn run_cosign_process(
    program: &Path,
    command: &CosignCommandSpec,
    timeout: Duration,
) -> io::Result<CosignProcessOutput> {
    let result = run_cosign_process_inner(program, command, timeout).await;
    if let Err(error) = &result {
        let reason = if error.kind() == io::ErrorKind::TimedOut {
            "timeout"
        } else {
            "process_io"
        };
        emit_cosign_diagnostic(command, reason, None, error.raw_os_error());
    }
    result
}

fn cosign_stderr_class(bytes: &[u8]) -> &'static str {
    for (pattern, reason) in [
        ("no space left on device", "storage_full"),
        ("permission denied", "permission_denied"),
        (
            "x509: certificate signed by unknown authority",
            "tls_authority",
        ),
        ("no such host", "dns"),
        ("context deadline exceeded", "deadline"),
        ("i/o timeout", "deadline"),
        ("connection refused", "connection_refused"),
        ("network is unreachable", "network_unreachable"),
        ("no matching signatures", "no_matching_signatures"),
    ] {
        if bytes
            .windows(pattern.len())
            .any(|window| window == pattern.as_bytes())
        {
            return reason;
        }
    }
    "unclassified"
}

fn emit_cosign_diagnostic(
    command: &CosignCommandSpec,
    reason: &'static str,
    exit_code: Option<i32>,
    errno: Option<i32>,
) {
    let operation = match command.arguments.first().and_then(|value| value.to_str()) {
        Some("version") => "version",
        Some("verify") => "verify",
        _ => "other",
    };
    eprintln!(
        "{}",
        serde_json::json!({
            "mtc_plugin_install": 1,
            "stage": "install",
            "category": "signature",
            "cosign_operation": operation,
            "stderr_class": reason,
            "exit_code": exit_code,
            "errno": errno,
        })
    );
}

async fn run_cosign_process_inner(
    program: &Path,
    command: &CosignCommandSpec,
    timeout: Duration,
) -> io::Result<CosignProcessOutput> {
    let mut child = tokio::process::Command::new(program);
    child
        .args(&command.arguments)
        .env_clear()
        .envs(command.environment.iter().cloned())
        .current_dir(&command.current_directory)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    let mut child = child.spawn()?;
    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| io::Error::other("cosign stdout unavailable"))?;
    let stderr = child
        .stderr
        .take()
        .ok_or_else(|| io::Error::other("cosign stderr unavailable"))?;
    let stdout_task = tokio::spawn(read_bounded_output(stdout));
    let stderr_task = tokio::spawn(read_bounded_output(stderr));
    let status = match tokio::time::timeout(timeout, child.wait()).await {
        Ok(status) => status?,
        Err(_) => {
            let _ = child.kill().await;
            let _ = child.wait().await;
            // Deterministically join both readers after the child closes
            // its pipe ends. No detached task may retain a verifier pipe
            // or delay temporary workspace cleanup.
            let _ = stdout_task.await;
            let _ = stderr_task.await;
            return Err(io::Error::new(io::ErrorKind::TimedOut, "cosign timed out"));
        }
    };
    let stdout = stdout_task
        .await
        .map_err(|_| io::Error::other("cosign stdout task failed"))??;
    let stderr = stderr_task
        .await
        .map_err(|_| io::Error::other("cosign stderr task failed"))??;
    if !status.success() {
        emit_cosign_diagnostic(command, cosign_stderr_class(&stderr), status.code(), None);
    }
    Ok(CosignProcessOutput {
        success: status.success(),
        stdout,
    })
}

async fn read_bounded_output<R: AsyncRead + Unpin>(reader: R) -> io::Result<Vec<u8>> {
    let mut bytes = Vec::new();
    reader
        .take(MAX_COSIGN_OUTPUT_BYTES + 1)
        .read_to_end(&mut bytes)
        .await?;
    if bytes.len() as u64 > MAX_COSIGN_OUTPUT_BYTES {
        return Err(io::Error::other("cosign output exceeded limit"));
    }
    Ok(bytes)
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ArtifactConfig {
    format_version: u8,
}

#[derive(Debug)]
struct PlannedFile {
    path: PathBuf,
    descriptor: OciDescriptor,
    maximum: u64,
}

#[derive(Debug, Serialize)]
struct InstallReceipt<'a> {
    format_version: u8,
    source: &'a str,
    digest: &'a str,
    signature_policy: &'static str,
}

pub async fn install_plugin_oci(
    options: &InstallPluginOptions,
) -> Result<InstalledPlugin, PluginDistributionError> {
    install_plugin_oci_verified(options)
        .await
        .map(|(installed, _)| installed)
}

/// Trusted in-process boundary; evidence is never part of the public DTO.
pub(crate) async fn install_plugin_oci_verified(
    options: &InstallPluginOptions,
) -> Result<(InstalledPlugin, Option<VerifiedArtifact>), PluginDistributionError> {
    install_plugin_oci_mode(options, false).await
}

async fn install_plugin_oci_mode(
    options: &InstallPluginOptions,
    proof_requested: bool,
) -> Result<(InstalledPlugin, Option<VerifiedArtifact>), PluginDistributionError> {
    if let Some(proxy) = &options.egress_proxy {
        crate::network::validate_frozen_installer_proxy(proxy)
            .map_err(|_| PluginDistributionError::InvalidEgressProxy)?;
    }
    let runner = SystemCosignRunner {
        egress_proxy: egress::proxy_url(
            options.egress_proxy.as_deref(),
            options.egress_proxy_credentials.as_ref(),
        )?,
    };
    if let Some(identity) = &options.cosign_keyless {
        if !options.cosign_public_keys.is_empty() {
            return Err(PluginDistributionError::SignatureVerification);
        }
        return install_plugin_oci_with_verified_result(
            options,
            &CosignKeylessSignatureVerifier {
                identity,
                runner: &runner,
            },
            false,
            proof_requested,
        )
        .await;
    }
    let verifier = CosignPublicKeySignatureVerifier {
        keys: &options.cosign_public_keys,
        runner: &runner,
    };
    install_plugin_oci_with_verified_result(options, &verifier, false, proof_requested).await
}

fn registry_client_config(
    options: &InstallPluginOptions,
    allow_plain_http: bool,
) -> Result<ClientConfig, PluginDistributionError> {
    let proxy = egress::proxy_url(
        options.egress_proxy.as_deref(),
        options.egress_proxy_credentials.as_ref(),
    )?;
    Ok(ClientConfig {
        protocol: if allow_plain_http {
            ClientProtocol::Http
        } else {
            ClientProtocol::Https
        },
        max_concurrent_download: 1,
        read_timeout: Some(Duration::from_secs(60)),
        connect_timeout: Some(Duration::from_secs(10)),
        https_proxy: proxy.clone(),
        http_proxy: proxy.clone(),
        no_proxy: proxy.as_ref().map(|_| String::new()),
        ..Default::default()
    })
}

#[cfg(test)]
async fn install_plugin_oci_with_verifier(
    options: &InstallPluginOptions,
    verifier: &dyn SignatureVerifier,
    allow_plain_http: bool,
) -> Result<InstalledPlugin, PluginDistributionError> {
    install_plugin_oci_with_verified_result(options, verifier, allow_plain_http, false)
        .await
        .map(|(installed, _)| installed)
}

async fn install_plugin_oci_with_verified_result(
    options: &InstallPluginOptions,
    verifier: &dyn SignatureVerifier,
    allow_plain_http: bool,
    proof_requested: bool,
) -> Result<(InstalledPlugin, Option<VerifiedArtifact>), PluginDistributionError> {
    let client_config = registry_client_config(options, allow_plain_http)?;
    if let Some(proxy) = &options.egress_proxy {
        crate::network::validate_frozen_installer_proxy(proxy)
            .map_err(|_| PluginDistributionError::InvalidEgressProxy)?;
    }
    let supplied_reference: Reference = options
        .reference
        .parse()
        .map_err(|_| PluginDistributionError::DigestPinRequired)?;
    let expected_digest = supplied_reference
        .digest()
        .filter(|digest| valid_sha256_digest(digest))
        .ok_or(PluginDistributionError::DigestPinRequired)?;
    let source = format!(
        "{}/{}",
        supplied_reference.registry(),
        supplied_reference.repository()
    );
    if !options.allowed_sources.contains(&source) {
        return Err(PluginDistributionError::SourceDenied);
    }
    // Discard any supplied tag before both verification and pulling. A tag may
    // coexist syntactically with a digest, but it must never influence either
    // operation after the digest policy check succeeds.
    let verified_reference = format!("{source}@{expected_digest}");
    let reference: Reference = verified_reference
        .parse()
        .map_err(|_| PluginDistributionError::DigestPinRequired)?;

    let mut verified_artifact = verifier
        .verify(&verified_reference, expected_digest, &options.credentials)
        .await?;

    let client = Client::try_from(client_config).map_err(|_| PluginDistributionError::Registry)?;
    let auth = options.credentials.oci_auth();
    let (manifest, resolved_digest) = tokio::time::timeout(
        OCI_OPERATION_TIMEOUT,
        client.pull_manifest(&reference, &auth),
    )
    .await
    .map_err(|_| PluginDistributionError::Registry)?
    .map_err(|_| PluginDistributionError::Registry)?;
    if resolved_digest != expected_digest {
        return Err(PluginDistributionError::InvalidArtifact(
            "registry returned a different manifest digest".to_owned(),
        ));
    }
    let OciManifest::Image(manifest) = manifest else {
        return Err(PluginDistributionError::InvalidArtifact(
            "image indexes are not plugin packages".to_owned(),
        ));
    };
    let files = validate_artifact_manifest(&manifest)?;

    prepare_plugin_root(&options.plugin_root).await?;
    let staging_path = options
        .plugin_root
        .join(format!(".mtc-plugin-staging-{}", Uuid::now_v7()));
    tokio::fs::create_dir(&staging_path)
        .await
        .map_err(|_| PluginDistributionError::Storage)?;
    let staging = StagingGuard::new(staging_path.clone());

    let config = pull_config(&client, &reference, &manifest.config).await?;
    if config.format_version != 1 {
        return Err(PluginDistributionError::InvalidArtifact(
            "unsupported plugin artifact format version".to_owned(),
        ));
    }
    for file in &files {
        pull_file(&client, &reference, file, &staging_path).await?;
    }

    let package = validate_plugin_package(&staging_path)
        .map_err(|error| PluginDistributionError::InvalidPackage(error.to_string()))?;
    validate_manifest_layer_relationships(&package, &files)?;
    write_receipt(
        &staging_path,
        &source,
        expected_digest,
        if options.cosign_keyless.is_some() {
            "cosign-keyless"
        } else {
            "cosign-public-key"
        },
    )
    .await?;
    sync_directory(&staging_path).await?;
    if proof_requested && let Some(evidence) = verified_artifact.as_mut() {
        evidence.signed_tree = Some(verified_signed_tree(
            &staging_path,
            &files,
            &source,
            expected_digest,
        )?);
    }

    let target = options.plugin_root.join(&package.id);
    let publication_root = options.plugin_root.clone();
    let publication_staging = staging_path.clone();
    let publication_id = package.id.clone();
    let allow_portable_publication = options.allow_portable_publication;
    let (publication, mut staging) = tokio::task::spawn_blocking(move || {
        let result = atomic_noreplace_rename(
            &publication_root,
            &publication_staging,
            &publication_id,
            allow_portable_publication,
        );
        (result, staging)
    })
    .await
    .map_err(|_| PluginDistributionError::Storage)?;
    match publication {
        Ok(true) => staging.disarm(),
        Ok(false) => {}
        Err(PluginDistributionError::TargetExists) => {
            // A registration failure may follow a successful install. Reverify
            // the signed artifact above, then compare every installed byte with
            // this verified staging tree. A receipt alone is not authorization.
            let existing = target.clone();
            let verified = staging_path.clone();
            let equal =
                tokio::task::spawn_blocking(move || identical_packages(&existing, &verified))
                    .await
                    .map_err(|_| PluginDistributionError::Storage)??;
            if !equal {
                return Err(PluginDistributionError::TargetExists);
            }
        }
        Err(error) => return Err(error),
    }
    sync_directory(&options.plugin_root).await?;

    Ok((
        InstalledPlugin {
            id: package.id,
            version: package.version,
            digest: expected_digest.to_owned(),
            source,
            path: target,
        },
        verified_artifact,
    ))
}

#[cfg(unix)]
fn package_fingerprint(
    root: &Path,
) -> Result<std::collections::BTreeMap<PathBuf, Vec<u8>>, PluginDistributionError> {
    let directory = crate::plugin_publication::directory_fd(root)
        .map_err(|_| PluginDistributionError::Storage)?;
    package_fingerprint_at(&directory)
}

#[cfg(windows)]
fn package_fingerprint(
    root: &Path,
) -> Result<std::collections::BTreeMap<PathBuf, Vec<u8>>, PluginDistributionError> {
    let directory =
        crate::windows_dir::open_directory(root).map_err(|_| PluginDistributionError::Storage)?;
    package_fingerprint_windows(&directory, PathBuf::new())
}

#[cfg(unix)]
fn package_fingerprint_at(
    root: &rustix::fd::OwnedFd,
) -> Result<std::collections::BTreeMap<PathBuf, Vec<u8>>, PluginDistributionError> {
    use rustix::fs::{Dir, Mode, OFlags, openat};
    use sha2::{Digest, Sha256};
    use std::os::unix::ffi::OsStrExt;
    use std::{collections::BTreeMap, io::Read};
    let first = openat(
        root,
        ".",
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::empty(),
    )
    .map_err(|_| PluginDistributionError::Storage)?;
    let mut pending = vec![(PathBuf::new(), std::fs::File::from(first))];
    let mut result = BTreeMap::new();
    let mut total = 0u64;
    let mut entries = 0usize;
    while let Some((relative, file)) = pending.pop() {
        let metadata = file
            .metadata()
            .map_err(|_| PluginDistributionError::Storage)?;
        if relative.as_os_str().len() > MAX_PATH_BYTES {
            return Err(PluginDistributionError::TargetExists);
        }
        if metadata.is_dir() {
            for entry in Dir::read_from(&file).map_err(|_| PluginDistributionError::Storage)? {
                let entry = entry.map_err(|_| PluginDistributionError::Storage)?;
                let name = entry.file_name().to_bytes();
                if name == b"." || name == b".." {
                    continue;
                }
                entries += 1;
                if entries > MAX_FILES * MAX_PATH_BYTES {
                    return Err(PluginDistributionError::TargetExists);
                }
                let name = std::ffi::OsStr::from_bytes(name);
                let child = openat(
                    &file,
                    name,
                    OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC | OFlags::NONBLOCK,
                    Mode::empty(),
                )
                .map_err(|error| {
                    if matches!(error, rustix::io::Errno::LOOP | rustix::io::Errno::NOTDIR) {
                        PluginDistributionError::TargetExists
                    } else {
                        PluginDistributionError::Storage
                    }
                })?;
                if pending.len() >= MAX_FILES * 2 {
                    return Err(PluginDistributionError::TargetExists);
                }
                pending.push((relative.join(name), std::fs::File::from(child)));
            }
        } else if metadata.is_file() {
            if result.len() > MAX_FILES || metadata.len() > MAX_WASM_BYTES {
                return Err(PluginDistributionError::TargetExists);
            }
            let mut reader = file.take(MAX_WASM_BYTES + 1);
            let mut hash = Sha256::new();
            let mut buffer = [0u8; 65536];
            loop {
                let count = reader
                    .read(&mut buffer)
                    .map_err(|_| PluginDistributionError::Storage)?;
                if count == 0 {
                    break;
                }
                total += count as u64;
                if total > MAX_TOTAL_BYTES + 16 * 1024 {
                    return Err(PluginDistributionError::TargetExists);
                }
                hash.update(&buffer[..count]);
            }
            result.insert(relative, hash.finalize().to_vec());
        } else {
            return Err(PluginDistributionError::TargetExists);
        }
    }
    Ok(result)
}

#[cfg(windows)]
fn package_fingerprint_windows(
    root: &crate::windows_dir::Directory,
    start: PathBuf,
) -> Result<std::collections::BTreeMap<PathBuf, Vec<u8>>, PluginDistributionError> {
    use sha2::{Digest, Sha256};
    use std::{collections::BTreeMap, io::Read};
    let mut pending = vec![(
        start,
        root.try_clone()
            .map_err(|_| PluginDistributionError::Storage)?,
    )];
    let mut result = BTreeMap::new();
    let mut total = 0u64;
    let mut entries = 0usize;
    while let Some((relative, directory)) = pending.pop() {
        if relative.as_os_str().as_encoded_bytes().len() > MAX_PATH_BYTES {
            return Err(PluginDistributionError::TargetExists);
        }
        for name in crate::windows_dir::read_names(&directory)
            .map_err(|_| PluginDistributionError::Storage)?
        {
            if crate::windows_dir::ensure_component(name.as_os_str()).is_err() {
                return Err(PluginDistributionError::TargetExists);
            }
            entries += 1;
            if entries > MAX_FILES * MAX_PATH_BYTES {
                return Err(PluginDistributionError::TargetExists);
            }
            let child_path = relative.join(&name);
            if !relative.as_os_str().is_empty() && child_path.parent() != Some(relative.as_path()) {
                return Err(PluginDistributionError::TargetExists);
            }
            match crate::windows_dir::open_subdir(&directory, name.as_os_str()) {
                Ok(child) => {
                    if pending.len() >= MAX_FILES * 2 {
                        return Err(PluginDistributionError::TargetExists);
                    }
                    pending.push((child_path, child));
                }
                Err(error) if crate::windows_dir::is_reparse_refusal(&error) => {
                    return Err(PluginDistributionError::TargetExists);
                }
                Err(_) => {
                    let file = crate::windows_dir::open_file(&directory, name.as_os_str())
                        .map_err(|error| {
                            if crate::windows_dir::is_reparse_refusal(&error) {
                                PluginDistributionError::TargetExists
                            } else {
                                PluginDistributionError::Storage
                            }
                        })?;
                    if result.len() > MAX_FILES {
                        return Err(PluginDistributionError::TargetExists);
                    }
                    let mut reader = file.take(MAX_WASM_BYTES + 1);
                    let mut hash = Sha256::new();
                    let mut buffer = [0u8; 65536];
                    loop {
                        let count = reader
                            .read(&mut buffer)
                            .map_err(|_| PluginDistributionError::Storage)?;
                        if count == 0 {
                            break;
                        }
                        total += count as u64;
                        if total > MAX_TOTAL_BYTES + 16 * 1024 {
                            return Err(PluginDistributionError::TargetExists);
                        }
                        hash.update(&buffer[..count]);
                    }
                    result.insert(child_path, hash.finalize().to_vec());
                }
            }
        }
    }
    Ok(result)
}

/// Derive authority from the verified OCI descriptors, then compare nofollow
/// opened staging files. The host receipt is derived separately, never signed.
fn verified_signed_tree(
    staging: &Path,
    files: &[PlannedFile],
    source: &str,
    digest: &str,
) -> Result<std::collections::BTreeMap<PathBuf, Vec<u8>>, PluginDistributionError> {
    use sha2::{Digest, Sha256};
    let mut expected = std::collections::BTreeMap::new();
    for file in files {
        if !valid_sha256_digest(&file.descriptor.digest) {
            return Err(PluginDistributionError::SignatureVerification);
        }
        let bytes = file.descriptor.digest[7..]
            .as_bytes()
            .chunks_exact(2)
            .map(|pair| {
                std::str::from_utf8(pair)
                    .ok()
                    .and_then(|s| u8::from_str_radix(s, 16).ok())
                    .ok_or(PluginDistributionError::SignatureVerification)
            })
            .collect::<Result<Vec<_>, _>>()?;
        if expected.insert(file.path.clone(), bytes).is_some() {
            return Err(PluginDistributionError::SignatureVerification);
        }
    }
    let receipt = serde_json::to_vec_pretty(&InstallReceipt {
        format_version: 1,
        source,
        digest,
        signature_policy: "cosign-keyless",
    })
    .map_err(|_| PluginDistributionError::Storage)?;
    expected.insert(
        PathBuf::from(".mtc-oci-install.json"),
        Sha256::digest(receipt).to_vec(),
    );
    if package_fingerprint(staging)? != expected {
        return Err(PluginDistributionError::SignatureVerification);
    }
    Ok(expected)
}

fn identical_packages(left: &Path, right: &Path) -> Result<bool, PluginDistributionError> {
    Ok(package_fingerprint(left)? == package_fingerprint(right)?)
}

#[cfg(unix)]
fn portable_publish(
    root: &Path,
    staging: &Path,
    plugin_id: &str,
) -> Result<bool, PluginDistributionError> {
    use crate::plugin_publication::{claim_directory, link_file_at, report_io, sync_directory};
    let target = root.join(plugin_id);
    let expected = package_fingerprint(staging)?;
    // Bind ownership to ALL verified bytes, including the source/digest/trust receipt.
    use sha2::{Digest, Sha256};
    let mut digest = Sha256::new();
    for (path, hash) in &expected {
        digest.update(path.as_os_str().as_encoded_bytes());
        digest.update([0]);
        digest.update(hash);
    }
    let owner = digest.finalize();
    let publish = || -> std::io::Result<()> {
        let directory = claim_directory(&target, &owner)?;
        for relative in expected
            .keys()
            .filter(|path| path.as_path() != Path::new("plugin.json"))
        {
            link_file_at(&staging.join(relative), &directory, relative)?;
        }
        // No extra or mismatched files may become executable with this manifest.
        let mut actual =
            package_fingerprint_at(&directory).map_err(|_| std::io::ErrorKind::AlreadyExists)?;
        let mut required = expected.clone();
        actual.remove(Path::new("plugin.json"));
        required.remove(Path::new("plugin.json"));
        if actual != required {
            return Err(std::io::ErrorKind::AlreadyExists.into());
        }
        // The loader requires plugin.json. Publish it only after every payload
        // and receipt directory entry is durable; concurrent resumes are identical.
        link_file_at(
            &staging.join("plugin.json"),
            &directory,
            Path::new("plugin.json"),
        )?;
        rustix::fs::fsync(&directory)?;
        claim_directory(&target, &owner)?;
        sync_directory(root)
    };
    publish().map_err(|error| {
        report_io("package_publish", &error);
        if error.kind() == std::io::ErrorKind::AlreadyExists {
            PluginDistributionError::TargetExists
        } else {
            PluginDistributionError::Storage
        }
    })?;
    Ok(false) // Staging was linked, not moved: its guard must still clean it.
}

#[cfg(target_os = "linux")]
fn atomic_noreplace_rename(
    root: &Path,
    staging: &Path,
    plugin_id: &str,
    allow_portable_publication: bool,
) -> Result<bool, PluginDistributionError> {
    use rustix::fs::{Mode, OFlags, RenameFlags, open, renameat_with};

    let staging_name = staging
        .file_name()
        .ok_or(PluginDistributionError::Storage)?;
    let directory = open(
        root,
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC,
        Mode::empty(),
    )
    .map_err(|_| PluginDistributionError::Storage)?;
    finish_package_rename(
        root,
        staging,
        plugin_id,
        allow_portable_publication,
        renameat_with(
            &directory,
            staging_name,
            &directory,
            plugin_id,
            RenameFlags::NOREPLACE,
        ),
    )
}

#[cfg(target_os = "linux")]
fn finish_package_rename(
    root: &Path,
    staging: &Path,
    plugin_id: &str,
    allow_portable_publication: bool,
    result: Result<(), rustix::io::Errno>,
) -> Result<bool, PluginDistributionError> {
    match result {
        Ok(()) => Ok(true),
        Err(error)
            if allow_portable_publication
                && crate::plugin_publication::unsupported_rename(error) =>
        {
            portable_publish(root, staging, plugin_id)
        }
        Err(error) => {
            crate::plugin_publication::report_io("package_rename", &error.into());
            Err(if error == rustix::io::Errno::EXIST {
                PluginDistributionError::TargetExists
            } else {
                PluginDistributionError::Storage
            })
        }
    }
}

#[cfg(windows)]
fn portable_publish(
    root: &Path,
    staging: &Path,
    plugin_id: &str,
) -> Result<bool, PluginDistributionError> {
    use crate::plugin_publication::{claim_directory, link_file_at, report_io, sync_directory};
    use sha2::{Digest, Sha256};
    let target = root.join(plugin_id);
    let expected = package_fingerprint(staging)?;
    let mut digest = Sha256::new();
    for (path, hash) in &expected {
        digest.update(path.as_os_str().as_encoded_bytes());
        digest.update([0]);
        digest.update(hash);
    }
    let owner = digest.finalize();
    let publish = || -> std::io::Result<()> {
        let directory = claim_directory(&target, &owner)?;
        for relative in expected
            .keys()
            .filter(|path| path.as_path() != Path::new("plugin.json"))
        {
            link_file_at(&staging.join(relative), &directory, relative)?;
        }
        let mut actual = package_fingerprint_windows(&directory, PathBuf::new())
            .map_err(|_| std::io::ErrorKind::AlreadyExists)?;
        let mut required = expected.clone();
        actual.remove(Path::new("plugin.json"));
        required.remove(Path::new("plugin.json"));
        if actual != required {
            return Err(std::io::ErrorKind::AlreadyExists.into());
        }
        link_file_at(
            &staging.join("plugin.json"),
            &directory,
            Path::new("plugin.json"),
        )?;
        directory.sync()?;
        claim_directory(&target, &owner)?;
        sync_directory(root)
    };
    publish().map_err(|error| {
        report_io("package_publish", &error);
        if error.kind() == std::io::ErrorKind::AlreadyExists {
            PluginDistributionError::TargetExists
        } else {
            PluginDistributionError::Storage
        }
    })?;
    Ok(false)
}

#[cfg(windows)]
fn atomic_noreplace_rename(
    root: &Path,
    staging: &Path,
    plugin_id: &str,
    allow_portable_publication: bool,
) -> Result<bool, PluginDistributionError> {
    use std::ffi::OsStr;
    let staging_name = staging
        .file_name()
        .ok_or(PluginDistributionError::Storage)?;
    let plugin_name = OsStr::new(plugin_id);
    if crate::windows_dir::ensure_component(staging_name).is_err()
        || crate::windows_dir::ensure_component(plugin_name).is_err()
    {
        return Err(PluginDistributionError::Storage);
    }
    let parent = crate::windows_dir::open_writable_directory(root)
        .map_err(|_| PluginDistributionError::Storage)?;
    match crate::windows_dir::rename_noreplace(&parent, staging_name, &parent, plugin_name) {
        Ok(()) => Ok(true),
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
            Err(PluginDistributionError::TargetExists)
        }
        Err(error)
            if allow_portable_publication && crate::windows_dir::rename_unsupported(&error) =>
        {
            portable_publish(root, staging, plugin_id)
        }
        Err(error) => {
            crate::plugin_publication::report_io("package_rename", &error);
            Err(PluginDistributionError::Storage)
        }
    }
}

#[cfg(not(any(target_os = "linux", windows)))]
fn atomic_noreplace_rename(
    _root: &Path,
    _staging: &Path,
    _plugin_id: &str,
    _allow_portable_publication: bool,
) -> Result<bool, PluginDistributionError> {
    // The production target is K8s/Linux. Refuse an emulated check-then-rename
    // on platforms without Linux renameat2 instead of silently permitting a
    // target-replacement race.
    Err(PluginDistributionError::Storage)
}

fn valid_sha256_digest(digest: &str) -> bool {
    let Some(value) = digest.strip_prefix("sha256:") else {
        return false;
    };
    value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

fn validate_artifact_manifest(
    manifest: &oci_client::manifest::OciImageManifest,
) -> Result<Vec<PlannedFile>, PluginDistributionError> {
    if manifest.schema_version != 2
        || manifest.artifact_type.as_deref() != Some(PLUGIN_ARTIFACT_MEDIA_TYPE)
        || manifest.config.media_type != PLUGIN_CONFIG_MEDIA_TYPE
        || manifest.config.size < 0
        || manifest.config.size as u64 > MAX_CONFIG_BYTES
        || manifest.subject.is_some()
    {
        return Err(PluginDistributionError::InvalidArtifact(
            "unsupported artifact manifest or config".to_owned(),
        ));
    }
    if manifest.layers.is_empty() || manifest.layers.len() > MAX_FILES {
        return Err(PluginDistributionError::InvalidArtifact(format!(
            "plugin packages must contain 1 to {MAX_FILES} files"
        )));
    }
    let mut paths = BTreeSet::new();
    let mut manifest_count = 0;
    let mut wasm_count = 0;
    let mut total = manifest.config.size as u64;
    let mut files = Vec::with_capacity(manifest.layers.len());
    for descriptor in &manifest.layers {
        let title = descriptor
            .annotations
            .as_ref()
            .and_then(|annotations| annotations.get(OCI_TITLE_ANNOTATION))
            .ok_or_else(|| {
                PluginDistributionError::InvalidArtifact(
                    "every layer needs an OCI title annotation".to_owned(),
                )
            })?;
        let path = validate_relative_path(title)?;
        if !paths.insert(path.clone()) {
            return Err(PluginDistributionError::InvalidArtifact(
                "duplicate package file path".to_owned(),
            ));
        }
        let maximum = match descriptor.media_type.as_str() {
            PLUGIN_MANIFEST_MEDIA_TYPE if title == "plugin.json" => {
                manifest_count += 1;
                MAX_MANIFEST_BYTES
            }
            PLUGIN_WASM_MEDIA_TYPE if title.ends_with(".wasm") => {
                wasm_count += 1;
                MAX_WASM_BYTES
            }
            PLUGIN_ASSET_MEDIA_TYPE if title != "plugin.json" && !title.ends_with(".wasm") => {
                MAX_ASSET_BYTES
            }
            _ => {
                return Err(PluginDistributionError::InvalidArtifact(
                    "layer media type does not match its package file".to_owned(),
                ));
            }
        };
        if descriptor.size < 0 || descriptor.size as u64 > maximum {
            return Err(PluginDistributionError::InvalidArtifact(
                "package file exceeds its size limit".to_owned(),
            ));
        }
        total = total.checked_add(descriptor.size as u64).ok_or_else(|| {
            PluginDistributionError::InvalidArtifact("package is too large".into())
        })?;
        files.push(PlannedFile {
            path,
            descriptor: descriptor.clone(),
            // Enforce the signed descriptor size while streaming, not only the
            // wider media-type ceiling. A registry cannot consume extra disk
            // and fail only after the complete oversized response arrives.
            maximum: descriptor.size as u64,
        });
    }
    if manifest_count != 1 || wasm_count > 1 || total > MAX_TOTAL_BYTES {
        return Err(PluginDistributionError::InvalidArtifact(
            "plugin package file set is invalid or too large".to_owned(),
        ));
    }
    Ok(files)
}

fn validate_relative_path(value: &str) -> Result<PathBuf, PluginDistributionError> {
    if value.is_empty()
        || value.len() > MAX_PATH_BYTES
        || value == ".mtc-oci-install.json"
        || value.starts_with('/')
        || value.ends_with('/')
        || value.contains('\0')
        || value.contains('\\')
        || value
            .split('/')
            .any(|component| component.is_empty() || component == "." || component == "..")
    {
        return Err(PluginDistributionError::InvalidArtifact(
            "package file path is unsafe".to_owned(),
        ));
    }
    Ok(PathBuf::from(value))
}

async fn pull_config(
    client: &Client,
    reference: &Reference,
    descriptor: &OciDescriptor,
) -> Result<ArtifactConfig, PluginDistributionError> {
    let mut buffer = BoundedBuffer::new(descriptor.size as u64);
    tokio::time::timeout(
        OCI_OPERATION_TIMEOUT,
        client.pull_blob(reference, descriptor, &mut buffer),
    )
    .await
    .map_err(|_| PluginDistributionError::Registry)?
    .map_err(|_| PluginDistributionError::Registry)?;
    if buffer.bytes.len() as i64 != descriptor.size {
        return Err(PluginDistributionError::InvalidArtifact(
            "config size does not match its descriptor".to_owned(),
        ));
    }
    serde_json::from_slice(&buffer.bytes).map_err(|_| {
        PluginDistributionError::InvalidArtifact("plugin artifact config is invalid".to_owned())
    })
}

async fn pull_file(
    client: &Client,
    reference: &Reference,
    file: &PlannedFile,
    staging: &Path,
) -> Result<(), PluginDistributionError> {
    let destination = staging.join(&file.path);
    if let Some(parent) = destination.parent() {
        tokio::fs::create_dir_all(parent)
            .await
            .map_err(|_| PluginDistributionError::Storage)?;
    }
    let output = tokio::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&destination)
        .await
        .map_err(|_| PluginDistributionError::Storage)?;
    let mut output = BoundedFile::new(output, file.maximum);
    tokio::time::timeout(
        OCI_OPERATION_TIMEOUT,
        client.pull_blob(reference, &file.descriptor, &mut output),
    )
    .await
    .map_err(|_| PluginDistributionError::Registry)?
    .map_err(|_| PluginDistributionError::Registry)?;
    if output.written != file.descriptor.size as u64 {
        return Err(PluginDistributionError::InvalidArtifact(
            "file size does not match its descriptor".to_owned(),
        ));
    }
    output
        .file
        .sync_all()
        .await
        .map_err(|_| PluginDistributionError::Storage)
}

fn validate_manifest_layer_relationships(
    manifest: &PluginManifest,
    files: &[PlannedFile],
) -> Result<(), PluginDistributionError> {
    let wasm_layers = files
        .iter()
        .filter(|file| file.descriptor.media_type == PLUGIN_WASM_MEDIA_TYPE)
        .map(|file| file.path.to_string_lossy().into_owned())
        .collect::<Vec<_>>();
    match (&manifest.wasm, wasm_layers.as_slice()) {
        (None, []) => Ok(()),
        (Some(expected), [actual]) if expected == actual => Ok(()),
        _ => Err(PluginDistributionError::InvalidArtifact(
            "manifest wasm path does not match the OCI wasm layer".to_owned(),
        )),
    }?;
    let asset_layers = files
        .iter()
        .filter(|file| file.descriptor.media_type == PLUGIN_ASSET_MEDIA_TYPE)
        .map(|file| file.path.to_string_lossy().into_owned())
        .collect::<BTreeSet<_>>();
    if manifest
        .contributions
        .operator_ui
        .iter()
        .filter_map(|contribution| contribution.module_entry.as_ref())
        .any(|entry| !asset_layers.contains(entry))
    {
        return Err(PluginDistributionError::InvalidArtifact(
            "manifest operator UI module must use a plugin asset layer".to_owned(),
        ));
    }
    Ok(())
}

async fn prepare_plugin_root(root: &Path) -> Result<(), PluginDistributionError> {
    tokio::fs::create_dir_all(root)
        .await
        .map_err(|_| PluginDistributionError::Storage)?;
    let metadata = tokio::fs::symlink_metadata(root)
        .await
        .map_err(|_| PluginDistributionError::Storage)?;
    if !metadata.is_dir() || metadata.file_type().is_symlink() {
        return Err(PluginDistributionError::Storage);
    }
    Ok(())
}

async fn write_receipt(
    staging: &Path,
    source: &str,
    digest: &str,
    signature_policy: &'static str,
) -> Result<(), PluginDistributionError> {
    let bytes = serde_json::to_vec_pretty(&InstallReceipt {
        format_version: 1,
        source,
        digest,
        signature_policy,
    })
    .map_err(|_| PluginDistributionError::Storage)?;
    let receipt = staging.join(".mtc-oci-install.json");
    let mut output = tokio::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(receipt)
        .await
        .map_err(|_| PluginDistributionError::Storage)?;
    tokio::io::AsyncWriteExt::write_all(&mut output, &bytes)
        .await
        .map_err(|_| PluginDistributionError::Storage)?;
    output
        .sync_all()
        .await
        .map_err(|_| PluginDistributionError::Storage)
}

async fn sync_directory(path: &Path) -> Result<(), PluginDistributionError> {
    let directory = tokio::fs::File::open(path)
        .await
        .map_err(|_| PluginDistributionError::Storage)?;
    directory
        .sync_all()
        .await
        .map_err(|_| PluginDistributionError::Storage)
}

struct StagingGuard {
    path: Option<PathBuf>,
}

impl StagingGuard {
    fn new(path: PathBuf) -> Self {
        Self { path: Some(path) }
    }

    fn disarm(&mut self) {
        self.path = None;
    }
}

impl Drop for StagingGuard {
    fn drop(&mut self) {
        if let Some(path) = self.path.take() {
            let _ = std::fs::remove_dir_all(path);
        }
    }
}

struct BoundedBuffer {
    bytes: Vec<u8>,
    maximum: u64,
}

impl BoundedBuffer {
    fn new(maximum: u64) -> Self {
        Self {
            bytes: Vec::new(),
            maximum,
        }
    }
}

impl AsyncWrite for BoundedBuffer {
    fn poll_write(
        mut self: Pin<&mut Self>,
        _context: &mut Context<'_>,
        buffer: &[u8],
    ) -> Poll<Result<usize, io::Error>> {
        if self.bytes.len() as u64 + buffer.len() as u64 > self.maximum {
            return Poll::Ready(Err(io::Error::other("bounded buffer exceeded")));
        }
        self.bytes.extend_from_slice(buffer);
        Poll::Ready(Ok(buffer.len()))
    }

    fn poll_flush(self: Pin<&mut Self>, _context: &mut Context<'_>) -> Poll<Result<(), io::Error>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(
        self: Pin<&mut Self>,
        _context: &mut Context<'_>,
    ) -> Poll<Result<(), io::Error>> {
        Poll::Ready(Ok(()))
    }
}

struct BoundedFile {
    file: tokio::fs::File,
    maximum: u64,
    written: u64,
}

impl BoundedFile {
    fn new(file: tokio::fs::File, maximum: u64) -> Self {
        Self {
            file,
            maximum,
            written: 0,
        }
    }
}

impl AsyncWrite for BoundedFile {
    fn poll_write(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffer: &[u8],
    ) -> Poll<Result<usize, io::Error>> {
        if self.written + buffer.len() as u64 > self.maximum {
            return Poll::Ready(Err(io::Error::other("bounded file exceeded")));
        }
        match Pin::new(&mut self.file).poll_write(context, buffer) {
            Poll::Ready(Ok(written)) => {
                self.written += written as u64;
                Poll::Ready(Ok(written))
            }
            other => other,
        }
    }

    fn poll_flush(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
    ) -> Poll<Result<(), io::Error>> {
        Pin::new(&mut self.file).poll_flush(context)
    }

    fn poll_shutdown(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
    ) -> Poll<Result<(), io::Error>> {
        Pin::new(&mut self.file).poll_shutdown(context)
    }
}

#[cfg(test)]
mod tests;
