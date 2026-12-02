#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;
use std::{ffi::OsString, sync::Mutex};

use sha2::{Digest, Sha256};
use tempfile::TempDir;
use wiremock::{
    Mock, MockServer, ResponseTemplate,
    matchers::{method, path},
};

use super::*;

fn private_permission_bits(path: &std::path::Path) -> std::io::Result<u32> {
    #[cfg(unix)]
    {
        Ok(std::fs::metadata(path)?.permissions().mode() & 0o777)
    }
    #[cfg(not(unix))]
    {
        let _ = path;
        Ok(0)
    }
}

#[test]
fn cosign_proxy_environment_is_explicit_and_has_no_bypass() {
    let command = CosignCommandSpec {
        arguments: vec!["verify".into()],
        environment: vec![],
        current_directory: PathBuf::from("/tmp"),
    };
    let proxy = "socks5h://100.64.0.2:1080";
    let proxied = cosign_proxy_command(&command, Some(proxy));
    assert_eq!(
        proxied.environment,
        vec![
            ("HTTP_PROXY".into(), proxy.into()),
            ("HTTPS_PROXY".into(), proxy.into()),
            ("NO_PROXY".into(), "".into())
        ]
    );
    assert!(cosign_proxy_command(&command, None).environment.is_empty());
    assert_eq!(proxied.arguments, command.arguments);
}

#[tokio::test]
async fn invalid_installation_proxy_rejects_before_registry_or_storage() {
    let (_server, _directory, mut artifact) = mock_artifact("plugin.json", &plugin_json()).await;
    artifact.options.egress_proxy = Some("socks5h://secret:token@100.64.0.2:1080".into());
    assert!(matches!(
        install_plugin_oci_with_verifier(&artifact.options, &AcceptSignature, true).await,
        Err(PluginDistributionError::InvalidEgressProxy)
    ));
    assert!(!artifact.options.plugin_root.exists());
}

#[test]
fn cosign_stderr_projection_returns_only_fixed_classes() {
    assert_eq!(
        cosign_stderr_class(b"secret-token no space left on device /private/path"),
        "storage_full"
    );
    assert_eq!(
        cosign_stderr_class(b"x509: certificate signed by unknown authority: secret"),
        "tls_authority"
    );
    assert_eq!(
        cosign_stderr_class(b"registry credential secret/private/path"),
        "unclassified"
    );
    assert_eq!(cosign_stderr_class(b""), "unclassified");
}

#[cfg(target_os = "linux")]
#[test]
fn unsupported_rename_publishes_verified_tree_without_replacement_and_resumes() {
    let directory = TempDir::new().unwrap();
    let staging = directory.path().join(".staging");
    std::fs::create_dir(&staging).unwrap();
    std::fs::write(staging.join("plugin.json"), b"verified manifest").unwrap();
    std::fs::write(staging.join("guest.wasm"), b"verified wasm").unwrap();
    std::fs::create_dir(staging.join("assets")).unwrap();
    std::fs::write(staging.join("assets/panel.js"), b"verified asset").unwrap();
    std::fs::write(
        staging.join(".mtc-oci-install.json"),
        b"signed digest receipt",
    )
    .unwrap();
    for errno in [
        rustix::io::Errno::INVAL,
        rustix::io::Errno::NOSYS,
        rustix::io::Errno::OPNOTSUPP,
    ] {
        assert!(
            !finish_package_rename(directory.path(), &staging, "plugin", true, Err(errno)).unwrap()
        );
        assert!(identical_packages(&directory.path().join("plugin"), &staging).unwrap());
        assert!(staging.exists()); // Caller must retain its cleanup guard.
    }
    // Simulate interruption before the only loader completion marker.
    std::fs::remove_file(directory.path().join("plugin/plugin.json")).unwrap();
    assert!(!directory.path().join("plugin/plugin.json").exists());
    portable_publish(directory.path(), &staging, "plugin").unwrap();
    assert!(identical_packages(&directory.path().join("plugin"), &staging).unwrap());
    std::fs::remove_file(staging.join("guest.wasm")).unwrap();
    std::fs::write(staging.join("guest.wasm"), b"different signed package").unwrap();
    assert!(matches!(
        portable_publish(directory.path(), &staging, "plugin"),
        Err(PluginDistributionError::TargetExists)
    ));
    assert_eq!(
        std::fs::read(directory.path().join("plugin/guest.wasm")).unwrap(),
        b"verified wasm"
    );
    // A foreign target, including an empty directory, is never adopted.
    let foreign = directory.path().join("foreign");
    std::fs::create_dir(&foreign).unwrap();
    assert!(matches!(
        portable_publish(directory.path(), &staging, "foreign"),
        Err(PluginDistributionError::TargetExists)
    ));
    assert_eq!(std::fs::read_dir(&foreign).unwrap().count(), 0);
    assert!(matches!(
        finish_package_rename(
            directory.path(),
            &staging,
            "denied",
            true,
            Err(rustix::io::Errno::ACCESS)
        ),
        Err(PluginDistributionError::Storage)
    ));
    assert!(!directory.path().join("denied").exists());
    assert!(matches!(
        finish_package_rename(
            directory.path(),
            &staging,
            "legacy",
            false,
            Err(rustix::io::Errno::OPNOTSUPP)
        ),
        Err(PluginDistributionError::Storage)
    ));
    assert!(!directory.path().join("legacy").exists());
}

struct AcceptSignature;

#[async_trait]
impl SignatureVerifier for AcceptSignature {
    async fn verify(
        &self,
        _reference: &str,
        _expected_digest: &str,
        _credentials: &RegistryCredentials,
    ) -> Result<Option<VerifiedArtifact>, PluginDistributionError> {
        Ok(None)
    }
}

struct RejectSignature;

#[async_trait]
impl SignatureVerifier for RejectSignature {
    async fn verify(
        &self,
        _reference: &str,
        _expected_digest: &str,
        _credentials: &RegistryCredentials,
    ) -> Result<Option<VerifiedArtifact>, PluginDistributionError> {
        Err(PluginDistributionError::SignatureVerification)
    }
}

#[derive(Clone)]
struct ObservedCosignInvocation {
    arguments: Vec<OsString>,
    environment: Vec<(OsString, OsString)>,
    current_directory: PathBuf,
    current_directory_mode: u32,
    docker_config: Vec<u8>,
    docker_config_mode: u32,
    key_path: Option<PathBuf>,
    key_mode: Option<u32>,
}

struct PolicyCosignRunner {
    accepted_key: Vec<u8>,
    accepted_reference: String,
    version: &'static str,
    invocations: Mutex<Vec<ObservedCosignInvocation>>,
}

impl PolicyCosignRunner {
    fn new(accepted_key: &[u8], accepted_reference: String) -> Self {
        Self {
            accepted_key: accepted_key.to_vec(),
            accepted_reference,
            version: COSIGN_VERIFIER_VERSION,
            invocations: Mutex::new(Vec::new()),
        }
    }

    fn with_version(mut self, version: &'static str) -> Self {
        self.version = version;
        self
    }
}

#[async_trait]
impl CosignRunner for PolicyCosignRunner {
    async fn run(&self, command: &CosignCommandSpec) -> io::Result<CosignProcessOutput> {
        let docker_config_directory = command
            .environment
            .iter()
            .find(|(name, _)| name == "DOCKER_CONFIG")
            .map(|(_, value)| PathBuf::from(value))
            .expect("DOCKER_CONFIG");
        let docker_config_path = docker_config_directory.join("config.json");
        let key_path = command
            .arguments
            .iter()
            .position(|argument| argument == "--key")
            .map(|position| PathBuf::from(&command.arguments[position + 1]));
        let observed = ObservedCosignInvocation {
            arguments: command.arguments.clone(),
            environment: command.environment.clone(),
            current_directory: command.current_directory.clone(),
            current_directory_mode: private_permission_bits(&command.current_directory)?,
            docker_config: std::fs::read(&docker_config_path)?,
            docker_config_mode: private_permission_bits(&docker_config_path)?,
            key_mode: key_path
                .as_ref()
                .map(|path| private_permission_bits(path))
                .transpose()?,
            key_path: key_path.clone(),
        };
        self.invocations
            .lock()
            .expect("invocation lock")
            .push(observed);

        if command.arguments.first() == Some(&OsString::from("version")) {
            return Ok(CosignProcessOutput {
                success: true,
                stdout: serde_json::to_vec(&serde_json::json!({
                    "gitVersion": self.version
                }))?,
            });
        }
        let key = key_path
            .as_ref()
            .map(std::fs::read)
            .transpose()?
            .unwrap_or_default();
        let reference = command
            .arguments
            .last()
            .and_then(|value| value.to_str())
            .unwrap_or_default();
        Ok(CosignProcessOutput {
            success: key == self.accepted_key && reference == self.accepted_reference,
            stdout: Vec::new(),
        })
    }
}

struct ErrorCosignRunner;

#[async_trait]
impl CosignRunner for ErrorCosignRunner {
    async fn run(&self, _command: &CosignCommandSpec) -> io::Result<CosignProcessOutput> {
        Err(io::Error::other(
            "registry-password-must-not-escape-through-errors",
        ))
    }
}

struct MockArtifact {
    options: InstallPluginOptions,
    plugin_json: Vec<u8>,
    plugin_root: PathBuf,
}

async fn mock_artifact(title: &str, plugin_json: &[u8]) -> (MockServer, TempDir, MockArtifact) {
    let server = MockServer::start().await;
    let temporary = TempDir::new().expect("temporary directory");
    let plugin_root = temporary.path().join("plugins");
    let config = br#"{"format_version":1}"#;
    let config_digest = digest(config);
    let layer_digest = digest(plugin_json);
    let manifest = serde_json::json!({
        "schemaVersion": 2,
        "mediaType": "application/vnd.oci.image.manifest.v1+json",
        "artifactType": PLUGIN_ARTIFACT_MEDIA_TYPE,
        "config": {"mediaType": PLUGIN_CONFIG_MEDIA_TYPE, "digest": config_digest, "size": config.len()},
        "layers": [{
            "mediaType": PLUGIN_MANIFEST_MEDIA_TYPE,
            "digest": layer_digest,
            "size": plugin_json.len(),
            "annotations": { OCI_TITLE_ANNOTATION: title }
        }]
    });
    let manifest_bytes = serde_json::to_vec(&manifest).expect("manifest JSON");
    let manifest_digest = digest(&manifest_bytes);
    mount_blob(&server, &config_digest, config).await;
    mount_blob(&server, &layer_digest, plugin_json).await;
    for verb in ["GET", "HEAD"] {
        let response = ResponseTemplate::new(200)
            .insert_header("content-type", "application/vnd.oci.image.manifest.v1+json")
            .insert_header("docker-content-digest", manifest_digest.as_str());
        Mock::given(method(verb))
            .and(path(format!("/v2/test/plugin/manifests/{manifest_digest}")))
            .respond_with(if verb == "GET" {
                response.set_body_bytes(manifest_bytes.clone())
            } else {
                response
            })
            .mount(&server)
            .await;
    }
    let source = format!("{}/test/plugin", server.address());
    let reference = format!("{source}@{manifest_digest}");
    (
        server,
        temporary,
        MockArtifact {
            options: InstallPluginOptions {
                egress_proxy: None,
                egress_proxy_credentials: None,
                reference,
                plugin_root: plugin_root.clone(),
                allowed_sources: BTreeSet::from([source]),
                credentials: RegistryCredentials::Anonymous,
                cosign_public_keys: vec![],
                cosign_keyless: None,
                allow_portable_publication: false,
            },
            plugin_json: plugin_json.to_vec(),
            plugin_root,
        },
    )
}

async fn mount_blob(server: &MockServer, digest: &str, body: &[u8]) {
    Mock::given(method("GET"))
        .and(path(format!("/v2/test/plugin/blobs/{digest}")))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("docker-content-digest", digest)
                .set_body_bytes(body.to_vec()),
        )
        .mount(server)
        .await;
}

fn digest(bytes: &[u8]) -> String {
    format!("sha256:{:x}", Sha256::digest(bytes))
}

fn plugin_json() -> Vec<u8> {
    serde_json::to_vec(&serde_json::json!({
        "id": "oci-test", "version": "1.0.0", "wit_version": "0.2.0",
        "wasm": null, "capabilities": [], "contributions": {"providers": []}
    }))
    .expect("plugin JSON")
}

#[test]
fn digest_and_paths_are_fail_closed() {
    assert!(valid_sha256_digest(&format!("sha256:{}", "a".repeat(64))));
    assert!(!valid_sha256_digest(&format!("sha512:{}", "a".repeat(64))));
    assert!(!valid_sha256_digest(&format!("sha256:{}", "A".repeat(64))));
    for path in [
        "",
        "/plugin.json",
        "../plugin.json",
        "a/./b",
        "a//b",
        "a\\b",
        ".mtc-oci-install.json",
    ] {
        assert!(validate_relative_path(path).is_err(), "accepted {path}");
    }
    assert_eq!(
        validate_relative_path("schemas/config.json").expect("safe path"),
        PathBuf::from("schemas/config.json")
    );
}

#[test]
fn operator_ui_module_entry_must_be_a_signed_asset_layer() {
    let manifest: PluginManifest = serde_json::from_value(serde_json::json!({
        "id": "ui-plugin", "version": "1.0.0", "wit_version": "0.2.0",
        "wasm": null, "capabilities": [],
        "contributions": {
            "operator_ui": [{
                "id": "dashboard", "slot": "operator.sidebar.tab",
                "category": { "id": "monitoring" }, "route": "dashboard",
                "label": "Dashboard", "icon": "chart", "renderer": "component_v1",
                "module_entry": "assets/operator-ui.mjs", "component_id": "dashboard"
            }]
        }
    }))
    .unwrap();
    let descriptor: OciDescriptor = serde_json::from_value(serde_json::json!({
        "mediaType": PLUGIN_ASSET_MEDIA_TYPE,
        "digest": format!("sha256:{}", "a".repeat(64)),
        "size": 1,
        "annotations": { OCI_TITLE_ANNOTATION: "assets/operator-ui.mjs" }
    }))
    .unwrap();
    assert!(matches!(
        validate_manifest_layer_relationships(&manifest, &[]),
        Err(PluginDistributionError::InvalidArtifact(message)) if message.contains("operator UI module")
    ));
    assert!(
        validate_manifest_layer_relationships(
            &manifest,
            &[PlannedFile {
                path: PathBuf::from("assets/operator-ui.mjs"),
                descriptor,
                maximum: MAX_ASSET_BYTES,
            }],
        )
        .is_ok()
    );
}

#[tokio::test]
async fn registry_fetch_uses_explicit_socks_remote_dns() {
    registry_fetch_through_socks(false, true).await;
}

#[tokio::test]
async fn registry_fetch_uses_authenticated_socks_remote_dns() {
    registry_fetch_through_socks(true, true).await;
}

#[tokio::test]
async fn registry_fetch_rejects_socks_auth_failure_without_direct_fallback() {
    registry_fetch_through_socks(true, false).await;
}

async fn registry_fetch_through_socks(authenticated: bool, accepted: bool) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let (server, directory, mut artifact) = mock_artifact("plugin.json", &plugin_json()).await;
    let username = "proxy:user@%";
    let password = "proxy/pass:#% +";
    if authenticated {
        let username_file = directory.path().join("proxy-username");
        let password_file = directory.path().join("proxy-password");
        std::fs::write(&username_file, username).unwrap();
        std::fs::write(&password_file, password).unwrap();
        artifact.options.egress_proxy_credentials =
            Some(InstallProxyCredentials::from_files(&username_file, &password_file).unwrap());
    }
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let proxy_address = listener.local_addr().unwrap();
    let target_address = *server.address();
    let (observed, observation) = tokio::sync::oneshot::channel();
    let relay = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut greeting = [0; 2];
        socket.read_exact(&mut greeting).await.unwrap();
        assert_eq!(greeting[0], 5);
        let mut methods = vec![0; greeting[1] as usize];
        socket.read_exact(&mut methods).await.unwrap();
        if authenticated {
            assert!(methods.contains(&2));
            socket.write_all(&[5, 2]).await.unwrap();
            assert_eq!(socket.read_u8().await.unwrap(), 1);
            let username_length = socket.read_u8().await.unwrap();
            let mut received_username = vec![0; usize::from(username_length)];
            socket.read_exact(&mut received_username).await.unwrap();
            let password_length = socket.read_u8().await.unwrap();
            let mut received_password = vec![0; usize::from(password_length)];
            socket.read_exact(&mut received_password).await.unwrap();
            assert_eq!(received_username, username.as_bytes());
            assert_eq!(received_password, password.as_bytes());
            socket.write_all(&[1, u8::from(!accepted)]).await.unwrap();
            if !accepted {
                observed.send(b"authentication-rejected".to_vec()).unwrap();
                return;
            }
        } else {
            assert!(methods.contains(&0));
            socket.write_all(&[5, 0]).await.unwrap();
        }
        let mut request = [0; 4];
        socket.read_exact(&mut request).await.unwrap();
        assert_eq!(request, [5, 1, 0, 3]);
        let length = socket.read_u8().await.unwrap();
        let mut hostname = vec![0; length as usize];
        socket.read_exact(&mut hostname).await.unwrap();
        assert_eq!(socket.read_u16().await.unwrap(), target_address.port());
        observed.send(hostname).unwrap();
        let mut upstream = tokio::net::TcpStream::connect(target_address)
            .await
            .unwrap();
        socket
            .write_all(&[5, 0, 0, 1, 127, 0, 0, 1, 0, 0])
            .await
            .unwrap();
        let _ = tokio::io::copy_bidirectional(&mut socket, &mut upstream).await;
    });
    artifact.options.egress_proxy = Some(format!("socks5h://{proxy_address}"));
    let expected_digest = artifact.options.reference.rsplit_once('@').unwrap().1;
    let reference: Reference = format!(
        "registry.invalid:{}/test/plugin@{expected_digest}",
        target_address.port()
    )
    .parse()
    .unwrap();
    let config = registry_client_config(&artifact.options, true).unwrap();
    let expected_proxy = egress::proxy_url(
        artifact.options.egress_proxy.as_deref(),
        artifact.options.egress_proxy_credentials.as_ref(),
    )
    .unwrap();
    assert_eq!(config.http_proxy, expected_proxy);
    assert_eq!(config.https_proxy, expected_proxy);
    assert_eq!(config.no_proxy.as_deref(), Some(""));
    let client = Client::try_from(config).unwrap();
    let result = tokio::time::timeout(
        Duration::from_secs(5),
        client.pull_manifest(&reference, &RegistryAuth::Anonymous),
    )
    .await;
    relay.abort();
    let _ = relay.await;
    if accepted {
        let (_, resolved) = result.unwrap().unwrap();
        assert_eq!(resolved, expected_digest);
        assert_eq!(observation.await.unwrap(), b"registry.invalid");
        for request in server.received_requests().await.unwrap() {
            assert!(!request.headers.contains_key("proxy-authorization"));
            assert!(!request.headers.contains_key("authorization"));
        }
    } else {
        assert!(result.unwrap().is_err());
        assert_eq!(observation.await.unwrap(), b"authentication-rejected");
        assert!(server.received_requests().await.unwrap().is_empty());
    }
}

#[tokio::test]
async fn pulls_from_mock_registry_and_atomically_installs() {
    let (_server, _temporary, artifact) = mock_artifact("plugin.json", &plugin_json()).await;
    let (installed, verified_artifact) =
        install_plugin_oci_with_verified_result(&artifact.options, &AcceptSignature, true, false)
            .await
            .expect("install plugin");
    assert_eq!(
        (installed.id.as_str(), installed.version.as_str()),
        ("oci-test", "1.0.0")
    );
    assert_eq!(
        tokio::fs::read(installed.path.join("plugin.json"))
            .await
            .expect("installed plugin"),
        artifact.plugin_json
    );
    let receipt: serde_json::Value = serde_json::from_slice(
        &tokio::fs::read(installed.path.join(".mtc-oci-install.json"))
            .await
            .expect("receipt"),
    )
    .expect("receipt JSON");
    assert_eq!(receipt["digest"], installed.digest);
    assert_eq!(receipt.as_object().unwrap().len(), 4);
    assert!(
        verified_artifact.is_none(),
        "a v1 receipt is not keyless evidence"
    );
    assert!(
        serde_json::to_value(&installed)
            .unwrap()
            .get("verified_artifact")
            .is_none()
    );
    let replay = install_plugin_oci_with_verifier(&artifact.options, &AcceptSignature, true)
        .await
        .expect("verified exact install replay");
    assert_eq!(replay.digest, installed.digest);
    tokio::fs::write(installed.path.join("plugin.json"), b"tampered")
        .await
        .unwrap();
    assert!(matches!(
        install_plugin_oci_with_verifier(&artifact.options, &AcceptSignature, true)
            .await
            .expect_err("tampered package is not overwritten"),
        PluginDistributionError::TargetExists
    ));
}

#[tokio::test]
async fn official_cosign_contract_accepts_rotated_key_and_keeps_private_auth_out_of_arguments() {
    let (_server, _temporary, mut artifact) = mock_artifact("plugin.json", &plugin_json()).await;
    let registry_password = "registry-password-must-never-appear-in-process-metadata";
    artifact.options.credentials = RegistryCredentials::Basic {
        username: "installer".to_owned(),
        password: registry_password.to_owned(),
    };
    artifact.options.cosign_public_keys = vec![b"wrong-key".to_vec(), b"trusted-key".to_vec()];
    let runner = PolicyCosignRunner::new(b"trusted-key", artifact.options.reference.clone());
    let verifier = CosignPublicKeySignatureVerifier {
        keys: &artifact.options.cosign_public_keys,
        runner: &runner,
    };
    let expected_digest = artifact
        .options
        .reference
        .split_once('@')
        .expect("pinned reference")
        .1;
    verifier
        .verify(
            &artifact.options.reference,
            expected_digest,
            &artifact.options.credentials,
        )
        .await
        .expect("official Cosign command contract");
    artifact.options.credentials = RegistryCredentials::Anonymous;
    assert_eq!(
        install_plugin_oci_with_verifier(&artifact.options, &AcceptSignature, true)
            .await
            .expect("verified install")
            .id,
        "oci-test"
    );

    let invocations = runner.invocations.lock().expect("invocation lock").clone();
    assert_eq!(invocations.len(), 3, "version, wrong key, trusted key");
    let mut temporary_paths = Vec::new();
    for invocation in &invocations {
        #[cfg(unix)]
        {
            assert_eq!(invocation.docker_config_mode, 0o600);
            assert_eq!(invocation.current_directory_mode, 0o700);
        }
        #[cfg(windows)]
        {
            assert!(
                crate::windows_dir::is_restricted_to_current_user(&invocation.current_directory)
                    .unwrap()
            );
            assert!(
                crate::windows_dir::is_restricted_to_current_user(
                    &invocation
                        .current_directory
                        .join("docker")
                        .join("config.json")
                )
                .unwrap()
            );
        }
        assert!(
            !format!("{:?}{:?}", invocation.arguments, invocation.environment)
                .contains(registry_password)
        );
        let config: serde_json::Value =
            serde_json::from_slice(&invocation.docker_config).expect("Docker config JSON");
        assert!(
            config["auths"]
                .as_object()
                .is_some_and(|auths| auths.len() == 1)
        );
        let config_text = std::str::from_utf8(&invocation.docker_config).expect("UTF-8 config");
        assert!(!config_text.contains("installer"));
        assert!(!config_text.contains(registry_password));
        if let Some(path) = &invocation.key_path {
            #[cfg(unix)]
            assert_eq!(invocation.key_mode, Some(0o600));
            #[cfg(windows)]
            assert!(crate::windows_dir::is_restricted_to_current_user(path).unwrap());
            temporary_paths.push(path.clone());
        }
        temporary_paths.push(invocation.current_directory.clone());
    }
    drop(invocations);
    // The verifier owns the workspace only for the subprocess lifetime. It is
    // synchronously removed on success, failure, or future cancellation.
    for path in temporary_paths {
        assert!(!path.exists(), "temporary verifier path leaked: {path:?}");
    }
    let invocations = runner.invocations.lock().expect("invocation lock");
    let verify_arguments = &invocations.last().expect("verify invocation").arguments;
    assert!(verify_arguments.contains(&OsString::from("--insecure-ignore-tlog")));
    assert!(!verify_arguments.contains(&OsString::from("--offline")));
    assert!(!verify_arguments.contains(&OsString::from("--private-infrastructure")));
    assert!(!verify_arguments.contains(&OsString::from("--insecure-ignore-sct")));
}

#[test]
fn bearer_registry_auth_uses_registrytoken_not_identitytoken() {
    let keys = vec![b"trusted-key".to_vec()];
    let workspace = CosignWorkspace::new(
        "registry.example",
        &RegistryCredentials::Bearer("short-lived-bearer".to_owned()),
        &keys,
    )
    .expect("Cosign workspace");
    let config: serde_json::Value = serde_json::from_slice(
        &std::fs::read(workspace.docker_config.join("config.json")).expect("Docker config"),
    )
    .expect("Docker config JSON");
    let registry = &config["auths"]["registry.example"];
    assert_eq!(registry["registrytoken"], "short-lived-bearer");
    assert!(registry.get("identitytoken").is_none());
}

#[tokio::test]
async fn wrong_key_and_tampered_payload_fail_before_registry_or_storage_access() {
    let temporary = TempDir::new().expect("temporary directory");
    let digest = format!("sha256:{}", "a".repeat(64));
    let reference = format!("127.0.0.1:1/test/plugin@{digest}");
    let options = InstallPluginOptions {
        egress_proxy: None,
        egress_proxy_credentials: None,
        reference: reference.clone(),
        plugin_root: temporary.path().join("plugins"),
        allowed_sources: BTreeSet::from(["127.0.0.1:1/test/plugin".to_owned()]),
        credentials: RegistryCredentials::Anonymous,
        cosign_public_keys: vec![b"wrong-key".to_vec()],
        cosign_keyless: None,
        allow_portable_publication: false,
    };
    // The runner models official Cosign's fail-closed exit status: neither the
    // supplied key nor the digest-bound payload matches the trusted signature.
    let runner = PolicyCosignRunner::new(
        b"trusted-key",
        format!("127.0.0.1:1/test/plugin@sha256:{}", "b".repeat(64)),
    );
    let verifier = CosignPublicKeySignatureVerifier {
        keys: &options.cosign_public_keys,
        runner: &runner,
    };
    assert!(matches!(
        install_plugin_oci_with_verifier(&options, &verifier, true)
            .await
            .expect_err("wrong key and tampered payload must fail"),
        PluginDistributionError::SignatureVerification
    ));
    assert!(!options.plugin_root.exists());
    assert!(
        runner
            .invocations
            .lock()
            .expect("invocation lock")
            .iter()
            .all(|invocation| !invocation.current_directory.exists())
    );
}

#[tokio::test]
async fn verifier_rejects_expected_digest_mismatch_without_spawning_cosign() {
    let keys = vec![b"trusted-key".to_vec()];
    let reference_digest = format!("sha256:{}", "a".repeat(64));
    let reference = format!("registry.example/test/plugin@{reference_digest}");
    let runner = PolicyCosignRunner::new(b"trusted-key", reference.clone());
    let verifier = CosignPublicKeySignatureVerifier {
        keys: &keys,
        runner: &runner,
    };
    assert!(matches!(
        verifier
            .verify(
                &reference,
                &format!("sha256:{}", "b".repeat(64)),
                &RegistryCredentials::Anonymous,
            )
            .await
            .expect_err("wrong expected digest"),
        PluginDistributionError::SignatureVerification
    ));
    assert!(
        runner
            .invocations
            .lock()
            .expect("invocation lock")
            .is_empty()
    );
}

#[tokio::test]
async fn subprocess_errors_are_redacted_to_the_public_signature_failure() {
    let keys = vec![b"trusted-key".to_vec()];
    let digest = format!("sha256:{}", "a".repeat(64));
    let reference = format!("registry.example/test/plugin@{digest}");
    let verifier = CosignPublicKeySignatureVerifier {
        keys: &keys,
        runner: &ErrorCosignRunner,
    };
    let error = verifier
        .verify(
            &reference,
            &digest,
            &RegistryCredentials::Basic {
                username: "installer".to_owned(),
                password: "registry-password-must-not-escape-through-errors".to_owned(),
            },
        )
        .await
        .expect_err("runner error must fail closed");
    assert_eq!(error.to_string(), "plugin signature verification failed");
    assert!(!error.to_string().contains("registry-password"));
}

#[tokio::test]
async fn verifier_rejects_unexpected_cosign_version_and_bounds_process_output() {
    let keys = vec![b"trusted-key".to_vec()];
    let digest = format!("sha256:{}", "a".repeat(64));
    let reference = format!("registry.example/test/plugin@{digest}");
    let runner = PolicyCosignRunner::new(b"trusted-key", reference.clone()).with_version("v3.1.2");
    let verifier = CosignPublicKeySignatureVerifier {
        keys: &keys,
        runner: &runner,
    };
    assert!(matches!(
        verifier
            .verify(&reference, &digest, &RegistryCredentials::Anonymous)
            .await
            .expect_err("outdated cosign"),
        PluginDistributionError::SignatureVerification
    ));
    assert!(
        read_bounded_output(std::io::Cursor::new(vec![
            0;
            MAX_COSIGN_OUTPUT_BYTES as usize
                + 1
        ]))
        .await
        .is_err()
    );
}

#[tokio::test]
async fn digest_only_reference_is_passed_to_cosign_when_input_also_has_a_tag() {
    let (_server, _temporary, mut artifact) = mock_artifact("plugin.json", &plugin_json()).await;
    let (source, digest) = artifact
        .options
        .reference
        .split_once('@')
        .expect("pinned reference");
    let source = source.to_owned();
    let digest = digest.to_owned();
    artifact.options.reference = format!("{source}:mutable-tag@{digest}");
    artifact.options.cosign_public_keys = vec![b"trusted-key".to_vec()];
    let digest_only_reference = format!("{source}@{digest}");
    let runner = PolicyCosignRunner::new(b"trusted-key", digest_only_reference.clone());
    let verifier = CosignPublicKeySignatureVerifier {
        keys: &artifact.options.cosign_public_keys,
        runner: &runner,
    };
    install_plugin_oci_with_verifier(&artifact.options, &verifier, true)
        .await
        .expect("digest-only verification and pull");
    let invocations = runner.invocations.lock().expect("invocation lock");
    assert_eq!(
        invocations
            .last()
            .and_then(|invocation| invocation.arguments.last())
            .and_then(|value| value.to_str()),
        Some(digest_only_reference.as_str())
    );
    assert!(invocations.iter().all(|invocation| {
        !invocation
            .arguments
            .iter()
            .any(|argument| argument.to_string_lossy().contains("mutable-tag"))
    }));
}

#[tokio::test]
async fn system_executor_kills_on_timeout_and_rejects_oversized_output() {
    let temporary = TempDir::new().expect("temporary directory");
    let sleep = CosignCommandSpec {
        arguments: vec![OsString::from("5")],
        environment: Vec::new(),
        current_directory: temporary.path().to_owned(),
    };
    let timeout_error =
        match run_cosign_process(Path::new("/bin/sleep"), &sleep, Duration::from_millis(5)).await {
            Err(error) => error,
            Ok(_) => panic!("timeout must terminate child"),
        };
    assert_eq!(timeout_error.kind(), io::ErrorKind::TimedOut);

    let oversized = CosignCommandSpec {
        arguments: vec![
            OsString::from("-c"),
            OsString::from(format!("head -c {} /dev/zero", MAX_COSIGN_OUTPUT_BYTES + 1)),
        ],
        environment: Vec::new(),
        current_directory: temporary.path().to_owned(),
    };
    assert!(
        run_cosign_process(Path::new("/bin/sh"), &oversized, Duration::from_secs(2))
            .await
            .is_err()
    );
}

#[test]
fn cosign_binary_and_version_are_fixed_security_constants() {
    assert_eq!(COSIGN_VERIFIER_FILENAME, "cosign");
    assert_eq!(COSIGN_VERIFIER_VERSION, "v3.1.4-mtc.1");
    assert!(cosign_version_matches(br#"{"gitVersion":"v3.1.4-mtc.1"}"#));
    assert!(!cosign_version_matches(br#"{"gitVersion":"v3.1.3-mtc.4"}"#));
    assert!(!cosign_version_matches(br#"{"gitVersion":"v3.1.3-mtc.3"}"#));
    assert!(!cosign_version_matches(br#"{"gitVersion":"v3.1.3-mtc.1"}"#));
    assert!(!cosign_version_matches(br#"{"gitVersion":"v3.1.3"}"#));
    assert!(!cosign_version_matches(br#"{"gitVersion":"v3.1.2"}"#));
    assert!(!cosign_version_matches(br#"{"GitVersion":"v3.1.3"}"#));
    assert!(!cosign_version_matches(br#"{"git_version":"v3.1.3"}"#));
}

#[tokio::test]
async fn signature_policy_rejects_before_registry_or_storage_access() {
    let temporary = TempDir::new().expect("temporary directory");
    let digest = format!("sha256:{}", "a".repeat(64));
    let options = InstallPluginOptions {
        egress_proxy: None,
        egress_proxy_credentials: None,
        reference: format!("127.0.0.1:1/test/plugin@{digest}"),
        plugin_root: temporary.path().join("plugins"),
        allowed_sources: BTreeSet::from(["127.0.0.1:1/test/plugin".to_owned()]),
        credentials: RegistryCredentials::Anonymous,
        cosign_public_keys: vec![],
        cosign_keyless: None,
        allow_portable_publication: false,
    };
    assert!(matches!(
        install_plugin_oci_with_verifier(&options, &RejectSignature, true)
            .await
            .expect_err("reject signature"),
        PluginDistributionError::SignatureVerification
    ));
    assert!(!options.plugin_root.exists());
}

#[tokio::test]
async fn keyless_verifier_pins_identity_and_keeps_transparency_checks() {
    let digest = format!("sha256:{}", "a".repeat(64));
    let reference = format!("ghcr.io/memeloop-online/mtc-model-guard@{digest}");
    let identity = CosignKeylessIdentity {
        issuer: "https://token.actions.githubusercontent.com".into(),
        identity: "https://github.com/memeloop-online/memeloop-token-center/.github/workflows/publish-first-party-plugin.yml@refs/heads/master".into(),
    };
    let runner = PolicyCosignRunner::new(&[], reference.clone());
    let verifier = CosignKeylessSignatureVerifier {
        identity: &identity,
        runner: &runner,
    };
    let proof = verifier
        .verify(&reference, &digest, &RegistryCredentials::Anonymous)
        .await
        .unwrap()
        .expect("actual keyless success mints evidence");
    assert_eq!(proof.source, "ghcr.io/memeloop-online/mtc-model-guard");
    assert_eq!(proof.digest, digest);
    assert_eq!(proof.issuer, identity.issuer);
    assert_eq!(proof.identity, identity.identity);
    {
        // End the synchronous guard's lexical scope before the next verifier
        // await; explicit drop alone is not recognized by the Clippy gate.
        let calls = runner.invocations.lock().unwrap();
        assert_eq!(calls.len(), 2);
        assert_eq!(
            calls[1].arguments,
            vec![
                OsString::from("verify"),
                "--certificate-oidc-issuer".into(),
                identity.issuer.clone().into(),
                "--certificate-identity".into(),
                identity.identity.clone().into(),
                reference.clone().into(),
            ]
        );
        assert!(
            !calls[1]
                .environment
                .iter()
                .any(|(key, _)| key.to_string_lossy().starts_with("COSIGN_"))
        );
        assert!(calls[1].key_path.is_none());
    }
    // A moved reference or malformed immutable digest cannot mint evidence.
    for rejected_digest in [
        format!("sha256:{}", "b".repeat(64)),
        "sha256:invalid".into(),
    ] {
        assert!(
            verifier
                .verify(
                    &reference,
                    &rejected_digest,
                    &RegistryCredentials::Anonymous
                )
                .await
                .is_err()
        );
    }
    let wrong_version = PolicyCosignRunner::new(&[], reference.clone()).with_version("v3.1.3");
    assert!(
        CosignKeylessSignatureVerifier {
            identity: &identity,
            runner: &wrong_version
        }
        .verify(&reference, &digest, &RegistryCredentials::Anonymous)
        .await
        .is_err()
    );
    let mut wrong_issuer = identity.clone();
    wrong_issuer.issuer = "https://untrusted.example".into();
    assert!(
        CosignKeylessSignatureVerifier {
            identity: &wrong_issuer,
            runner: &runner
        }
        .verify(&reference, &digest, &RegistryCredentials::Anonymous)
        .await
        .is_err()
    );
    let mut wildcard = identity.clone();
    wildcard.identity.push('*');
    assert!(!wildcard.valid());
    assert!(
        CosignKeylessSignatureVerifier {
            identity: &identity,
            runner: &ErrorCosignRunner
        }
        .verify(&reference, &digest, &RegistryCredentials::Anonymous)
        .await
        .is_err()
    );
    assert!(
        verifier
            .verify(
                &reference,
                &format!("sha256:{}", "b".repeat(64)),
                &RegistryCredentials::Anonymous
            )
            .await
            .is_err()
    );
}

#[tokio::test]
async fn traversal_and_invalid_packages_leave_no_visible_plugin() {
    let (_server, _temporary, traversal) = mock_artifact("../plugin.json", &plugin_json()).await;
    assert!(matches!(
        install_plugin_oci_with_verifier(&traversal.options, &AcceptSignature, true)
            .await
            .expect_err("traversal"),
        PluginDistributionError::InvalidArtifact(_)
    ));
    assert!(!traversal.plugin_root.exists());
    let (_server, _temporary, invalid) = mock_artifact("plugin.json", br#"{"id":"INVALID"}"#).await;
    assert!(matches!(
        install_plugin_oci_with_verifier(&invalid.options, &AcceptSignature, true)
            .await
            .expect_err("invalid package"),
        PluginDistributionError::InvalidPackage(_)
    ));
    assert!(
        std::fs::read_dir(&invalid.plugin_root)
            .expect("plugin root")
            .next()
            .is_none()
    );
}

#[cfg(unix)]
#[tokio::test]
async fn proof_tree_is_derived_from_signed_descriptors_and_rejects_substitution() {
    use sha2::{Digest, Sha256};
    let root = tempfile::tempdir().unwrap();
    let bytes = plugin_json();
    let digest = format!("sha256:{}", "a".repeat(64));
    let source = "ghcr.io/example/plugin";
    std::fs::write(root.path().join("plugin.json"), &bytes).unwrap();
    write_receipt(root.path(), source, &digest, "cosign-keyless")
        .await
        .unwrap();
    let descriptor: OciDescriptor = serde_json::from_value(serde_json::json!({
        "mediaType": PLUGIN_MANIFEST_MEDIA_TYPE,
        "digest": format!("sha256:{:x}", Sha256::digest(&bytes)),
        "size": bytes.len()
    }))
    .unwrap();
    let files = vec![PlannedFile {
        path: PathBuf::from("plugin.json"),
        descriptor,
        maximum: MAX_MANIFEST_BYTES,
    }];
    verified_signed_tree(root.path(), &files, source, &digest).unwrap();
    std::fs::write(root.path().join("plugin.json"), b"replaced").unwrap();
    assert!(verified_signed_tree(root.path(), &files, source, &digest).is_err());
    std::fs::write(root.path().join("plugin.json"), &bytes).unwrap();
    std::fs::write(root.path().join("extra"), b"extra").unwrap();
    assert!(verified_signed_tree(root.path(), &files, source, &digest).is_err());
    std::fs::remove_file(root.path().join("extra")).unwrap();
    std::fs::remove_file(root.path().join("plugin.json")).unwrap();
    let foreign = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(foreign.path(), &bytes).unwrap();
    std::os::unix::fs::symlink(foreign.path(), root.path().join("plugin.json")).unwrap();
    assert!(verified_signed_tree(root.path(), &files, source, &digest).is_err());
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn actual_cosign_executor_excludes_private_socket_fd_and_stdin() {
    use std::os::fd::AsRawFd;
    let (_parent, child) = std::os::unix::net::UnixStream::pair().unwrap();
    let duplicate = std::os::fd::AsFd::as_fd(&child)
        .try_clone_to_owned()
        .unwrap();
    let script = format!(
        "test ! -e /proc/self/fd/{} && test ! -e /proc/self/fd/{} && test \"$(readlink /proc/self/fd/0)\" = /dev/null",
        child.as_raw_fd(),
        duplicate.as_raw_fd()
    );
    let temporary = TempDir::new().unwrap();
    let command = CosignCommandSpec {
        arguments: vec!["-c".into(), script.into()],
        environment: vec![],
        current_directory: temporary.path().to_owned(),
    };
    let outcome = run_cosign_process(Path::new("/bin/sh"), &command, Duration::from_secs(2))
        .await
        .unwrap();
    assert!(outcome.success);
}
