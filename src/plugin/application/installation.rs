//! Global operator installation. HTTP supplies artifact references and an exact
//! review receipt, never filesystem paths, registry credentials or signing keys.
use super::*;
mod diagnostics;
use diagnostics::{Checkpoint, Observation, Phase, checkpoint, finish_failure, observe};
use std::{collections::BTreeSet, process::Stdio};
use tokio::io::AsyncReadExt;
use tracing::Instrument;

// A complete inventory can contain sixteen packages. Each package can contain
// 64 layers plus config/manifest and up to eight signature-key attempts. Bound
// each package, not the aggregate; committed packages survive interrupted work.
const PACKAGE_DEADLINE: Duration = Duration::from_secs(3 * 60 * 60);
const STORAGE_DEADLINE: Duration = Duration::from_secs(60);
const LEASE_RENEWAL: Duration = Duration::from_secs(30);
const ATTEMPT_RECLAMATION_GRACE: Duration = Duration::from_secs(60);
const ATTEMPT_RECLAMATION_LIMIT: usize = 8;
static INSTALL_PERMITS: LazyLock<Arc<tokio::sync::Semaphore>> =
    LazyLock::new(|| Arc::new(tokio::sync::Semaphore::new(1)));
// An uninterruptible filesystem read retains this permit until it actually
// returns. Never share it with request pinning/staging compilation admission.
static INSTALL_STORAGE_PERMITS: LazyLock<Arc<tokio::sync::Semaphore>> =
    LazyLock::new(|| Arc::new(tokio::sync::Semaphore::new(1)));

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct InstallPolicy {
    #[serde(skip)]
    network_snapshot_key: Option<String>,
    #[serde(skip)]
    ephemeral_proxy_credentials: Option<(String, String)>,
    #[serde(default)]
    egress_proxy: Option<String>,
    #[serde(default)]
    egress_proxy_username_file: Option<PathBuf>,
    #[serde(default)]
    egress_proxy_password_file: Option<PathBuf>,
    plugin_root: PathBuf,
    allowed_sources: BTreeSet<String>,
    #[serde(default)]
    cosign_public_keys: Vec<PathBuf>,
    #[serde(default)]
    cosign_keyless: Option<crate::plugin::CosignKeylessIdentity>,
    #[serde(default, deserialize_with = "deserialize_source_keyless")]
    source_keyless: BTreeMap<String, crate::plugin::CosignKeylessIdentity>,
    #[serde(default)]
    source_credentials: BTreeMap<String, CredentialFiles>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CredentialFiles {
    registry_username_file: Option<PathBuf>,
    registry_password_file: Option<PathBuf>,
    registry_bearer_token_file: Option<PathBuf>,
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct InstallPluginRequest {
    #[serde(default)]
    pub inventory_id: String,
    #[serde(default)]
    pub packages: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub release_resolution_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub release_descriptor_sha256: Option<String>,
    #[serde(default, skip_serializing)]
    pub(crate) network: Option<crate::db::plugin_installer_network::InstallerNetworkInput>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ApproveInstallationRequest {
    pub review_digest: String,
}

#[derive(Serialize)]
pub struct InstallationRecord {
    pub id: String,
    pub inventory_id: String,
    pub base_revision: Option<i64>,
    pub actor: String,
    #[serde(skip)]
    pub(crate) attempt_id: String,
    #[serde(skip)]
    pub(crate) idempotency_hash: String,
    pub status: String,
    pub packages: Vec<String>,
    pub review_digest: Option<String>,
    pub review: Option<serde_json::Value>,
    pub failure_category: Option<String>,
    #[serde(skip)]
    pub lease_until: i64,
    pub created_at: i64,
    pub updated_at: i64,
    pub completed_packages: usize,
    #[serde(skip)]
    pub(crate) checkpoints: BTreeMap<String, PackageCheckpoint>,
}

#[derive(Clone, Deserialize, Serialize)]
pub(crate) struct PackageCheckpoint {
    trust_digest: String,
    plugin_id: String,
    tree_digest: String,
}

#[derive(Serialize)]
pub struct PluginAuditEntry {
    pub id: String,
    pub actor: String,
    pub action: String,
    pub inventory_id: Option<String>,
    pub revision: Option<i64>,
    pub outcome: String,
    pub created_at: i64,
}

impl ApplicationPlugins {
    pub(crate) async fn installation_base_snapshot(
        &self,
    ) -> Result<(i64, Option<PreinstalledInventory>), AppError> {
        self.refresh_inventory().await?;
        let Some(head) = self.db.optional_application_plugin_head().await? else {
            return Ok((0, None));
        };
        let entry = self
            .inventory
            .read()
            .await
            .get(&head.inventory_id)
            .cloned()
            .ok_or(AppError::Forbidden)?;
        if entry.grants.values().any(|versions| versions.len() != 1) {
            return Err(AppError::Conflict(
                "retained plugins require one exact approved identity".into(),
            ));
        }
        Ok((head.revision, Some(entry)))
    }

    async fn verify_installation_base(
        &self,
        resolution: &crate::db::plugin_release_resolutions::PluginReleaseResolution,
    ) -> Result<(), AppError> {
        let revision = self
            .db
            .optional_application_plugin_head()
            .await?
            .map(|head| head.revision)
            .unwrap_or(0);
        if revision != resolution.base_revision {
            return Err(AppError::Conflict(
                "plugin runtime revision changed; resolve the release again".into(),
            ));
        }
        Ok(())
    }
    pub(crate) async fn deployment_installer_network(
        &self,
    ) -> Result<Option<crate::db::plugin_installer_network::InstallerNetworkInput>, AppError> {
        let policy = self.install_policy().await?;
        let Some(url) = policy.egress_proxy else {
            return Ok(None);
        };
        async fn secret(path: Option<PathBuf>) -> Result<Option<String>, AppError> {
            let Some(path) = path else {
                return Ok(None);
            };
            let file = tokio::fs::File::open(path)
                .await
                .map_err(|_| AppError::internal("installation_secret_1"))?;
            let mut bytes = Vec::new();
            file.take(258)
                .read_to_end(&mut bytes)
                .await
                .map_err(|_| AppError::internal("installation_secret_2"))?;
            if bytes.len() > 257 {
                return Err(AppError::Forbidden);
            }
            let value = std::str::from_utf8(&bytes)
                .map_err(|_| AppError::Forbidden)?
                .trim_end_matches(['\r', '\n']);
            if value.is_empty() || value.len() > 255 || value.chars().any(char::is_control) {
                return Err(AppError::Forbidden);
            }
            Ok(Some(value.to_owned()))
        }
        Ok(Some(
            crate::db::plugin_installer_network::InstallerNetworkInput::Custom {
                url,
                username: secret(policy.egress_proxy_username_file).await?,
                password: secret(policy.egress_proxy_password_file).await?,
            },
        ))
    }

    pub fn with_installer_network_key(mut self, key: &[u8]) -> Self {
        self.installer_network_key = Some(key.to_vec());
        self
    }

    async fn installation_release_policy(
        &self,
        key_hash: &str,
        actor: &str,
        policy: &mut InstallPolicy,
    ) -> Result<Option<crate::db::plugin_release_resolutions::PluginReleaseResolution>, AppError>
    {
        let resolution = self
            .db
            .installation_plugin_release_resolution(key_hash, actor)
            .await?;
        if let Some(resolution) = &resolution {
            observe(
                Phase::BaseValidation,
                self.verify_installation_base(resolution),
            )
            .await?;
            let release = &resolution.release;
            // Operator confirmation authorizes exactly this source, immutable
            // artifact and signer for this installation. Never mutate host policy.
            policy.allowed_sources = BTreeSet::from([release.source.clone()]);
            policy.cosign_public_keys.clear();
            policy.cosign_keyless = Some(release.descriptor.signer.clone());
            policy.source_keyless.clear();
            policy.source_credentials.clear();
        }
        Ok(resolution)
    }

    pub fn with_installation_policy_file(
        mut self,
        path: Option<PathBuf>,
    ) -> Result<Self, AppError> {
        if path.as_ref().is_some_and(|path| !path.is_absolute())
            || (path.is_some() && self.inventory_file.is_none())
        {
            return Err(AppError::Forbidden);
        }
        self.installation_policy_file = path;
        Ok(self)
    }

    pub fn installation_enabled(&self) -> bool {
        self.installation_policy_file.is_some()
    }

    async fn install_policy(&self) -> Result<InstallPolicy, AppError> {
        let path = self
            .installation_policy_file
            .as_ref()
            .ok_or(AppError::NotFound)?;
        let file = tokio::fs::File::open(path)
            .await
            .map_err(|_| AppError::internal("installation_install_policy_1"))?;
        let mut bytes = Vec::new();
        file.take(65537)
            .read_to_end(&mut bytes)
            .await
            .map_err(|_| AppError::internal("installation_install_policy_2"))?;
        if bytes.len() > 65536 {
            return Err(AppError::Forbidden);
        }
        let policy: InstallPolicy =
            serde_json::from_slice(&bytes).map_err(|_| AppError::Forbidden)?;
        if let Some(proxy) = &policy.egress_proxy {
            crate::network::validate_install_egress_proxy(proxy)
                .map_err(|_| AppError::Forbidden)?;
        }
        if !policy.egress_credentials_valid()
            || !policy.plugin_root.is_absolute()
            || !policy.signer_policy_valid()
            || policy.cosign_public_keys.len() > 8
            || policy
                .cosign_public_keys
                .iter()
                .any(|path| !path.is_absolute())
            || policy
                .source_credentials
                .iter()
                .any(|(source, credentials)| {
                    !policy.allowed_sources.contains(source) || !credentials.valid()
                })
        {
            return Err(AppError::Forbidden);
        }
        Ok(policy)
    }

    pub async fn install(
        self: &Arc<Self>,
        input: InstallPluginRequest,
        key: &str,
        actor: &str,
    ) -> Result<InstallationRecord, AppError> {
        self.install_internal(input, key, actor, None).await
    }

    pub async fn retry_installation(
        self: &Arc<Self>,
        id: &str,
        actor: &str,
    ) -> Result<InstallationRecord, AppError> {
        let record = self.db.plugin_installation(id).await?;
        if !matches!(record.status.as_str(), "failed" | "interrupted") {
            return Ok(record);
        }
        let result = self
            .install_internal(
                InstallPluginRequest {
                    inventory_id: record.inventory_id.clone(),
                    packages: record.packages,
                    release_resolution_id: None,
                    release_descriptor_sha256: None,
                    network: None,
                },
                "retry",
                &record.actor,
                Some(&record.idempotency_hash),
            )
            .await?;
        self.db
            .append_plugin_audit(
                actor,
                "retry",
                Some(&record.inventory_id),
                None,
                "started",
                &format!("retry:{}:{}", record.id, result.attempt_id),
            )
            .await?;
        Ok(result)
    }

    async fn install_internal(
        self: &Arc<Self>,
        mut input: InstallPluginRequest,
        key: &str,
        actor: &str,
        existing_hash: Option<&str>,
    ) -> Result<InstallationRecord, AppError> {
        validate_operation(0, key)?;
        let key_hash = match existing_hash {
            Some(hash) => hash.to_owned(),
            None => {
                super::super::plugin_configuration_schema_digest(&json!({"actor":actor,"key":key}))?
            }
        };
        match (
            &input.release_resolution_id,
            &input.release_descriptor_sha256,
        ) {
            (Some(id), Some(digest)) => {
                if !input.packages.is_empty() {
                    return Err(AppError::BadRequest(
                        "release installation cannot include extra packages".into(),
                    ));
                }
                let resolution = self
                    .db
                    .confirm_plugin_release_resolution(id, digest, actor, &key_hash)
                    .await?;
                input.packages = vec![resolution.release.descriptor.reference];
            }
            (None, None) => (),
            _ => {
                return Err(AppError::BadRequest(
                    "release resolution and digest confirmation are required together".into(),
                ));
            }
        }
        // Retry reconstructs the same request from the frozen installation.
        input.release_resolution_id = None;
        input.release_descriptor_sha256 = None;
        if input.inventory_id.is_empty() {
            input.inventory_id = format!("install-{}", &key_hash[..54]);
        }
        validate_inventory_id(&input.inventory_id)?;
        if input.packages.is_empty() || input.packages.len() > 16 {
            return Err(AppError::BadRequest(
                "install one to sixteen packages per complete inventory".into(),
            ));
        }
        let mut unique = BTreeSet::new();
        for reference in &input.packages {
            let (source, digest) = reference.rsplit_once("@sha256:").ok_or_else(|| {
                AppError::BadRequest("digest-pinned OCI reference required".into())
            })?;
            if reference.len() > 2048
                || source.contains('@')
                || source.contains("://")
                || source.chars().any(char::is_whitespace)
                || digest.len() != 64
                || !digest.bytes().all(|byte| byte.is_ascii_hexdigit())
                || !unique.insert(reference)
            {
                return Err(AppError::BadRequest(
                    "invalid or duplicate OCI reference".into(),
                ));
            }
        }
        let hash = super::super::plugin_configuration_schema_digest(&json!(&input))?;
        if let Some(replay) = self
            .db
            .replay_plugin_installation(&key_hash, &hash, actor)
            .await?
        {
            return Ok(replay);
        }
        let mut policy = self.install_policy().await?;
        let resolution = self
            .installation_release_policy(&key_hash, actor, &mut policy)
            .await?;
        if let Some(resolution) = &resolution
            && input.packages != vec![resolution.release.descriptor.reference.clone()]
        {
            return Err(AppError::Forbidden);
        }
        if let Some(network_key) = &self.installer_network_key
            && self
                .db
                .installer_network_snapshot_exists(&key_hash, actor)
                .await?
        {
            let frozen = self
                .db
                .load_installer_network(&key_hash, actor, network_key)
                .await?;
            // Credentials stay in RAM and use the installer's anonymous stdin.
            policy.network_snapshot_key = Some(key_hash.clone());
            apply_frozen_installer_network(&frozen, &mut policy)?;
        }
        self.reclaim_unreferenced_installation_attempts().await?;
        if self
            .inventory
            .read()
            .await
            .contains_key(&input.inventory_id)
            || self
                .db
                .staged_application_plugin_ids()
                .await?
                .contains(&input.inventory_id)
        {
            return Err(AppError::Conflict(
                "an existing inventory cannot be modified by installation".into(),
            ));
        }
        if input.packages.iter().any(|reference| {
            reference
                .rsplit_once("@sha256:")
                .is_none_or(|(source, _)| !policy.allowed_sources.contains(source))
        }) {
            return Err(AppError::Forbidden);
        }
        let permit = INSTALL_PERMITS
            .clone()
            .try_acquire_owned()
            .map_err(|_| AppError::capacity_error("plugin_installation_capacity"))?;
        let (record, run) = self
            .db
            .begin_plugin_installation(
                &input.inventory_id,
                &json!(&input.packages),
                &hash,
                &key_hash,
                actor,
                crate::db::unix_millis() + 270_000,
            )
            .await?;
        if run {
            let authority = self.clone();
            let id = record.id.clone();
            let attempt_id = record.attempt_id.clone();
            let span = tracing::info_span!("plugin_installation", attempt_id = %attempt_id, package_count = input.packages.len(), initial_completed_packages = record.completed_packages);
            tokio::spawn(
                async move {
                    let _permit = permit;
                    let attempt_deadline =
                        PACKAGE_DEADLINE * input.packages.len() as u32 + STORAGE_DEADLINE * 2;
                    let mut attempt = Observation::start(Phase::Attempt);
                    let work = bounded_install_phase(
                        Phase::AttemptWindow,
                        attempt_deadline,
                        authority.perform_install(&id, &attempt_id, &input, &policy),
                    );
                    let result = authority
                        .with_installation_lease(&id, &attempt_id, work)
                        .await;
                    attempt.result(&result);
                    let review = result.ok();
                    let mut finish = Observation::start(Phase::FinishDb);
                    let finished = tokio::time::timeout(
                        Duration::from_secs(10),
                        authority.db.finish_plugin_installation(
                            &id,
                            &attempt_id,
                            review
                                .as_ref()
                                .map(|(digest, value)| (digest.as_str(), value)),
                        ),
                    )
                    .await;
                    let finish_outcome = match &finished {
                        Ok(Ok(())) if review.is_some() => "review_ready",
                        Ok(Ok(())) => "failed_recorded",
                        Ok(Err(error)) => finish_failure(error),
                        Err(_) => "result_unconfirmed",
                    };
                    tracing::info!(finish_outcome, "plugin installation finish");
                    match finished {
                        Ok(result) => finish.result(&result),
                        Err(_) => finish.deadline(),
                    }
                }
                .instrument(span),
            );
        }
        Ok(record)
    }

    async fn perform_install(
        &self,
        operation_id: &str,
        attempt_id: &str,
        input: &InstallPluginRequest,
        policy: &InstallPolicy,
    ) -> Result<(String, serde_json::Value), AppError> {
        let inventory_root = policy
            .plugin_root
            .join(inventory_attempt_storage_id(attempt_id)?);
        let record = self.db.plugin_installation(operation_id).await?;
        let resolution = self
            .db
            .installation_plugin_release_resolution(&record.idempotency_hash, &record.actor)
            .await?;
        let (trust, mut checkpoints) = observe(
            Phase::StoragePrepare,
            bounded_install_phase(Phase::PrepareWindow, STORAGE_DEADLINE, async {
                let trust = trust_digest(policy).await?;
                tokio::fs::create_dir_all(&policy.plugin_root)
                    .await
                    .map_err(|_| AppError::internal("installation_perform_install_1"))?;
                let parent = tokio::fs::symlink_metadata(&policy.plugin_root)
                    .await
                    .map_err(|_| AppError::internal("installation_perform_install_2"))?;
                if !parent.is_dir() || parent.file_type().is_symlink() {
                    return Err(AppError::Forbidden);
                }
                let claim_root = inventory_root.clone();
                let owner = attempt_id.to_owned();
                let permit = tokio::time::timeout(
                    ADMISSION_WAIT,
                    INSTALL_STORAGE_PERMITS.clone().acquire_owned(),
                )
                .await
                .map_err(|_| AppError::capacity_error("plugin_installation_capacity"))?
                .map_err(|_| AppError::internal("installation_perform_install_3"))?;
                tokio::task::spawn_blocking(move || {
                    let _permit = permit;
                    claim_inventory_root(&claim_root, &owner)
                })
                .await
                .map_err(|_| AppError::internal("installation_perform_install_4"))??;
                let checkpoints = self.db.plugin_installation(operation_id).await?.checkpoints;
                Ok((trust, checkpoints))
            }),
        )
        .await?;
        if let Some(resolution) = &resolution {
            observe(
                Phase::BaseValidation,
                self.verify_installation_base(resolution),
            )
            .await?;
        }
        for reference in &input.packages {
            bounded_install_phase(Phase::PackageWindow, PACKAGE_DEADLINE, async {
                if let Some(saved) = checkpoints.get(reference) {
                    let matches = observe(
                        Phase::CheckpointRead,
                        checkpoint_matches(&inventory_root, reference, &trust, saved),
                    )
                    .await?;
                    checkpoint(
                        if matches {
                            Checkpoint::Reused
                        } else {
                            Checkpoint::Mismatch
                        },
                        checkpoints.len(),
                    );
                    if matches {
                        return Ok(());
                    }
                }
                observe(Phase::InstallerDownloadVerify, async {
                    let mut command = crate::plugin_runtime_companions::plugin_installer_command()
                        .map_err(|_| AppError::internal("installation_perform_install_5"))?;
                    command
                        .arg(reference)
                        .arg("--plugin-dir")
                        .arg(&policy.plugin_root)
                        .arg("--publication-attempt-id")
                        .arg(attempt_id)
                        .stdin(if policy.ephemeral_proxy_credentials.is_some() {
                            Stdio::piped()
                        } else {
                            Stdio::null()
                        })
                        .stdout(Stdio::null())
                        .stderr(Stdio::piped())
                        .kill_on_drop(true);
                    for source in &policy.allowed_sources {
                        command.arg("--allowed-source").arg(source);
                    }
                    policy.apply_signer(reference, &mut command)?;
                    policy.apply_egress(&mut command)?;
                    if let Some(credentials) = policy.credentials_for(reference) {
                        credentials.apply(&mut command);
                    }
                    let mut child = command.spawn().map_err(|_| {
                        tracing::warn!(stage = "installer_spawn", "plugin installation failed");
                        AppError::internal("installation_perform_install_1")
                    })?;
                    if let Some((username, password)) = &policy.ephemeral_proxy_credentials {
                        use tokio::io::AsyncWriteExt;
                        let mut stdin = child
                            .stdin
                            .take()
                            .ok_or(AppError::internal("installation_perform_install_2"))?;
                        let payload =
                            serde_json::to_vec(&json!({"username":username,"password":password}))
                                .map_err(|_| AppError::internal("installation_perform_install_6"))?;
                        stdin
                            .write_all(&payload)
                            .await
                            .map_err(|_| AppError::internal("installation_perform_install_7"))?;
                        stdin
                            .shutdown()
                            .await
                            .map_err(|_| AppError::internal("installation_perform_install_8"))?;
                    }
                    let mut stderr = child
                        .stderr
                        .take()
                        .ok_or(AppError::internal("installation_perform_install_3"))?;
                    let capture = async {
                        let started = std::time::Instant::now();
                        use tokio::io::AsyncReadExt;
                        let mut captured = Vec::new();
                        let mut diagnostic_line = Vec::with_capacity(128);
                        let mut buffer = [0u8; 4096];
                        loop {
                            let count = stderr.read(&mut buffer).await?;
                            if count == 0 {
                                tracing::info!(
                                    phase = "installer_stderr_eof",
                                    elapsed_ms =
                                        started.elapsed().as_millis().min(u64::MAX as u128) as u64,
                                    event = "finish",
                                    outcome = "success",
                                    "plugin installation diagnostic"
                                );
                                break;
                            }
                            for byte in &buffer[..count] {
                                if *byte == b'\n' {
                                    diagnostics::companion_line(
                                        &diagnostic_line,
                                        started.elapsed(),
                                    );
                                    diagnostic_line.clear();
                                } else if diagnostic_line.len() < 256 {
                                    diagnostic_line.push(*byte);
                                }
                            }
                            let retain = count.min((64 * 1024usize).saturating_sub(captured.len()));
                            captured.extend_from_slice(&buffer[..retain]);
                        }
                        Ok::<_, std::io::Error>(captured)
                    };
                    // Drain concurrently (bounded retained bytes) without an orphan
                    // task. Existing phase timeout drops/kills this owned child.
                    let wait = async {
                        let started = std::time::Instant::now();
                        let result = child.wait().await;
                        tracing::info!(
                            phase = "installer_child_wait",
                            elapsed_ms = started.elapsed().as_millis().min(u64::MAX as u128) as u64,
                            event = "finish",
                            outcome = if result.is_ok() { "success" } else { "failure" },
                            "plugin installation diagnostic"
                        );
                        result
                    };
                    let (status, captured) = tokio::join!(wait, capture);
                    let status = status.map_err(|_| AppError::internal("installation_site_1"))?;
                    if !status.success() {
                        log_installer_diagnostics(&captured.unwrap_or_default());
                        tracing::warn!(
                            stage = "installer_exit",
                            exit_code = status.code(),
                            "plugin installation failed"
                        );
                        return Err(AppError::internal("installation_perform_install_4"));
                    }
                    Ok(())
                })
                .await?;
                let computed = observe(
                    Phase::CheckpointRead,
                    package_checkpoint(&inventory_root, reference, &trust),
                )
                .await?;
                checkpoint(Checkpoint::Computed, checkpoints.len());
                checkpoints.insert(reference.clone(), computed);
                observe(
                    Phase::CheckpointWrite,
                    self.db
                        .checkpoint_plugin_installation(operation_id, attempt_id, &checkpoints),
                )
                .await?;
                checkpoint(Checkpoint::Persisted, checkpoints.len());
                Ok(())
            })
            .await?;
        }
        bounded_install_phase(Phase::ReviewWindow, STORAGE_DEADLINE, async {
            // Install into this fresh attempt before copying the base. Only IDs
            // from successfully signature-verified packages may replace grants;
            // release metadata and the requested repository name are not IDs.
            let retained = observe(
                Phase::RetainSelection,
                retained_after_verified_packages(
                    resolution
                        .as_ref()
                        .and_then(|value| value.retained.as_ref()),
                    &input.packages,
                    &checkpoints,
                    &inventory_root,
                    &trust,
                ),
            )
            .await?;
            if let Some(retained) = &retained {
                observe(
                    Phase::RetainCopy,
                    super::retained_installation::retain_approved_installations(
                        retained,
                        &inventory_root,
                    ),
                )
                .await?;
            }
            let runtime = observe(Phase::RuntimeLoad, self.review_runtime(inventory_root)).await?;
            if let Some(retained) = &retained {
                observe(Phase::GrantValidation, async {
                    super::retained_installation::verify_retained_grants(retained, &runtime)
                })
                .await?;
            }
            if let Some(resolution) = &resolution {
                observe(
                    Phase::BaseValidation,
                    self.verify_installation_base(resolution),
                )
                .await?;
            }
            observe(Phase::ReviewFinalize, async {
                let digest = review_digest(&runtime, &trust)?;
                let review = json!({"plugins":runtime.manifests()});
                if serde_json::to_vec(&review)
                    .map_err(|_| AppError::internal("installation_site_2"))?
                    .len()
                    > 4 * 1024 * 1024
                {
                    return Err(AppError::Forbidden);
                }
                Ok((digest, review))
            })
            .await
        })
        .await
    }

    async fn with_installation_lease<T>(
        &self,
        id: &str,
        attempt: &str,
        work: impl std::future::Future<Output = Result<T, AppError>>,
    ) -> Result<T, AppError> {
        run_with_lease(work, || self.db.renew_plugin_installation(id, attempt)).await
    }

    async fn review_runtime(&self, root: PathBuf) -> Result<PluginRuntime, AppError> {
        let db = self.db.clone();
        let permit = tokio::time::timeout(
            ADMISSION_WAIT,
            INSTALL_STORAGE_PERMITS.clone().acquire_owned(),
        )
        .await
        .map_err(|_| AppError::capacity_error("plugin_installation_capacity"))?
        .map_err(|_| AppError::internal("installation_review_runtime_1"))?;
        let task = tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let metadata = std::fs::symlink_metadata(&root)
                .map_err(|_| AppError::internal("installation_review_runtime_2"))?;
            if !metadata.is_dir() || metadata.file_type().is_symlink() {
                return Err(AppError::Forbidden);
            }
            PluginRuntime::load(Some(root.to_str().ok_or(AppError::Forbidden)?), db)
        });
        tokio::time::timeout(COMPILATION_DEADLINE, task)
            .await
            .map_err(|_| AppError::capacity_error("plugin_installation_capacity"))?
            .map_err(|_| AppError::internal("installation_review_runtime_3"))?
    }

    pub async fn approve_installation(
        &self,
        id: &str,
        digest: &str,
        actor: &str,
    ) -> Result<(), AppError> {
        let record = self.db.plugin_installation(id).await?;
        if !matches!(record.status.as_str(), "review" | "registered")
            || record.review_digest.as_deref() != Some(digest)
        {
            return Err(AppError::Conflict("installation review changed".into()));
        }
        if record.status == "registered" {
            return Ok(());
        }
        let mut policy = self.install_policy().await?;
        let resolution = self
            .installation_release_policy(&record.idempotency_hash, &record.actor, &mut policy)
            .await?;
        if self
            .db
            .installer_network_snapshot_exists(&record.idempotency_hash, &record.actor)
            .await?
        {
            policy.network_snapshot_key = Some(record.idempotency_hash.clone());
        }
        // Recheck source policy on approval; installing before a trust-policy
        // change does not grandfather an artifact into execution authority.
        if record.packages.iter().any(|reference| {
            reference
                .rsplit_once("@sha256:")
                .is_none_or(|(source, _)| !policy.allowed_sources.contains(source))
        }) {
            return Err(AppError::Forbidden);
        }
        let root = policy
            .plugin_root
            .join(inventory_attempt_storage_id(&record.attempt_id)?);
        let runtime = self.review_runtime(root.clone()).await?;
        let trust = trust_digest(&policy).await?;
        if review_digest(&runtime, &trust)? != digest {
            return Err(AppError::Conflict(
                "installed bytes or signing trust changed after review; install a new inventory"
                    .into(),
            ));
        }
        for (reference, checkpoint) in &record.checkpoints {
            if !checkpoint_matches(&root, reference, &trust, checkpoint).await? {
                return Err(AppError::Conflict(
                    "installed package changed after verification".into(),
                ));
            }
        }
        let retained = retained_after_verified_packages(
            resolution
                .as_ref()
                .and_then(|value| value.retained.as_ref()),
            &record.packages,
            &record.checkpoints,
            &root,
            &trust,
        )
        .await?;
        if let Some(retained) = &retained {
            super::retained_installation::verify_retained_grants(retained, &runtime)?;
        }
        runtime.validate_stored_configurations().await?;
        let identities = runtime.package_identities();
        let mut grants = runtime
            .manifests()
            .into_iter()
            .map(|manifest| {
                let identity = identities
                    .get(&manifest.id)
                    .cloned()
                    .ok_or(AppError::internal("installation_approve_installation_1"))?;
                Ok((
                    manifest.id.clone(),
                    vec![PluginGrant {
                        version: manifest.version.clone(),
                        capabilities: manifest.capabilities.clone(),
                        manifest_digest: lifecycle::manifest_digest(&manifest)?,
                        identity,
                    }],
                ))
            })
            .collect::<Result<BTreeMap<_, _>, AppError>>()?;
        if let Some(resolution) = &resolution {
            if let Some(retained) = &retained {
                // Preserve other exact approvals; replacements need fresh approval.
                for (id, versions) in &retained.grants {
                    grants.insert(id.clone(), versions.clone());
                }
            }
            observe(
                Phase::BaseValidation,
                self.verify_installation_base(resolution),
            )
            .await?;
        }
        let entry = PreinstalledInventory { root, grants };
        let path = self.inventory_file.clone().ok_or(AppError::Forbidden)?;
        append_inventory_file(&path, &record.inventory_id, &entry).await?;
        self.stage(&record.inventory_id).await?;
        self.db
            .register_plugin_installation(id, digest, actor)
            .await
    }

    pub(crate) async fn reclaim_unreferenced_installation_attempts(
        &self,
    ) -> Result<usize, AppError> {
        if self.installation_policy_file.is_none() {
            return Ok(0);
        }
        let policy = self.install_policy().await?;
        self.refresh_inventory().await?;
        let inventory_roots = self
            .inventory
            .read()
            .await
            .values()
            .map(|entry| entry.root.clone())
            .collect::<BTreeSet<_>>();
        let referenced_attempts = self.db.referenced_plugin_installation_attempts().await?;
        let plugin_root = policy.plugin_root;
        tokio::task::spawn_blocking(move || {
            reclaim_installation_attempt_roots(
                &plugin_root,
                &inventory_roots,
                &referenced_attempts,
                ATTEMPT_RECLAMATION_GRACE,
            )
        })
        .await
        .map_err(|_| {
            AppError::internal("installation_reclaim_unreferenced_installation_attempts_1")
        })?
    }
}

fn inventory_attempt_id(name: &std::ffi::OsStr) -> Option<String> {
    let value = name.to_str()?.strip_prefix("mtc-attempt-")?;
    let attempt = uuid::Uuid::parse_str(value).ok()?;
    (attempt.to_string() == value).then(|| value.to_owned())
}

fn reclaim_installation_attempt_roots(
    plugin_root: &std::path::Path,
    inventory_roots: &BTreeSet<PathBuf>,
    referenced_attempts: &BTreeSet<String>,
    minimum_age: Duration,
) -> Result<usize, AppError> {
    let Some(parent) = allow_missing_plugin_root(std::fs::symlink_metadata(plugin_root))? else {
        return Ok(0);
    };
    if !parent.is_dir() || parent.file_type().is_symlink() {
        return Err(AppError::Forbidden);
    }
    let Some(entries) = allow_missing_plugin_root(std::fs::read_dir(plugin_root))? else {
        // The installer creates this directory later. Treat a concurrent
        // removal before that point the same as a first installation.
        return Ok(0);
    };
    let mut reclaimed = 0usize;
    for entry in entries {
        if reclaimed >= ATTEMPT_RECLAMATION_LIMIT {
            break;
        }
        let entry = entry
            .map_err(|_| AppError::internal("installation_reclaim_installation_attempt_roots_1"))?;
        let entry_name = entry.file_name();
        let (attempt_id, root, recovery_entry) =
            if let Some(attempt_id) = inventory_attempt_id(&entry_name) {
                (attempt_id, entry.path(), false)
            } else if let Some(original) = entry_name
                .to_str()
                .and_then(|name| name.strip_prefix(".mtc-reclaim-complete-"))
            {
                let Some(attempt_id) = inventory_attempt_id(std::ffi::OsStr::new(original)) else {
                    continue;
                };
                (attempt_id, plugin_root.join(original), true)
            } else if let Some(original) = entry_name
                .to_str()
                .and_then(|name| name.strip_prefix(".mtc-reclaim-"))
            {
                let Some(attempt_id) = inventory_attempt_id(std::ffi::OsStr::new(original)) else {
                    continue;
                };
                (attempt_id, plugin_root.join(original), true)
            } else {
                continue;
            };
        if referenced_attempts.contains(&attempt_id) || inventory_roots.contains(&root) {
            continue;
        }
        let metadata = match std::fs::symlink_metadata(entry.path()) {
            Ok(metadata)
                if !metadata.file_type().is_symlink()
                    && (metadata.is_dir() || recovery_entry && metadata.is_file()) =>
            {
                metadata
            }
            _ => continue,
        };
        if metadata
            .modified()
            .ok()
            .and_then(|modified| modified.elapsed().ok())
            .is_none_or(|age| age < minimum_age)
        {
            continue;
        }
        let inode_marker = plugin_root.join(format!(".mtc-publish-inode-mtc-attempt-{attempt_id}"));
        let result = if recovery_entry {
            crate::plugin_publication::clear_claimed_directory(&root, attempt_id.as_bytes())
        } else {
            std::fs::symlink_metadata(&inode_marker)
                .map(|_| ())
                .and_then(|()| {
                    crate::plugin_publication::clear_claimed_directory(&root, attempt_id.as_bytes())
                })
        };
        match result {
            Ok(true) => reclaimed += 1,
            Ok(false) => {}
            Err(error) => tracing::warn!(
                stage = "inventory_reclaim",
                errno = error.raw_os_error(),
                "plugin installation attempt reclamation failed"
            ),
        }
    }
    Ok(reclaimed)
}

fn allow_missing_plugin_root<T>(result: std::io::Result<T>) -> Result<Option<T>, AppError> {
    match result {
        Ok(value) => Ok(Some(value)),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(_) => Err(AppError::internal(
            "installation_allow_missing_plugin_root_1",
        )),
    }
}

async fn bounded_install_phase<T>(
    window: Phase,
    deadline: Duration,
    work: impl std::future::Future<Output = Result<T, AppError>>,
) -> Result<T, AppError> {
    let mut observation = Observation::start(window);
    match tokio::time::timeout(deadline, work).await {
        Ok(result) => {
            observation.result(&result);
            result
        }
        Err(_) => {
            observation.deadline();
            Err(AppError::capacity_error("plugin_installation_capacity"))
        }
    }
}

async fn run_with_lease<T, R: std::future::Future<Output = Result<(), AppError>>>(
    work: impl std::future::Future<Output = Result<T, AppError>>,
    mut renew: impl FnMut() -> R,
) -> Result<T, AppError> {
    tokio::pin!(work);
    let mut renewal = tokio::time::interval(LEASE_RENEWAL);
    renewal.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            result = &mut work => return result,
            _ = renewal.tick() => {
                let mut observation = Observation::start(Phase::LeaseRenew);
                let result = tokio::time::timeout(Duration::from_secs(10), renew()).await;
                match result {
                    Ok(result) => { observation.result(&result); result?; }
                    Err(_) => { observation.deadline(); return Err(AppError::capacity_error("plugin_installation_capacity")); }
                }
            }
        }
    }
}

impl CredentialFiles {
    fn valid(&self) -> bool {
        let basic = self.registry_username_file.is_some() && self.registry_password_file.is_some();
        let partial =
            self.registry_username_file.is_some() != self.registry_password_file.is_some();
        !(partial || basic && self.registry_bearer_token_file.is_some())
            && [
                &self.registry_username_file,
                &self.registry_password_file,
                &self.registry_bearer_token_file,
            ]
            .iter()
            .all(|path| path.as_ref().is_none_or(|path| path.is_absolute()))
    }

    fn apply(&self, command: &mut tokio::process::Command) {
        for (flag, path) in [
            ("--registry-username-file", &self.registry_username_file),
            ("--registry-password-file", &self.registry_password_file),
            (
                "--registry-bearer-token-file",
                &self.registry_bearer_token_file,
            ),
        ] {
            if let Some(path) = path {
                command.arg(flag).arg(path);
            }
        }
    }
}

impl InstallPolicy {
    fn egress_credentials_valid(&self) -> bool {
        match (
            &self.egress_proxy_username_file,
            &self.egress_proxy_password_file,
        ) {
            (None, None) => true,
            (Some(username), Some(password)) => {
                self.egress_proxy.is_some() && username.is_absolute() && password.is_absolute()
            }
            _ => false,
        }
    }

    fn apply_egress(&self, command: &mut tokio::process::Command) -> Result<(), AppError> {
        if !self.egress_credentials_valid() {
            return Err(AppError::Forbidden);
        }
        if let Some(proxy) = &self.egress_proxy {
            crate::network::validate_frozen_installer_proxy(proxy)
                .map_err(|_| AppError::Forbidden)?;
            command.arg("--egress-proxy").arg(proxy);
        }
        if self.ephemeral_proxy_credentials.is_some() {
            command.arg("--egress-proxy-credentials-stdin");
        }
        if let (Some(username), Some(password)) = (
            &self.egress_proxy_username_file,
            &self.egress_proxy_password_file,
        ) {
            command.arg("--egress-proxy-username-file").arg(username);
            command.arg("--egress-proxy-password-file").arg(password);
        }
        Ok(())
    }
    fn signer_policy_valid(&self) -> bool {
        if self.allowed_sources.is_empty() {
            return self.cosign_public_keys.is_empty()
                && self.cosign_keyless.is_none()
                && self.source_keyless.is_empty();
        }
        if self.source_keyless.is_empty() {
            return self.cosign_public_keys.is_empty() != self.cosign_keyless.is_none()
                && self
                    .cosign_keyless
                    .as_ref()
                    .is_none_or(|identity| identity.valid());
        }
        self.cosign_public_keys.is_empty()
            && self.cosign_keyless.is_none()
            && self.source_keyless.len() <= 16
            && self.source_keyless.keys().eq(self.allowed_sources.iter())
            && self
                .source_keyless
                .values()
                .all(|identity| identity.valid())
    }

    fn apply_signer(
        &self,
        reference: &str,
        command: &mut tokio::process::Command,
    ) -> Result<(), AppError> {
        let (source, digest) = reference
            .rsplit_once("@sha256:")
            .ok_or(AppError::Forbidden)?;
        if !self.signer_policy_valid()
            || !self.allowed_sources.contains(source)
            || source.contains('@')
            || digest.len() != 64
            || !digest.bytes().all(|byte| byte.is_ascii_hexdigit())
        {
            return Err(AppError::Forbidden);
        }
        let identity = if self.source_keyless.is_empty() {
            self.cosign_keyless.as_ref()
        } else {
            Some(self.source_keyless.get(source).ok_or(AppError::Forbidden)?)
        };
        for key in &self.cosign_public_keys {
            command.arg("--cosign-public-key").arg(key);
        }
        if let Some(identity) = identity {
            command
                .arg("--cosign-certificate-identity")
                .arg(&identity.identity)
                .arg("--cosign-certificate-oidc-issuer")
                .arg(&identity.issuer);
        }
        Ok(())
    }

    fn credentials_for(&self, reference: &str) -> Option<&CredentialFiles> {
        let (source, _) = reference.rsplit_once("@sha256:")?;
        self.source_credentials.get(source)
    }
}

fn deserialize_source_keyless<'de, D>(
    deserializer: D,
) -> Result<BTreeMap<String, crate::plugin::CosignKeylessIdentity>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    struct SourceKeylessVisitor;

    impl<'de> serde::de::Visitor<'de> for SourceKeylessVisitor {
        type Value = BTreeMap<String, crate::plugin::CosignKeylessIdentity>;

        fn expecting(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
            formatter.write_str("at most sixteen unique exact source signer entries")
        }

        fn visit_map<M>(self, mut entries: M) -> Result<Self::Value, M::Error>
        where
            M: serde::de::MapAccess<'de>,
        {
            let mut identities = BTreeMap::new();
            while let Some((source, identity)) = entries.next_entry()? {
                if identities.len() == 16 || identities.insert(source, identity).is_some() {
                    return Err(serde::de::Error::custom(
                        "duplicate or excessive source signers",
                    ));
                }
            }
            Ok(identities)
        }
    }

    deserializer.deserialize_map(SourceKeylessVisitor)
}

// The final name never exists without a complete, durable owner receipt. A
// killed creator leaves only an unreferenced hidden temporary directory; retries
// can claim the final name without deleting or adopting arbitrary existing roots.
fn log_installer_diagnostics(bytes: &[u8]) {
    for (stage, category, errno) in installer_diagnostics(bytes) {
        tracing::warn!(stage, category, errno, "plugin installer diagnostic");
    }
    for (operation, stderr_class, exit_code) in cosign_diagnostics(bytes) {
        tracing::warn!(
            operation,
            stderr_class,
            exit_code,
            "plugin cosign diagnostic"
        );
    }
}

fn cosign_diagnostics(bytes: &[u8]) -> Vec<(&'static str, &'static str, Option<i64>)> {
    let mut diagnostics = Vec::new();
    for line in bytes.split(|byte| *byte == b'\n') {
        let Ok(value) = serde_json::from_slice::<serde_json::Value>(line) else {
            continue;
        };
        if value
            .get("mtc_plugin_install")
            .and_then(serde_json::Value::as_u64)
            != Some(1)
            || value.get("stage").and_then(serde_json::Value::as_str) != Some("install")
            || value.get("category").and_then(serde_json::Value::as_str) != Some("signature")
        {
            continue;
        }
        let operation = match value
            .get("cosign_operation")
            .and_then(serde_json::Value::as_str)
        {
            Some("version") => "version",
            Some("verify") => "verify",
            Some("other") => "other",
            Some("workspace") => "workspace",
            _ => continue,
        };
        let stderr_class = match value
            .get("stderr_class")
            .and_then(serde_json::Value::as_str)
        {
            Some("storage_full") => "storage_full",
            Some("permission_denied") => "permission_denied",
            Some("tls_authority") => "tls_authority",
            Some("dns") => "dns",
            Some("deadline") => "deadline",
            Some("connection_refused") => "connection_refused",
            Some("network_unreachable") => "network_unreachable",
            Some("no_matching_signatures") => "no_matching_signatures",
            Some("unclassified") => "unclassified",
            Some("timeout") => "timeout",
            Some("process_io") => "process_io",
            Some("version_rejected") => "version_rejected",
            Some("workspace_io") => "workspace_io",
            _ => continue,
        };
        let exit_code = value
            .get("exit_code")
            .and_then(serde_json::Value::as_i64)
            .filter(|code| (0..=255).contains(code));
        diagnostics.push((operation, stderr_class, exit_code));
    }
    diagnostics
}

fn installer_diagnostics(bytes: &[u8]) -> Vec<(&'static str, &'static str, Option<i64>)> {
    let mut diagnostics = Vec::new();
    for line in bytes.split(|byte| *byte == b'\n') {
        let Ok(value) = serde_json::from_slice::<serde_json::Value>(line) else {
            continue;
        };
        if value
            .get("mtc_plugin_install")
            .and_then(serde_json::Value::as_u64)
            != Some(1)
        {
            continue;
        }
        let stage = match value.get("stage").and_then(serde_json::Value::as_str) {
            Some("package_publish") => "package_publish",
            Some("package_rename") => "package_rename",
            Some("install") => "install",
            _ => continue,
        };
        let category = match value.get("category").and_then(serde_json::Value::as_str) {
            Some("digest_pin") => "digest_pin",
            Some("source_policy") => "source_policy",
            Some("signature") => "signature",
            Some("registry") => "registry",
            Some("artifact") => "artifact",
            Some("package") => "package",
            Some("target_exists") => "target_exists",
            Some("storage") => "storage",
            _ => continue,
        };
        let errno = value
            .get("errno")
            .and_then(serde_json::Value::as_i64)
            .filter(|value| (1..=4095).contains(value));
        diagnostics.push((stage, category, errno));
    }
    diagnostics
}

#[cfg(target_os = "linux")]
fn claim_inventory_root(root: &std::path::Path, owner: &str) -> Result<(), AppError> {
    use rustix::fs::{Mode, OFlags, RenameFlags, open, renameat_with};
    use std::io::{Read, Write};
    let parent = root.parent().ok_or(AppError::Forbidden)?;
    let name = root.file_name().ok_or(AppError::Forbidden)?;
    let temporary = parent.join(format!(".mtc-inventory-claim-{}", uuid::Uuid::now_v7()));
    std::fs::create_dir(&temporary)
        .map_err(|_| AppError::internal("installation_claim_inventory_root_1"))?;
    let marker = temporary.join(".mtc-install-owner");
    let result = (|| {
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&marker)
            .map_err(|_| AppError::internal("installation_claim_inventory_root_2"))?;
        file.write_all(owner.as_bytes())
            .map_err(|_| AppError::internal("installation_claim_inventory_root_3"))?;
        file.sync_all()
            .map_err(|_| AppError::internal("installation_claim_inventory_root_4"))?;
        std::fs::File::open(&temporary)
            .and_then(|file| file.sync_all())
            .map_err(|_| AppError::internal("installation_claim_inventory_root_5"))?;
        crate::plugin_publication::reserve_directory_name(root, owner.as_bytes()).map_err(
            |error| {
                crate::plugin_publication::report_io("inventory_claim", &error);
                if error.kind() == std::io::ErrorKind::AlreadyExists {
                    AppError::Forbidden
                } else {
                    AppError::internal("installation_claim_inventory_root_1")
                }
            },
        )?;
        let directory = open(
            parent,
            OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC,
            Mode::empty(),
        )
        .map_err(|_| AppError::internal("installation_claim_inventory_root_6"))?;
        match renameat_with(
            &directory,
            temporary
                .file_name()
                .ok_or(AppError::internal("installation_claim_inventory_root_2"))?,
            &directory,
            name,
            RenameFlags::NOREPLACE,
        ) {
            Ok(()) => {}
            Err(error) if error == rustix::io::Errno::EXIST => {
                let metadata = std::fs::symlink_metadata(root).map_err(|_| AppError::Forbidden)?;
                if !metadata.is_dir() || metadata.file_type().is_symlink() {
                    return Err(AppError::Forbidden);
                }
                let existing_marker = root.join(".mtc-install-owner");
                let metadata =
                    std::fs::symlink_metadata(&existing_marker).map_err(|_| AppError::Forbidden)?;
                if !metadata.is_file() || metadata.file_type().is_symlink() {
                    return Err(AppError::Forbidden);
                }
                let mut existing = Vec::new();
                std::fs::File::open(existing_marker)
                    .map_err(|_| AppError::Forbidden)?
                    .take(65)
                    .read_to_end(&mut existing)
                    .map_err(|_| AppError::internal("installation_claim_inventory_root_7"))?;
                if existing != owner.as_bytes() {
                    return Err(AppError::Forbidden);
                }
            }
            Err(error) if crate::plugin_publication::unsupported_rename(error) => {
                let publish = || -> std::io::Result<()> {
                    let directory =
                        crate::plugin_publication::claim_directory(root, owner.as_bytes())?;
                    crate::plugin_publication::link_file_at(
                        &marker,
                        &directory,
                        std::path::Path::new(".mtc-install-owner"),
                    )?;
                    rustix::fs::fsync(&directory)?;
                    crate::plugin_publication::claim_directory(root, owner.as_bytes())?;
                    Ok(())
                };
                publish().map_err(|error| {
                    crate::plugin_publication::report_io("inventory_claim", &error);
                    if error.kind() == std::io::ErrorKind::AlreadyExists {
                        AppError::Forbidden
                    } else {
                        AppError::internal("installation_claim_inventory_root_3")
                    }
                })?;
            }
            Err(error) => {
                crate::plugin_publication::report_io("inventory_rename", &error.into());
                return Err(AppError::internal("installation_claim_inventory_root_4"));
            }
        }
        crate::plugin_publication::bind_existing_directory(root, owner.as_bytes()).map_err(
            |error| {
                crate::plugin_publication::report_io("inventory_claim", &error);
                if error.kind() == std::io::ErrorKind::AlreadyExists {
                    AppError::Forbidden
                } else {
                    AppError::internal("installation_claim_inventory_root_5")
                }
            },
        )?;
        std::fs::File::open(parent)
            .and_then(|file| file.sync_all())
            .map_err(|_| AppError::internal("installation_claim_inventory_root_8"))
    })();
    // Only files created by this invocation, never an existing inventory.
    let _ = std::fs::remove_file(marker);
    let _ = std::fs::remove_dir(temporary);
    result
}

fn inventory_attempt_storage_id(attempt_id: &str) -> Result<String, AppError> {
    let attempt = uuid::Uuid::parse_str(attempt_id)
        .map_err(|_| AppError::internal("installation_inventory_attempt_storage_id_1"))?;
    if attempt.to_string() != attempt_id {
        return Err(AppError::internal(
            "installation_inventory_attempt_storage_id_1",
        ));
    }
    Ok(format!("mtc-attempt-{attempt}"))
}

#[cfg(not(target_os = "linux"))]
fn claim_inventory_root(_root: &std::path::Path, _owner: &str) -> Result<(), AppError> {
    Err(AppError::Forbidden)
}

/// Keep the frozen base intact for retries, including resolutions created before
/// replacement installs were supported. Never derive exclusions from unverified
/// release metadata or from arbitrary packages present in the attempt directory.
async fn retained_after_verified_packages(
    retained: Option<&PreinstalledInventory>,
    packages: &[String],
    checkpoints: &BTreeMap<String, PackageCheckpoint>,
    root: &std::path::Path,
    trust: &str,
) -> Result<Option<PreinstalledInventory>, AppError> {
    let Some(retained) = retained else {
        return Ok(None);
    };
    if checkpoints.len() != packages.len() {
        return Err(AppError::Forbidden);
    }
    let mut replacements = BTreeSet::new();
    for reference in packages {
        let checkpoint = checkpoints.get(reference).ok_or(AppError::Forbidden)?;
        if !checkpoint_matches(root, reference, trust, checkpoint).await?
            || !replacements.insert(checkpoint.plugin_id.clone())
        {
            return Err(AppError::Forbidden);
        }
    }
    let mut retained = retained.clone();
    retained.grants.retain(|id, _| !replacements.contains(id));
    Ok(Some(retained))
}

async fn package_checkpoint(
    root: &std::path::Path,
    reference: &str,
    trust: &str,
) -> Result<PackageCheckpoint, AppError> {
    let root = root.to_owned();
    let reference = reference.to_owned();
    let trust = trust.to_owned();
    let mut admission = Observation::start(Phase::CheckpointPermit);
    let permit = tokio::time::timeout(
        ADMISSION_WAIT,
        INSTALL_STORAGE_PERMITS.clone().acquire_owned(),
    )
    .await
    .map_err(|_| AppError::capacity_error("plugin_installation_capacity"))
    .and_then(|result| result.map_err(|_| AppError::internal("installation_package_checkpoint_1")));
    admission.result(&permit);
    let permit = permit?;
    let span = tracing::Span::current();
    let task = tokio::task::spawn_blocking(move || {
        let _entered = span.enter();
        let _permit = permit;
        let mut scan = Observation::start(Phase::CheckpointScan);
        let result = (|| {
            use std::io::Read;
            let (source, digest) = reference.rsplit_once('@').ok_or(AppError::Forbidden)?;
            let mut found = None;
            let mut count = 0;
            for entry in std::fs::read_dir(&root)
                .map_err(|_| AppError::internal("installation_package_checkpoint_2"))?
            {
                let entry =
                    entry.map_err(|_| AppError::internal("installation_package_checkpoint_3"))?;
                if entry.file_name().to_string_lossy().starts_with('.') {
                    continue;
                }
                count += 1;
                if count > 16 {
                    return Err(AppError::Forbidden);
                }
                let path = entry.path();
                let metadata = std::fs::symlink_metadata(&path)
                    .map_err(|_| AppError::internal("installation_package_checkpoint_4"))?;
                if !metadata.is_dir() || metadata.file_type().is_symlink() {
                    return Err(AppError::Forbidden);
                }
                let mut receipt = Vec::new();
                std::fs::File::open(path.join(".mtc-oci-install.json"))
                    .map_err(|_| AppError::Forbidden)?
                    .take(16385)
                    .read_to_end(&mut receipt)
                    .map_err(|_| AppError::internal("installation_package_checkpoint_5"))?;
                if receipt.len() > 16384 {
                    return Err(AppError::Forbidden);
                }
                let receipt: super::super::PluginInstallProvenance =
                    serde_json::from_slice(&receipt).map_err(|_| AppError::Forbidden)?;
                if receipt.source != source
                    || receipt.digest != digest
                    || !matches!(
                        receipt.signature_policy.as_str(),
                        "cosign-public-key" | "cosign-keyless"
                    )
                {
                    continue;
                }
                let manifest = super::super::validate_plugin_package(&path)?;
                if entry.file_name() != std::ffi::OsStr::new(&manifest.id) || found.is_some() {
                    return Err(AppError::Forbidden);
                }
                found = Some(PackageCheckpoint {
                    trust_digest: trust.clone(),
                    plugin_id: manifest.id,
                    tree_digest: package_tree_digest(&path)?,
                });
            }
            found.ok_or(AppError::Forbidden)
        })();
        scan.result(&result);
        result
    });
    tokio::time::timeout(STORAGE_DEADLINE, task)
        .await
        .map_err(|_| AppError::capacity_error("plugin_installation_capacity"))?
        .map_err(|_| AppError::internal("installation_package_checkpoint_6"))?
}

async fn checkpoint_matches(
    root: &std::path::Path,
    reference: &str,
    trust: &str,
    checkpoint: &PackageCheckpoint,
) -> Result<bool, AppError> {
    if checkpoint.trust_digest != trust {
        return Ok(false);
    }
    let actual = package_checkpoint(root, reference, trust).await?;
    Ok(actual.plugin_id == checkpoint.plugin_id && actual.tree_digest == checkpoint.tree_digest)
}

fn package_tree_digest(root: &std::path::Path) -> Result<String, AppError> {
    use sha2::{Digest, Sha256};
    use std::io::Read;
    let mut pending = vec![PathBuf::new()];
    let mut files = BTreeMap::new();
    let mut entries = 0;
    let mut total = 0;
    while let Some(relative) = pending.pop() {
        let path = root.join(&relative);
        let metadata = std::fs::symlink_metadata(&path)
            .map_err(|_| AppError::internal("installation_package_tree_digest_1"))?;
        if metadata.file_type().is_symlink() || relative.as_os_str().len() > 240 {
            return Err(AppError::Forbidden);
        }
        if metadata.is_dir() {
            for entry in std::fs::read_dir(path)
                .map_err(|_| AppError::internal("installation_package_tree_digest_2"))?
            {
                let entry =
                    entry.map_err(|_| AppError::internal("installation_package_tree_digest_3"))?;
                entries += 1;
                if entries > 64 * 240 {
                    return Err(AppError::Forbidden);
                }
                pending.push(relative.join(entry.file_name()));
            }
        } else if metadata.is_file() {
            if files.len() >= 65 || metadata.len() > 64 * 1024 * 1024 {
                return Err(AppError::Forbidden);
            }
            let mut file = std::fs::File::open(path)
                .map_err(|_| AppError::internal("installation_package_tree_digest_4"))?
                .take(64 * 1024 * 1024 + 1);
            let mut hash = Sha256::new();
            let mut buffer = [0u8; 65536];
            loop {
                let count = file
                    .read(&mut buffer)
                    .map_err(|_| AppError::internal("installation_package_tree_digest_5"))?;
                if count == 0 {
                    break;
                }
                total += count;
                if total > 80 * 1024 * 1024 + 16384 {
                    return Err(AppError::Forbidden);
                }
                hash.update(&buffer[..count]);
            }
            files.insert(relative, format!("{:x}", hash.finalize()));
        } else {
            return Err(AppError::Forbidden);
        }
    }
    super::super::plugin_configuration_schema_digest(&json!(files))
}

fn review_digest(runtime: &PluginRuntime, trust: &str) -> Result<String, AppError> {
    super::super::plugin_configuration_schema_digest(
        &json!({"manifests":runtime.manifests(),"identities":runtime.package_identities(),"trust":trust}),
    )
}

async fn trust_digest(policy: &InstallPolicy) -> Result<String, AppError> {
    let mut keys = Vec::new();
    for path in &policy.cosign_public_keys {
        let file = tokio::fs::File::open(path)
            .await
            .map_err(|_| AppError::internal("installation_trust_digest_1"))?;
        let mut bytes = Vec::new();
        file.take(65537)
            .read_to_end(&mut bytes)
            .await
            .map_err(|_| AppError::internal("installation_trust_digest_2"))?;
        if bytes.is_empty() || bytes.len() > 65536 {
            return Err(AppError::Forbidden);
        }
        keys.push(bytes);
    }
    let mut trust = json!({"sources":policy.allowed_sources,"keys":keys});
    if let Some(snapshot) = &policy.network_snapshot_key {
        trust["network_snapshot_key"] = json!(snapshot);
    } else if let Some(proxy) = &policy.egress_proxy {
        trust["egress_proxy"] = json!(proxy);
    }
    if policy.network_snapshot_key.is_none()
        && let (Some(username), Some(password)) = (
            &policy.egress_proxy_username_file,
            &policy.egress_proxy_password_file,
        )
    {
        trust["egress_proxy_username_file"] = json!(username);
        trust["egress_proxy_password_file"] = json!(password);
    }
    // Preserve existing public-key review digests; keyless identities are part
    // of the reviewed authority and invalidate checkpoints when changed.
    if let Some(identity) = &policy.cosign_keyless {
        trust["keyless"] = serde_json::to_value(identity)
            .map_err(|_| AppError::internal("installation_trust_digest_3"))?;
    }
    if !policy.source_keyless.is_empty() {
        trust["source_keyless"] = serde_json::to_value(&policy.source_keyless)
            .map_err(|_| AppError::internal("installation_trust_digest_4"))?;
    }
    super::super::plugin_configuration_schema_digest(&trust)
}

fn apply_frozen_installer_network(
    frozen: &crate::db::plugin_installer_network::FrozenInstallerNetwork,
    policy: &mut InstallPolicy,
) -> Result<(), AppError> {
    policy.egress_proxy = frozen.proxy_url.clone();
    policy.egress_proxy_username_file = None;
    policy.egress_proxy_password_file = None;
    if let Some(proxy) = &mut policy.egress_proxy {
        let mut url = url::Url::parse(proxy).map_err(|_| AppError::Forbidden)?;
        let address = frozen.proxy_addresses.first().ok_or(AppError::Forbidden)?;
        // Both OCI and external Cosign consume the same frozen literal proxy.
        if url.scheme() == "https" && frozen.proxy_host.is_some() {
            return Err(AppError::BadRequest(
                "HTTPS installation proxies require an IP address endpoint".into(),
            ));
        }
        url.set_ip_host(address.ip())
            .map_err(|_| AppError::Forbidden)?;
        *proxy = url.to_string();
    }
    policy.ephemeral_proxy_credentials = match (&frozen.username, &frozen.password) {
        (Some(username), Some(password)) => Some((username.clone(), password.clone())),
        (None, None) => None,
        _ => {
            return Err(AppError::BadRequest(
                "proxy username and password must be supplied together".into(),
            ));
        }
    };
    Ok(())
}

pub(super) async fn append_inventory_file(
    path: &std::path::Path,
    id: &str,
    entry: &PreinstalledInventory,
) -> Result<(), AppError> {
    let path = path.to_owned();
    let id = id.to_owned();
    let entry = entry.clone();
    tokio::task::spawn_blocking(move || {
        use std::io::{Read, Write};
        let _lock = super::inventory_lock::write_lock(&path)?;
        let mut bytes = Vec::new();
        std::fs::File::open(&path)
            .map_err(|_| AppError::internal("installation_append_inventory_file_2"))?
            .take(4 * 1024 * 1024 + 1)
            .read_to_end(&mut bytes)
            .map_err(|_| AppError::internal("installation_append_inventory_file_3"))?;
        if bytes.len() > 4 * 1024 * 1024 {
            return Err(AppError::Forbidden);
        }
        let mut inventory: BTreeMap<String, PreinstalledInventory> =
            serde_json::from_slice(&bytes).map_err(|_| AppError::Forbidden)?;
        if let Some(existing) = inventory.get(&id) {
            if serde_json::to_value(existing)
                .map_err(|_| AppError::internal("installation_append_inventory_file_4"))?
                == serde_json::to_value(&entry)
                    .map_err(|_| AppError::internal("installation_append_inventory_file_5"))?
            {
                return Ok(());
            }
            return Err(AppError::Conflict("inventory ID is immutable".into()));
        }
        inventory.insert(id, entry);
        let bytes = serde_json::to_vec(&inventory)
            .map_err(|_| AppError::internal("installation_append_inventory_file_6"))?;
        if bytes.len() > 4 * 1024 * 1024 {
            return Err(AppError::Forbidden);
        }
        let parent = path.parent().ok_or(AppError::Forbidden)?;
        let temporary = parent.join(format!(".mtc-inventory-{}", uuid::Uuid::now_v7()));
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&temporary)
            .map_err(|_| AppError::internal("installation_append_inventory_file_7"))?;
        let result = (|| {
            file.set_permissions(
                std::fs::metadata(&path)
                    .map_err(|_| AppError::internal("installation_append_inventory_file_8"))?
                    .permissions(),
            )
            .map_err(|_| AppError::internal("installation_append_inventory_file_9"))?;
            file.write_all(&bytes)
                .map_err(|_| AppError::internal("installation_append_inventory_file_10"))?;
            file.sync_all()
                .map_err(|_| AppError::internal("installation_append_inventory_file_11"))?;
            std::fs::rename(&temporary, &path)
                .map_err(|_| AppError::internal("installation_append_inventory_file_12"))?;
            std::fs::File::open(parent)
                .and_then(|file| file.sync_all())
                .map_err(|_| AppError::internal("installation_append_inventory_file_13"))
        })();
        if result.is_err() {
            let _ = std::fs::remove_file(&temporary);
        }
        result
    })
    .await
    .map_err(|_| AppError::internal("installation_append_inventory_file_14"))?
}

#[cfg(test)]
mod tests {
    #[tokio::test]
    async fn installation_proxy_secret_refs_are_review_bound_and_not_http_inputs() {
        let mut value = source_signer_policy();
        value["egress_proxy"] = json!("socks5h://100.64.0.2:1080");
        let anonymous: InstallPolicy = serde_json::from_value(value.clone()).unwrap();
        let original = trust_digest(&anonymous).await.unwrap();
        value["egress_proxy_username_file"] = json!("/protected/proxy/username");
        value["egress_proxy_password_file"] = json!("/protected/proxy/password");
        let policy: InstallPolicy = serde_json::from_value(value.clone()).unwrap();
        let mut command = tokio::process::Command::new("install-plugin-oci");
        policy.apply_egress(&mut command).unwrap();
        assert_eq!(
            command
                .as_std()
                .get_args()
                .map(|argument| argument.to_str().unwrap())
                .collect::<Vec<_>>(),
            vec![
                "--egress-proxy",
                "socks5h://100.64.0.2:1080",
                "--egress-proxy-username-file",
                "/protected/proxy/username",
                "--egress-proxy-password-file",
                "/protected/proxy/password",
            ]
        );
        assert_eq!(command.as_std().get_envs().count(), 0);
        assert_ne!(original, trust_digest(&policy).await.unwrap());
        for (field, invalid) in [
            ("egress_proxy", serde_json::Value::Null),
            ("egress_proxy_username_file", serde_json::Value::Null),
            ("egress_proxy_password_file", json!("relative")),
        ] {
            let mut changed = value.clone();
            changed[field] = invalid;
            let rejected: InstallPolicy = serde_json::from_value(changed).unwrap();
            let mut command = tokio::process::Command::new("install-plugin-oci");
            assert!(rejected.apply_egress(&mut command).is_err());
            assert_eq!(command.as_std().get_args().count(), 0);
        }
        for field in ["egress_proxy_username_file", "egress_proxy_password_file"] {
            let mut request = json!({"inventory_id":"candidate", "packages":[]});
            request[field] = json!("/private/credential");
            assert!(serde_json::from_value::<InstallPluginRequest>(request).is_err());
        }
    }

    #[tokio::test]
    async fn installation_proxy_is_explicit_and_review_bound() {
        let mut value = source_signer_policy();
        let legacy: InstallPolicy = serde_json::from_value(value.clone()).unwrap();
        let original = trust_digest(&legacy).await.unwrap();
        let mut command = tokio::process::Command::new("install-plugin-oci");
        legacy.apply_egress(&mut command).unwrap();
        assert_eq!(command.as_std().get_args().count(), 0);
        value["egress_proxy"] = json!("socks5h://100.64.0.2:1080");
        let policy: InstallPolicy = serde_json::from_value(value.clone()).unwrap();
        policy.apply_egress(&mut command).unwrap();
        assert_eq!(
            command
                .as_std()
                .get_args()
                .map(|argument| argument.to_str().unwrap())
                .collect::<Vec<_>>(),
            vec!["--egress-proxy", "socks5h://100.64.0.2:1080"]
        );
        assert_ne!(original, trust_digest(&policy).await.unwrap());
        value["egress_proxy"] = json!("socks5h://secret:token@100.64.0.2:1080");
        let rejected: InstallPolicy = serde_json::from_value(value).unwrap();
        let mut command = tokio::process::Command::new("install-plugin-oci");
        assert!(rejected.apply_egress(&mut command).is_err());
        assert_eq!(command.as_std().get_args().count(), 0);
        assert!(serde_json::from_value::<InstallPluginRequest>(json!({"inventory_id":"candidate","packages":[],"egress_proxy":"socks5h://100.64.0.2:1080"})).is_err());
    }

    #[test]
    fn cosign_diagnostic_projection_rejects_untrusted_fields() {
        let bytes = br#"secret raw stderr
{"mtc_plugin_install":1,"stage":"install","category":"signature","cosign_operation":"verify","stderr_class":"tls_authority","exit_code":1,"message":"secret/path"}
{"mtc_plugin_install":1,"stage":"install","category":"signature","cosign_operation":"secret","stderr_class":"tls_authority"}
{"mtc_plugin_install":1,"stage":"install","category":"signature","cosign_operation":"verify","stderr_class":"secret/path"}
{"mtc_plugin_install":1,"stage":"install","category":"signature","cosign_operation":"version","stderr_class":"process_io","exit_code":999999}
"#;
        assert_eq!(
            super::cosign_diagnostics(bytes),
            vec![
                ("verify", "tls_authority", Some(1)),
                ("version", "process_io", None)
            ]
        );
    }

    #[test]
    fn installer_diagnostic_projection_never_forwards_untrusted_text() {
        let bytes = br#"raw secret/path/provider body
{"mtc_plugin_install":1,"stage":"package_publish","category":"storage","errno":22,"message":"secret/path"}
{"mtc_plugin_install":1,"stage":"secret/path","category":"storage","errno":22}
{"mtc_plugin_install":1,"stage":"install","category":"secret/path"}
{"mtc_plugin_install":1,"stage":"install","category":"signature","errno":"secret/path"}
{"mtc_plugin_install":1,"stage":"package_rename","category":"storage","errno":999999}
"#;
        assert_eq!(
            super::installer_diagnostics(bytes),
            vec![
                ("package_publish", "storage", Some(22)),
                ("install", "signature", None),
                ("package_rename", "storage", None),
            ]
        );
    }
    use super::*;
    use crate::{
        AppState,
        config::{Config, RuntimeRole},
    };
    use axum::{
        body::Body,
        http::{Request, StatusCode, header},
    };
    use tower::ServiceExt;

    fn source_signer_policy() -> serde_json::Value {
        json!({
            "plugin_root": "/var/lib/plugins",
            "allowed_sources": ["ghcr.io/example/health", "ghcr.io/example/claude"],
            "source_keyless": {
                "ghcr.io/example/health": {
                    "issuer": "https://token.actions.githubusercontent.com",
                    "identity": "https://github.com/example/health/.github/workflows/publish.yml@refs/heads/master"
                },
                "ghcr.io/example/claude": {
                    "issuer": "https://token.actions.githubusercontent.com",
                    "identity": "https://github.com/example/claude/.github/workflows/publish.yml@refs/heads/master"
                }
            }
        })
    }

    #[test]
    fn source_keyless_selects_only_exact_signer_arguments() {
        let policy: InstallPolicy = serde_json::from_value(source_signer_policy()).unwrap();
        assert!(policy.signer_policy_valid());
        for (source, identity) in &policy.source_keyless {
            let mut command = tokio::process::Command::new("install-plugin-oci");
            policy
                .apply_signer(&format!("{source}@sha256:{}", "a".repeat(64)), &mut command)
                .unwrap();
            let arguments: Vec<_> = command
                .as_std()
                .get_args()
                .map(|arg| arg.to_str().unwrap())
                .collect();
            assert_eq!(
                arguments,
                vec![
                    "--cosign-certificate-identity",
                    &identity.identity,
                    "--cosign-certificate-oidc-issuer",
                    &identity.issuer
                ]
            );
        }
        for reference in [
            format!("ghcr.io/example/unknown@sha256:{}", "a".repeat(64)),
            format!("ghcr.io/example/claude/child@sha256:{}", "a".repeat(64)),
            format!("ghcr.io/example/claude:latest@sha256:{}", "a".repeat(64)),
            "ghcr.io/example/claude".into(),
            "ghcr.io/example/claude@sha256:bad".into(),
        ] {
            let mut command = tokio::process::Command::new("install-plugin-oci");
            assert!(policy.apply_signer(&reference, &mut command).is_err());
            assert_eq!(command.as_std().get_args().count(), 0);
        }
    }

    #[tokio::test]
    #[cfg(target_os = "linux")]
    async fn source_keyless_worker_selects_two_exact_signers() {
        const CHILD_ROOT: &str = "MTC_SOURCE_SIGNER_WORKER_TEST_ROOT";
        let Ok(child_root) = std::env::var(CHILD_ROOT) else {
            use std::os::unix::fs::PermissionsExt;
            let directory = tempfile::tempdir().unwrap();
            let bin = directory.path().join("bin");
            std::fs::create_dir(&bin).unwrap();
            std::fs::create_dir(directory.path().join("lib")).unwrap();
            let executable = bin.join("worker-test");
            std::fs::copy(std::env::current_exe().unwrap(), &executable).unwrap();
            let installer = bin.join("install-plugin-oci");
            std::fs::write(&installer, r#"#!/bin/sh
set -eu
reference=$1
shift
root=
attempt=
identity=
issuer=
while [ "$#" -gt 0 ]; do
    case "$1" in
        --plugin-dir) root=$2 ;;
        --publication-attempt-id) attempt=$2 ;;
        --cosign-certificate-identity) identity=$2 ;;
        --cosign-certificate-oidc-issuer) issuer=$2 ;;
        --allowed-source) ;;
        *) exit 90 ;;
    esac
    shift 2
done
source=${reference%@sha256:*}
digest=${reference##*@}
# Controlled failure used by the lifecycle entrypoint assertions below.
case "$digest" in
    sha256:bbbb*) printf '%s\n' 'private-lifecycle-sentinel /secret/path credential upstream-response' >&2; exit 91 ;;
esac
name=${source##*/}
printf '%s\n%s\n%s\n' "$reference" "$identity" "$issuer" >> "$root/worker-arguments"
package="$root/mtc-attempt-$attempt/$name"
mkdir "$package"
printf '{"id":"%s","version":"1.0.0","wit_version":"0.2.0","wasm":null,"capabilities":[],"contributions":{}}' "$name" > "$package/plugin.json"
printf '{"format_version":1,"source":"%s","digest":"%s","signature_policy":"cosign-keyless"}' "$source" "$digest" > "$package/.mtc-oci-install.json"
"#).unwrap();
            std::fs::set_permissions(&installer, std::fs::Permissions::from_mode(0o700)).unwrap();
            let output = tokio::time::timeout(
                Duration::from_secs(120),
                tokio::process::Command::new(executable)
                    .arg("source_keyless_worker_selects_two_exact_signers")
                    .arg("--nocapture")
                    .env(CHILD_ROOT, directory.path())
                    .kill_on_drop(true)
                    .output(),
            )
            .await
            .unwrap()
            .unwrap();
            assert!(
                output.status.success(),
                "{}\n{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
            return;
        };
        assert_eq!(
            std::env::current_exe().unwrap().parent().unwrap(),
            PathBuf::from(child_root).join("bin")
        );
        let (directory, state, _, _) = fixture().await;
        let authority = state.application_plugins.as_ref().unwrap();
        let mut value = source_signer_policy();
        value["plugin_root"] = json!(directory.path().join("worker-root"));
        std::fs::write(
            directory.path().join("policy.json"),
            serde_json::to_vec(&value).unwrap(),
        )
        .unwrap();
        let policy = authority.install_policy().await.unwrap();
        let packages: Vec<_> = policy
            .allowed_sources
            .iter()
            .map(|source| format!("{source}@sha256:{}", "a".repeat(64)))
            .collect();
        let input = InstallPluginRequest {
            inventory_id: "worker-signers".into(),
            packages,
            release_resolution_id: None,
            release_descriptor_sha256: None,
            network: None,
        };
        let (record, run) = state
            .db
            .begin_plugin_installation(
                &input.inventory_id,
                &json!(input.packages),
                "worker-hash",
                "worker-key",
                "bootstrap",
                crate::db::unix_millis() + 270000,
            )
            .await
            .unwrap();
        assert!(run);
        let (_, review) = authority
            .perform_install(&record.id, &record.attempt_id, &input, &policy)
            .await
            .unwrap();
        assert_eq!(review["plugins"].as_array().unwrap().len(), 2);
        let captured =
            std::fs::read_to_string(policy.plugin_root.join("worker-arguments")).unwrap();
        let expected: String = input
            .packages
            .iter()
            .map(|reference| {
                let source = reference.rsplit_once("@sha256:").unwrap().0;
                let signer = &policy.source_keyless[source];
                format!("{reference}\n{}\n{}\n", signer.identity, signer.issuer)
            })
            .collect();
        assert_eq!(captured, expected);
        assert_eq!(
            state
                .db
                .plugin_installation(&record.id)
                .await
                .unwrap()
                .completed_packages,
            2
        );
        state
            .db
            .finish_plugin_installation(&record.id, &record.attempt_id, None)
            .await
            .unwrap();
        let revision = state
            .db
            .optional_application_plugin_head()
            .await
            .unwrap()
            .unwrap()
            .revision;
        let (subscriber, bytes) = diagnostics::tests::capture();
        let _subscriber = tracing::subscriber::set_default(subscriber);
        let source = policy.allowed_sources.iter().next().unwrap();
        let bad = format!("{source}@sha256:{}", "b".repeat(64));
        let good = format!("{source}@sha256:{}", "a".repeat(64));
        let mut attempts = Vec::new();
        for (expected_complete, packages) in [(0, vec![bad.clone()]), (1, vec![good, bad])] {
            let record = authority
                .install(
                    InstallPluginRequest {
                        inventory_id: format!("diagnostic-{expected_complete}"),
                        packages,
                        release_resolution_id: None,
                        release_descriptor_sha256: None,
                        network: None,
                    },
                    &format!("diagnostic-key-{expected_complete}"),
                    "bootstrap",
                )
                .await
                .unwrap();
            let terminal = tokio::time::timeout(Duration::from_secs(10), async {
                loop {
                    let terminal = state.db.plugin_installation(&record.id).await.unwrap();
                    if terminal.status != "installing" {
                        break terminal;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .unwrap();
            assert_eq!(terminal.status, "failed");
            assert_eq!(terminal.completed_packages, expected_complete);
            attempts.push(terminal.attempt_id);
        }
        assert_ne!(attempts[0], attempts[1]);
        assert_eq!(
            state
                .db
                .optional_application_plugin_head()
                .await
                .unwrap()
                .unwrap()
                .revision,
            revision
        );
        let output = String::from_utf8(bytes.lock().unwrap().clone()).unwrap();
        for attempt in attempts {
            assert!(output.contains(&attempt));
        }
        assert_eq!(
            output.matches("finish_outcome=\"failed_recorded\"").count(),
            2
        );
        assert!(output.contains("checkpoint_outcome=\"computed\""));
        assert!(output.contains("checkpoint_outcome=\"persisted\" completed_packages=1"));
        for secret in [
            "private-lifecycle-sentinel",
            "/secret/path",
            "credential",
            "upstream-response",
            "ghcr.io/example",
            "diagnostic-key",
        ] {
            assert!(
                !output.contains(secret),
                "private installation input reached lifecycle logs"
            );
        }
    }

    #[tokio::test]
    async fn source_keyless_rejects_invalid_policy_at_load_and_selection() {
        let (directory, state, _, _) = fixture().await;
        let authority = state.application_plugins.as_ref().unwrap();
        let valid = source_signer_policy();
        std::fs::write(
            directory.path().join("policy.json"),
            serde_json::to_vec(&valid).unwrap(),
        )
        .unwrap();
        assert!(authority.install_policy().await.is_ok());
        let mut invalid = Vec::new();
        for (field, value) in [
            (
                "cosign_keyless",
                valid["source_keyless"]["ghcr.io/example/health"].clone(),
            ),
            ("cosign_public_keys", json!(["/run/trust/pub.pem"])),
            ("allowed_sources", json!(["ghcr.io/example/health"])),
            (
                "allowed_sources",
                json!([
                    "ghcr.io/example/health",
                    "ghcr.io/example/claude",
                    "ghcr.io/example/extra"
                ]),
            ),
        ] {
            let mut policy = valid.clone();
            policy[field] = value;
            invalid.push(policy);
        }
        for (field, value) in [
            ("issuer", "https://untrusted.example"),
            (
                "identity",
                "https://github.com/example/*/.github/workflows/publish.yml@refs/heads/master",
            ),
        ] {
            let mut policy = valid.clone();
            policy["source_keyless"]["ghcr.io/example/claude"][field] = json!(value);
            invalid.push(policy);
        }
        for value in invalid {
            std::fs::write(
                directory.path().join("policy.json"),
                serde_json::to_vec(&value).unwrap(),
            )
            .unwrap();
            assert!(authority.install_policy().await.is_err());
            let policy: InstallPolicy = serde_json::from_value(value).unwrap();
            let mut command = tokio::process::Command::new("install-plugin-oci");
            assert!(
                policy
                    .apply_signer(
                        &format!("ghcr.io/example/claude@sha256:{}", "a".repeat(64)),
                        &mut command
                    )
                    .is_err()
            );
            assert_eq!(command.as_std().get_args().count(), 0);
        }
        let identity =
            serde_json::to_string(&valid["source_keyless"]["ghcr.io/example/health"]).unwrap();
        let duplicate = format!(
            r#"{{"plugin_root":"/plugins","allowed_sources":["source"],"source_keyless":{{"source":{identity},"source":{identity}}}}}"#
        );
        assert!(serde_json::from_str::<InstallPolicy>(&duplicate).is_err());
        let mut excessive = valid;
        excessive["source_keyless"] = json!({});
        for index in 0..17 {
            excessive["source_keyless"][format!("source-{index}")] =
                serde_json::from_str(&identity).unwrap();
            if index == 15 {
                assert!(serde_json::from_value::<InstallPolicy>(excessive.clone()).is_ok());
            }
        }
        assert!(serde_json::from_value::<InstallPolicy>(excessive).is_err());
    }

    #[tokio::test]
    async fn source_keyless_fingerprint_binds_mapping_and_preserves_legacy() {
        let mut value = source_signer_policy();
        let policy: InstallPolicy = serde_json::from_value(value.clone()).unwrap();
        let original = trust_digest(&policy).await.unwrap();
        for field in ["identity", "issuer"] {
            let mut changed = source_signer_policy();
            changed["source_keyless"]["ghcr.io/example/claude"][field] = json!("changed");
            let changed: InstallPolicy = serde_json::from_value(changed).unwrap();
            assert_ne!(original, trust_digest(&changed).await.unwrap());
        }
        let health = value["source_keyless"]["ghcr.io/example/health"].clone();
        value["source_keyless"]["ghcr.io/example/health"] =
            value["source_keyless"]["ghcr.io/example/claude"].clone();
        value["source_keyless"]["ghcr.io/example/claude"] = health.clone();
        let swapped: InstallPolicy = serde_json::from_value(value.clone()).unwrap();
        assert_ne!(original, trust_digest(&swapped).await.unwrap());
        value.as_object_mut().unwrap().remove("source_keyless");
        value["cosign_keyless"] = health;
        let legacy: InstallPolicy = serde_json::from_value(value.clone()).unwrap();
        let expected = super::super::super::plugin_configuration_schema_digest(&json!({
            "sources": legacy.allowed_sources, "keys": [], "keyless": legacy.cosign_keyless
        }))
        .unwrap();
        assert_eq!(expected, trust_digest(&legacy).await.unwrap());
        for source in &legacy.allowed_sources {
            let mut command = tokio::process::Command::new("install-plugin-oci");
            legacy
                .apply_signer(&format!("{source}@sha256:{}", "a".repeat(64)), &mut command)
                .unwrap();
            assert_eq!(
                command.as_std().get_args().nth(1).unwrap(),
                legacy.cosign_keyless.as_ref().unwrap().identity.as_str()
            );
        }
        value["source_keyless"] = json!({});
        let empty: InstallPolicy = serde_json::from_value(value).unwrap();
        assert!(empty.signer_policy_valid());
        assert_eq!(expected, trust_digest(&empty).await.unwrap());
    }

    #[tokio::test]
    async fn keyless_policy_is_exclusive_and_identity_changes_invalidate_review() {
        let (directory, state, _, _) = fixture().await;
        let authority = state.application_plugins.as_ref().unwrap();
        let policy_path = directory.path().join("policy.json");
        let mut value: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&policy_path).unwrap()).unwrap();
        let public_key_digest = trust_digest(&authority.install_policy().await.unwrap())
            .await
            .unwrap();
        assert_eq!(
            public_key_digest,
            super::super::super::plugin_configuration_schema_digest(&json!({
                "sources": ["ghcr.io/example/new"],
                "keys": [b"public-key-fixture-must-not-appear-in-api".to_vec()]
            }))
            .unwrap()
        );
        value["cosign_keyless"] = json!({
            "issuer":"https://token.actions.githubusercontent.com",
            "identity":"https://github.com/memeloop-online/memeloop-token-center/.github/workflows/publish-first-party-plugin.yml@refs/heads/master"
        });
        std::fs::write(&policy_path, serde_json::to_vec(&value).unwrap()).unwrap();
        assert!(
            authority.install_policy().await.is_err(),
            "mixed policy must fail closed"
        );
        value["cosign_public_keys"] = json!([]);
        std::fs::write(&policy_path, serde_json::to_vec(&value).unwrap()).unwrap();
        let first = trust_digest(&authority.install_policy().await.unwrap())
            .await
            .unwrap();
        assert_ne!(first, public_key_digest);
        value["cosign_keyless"]["identity"] = json!(
            "https://github.com/memeloop-online/memeloop-token-center/.github/workflows/other.yml@refs/heads/master"
        );
        std::fs::write(&policy_path, serde_json::to_vec(&value).unwrap()).unwrap();
        assert_ne!(
            first,
            trust_digest(&authority.install_policy().await.unwrap())
                .await
                .unwrap()
        );
        value["cosign_keyless"]["issuer"] = json!("https://untrusted.example");
        std::fs::write(&policy_path, serde_json::to_vec(&value).unwrap()).unwrap();
        assert!(authority.install_policy().await.is_err());
    }

    async fn fixture() -> (tempfile::TempDir, AppState, InstallationRecord, String) {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().join("private-install-root");
        let baseline = root.join("baseline");
        std::fs::create_dir_all(&baseline).unwrap();
        let inventory = directory.path().join("inventory.json");
        std::fs::write(
            &inventory,
            serde_json::to_vec(&json!({"baseline":{"root":baseline,"grants":{}}})).unwrap(),
        )
        .unwrap();
        let key = directory.path().join("private-signing-key.pem");
        std::fs::write(&key, b"public-key-fixture-must-not-appear-in-api").unwrap();
        let policy_path = directory.path().join("policy.json");
        std::fs::write(&policy_path,serde_json::to_vec(&json!({"plugin_root":root,"allowed_sources":["ghcr.io/example/new"],"cosign_public_keys":[key]})).unwrap()).unwrap();
        let mut config = Config::for_test(format!(
            "sqlite://{}?mode=rwc",
            directory.path().join("test.db").display()
        ));
        config.plugin_inventory_file = Some(inventory.to_str().unwrap().into());
        config.plugin_install_policy_file = Some(policy_path.to_str().unwrap().into());
        let state = AppState::initialize(config).await.unwrap();
        let authority = state.application_plugins.as_ref().unwrap();
        authority
            .publish(
                PublishApplicationPlugin {
                    inventory_id: "baseline".into(),
                    expected_revision: 0,
                },
                "baseline",
            )
            .await
            .unwrap();
        // The existing distribution tests exercise real signature verification
        // and mock-registry installation. This fixture seeds its verified output
        // to exercise the independent review/approval/publication HTTP boundary.
        let reference = format!("ghcr.io/example/new@sha256:{}", "a".repeat(64));
        let (record, run) = state
            .db
            .begin_plugin_installation(
                "installed",
                &json!([reference]),
                "request-hash",
                "idempotency-hash",
                "bootstrap",
                crate::db::unix_millis() + 270000,
            )
            .await
            .unwrap();
        assert!(run);
        let attempt_root = root.join(inventory_attempt_storage_id(&record.attempt_id).unwrap());
        let package = attempt_root.join("new-plugin");
        std::fs::create_dir_all(&package).unwrap();
        std::fs::write(package.join("plugin.json"),serde_json::to_vec(&json!({"id":"new-plugin","version":"1.0.0","wit_version":"0.2.0","wasm":null,"capabilities":[],"contributions":{}})).unwrap()).unwrap();
        std::fs::write(package.join(".mtc-oci-install.json"),serde_json::to_vec(&json!({"format_version":1,"source":"ghcr.io/example/new","digest":format!("sha256:{}","a".repeat(64)),"signature_policy":"cosign-public-key"})).unwrap()).unwrap();
        let runtime = authority.review_runtime(attempt_root).await.unwrap();
        let policy = authority.install_policy().await.unwrap();
        let digest = review_digest(&runtime, &trust_digest(&policy).await.unwrap()).unwrap();
        state
            .db
            .finish_plugin_installation(
                &record.id,
                &record.attempt_id,
                Some((&digest, &json!({"plugins":runtime.manifests()}))),
            )
            .await
            .unwrap();
        (directory, state, record, digest)
    }

    async fn call(
        state: &AppState,
        method: &str,
        path: &str,
        token: &str,
        body: serde_json::Value,
        key: &str,
    ) -> (StatusCode, serde_json::Value) {
        let response = crate::api::router_for_role(state.clone(), RuntimeRole::Control)
            .oneshot(
                Request::builder()
                    .method(method)
                    .uri(path)
                    .header(header::AUTHORIZATION, format!("Bearer {token}"))
                    .header(header::CONTENT_TYPE, "application/json")
                    .header("idempotency-key", key)
                    .body(if method == "GET" {
                        Body::empty()
                    } else {
                        Body::from(serde_json::to_vec(&body).unwrap())
                    })
                    .unwrap(),
            )
            .await
            .unwrap();
        let status = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), 8 * 1024 * 1024)
            .await
            .unwrap();
        (
            status,
            if bytes.is_empty() {
                json!({})
            } else {
                serde_json::from_slice(&bytes).unwrap()
            },
        )
    }

    #[tokio::test]
    async fn browser_installer_network_and_release_errors_are_private_and_redacted() {
        let (_directory, state, _, _) = fixture().await;
        let token = state.config.service_token.clone();
        for (path, body) in [
            (
                "/internal/v1/plugin-runtime/installer-network",
                json!({"mode":"custom","url":"http://credential-user:credential-secret@127.0.0.1:3128"}),
            ),
            (
                "/internal/v1/plugin-runtime/installer-network",
                json!({"mode":"custom","url":"https://proxy.example.com","username":"credential-user","password":"credential-secret"}),
            ),
            (
                "/internal/v1/plugin-runtime/installer-network",
                json!({"mode":"custom","url":"http://8.8.8.8:3128","username":"credential-user"}),
            ),
            (
                "/internal/v1/plugin-runtime/release-resolutions",
                json!({"url":"https://127.0.0.1/plugin.json","network":{"mode":"custom","url":"http://8.8.8.8:3128","password":"credential-secret"}}),
            ),
        ] {
            let method = if path.ends_with("installer-network") {
                "PUT"
            } else {
                "POST"
            };
            let response = crate::api::router_for_role(state.clone(), RuntimeRole::Control)
                .oneshot(
                    Request::builder()
                        .method(method)
                        .uri(path)
                        .header(header::AUTHORIZATION, format!("Bearer {token}"))
                        .header(header::CONTENT_TYPE, "application/json")
                        .header("idempotency-key", "browser-invalid")
                        .body(Body::from(serde_json::to_vec(&body).unwrap()))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::BAD_REQUEST);
            assert_eq!(
                response.headers()[header::CACHE_CONTROL],
                "private, no-store"
            );
            let bytes = axum::body::to_bytes(response.into_body(), 16384)
                .await
                .unwrap();
            let rendered = std::str::from_utf8(&bytes).unwrap();
            assert!(!rendered.contains("credential-secret"));
            assert!(!rendered.contains("credential-user"));
            assert!(!rendered.contains("proxy.example.com"));
        }
        let (status, view) = call(
            &state,
            "PUT",
            "/internal/v1/plugin-runtime/installer-network",
            &token,
            json!({"mode":"direct"}),
            "direct",
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(view, json!({"mode":"direct"}));
        let (status, view) = call(
            &state,
            "GET",
            "/internal/v1/plugin-runtime/installer-network",
            &token,
            json!({}),
            "remembered",
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(view, json!({"mode":"direct"}));
    }

    #[tokio::test]
    async fn review_approval_publish_rollback_and_audit_are_real_control_operations() {
        let (_directory, state, record, digest) = fixture().await;
        let token = &state.config.service_token;
        let (status, history) = call(
            &state,
            "GET",
            "/internal/v1/plugin-runtime/history",
            token,
            json!({}),
            "read",
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(history["installations"][0]["status"], "review");
        for secret in [
            "private-install-root",
            "private-signing-key",
            "public-key-fixture",
        ] {
            assert!(!history.to_string().contains(secret));
        }
        let approval = format!(
            "/internal/v1/plugin-runtime/installations/{}/approve",
            record.id
        );
        assert_eq!(
            call(
                &state,
                "POST",
                &approval,
                token,
                json!({"review_digest":"stale"}),
                "approve"
            )
            .await
            .0,
            StatusCode::CONFLICT
        );
        assert_eq!(
            call(
                &state,
                "POST",
                &approval,
                token,
                json!({"review_digest":digest}),
                "approve"
            )
            .await
            .0,
            StatusCode::NO_CONTENT
        );
        assert_eq!(
            call(
                &state,
                "POST",
                &approval,
                token,
                json!({"review_digest":digest}),
                "approve"
            )
            .await
            .0,
            StatusCode::NO_CONTENT
        );
        let (status, published) = call(
            &state,
            "POST",
            "/internal/v1/plugin-runtime/publish",
            token,
            json!({"inventory_id":"installed","expected_revision":1}),
            "publish",
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{published}");
        assert_eq!(published["revision"], 2);
        state.refresh_application_plugins().await.unwrap();
        let (status, manifests) = call(
            &state,
            "GET",
            "/internal/v1/plugins",
            token,
            json!({}),
            "read",
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(manifests[0]["id"], "new-plugin");
        assert_eq!(
            call(
                &state,
                "POST",
                "/internal/v1/plugin-runtime/rollback",
                token,
                json!({"target_revision":1,"expected_revision":2}),
                "rollback"
            )
            .await
            .0,
            StatusCode::OK
        );
        let (_, history) = call(
            &state,
            "GET",
            "/internal/v1/plugin-runtime/history",
            token,
            json!({}),
            "read",
        )
        .await;
        assert_eq!(history["revisions"].as_array().unwrap().len(), 3);
        assert_eq!(history["installations"][0]["status"], "registered");
        let audit = history["audit"].as_array().unwrap();
        assert!(
            audit
                .iter()
                .any(|entry| entry["action"] == "publish" && entry["actor"] == "bootstrap")
        );
        assert!(
            audit
                .iter()
                .any(|entry| entry["action"] == "rollback" && entry["revision"] == 3)
        );
        assert_eq!(
            audit
                .iter()
                .filter(|entry| entry["action"] == "approve")
                .count(),
            1
        );
    }

    #[tokio::test]
    async fn unconfigured_runtime_has_readable_disabled_status_but_no_mutation_authority() {
        let directory = tempfile::tempdir().unwrap();
        let state = AppState::initialize(Config::for_test(format!(
            "sqlite://{}?mode=rwc",
            directory.path().join("disabled.db").display()
        )))
        .await
        .unwrap();
        assert!(state.application_plugins.is_none());
        let token = &state.config.service_token;
        let (status, value) = call(
            &state,
            "GET",
            "/internal/v1/plugin-runtime",
            token,
            json!({}),
            "status",
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            value,
            json!({"current":null,"candidates":[],"runtime":{"ready":true,"error":null}})
        );
        let (status, history) = call(
            &state,
            "GET",
            "/internal/v1/plugin-runtime/history",
            token,
            json!({}),
            "history",
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(history["runtime_enabled"], false);
        assert_eq!(history["installation_enabled"], false);
        assert_eq!(
            call(
                &state,
                "POST",
                "/internal/v1/plugin-runtime/publish",
                token,
                json!({"inventory_id":"missing","expected_revision":0}),
                "publish"
            )
            .await
            .0,
            StatusCode::NOT_FOUND
        );
        assert_eq!(
            call(
                &state,
                "GET",
                "/internal/v1/plugin-runtime/history",
                "invalid",
                json!({}),
                "history"
            )
            .await
            .0,
            StatusCode::UNAUTHORIZED
        );
    }

    #[tokio::test]
    async fn source_authority_and_review_digest_cannot_be_bypassed() {
        let (directory, state, record, digest) = fixture().await;
        state.db.create_tenant("scoped", None).await.unwrap();
        let scoped = state
            .db
            .create_service_token(
                crate::db::CreateServiceTokenInput {
                    name: "tenant-installer".into(),
                    scopes: vec!["plugins:read".into(), "plugins:write".into()],
                    tenant_external_id: Some("scoped".into()),
                },
                state.config.key_pepper.as_bytes(),
            )
            .await
            .unwrap();
        let access_path = "/internal/v1/plugins/runtime-access";
        let (status, access) = call(
            &state,
            "GET",
            access_path,
            &scoped.token,
            json!({}),
            "access",
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            access,
            json!({"can_view_runtime":false,"can_manage_runtime":false})
        );
        let readonly = state
            .db
            .create_service_token(
                crate::db::CreateServiceTokenInput {
                    name: "global-plugin-reader".into(),
                    scopes: vec!["plugins:read".into()],
                    tenant_external_id: None,
                },
                state.config.key_pepper.as_bytes(),
            )
            .await
            .unwrap();
        assert_eq!(
            call(
                &state,
                "GET",
                access_path,
                &readonly.token,
                json!({}),
                "access"
            )
            .await
            .1,
            json!({"can_view_runtime":true,"can_manage_runtime":false})
        );
        assert_eq!(
            call(
                &state,
                "GET",
                access_path,
                &state.config.service_token,
                json!({}),
                "access"
            )
            .await
            .1,
            json!({"can_view_runtime":true,"can_manage_runtime":true})
        );
        assert_eq!(
            call(
                &state,
                "GET",
                "/internal/v1/plugin-runtime/history",
                &scoped.token,
                json!({}),
                "read"
            )
            .await
            .0,
            StatusCode::FORBIDDEN
        );
        let input = json!({"inventory_id":"new","packages":[format!("denied.example/repo@sha256:{}","b".repeat(64))]});
        assert_eq!(
            call(
                &state,
                "POST",
                "/internal/v1/plugin-runtime/installations",
                &scoped.token,
                input.clone(),
                "install"
            )
            .await
            .0,
            StatusCode::FORBIDDEN
        );
        assert_eq!(
            call(
                &state,
                "POST",
                "/internal/v1/plugin-runtime/installations",
                &state.config.service_token,
                input,
                "install"
            )
            .await
            .0,
            StatusCode::FORBIDDEN
        );
        let forged = json!({"inventory_id":"new","packages":[],"root":"/untrusted/path"});
        assert!(
            call(
                &state,
                "POST",
                "/internal/v1/plugin-runtime/installations",
                &state.config.service_token,
                forged,
                "install"
            )
            .await
            .0
            .is_client_error()
        );
        std::fs::write(
            directory.path().join("private-signing-key.pem"),
            b"rotated-trust",
        )
        .unwrap();
        assert_eq!(
            call(
                &state,
                "POST",
                &format!(
                    "/internal/v1/plugin-runtime/installations/{}/approve",
                    record.id
                ),
                &state.config.service_token,
                json!({"review_digest":digest}),
                "approve"
            )
            .await
            .0,
            StatusCode::CONFLICT
        );
        assert_eq!(
            state
                .application_plugins
                .as_ref()
                .unwrap()
                .status()
                .await
                .unwrap()
                .candidates
                .len(),
            1
        );
    }

    #[tokio::test]
    async fn expired_install_attempt_cannot_finish_a_newer_retry() {
        let (_directory, state, _, _) = fixture().await;
        let packages = json!([format!("ghcr.io/example/new@sha256:{}", "b".repeat(64))]);
        let (old, _) = state
            .db
            .begin_plugin_installation(
                "retry",
                &packages,
                "hash",
                "key",
                "bootstrap",
                crate::db::unix_millis() - 1,
            )
            .await
            .unwrap();
        assert!(
            state
                .db
                .referenced_plugin_installation_attempts()
                .await
                .unwrap()
                .contains(&old.attempt_id)
        );
        let (new, run) = state
            .db
            .begin_plugin_installation(
                "retry",
                &packages,
                "hash",
                "key",
                "bootstrap",
                crate::db::unix_millis() + 270000,
            )
            .await
            .unwrap();
        assert!(run);
        assert_eq!(old.id, new.id);
        assert_ne!(old.attempt_id, new.attempt_id);
        assert!(
            state
                .db
                .referenced_plugin_installation_attempts()
                .await
                .unwrap()
                .contains(&new.attempt_id)
        );
        let lease = run_with_lease(std::future::pending::<Result<(), AppError>>(), || {
            state.db.renew_plugin_installation(&old.id, &old.attempt_id)
        })
        .await;
        assert!(lease.is_err());
        assert!(
            state
                .db
                .checkpoint_plugin_installation(&old.id, &old.attempt_id, &BTreeMap::new())
                .await
                .is_err()
        );
        state
            .db
            .renew_plugin_installation(&new.id, &new.attempt_id)
            .await
            .unwrap();
        assert!(
            state
                .db
                .finish_plugin_installation(&old.id, &old.attempt_id, None)
                .await
                .is_err()
        );
        assert_eq!(
            state.db.plugin_installation(&new.id).await.unwrap().status,
            "installing"
        );
        state
            .db
            .finish_plugin_installation(&new.id, &new.attempt_id, None)
            .await
            .unwrap();
        assert_eq!(
            state.db.plugin_installation(&new.id).await.unwrap().status,
            "failed"
        );
        assert!(
            !state
                .db
                .referenced_plugin_installation_attempts()
                .await
                .unwrap()
                .contains(&new.attempt_id)
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn interrupted_private_claims_never_poison_final_inventory_name() {
        let directory = tempfile::tempdir().unwrap();
        // Simulate SIGKILL before marker creation, midway through writing it,
        // and after marker completion but before the atomic rename.
        for (index, contents) in [None, Some(""), Some("own"), Some("owner")]
            .into_iter()
            .enumerate()
        {
            let temporary = directory
                .path()
                .join(format!(".mtc-inventory-claim-crashed-{index}"));
            std::fs::create_dir(&temporary).unwrap();
            if let Some(contents) = contents {
                std::fs::write(temporary.join(".mtc-install-owner"), contents).unwrap();
            }
        }
        let root = directory.path().join("inventory");
        claim_inventory_root(&root, "owner").unwrap();
        assert_eq!(
            std::fs::read(root.join(".mtc-install-owner")).unwrap(),
            b"owner"
        );
        claim_inventory_root(&root, "owner").unwrap();
        assert!(claim_inventory_root(&root, "another-owner").is_err());
        // An arbitrary preexisting empty directory still must not be adopted.
        let unrelated = directory.path().join("unrelated");
        std::fs::create_dir(&unrelated).unwrap();
        assert!(claim_inventory_root(&unrelated, "owner").is_err());
        assert!(
            crate::plugin_publication::clear_claimed_directory(&root, b"another-owner").is_err()
        );
        assert!(root.exists());
        crate::plugin_publication::clear_claimed_directory(&root, b"owner").unwrap();
        assert!(!root.exists());
        assert!(
            !directory
                .path()
                .join(".mtc-publish-owner-inventory")
                .exists()
        );
        assert!(
            !directory
                .path()
                .join(".mtc-publish-inode-inventory")
                .exists()
        );
    }

    #[test]
    fn attempt_storage_names_require_exact_canonical_uuid() {
        let attempt = uuid::Uuid::now_v7().to_string();
        assert_eq!(
            inventory_attempt_id(std::ffi::OsStr::new(&format!("mtc-attempt-{attempt}"))),
            Some(attempt.clone())
        );
        assert_eq!(
            inventory_attempt_id(std::ffi::OsStr::new(&format!(
                "mtc-attempt-{}",
                attempt.to_uppercase()
            ))),
            None
        );
        assert_eq!(inventory_attempt_id(std::ffi::OsStr::new(&attempt)), None);
    }

    #[test]
    fn first_install_reclamation_accepts_only_a_missing_plugin_root() {
        let directory = tempfile::tempdir().unwrap();
        let plugin_root = directory.path().join("not-created-until-install");
        assert_eq!(
            reclaim_installation_attempt_roots(
                &plugin_root,
                &BTreeSet::new(),
                &BTreeSet::new(),
                Duration::ZERO,
            )
            .unwrap(),
            0
        );
        assert!(!plugin_root.exists());

        std::fs::write(&plugin_root, b"not a directory").unwrap();
        assert!(matches!(
            reclaim_installation_attempt_roots(
                &plugin_root,
                &BTreeSet::new(),
                &BTreeSet::new(),
                Duration::ZERO,
            ),
            Err(AppError::Forbidden)
        ));
        assert!(matches!(
            allow_missing_plugin_root::<()>(Err(std::io::Error::new(
                std::io::ErrorKind::PermissionDenied,
                "fixture",
            ))),
            Err(AppError::Internal { .. })
        ));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn reclamation_removes_only_unreferenced_owned_attempt_roots() {
        let directory = tempfile::tempdir().unwrap();
        let attempts = [
            uuid::Uuid::now_v7().to_string(),
            uuid::Uuid::now_v7().to_string(),
            uuid::Uuid::now_v7().to_string(),
            uuid::Uuid::now_v7().to_string(),
            uuid::Uuid::now_v7().to_string(),
            uuid::Uuid::now_v7().to_string(),
        ];
        let roots = attempts
            .iter()
            .map(|attempt| {
                let root = directory
                    .path()
                    .join(inventory_attempt_storage_id(attempt).unwrap());
                claim_inventory_root(&root, attempt).unwrap();
                std::fs::write(root.join("payload"), b"immutable").unwrap();
                root
            })
            .collect::<Vec<_>>();
        std::fs::create_dir_all(roots[3].join("nested/deep")).unwrap();
        std::fs::write(roots[3].join("nested/deep/payload"), b"immutable").unwrap();
        let interrupted_quarantine = directory
            .path()
            .join(format!(".mtc-reclaim-mtc-attempt-{}", attempts[4]));
        std::fs::create_dir(&interrupted_quarantine).unwrap();
        std::fs::rename(&roots[4], interrupted_quarantine.join("root")).unwrap();
        let terminal_quarantine = directory
            .path()
            .join(format!(".mtc-reclaim-mtc-attempt-{}", attempts[5]));
        std::fs::create_dir(&terminal_quarantine).unwrap();
        std::fs::rename(&roots[5], terminal_quarantine.join("root")).unwrap();
        std::fs::remove_dir_all(terminal_quarantine.join("root")).unwrap();
        std::fs::write(
            directory
                .path()
                .join(format!(".mtc-reclaim-complete-mtc-attempt-{}", attempts[5])),
            attempts[5].as_bytes(),
        )
        .unwrap();
        std::fs::remove_file(
            directory
                .path()
                .join(format!(".mtc-publish-owner-mtc-attempt-{}", attempts[5])),
        )
        .unwrap();
        std::fs::remove_file(
            directory
                .path()
                .join(format!(".mtc-publish-inode-mtc-attempt-{}", attempts[5])),
        )
        .unwrap();
        let inventory_roots = BTreeSet::from([roots[0].clone()]);
        let referenced_attempts = BTreeSet::from([attempts[1].clone()]);
        std::fs::remove_file(
            directory
                .path()
                .join(format!(".mtc-publish-inode-mtc-attempt-{}", attempts[2])),
        )
        .unwrap();
        assert_eq!(
            reclaim_installation_attempt_roots(
                directory.path(),
                &inventory_roots,
                &referenced_attempts,
                Duration::ZERO,
            )
            .unwrap(),
            2
        );
        assert!(roots[0].exists());
        assert!(roots[1].exists());
        assert!(roots[2].join("payload").exists());
        assert!(!roots[3].exists());
        assert!(!interrupted_quarantine.exists());
        assert!(!terminal_quarantine.exists());
        assert!(
            !directory
                .path()
                .join(format!(".mtc-reclaim-complete-mtc-attempt-{}", attempts[5]))
                .exists()
        );
        assert!(
            !directory
                .path()
                .join(format!(".mtc-publish-owner-mtc-attempt-{}", attempts[5]))
                .exists()
        );
        assert_eq!(
            reclaim_installation_attempt_roots(
                directory.path(),
                &inventory_roots,
                &referenced_attempts,
                Duration::ZERO,
            )
            .unwrap(),
            0
        );
    }

    #[test]
    fn registry_credentials_are_exact_source_scoped_and_unmapped_is_anonymous() {
        let policy: InstallPolicy = serde_json::from_value(json!({
            "plugin_root":"/var/lib/plugins", "cosign_public_keys":["/run/trust/pub.pem"],
            "allowed_sources":["private.example/team","vendor.example/plugin","private.example/other"],
            "source_credentials":{"private.example/team":{"registry_username_file":"/run/private/user","registry_password_file":"/run/private/password"}}
        })).unwrap();
        for (source, expected) in [
            ("private.example/team", 4),
            ("vendor.example/plugin", 0),
            ("private.example/other", 0),
        ] {
            let mut command = tokio::process::Command::new("install-plugin-oci");
            if let Some(credentials) =
                policy.credentials_for(&format!("{source}@sha256:{}", "a".repeat(64)))
            {
                assert!(credentials.valid());
                credentials.apply(&mut command);
            }
            assert_eq!(command.as_std().get_args().count(), expected, "{source}");
        }
        assert!(
            serde_json::from_value::<InstallPolicy>(json!({
                "plugin_root":"/var/lib/plugins", "cosign_public_keys":["/run/trust/pub.pem"],
                "allowed_sources":["private.example/team","vendor.example/plugin"],
                "registry_bearer_token_file":"/run/private/token"
            }))
            .is_err()
        );
    }

    #[tokio::test(start_paused = true)]
    async fn legal_slow_packages_progress_beyond_old_aggregate_deadline() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let renewals = AtomicUsize::new(0);
        let complete = AtomicUsize::new(0);
        let work = async {
            for _ in 0..16 {
                // Multiple legal sub-60s operations per package; total far
                // exceeds 240s without ever exceeding the per-package bound.
                tokio::time::timeout(PACKAGE_DEADLINE, async {
                    for _ in 0..6 {
                        tokio::time::sleep(Duration::from_secs(50)).await;
                    }
                })
                .await
                .unwrap();
                complete.fetch_add(1, Ordering::SeqCst);
            }
            Ok(())
        };
        run_with_lease(work, || {
            renewals.fetch_add(1, Ordering::SeqCst);
            std::future::ready(Ok(()))
        })
        .await
        .unwrap();
        assert_eq!(complete.load(Ordering::SeqCst), 16);
        assert!(renewals.load(Ordering::SeqCst) >= 160);
        let failed = run_with_lease(
            async {
                tokio::time::sleep(Duration::from_secs(60)).await;
                Ok(())
            },
            || std::future::ready(Err(AppError::Forbidden)),
        )
        .await;
        assert!(failed.is_err(), "lost ownership must cancel work");
    }

    #[tokio::test]
    async fn upgrade_preserves_six_packages_and_reviews_replacement_permissions() {
        let (directory, state, _, _) = fixture().await;
        let authority = state.application_plugins.as_ref().unwrap();
        let base = directory.path().join("frozen-base");
        let ids = [
            "new-plugin",
            "keep-a",
            "keep-b",
            "keep-c",
            "keep-d",
            "keep-e",
            "keep-f",
        ];
        for id in ids {
            let path = base.join(id);
            std::fs::create_dir_all(&path).unwrap();
            std::fs::write(
                path.join("plugin.json"),
                serde_json::to_vec(&json!({
                    "id":id,"version":"1.0.0","wit_version":"0.2.0","wasm":null,
                    "capabilities":[],"contributions":{}
                }))
                .unwrap(),
            )
            .unwrap();
            std::fs::write(path.join(".mtc-oci-install.json"), serde_json::to_vec(&json!({
                "format_version":1,"source":format!("ghcr.io/example/{id}"),
                "digest":format!("sha256:{}", "b".repeat(64)),"signature_policy":"cosign-public-key"
            })).unwrap()).unwrap();
            std::fs::write(path.join("asset.txt"), format!("exact original asset {id}")).unwrap();
        }
        let runtime = authority.review_runtime(base.clone()).await.unwrap();
        let identities = runtime.package_identities();
        let frozen = PreinstalledInventory {
            root: base.clone(),
            grants: runtime
                .manifests()
                .into_iter()
                .map(|manifest| {
                    let grant = PluginGrant {
                        version: manifest.version.clone(),
                        capabilities: manifest.capabilities.clone(),
                        manifest_digest: lifecycle::manifest_digest(&manifest).unwrap(),
                        identity: identities[&manifest.id].clone(),
                    };
                    (manifest.id, vec![grant])
                })
                .collect(),
        };
        let original_bytes = ids
            .into_iter()
            .map(|id| (id, package_tree_digest(&base.join(id)).unwrap()))
            .collect::<BTreeMap<_, _>>();
        let reference = format!("ghcr.io/example/new@sha256:{}", "a".repeat(64));
        let release = serde_json::from_value(json!({
            "release_url":"https://github.com/example/new/releases/download/v2/release.json",
            "descriptor_sha256":format!("sha256:{}", "c".repeat(64)),
            "source":"ghcr.io/example/new",
            "descriptor":{"format_version":1,"reference":reference,
                "signer":{"issuer":"https://token.actions.githubusercontent.com",
                    "identity":"https://github.com/example/new/.github/workflows/publish.yml@refs/tags/v2"}}
        })).unwrap();
        let resolution = state
            .db
            .save_plugin_release_resolution(
                "upgrade-resolution",
                "bootstrap",
                &release,
                1,
                Some(&frozen),
            )
            .await
            .unwrap();
        state
            .db
            .confirm_plugin_release_resolution(
                &resolution.id,
                &resolution.release.descriptor_sha256,
                "bootstrap",
                "upgrade-key",
            )
            .await
            .unwrap();
        let (record, run) = state
            .db
            .begin_plugin_installation(
                "upgraded",
                &json!([reference]),
                "upgrade-request",
                "upgrade-key",
                "bootstrap",
                crate::db::unix_millis() + 270000,
            )
            .await
            .unwrap();
        assert!(run);
        let root = directory
            .path()
            .join("private-install-root")
            .join(inventory_attempt_storage_id(&record.attempt_id).unwrap());
        claim_inventory_root(&root, &record.attempt_id).unwrap();
        let path = root.join("new-plugin");
        std::fs::create_dir_all(&path).unwrap();
        // As in fixture(), seed successful signed-installer output. Distribution
        // tests independently enforce real signature verification and NOREPLACE.
        std::fs::write(path.join("plugin.json"), serde_json::to_vec(&json!({
            "id":"new-plugin","version":"2.0.0","wit_version":"0.2.0","wasm":null,
            "capabilities":[{"kind":"http","allowed_origins":["https://example.com"]}],"contributions":{}
        })).unwrap()).unwrap();
        std::fs::write(path.join(".mtc-oci-install.json"), serde_json::to_vec(&json!({
            "format_version":1,"source":"ghcr.io/example/new","digest":format!("sha256:{}", "a".repeat(64)),"signature_policy":"cosign-keyless"
        })).unwrap()).unwrap();
        let mut policy = authority.install_policy().await.unwrap();
        authority
            .installation_release_policy("upgrade-key", "bootstrap", &mut policy)
            .await
            .unwrap();
        let trust = trust_digest(&policy).await.unwrap();
        let checkpoints = BTreeMap::from([(
            reference.clone(),
            package_checkpoint(&root, &reference, &trust).await.unwrap(),
        )]);
        state
            .db
            .checkpoint_plugin_installation(&record.id, &record.attempt_id, &checkpoints)
            .await
            .unwrap();
        // A failed old attempt may already have a successfully verified package.
        // Retry must keep the frozen full base, but discard that attempt's paths
        // and checkpoints before accepting freshly verified output.
        state
            .db
            .finish_plugin_installation(&record.id, &record.attempt_id, None)
            .await
            .unwrap();
        assert!(!authority.inventory.read().await.contains_key("upgraded"));
        assert_eq!(
            state
                .db
                .optional_application_plugin_head()
                .await
                .unwrap()
                .unwrap()
                .revision,
            1
        );
        let (retry, run) = state
            .db
            .begin_plugin_installation(
                "upgraded",
                &json!([reference]),
                "upgrade-request",
                "upgrade-key",
                "bootstrap",
                crate::db::unix_millis() + 270000,
            )
            .await
            .unwrap();
        assert!(run);
        assert_eq!(record.id, retry.id);
        assert_ne!(record.attempt_id, retry.attempt_id);
        assert!(retry.checkpoints.is_empty());
        let old_root = root;
        let record = retry;
        let root = directory
            .path()
            .join("private-install-root")
            .join(inventory_attempt_storage_id(&record.attempt_id).unwrap());
        claim_inventory_root(&root, &record.attempt_id).unwrap();
        std::fs::create_dir(root.join("new-plugin")).unwrap();
        for file in ["plugin.json", ".mtc-oci-install.json"] {
            std::fs::copy(
                old_root.join("new-plugin").join(file),
                root.join("new-plugin").join(file),
            )
            .unwrap();
        }
        let checkpoints = BTreeMap::from([(
            reference.clone(),
            package_checkpoint(&root, &reference, &trust).await.unwrap(),
        )]);
        state
            .db
            .checkpoint_plugin_installation(&record.id, &record.attempt_id, &checkpoints)
            .await
            .unwrap();
        // Missing/failed installation, a stale trust policy, or duplicate package
        // IDs cannot authorize removing any frozen grant.
        assert!(
            retained_after_verified_packages(
                Some(&frozen),
                &record.packages,
                &BTreeMap::new(),
                &root,
                &trust
            )
            .await
            .is_err()
        );
        assert!(
            retained_after_verified_packages(
                Some(&frozen),
                &record.packages,
                &checkpoints,
                &root,
                "changed-trust"
            )
            .await
            .is_err()
        );
        let duplicate_requests = vec![reference.clone(), reference.clone()];
        assert!(
            retained_after_verified_packages(
                Some(&frozen),
                &duplicate_requests,
                &checkpoints,
                &root,
                &trust
            )
            .await
            .is_err()
        );
        let retained = retained_after_verified_packages(
            Some(&frozen),
            &record.packages,
            &checkpoints,
            &root,
            &trust,
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(retained.grants.len(), 6);
        assert!(!retained.grants.contains_key("new-plugin"));
        assert_eq!(frozen.grants.len(), 7);
        let input = InstallPluginRequest {
            inventory_id: "upgraded".into(),
            packages: record.packages.clone(),
            release_resolution_id: None,
            release_descriptor_sha256: None,
            network: None,
        };
        // Resume the successfully checkpointed new package through the actual
        // installation orchestration, with the legacy full-seven resolution.
        let (digest, review) = authority
            .perform_install(&record.id, &record.attempt_id, &input, &policy)
            .await
            .unwrap();
        let runtime = authority.review_runtime(root.clone()).await.unwrap();
        super::super::retained_installation::verify_retained_grants(&retained, &runtime).unwrap();
        assert_eq!(runtime.manifests().len(), 7);
        for id in &ids[1..] {
            assert_eq!(
                package_tree_digest(&root.join(id)).unwrap(),
                original_bytes[id]
            );
        }
        assert_eq!(digest, review_digest(&runtime, &trust).unwrap());
        state
            .db
            .finish_plugin_installation(&record.id, &record.attempt_id, Some((&digest, &review)))
            .await
            .unwrap();
        assert!(!authority.inventory.read().await.contains_key("upgraded"));
        authority
            .approve_installation(&record.id, &digest, "bootstrap")
            .await
            .unwrap();
        let inventory = authority.inventory.read().await;
        let approved = &inventory["upgraded"];
        assert_eq!(approved.grants["new-plugin"][0].version, "2.0.0");
        assert_eq!(approved.grants["new-plugin"][0].capabilities.len(), 1);
        for id in &ids[1..] {
            assert_eq!(
                serde_json::to_value(&approved.grants[*id]).unwrap(),
                serde_json::to_value(&frozen.grants[*id]).unwrap()
            );
        }
        drop(inventory);
        for id in ids {
            assert_eq!(
                package_tree_digest(&base.join(id)).unwrap(),
                original_bytes[id]
            );
        }
        assert_eq!(
            state
                .db
                .optional_application_plugin_head()
                .await
                .unwrap()
                .unwrap()
                .revision,
            1
        );
        let persisted = state
            .db
            .installation_plugin_release_resolution("upgrade-key", "bootstrap")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(persisted.retained.unwrap().grants.len(), 7);
    }

    #[tokio::test]
    async fn checkpoint_verifies_exact_bytes_and_retry_starts_a_new_physical_root() {
        let (directory, state, record, _) = fixture().await;
        let root = directory
            .path()
            .join("private-install-root")
            .join(inventory_attempt_storage_id(&record.attempt_id).unwrap());
        let reference = &record.packages[0];
        let checkpoint = package_checkpoint(&root, reference, "trust").await.unwrap();
        assert!(
            checkpoint_matches(&root, reference, "trust", &checkpoint)
                .await
                .unwrap()
        );
        assert!(
            !checkpoint_matches(&root, reference, "rotated", &checkpoint)
                .await
                .unwrap()
        );
        // Include non-Wasm assets; a manifest/provenance-only hash is not enough.
        std::fs::write(root.join("new-plugin/asset.txt"), b"changed bytes").unwrap();
        assert!(
            !checkpoint_matches(&root, reference, "trust", &checkpoint)
                .await
                .unwrap()
        );
        let (active, _) = state
            .db
            .begin_plugin_installation(
                "progress",
                &json!([reference]),
                "hash",
                "progress-key",
                "bootstrap",
                crate::db::unix_millis() + 270000,
            )
            .await
            .unwrap();
        let checkpoints = BTreeMap::from([(reference.clone(), checkpoint)]);
        state
            .db
            .checkpoint_plugin_installation(&active.id, &active.attempt_id, &checkpoints)
            .await
            .unwrap();
        state
            .db
            .finish_plugin_installation(&active.id, &active.attempt_id, None)
            .await
            .unwrap();
        let (retry, run) = state
            .db
            .begin_plugin_installation(
                "progress",
                &json!([reference]),
                "hash",
                "progress-key",
                "bootstrap",
                crate::db::unix_millis() + 270000,
            )
            .await
            .unwrap();
        assert!(run);
        assert_eq!(retry.completed_packages, 0);
        assert!(retry.checkpoints.is_empty());
        assert_ne!(active.attempt_id, retry.attempt_id);
    }

    #[tokio::test]
    async fn lifecycle_diagnostics_preserve_real_checkpoint_runtime_and_finish_failures() {
        let (directory, state, record, _) = fixture().await;
        let authority = state.application_plugins.as_ref().unwrap();
        let missing = directory.path().join("private-missing-tree");
        assert!(
            observe(
                Phase::CheckpointRead,
                package_checkpoint(&missing, "ghcr.io/example/new@sha256:invalid", "trust")
            )
            .await
            .is_err()
        );
        std::fs::create_dir_all(&missing).unwrap();
        std::fs::write(missing.join("plugin.json"), b"not-json-private-manifest").unwrap();
        assert!(
            observe(Phase::RuntimeLoad, authority.review_runtime(missing))
                .await
                .is_err()
        );
        let retained = PreinstalledInventory {
            root: directory.path().join("private-retained-root"),
            grants: BTreeMap::from([("private-client-id".into(), vec![])]),
        };
        assert!(matches!(
            observe(
                Phase::RetainCopy,
                super::super::retained_installation::retain_approved_installations(
                    &retained,
                    directory.path(),
                )
            )
            .await,
            Err(AppError::Conflict(_))
        ));
        let runtime = authority
            .review_runtime(directory.path().join("private-install-root/baseline"))
            .await
            .unwrap();
        assert!(matches!(
            observe(Phase::GrantValidation, async {
                super::super::retained_installation::verify_retained_grants(&retained, &runtime)
            })
            .await,
            Err(AppError::Conflict(_))
        ));
        // A stale owner cannot finish this installation, even with observation enabled.
        let stale = observe(
            Phase::FinishDb,
            state
                .db
                .finish_plugin_installation(&record.id, "not-the-attempt-owner", None),
        )
        .await;
        assert!(stale.is_err());
        assert_eq!(
            state
                .db
                .plugin_installation(&record.id)
                .await
                .unwrap()
                .status,
            "review"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn lifecycle_diagnostics_preserve_lease_failure_and_work_cancellation() {
        let result = run_with_lease(
            observe(
                Phase::InstallerDownloadVerify,
                std::future::pending::<Result<(), AppError>>(),
            ),
            || std::future::ready(Err(AppError::Forbidden)),
        )
        .await;
        assert!(matches!(result, Err(AppError::Forbidden)));
    }

    #[tokio::test(start_paused = true)]
    async fn pending_checkpoint_is_bounded_and_stops_lease_renewal() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let renewals = AtomicUsize::new(0);
        // This represents a successful installer followed by a checkpoint
        // read/DB write that never resolves, not a pending subprocess.
        let package = bounded_install_phase(Phase::PackageWindow, PACKAGE_DEADLINE, async {
            std::future::ready(Ok::<(), AppError>(())).await?;
            std::future::pending::<Result<(), AppError>>().await
        });
        let result = run_with_lease(package, || {
            renewals.fetch_add(1, Ordering::SeqCst);
            std::future::ready(Ok(()))
        })
        .await;
        assert!(result.is_err());
        let stopped = renewals.load(Ordering::SeqCst);
        assert!(stopped > 1);
        tokio::time::advance(Duration::from_secs(540)).await;
        assert_eq!(renewals.load(Ordering::SeqCst), stopped);
        assert!(
            bounded_install_phase(
                Phase::ReviewWindow,
                STORAGE_DEADLINE,
                std::future::pending::<Result<(), AppError>>()
            )
            .await
            .is_err()
        );
    }

    #[tokio::test]
    async fn timed_out_storage_work_releases_database_installation_claim() {
        let (_directory, state, _, _) = fixture().await;
        let packages = json!([format!("ghcr.io/example/new@sha256:{}", "c".repeat(64))]);
        let (old, _) = state
            .db
            .begin_plugin_installation(
                "hung",
                &packages,
                "hash",
                "hung-key",
                "bootstrap",
                crate::db::unix_millis() + 270000,
            )
            .await
            .unwrap();
        let authority = state.application_plugins.as_ref().unwrap();
        let result = authority
            .with_installation_lease(
                &old.id,
                &old.attempt_id,
                bounded_install_phase(
                    Phase::PrepareWindow,
                    Duration::from_millis(1),
                    std::future::pending::<Result<(), AppError>>(),
                ),
            )
            .await;
        assert!(result.is_err());
        // The production task uses this same terminal operation after the
        // bounded work returns, without any renewal running alongside it.
        state
            .db
            .finish_plugin_installation(&old.id, &old.attempt_id, None)
            .await
            .unwrap();
        let (_, run) = state
            .db
            .begin_plugin_installation(
                "next",
                &packages,
                "next-hash",
                "next-key",
                "bootstrap",
                crate::db::unix_millis() + 270000,
            )
            .await
            .unwrap();
        assert!(
            run,
            "another installation must be able to acquire the global lock"
        );
        assert!(!Arc::ptr_eq(&INSTALL_STORAGE_PERMITS, &COMPILATION_PERMITS));
    }
}
