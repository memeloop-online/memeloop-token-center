//! Control-owned descriptor generation. Export is neither publication nor reader readiness.
//! All grants and package identities come from the host inventory and its loaded assets.

use std::{
    collections::BTreeMap,
    path::{Component, Path},
    sync::{Arc, LazyLock},
    time::Instant,
};

use serde::{Deserialize, Serialize};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use super::{
    ADMISSION_WAIT, ApplicationPlugins, ApplicationRevision, COMPILATION_DEADLINE,
    DescriptorInventory, PluginInventoryDescriptor, PreinstalledInventory, contract_digest,
    validate_inventory_id, validate_operation,
};
use crate::{
    error::AppError,
    plugin::{
        DescriptorCompilation, DescriptorDirectories, PluginRuntime, lifecycle,
        plugin_configuration_schema_digest,
    },
    provider::ProviderCatalog,
};

static EXPORT_PERMITS: LazyLock<Arc<tokio::sync::Semaphore>> =
    LazyLock::new(|| Arc::new(tokio::sync::Semaphore::new(1)));

// A waiting export can hold an Engine between inventory loads. Bound the
// number of these contexts independently of the existing blocking-load limit.
static REUSE_SLOTS: LazyLock<Arc<Semaphore>> = LazyLock::new(|| Arc::new(Semaphore::new(1)));
// Charges retained source buffers and mapped images; excludes engine metadata and peak working memory.
static RETENTION_BUDGET: LazyLock<Arc<Semaphore>> =
    LazyLock::new(|| Arc::new(Semaphore::new(16 * 1024 * 1024)));

struct ExportCompilation {
    compiler: Option<DescriptorCompilation>,
    retention: Arc<Semaphore>,
    _slot: OwnedSemaphorePermit,
}

struct FinalDirectoryVerification {
    previous: DescriptorDirectories,
    #[cfg(all(test, target_os = "linux"))]
    checkpoint: std::path::PathBuf,
}

impl ExportCompilation {
    fn try_reserve(slots: &Arc<Semaphore>, retention: &Arc<Semaphore>) -> Option<Self> {
        Some(Self {
            compiler: None,
            retention: retention.clone(),
            _slot: slots.clone().try_acquire_owned().ok()?,
        })
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExportPluginDescriptor {
    pub inventory_id: Option<String>,
    pub expected_revision: i64,
}

#[derive(Serialize)]
pub struct PluginDescriptorExport {
    pub descriptor: PluginInventoryDescriptor,
    pub descriptor_digest: String,
    pub observed_head: Option<ApplicationRevision>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct DescriptorCandidateReceipt {
    pub identity_digest: String,
    pub contract_digest: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct DescriptorAuthoritySnapshot {
    pub head: Option<ApplicationRevision>,
    pub candidates: BTreeMap<String, DescriptorCandidateReceipt>,
    pub revisions: Vec<ApplicationRevision>,
}

impl ApplicationPlugins {
    pub(crate) async fn export_descriptor(
        &self,
        input: ExportPluginDescriptor,
        destination_root: &Path,
    ) -> Result<PluginDescriptorExport, AppError> {
        validate_operation(input.expected_revision, "descriptor-export")?;
        if let Some(inventory_id) = &input.inventory_id {
            validate_inventory_id(inventory_id)?;
        }
        if !destination_root.is_absolute()
            || destination_root.parent().is_none()
            || destination_root
                .components()
                .any(|component| !matches!(component, Component::RootDir | Component::Normal(_)))
        {
            return Err(AppError::Forbidden);
        }
        let before = self.db.plugin_descriptor_authority_snapshot().await?;
        if before.head.as_ref().map_or(0, |head| head.revision) != input.expected_revision {
            return Err(AppError::Conflict("plugin runtime revision changed".into()));
        }
        if input
            .inventory_id
            .as_ref()
            .is_some_and(|id| !before.candidates.contains_key(id))
        {
            return Err(AppError::NotFound);
        }
        let inventory = self.read_export_inventory().await?;
        if before
            .candidates
            .keys()
            .any(|id| !inventory.contains_key(id))
        {
            return Err(AppError::Forbidden);
        }
        let mut inventories = BTreeMap::new();
        let mut directory_evidence = DescriptorDirectories::default();
        let mut compilation = ExportCompilation::try_reserve(&REUSE_SLOTS, &RETENTION_BUDGET);
        let mut remaining = inventory.iter().peekable();
        while let Some((inventory_id, source)) = remaining.next() {
            validate_inventory_id(inventory_id)?;
            let final_inventory = remaining.peek().is_none();
            let final_verification = final_inventory.then(|| FinalDirectoryVerification {
                previous: std::mem::take(&mut directory_evidence),
                #[cfg(all(test, target_os = "linux"))]
                checkpoint: destination_root.to_owned(),
            });
            let (runtime, next_compilation, directories) = self
                .load_export_inventory_checked(source, compilation, final_verification)
                .await?;
            compilation = next_compilation;
            if !final_inventory {
                directory_evidence.extend(directories);
            }
            let mut providers = ProviderCatalog::builtins();
            providers.extend(runtime.provider_types())?;
            let identity_digest = plugin_configuration_schema_digest(&serde_json::json!({
                "manifests": runtime.manifests(), "identities": runtime.package_identities()
            }))?;
            let contract_digest = contract_digest(&runtime)?;
            if let Some(candidate) = before.candidates.get(inventory_id)
                && (candidate.identity_digest != identity_digest
                    || candidate.contract_digest != contract_digest)
            {
                return Err(AppError::Forbidden);
            }
            inventories.insert(
                inventory_id.clone(),
                DescriptorInventory {
                    inventory: PreinstalledInventory {
                        root: destination_root.join(format!("inventory-{inventory_id}")),
                        grants: source.grants.clone(),
                    },
                    packages: runtime.package_identities(),
                    identity_digest,
                    contract_digest,
                },
            );
        }
        if let Some(compilation) = compilation
            .as_ref()
            .and_then(|context| context.compiler.as_ref())
        {
            tracing::debug!(
                retained_unique_components = compilation.entries.len(),
                compiled_components = compilation.stats.compiled,
                reused_components = compilation.stats.reused,
                charged_retained_bytes = compilation.charged_retained_bytes,
                "plugin descriptor export component reuse"
            );
        }
        drop(compilation);
        let descriptor = PluginInventoryDescriptor {
            format_version: PluginInventoryDescriptor::CURRENT_FORMAT_VERSION,
            inventories,
        };
        let descriptor_digest = descriptor.digest()?;
        // Compare authority after every potentially queued directory check.
        let current_inventory = self.read_export_inventory().await?;
        if serde_json::to_value(&inventory)
            .map_err(|_| AppError::internal("descriptor_export_export_descriptor_1"))?
            != serde_json::to_value(&current_inventory)
                .map_err(|_| AppError::internal("descriptor_export_export_descriptor_2"))?
            || self.db.plugin_descriptor_authority_snapshot().await? != before
        {
            return Err(AppError::Conflict("plugin export authority changed".into()));
        }
        Ok(PluginDescriptorExport {
            descriptor,
            descriptor_digest,
            observed_head: before.head,
        })
    }

    async fn read_export_inventory(
        &self,
    ) -> Result<BTreeMap<String, PreinstalledInventory>, AppError> {
        use tokio::io::AsyncReadExt;

        let retained = self.inventory.read().await.clone();
        let Some(path) = &self.inventory_file else {
            return Ok(retained);
        };
        let file = tokio::fs::File::open(path)
            .await
            .map_err(|_| AppError::internal("descriptor_export_read_export_inventory_1"))?;
        let metadata = file
            .metadata()
            .await
            .map_err(|_| AppError::internal("descriptor_export_read_export_inventory_2"))?;
        let limit = PluginInventoryDescriptor::MAX_PARSE_BYTES;
        if !metadata.is_file() || metadata.len() > limit as u64 {
            return Err(AppError::Forbidden);
        }
        let mut bytes = Vec::new();
        file.take((limit + 1) as u64)
            .read_to_end(&mut bytes)
            .await
            .map_err(|_| AppError::internal("descriptor_export_read_export_inventory_3"))?;
        if bytes.len() > limit {
            return Err(AppError::Forbidden);
        }
        let incoming: BTreeMap<String, PreinstalledInventory> =
            serde_json::from_slice(&bytes).map_err(|_| AppError::Forbidden)?;
        for (inventory_id, previous) in retained {
            let entry = incoming.get(&inventory_id).ok_or(AppError::Forbidden)?;
            if serde_json::to_value(previous)
                .map_err(|_| AppError::internal("descriptor_export_read_export_inventory_4"))?
                != serde_json::to_value(entry)
                    .map_err(|_| AppError::internal("descriptor_export_read_export_inventory_5"))?
            {
                return Err(AppError::Forbidden);
            }
        }
        Ok(incoming)
    }

    #[cfg(test)]
    async fn load_export_inventory(
        &self,
        entry: &PreinstalledInventory,
        compilation: Option<ExportCompilation>,
    ) -> Result<(PluginRuntime, Option<ExportCompilation>), AppError> {
        self.load_export_inventory_checked(entry, compilation, None)
            .await
            .map(|(runtime, compilation, _)| (runtime, compilation))
    }

    async fn load_export_inventory_checked(
        &self,
        entry: &PreinstalledInventory,
        mut compilation: Option<ExportCompilation>,
        final_verification: Option<FinalDirectoryVerification>,
    ) -> Result<
        (
            PluginRuntime,
            Option<ExportCompilation>,
            DescriptorDirectories,
        ),
        AppError,
    > {
        let entry = entry.clone();
        if !entry.root.is_absolute() {
            return Err(AppError::Forbidden);
        }
        let db = self.db.clone();
        let admission_started = Instant::now();
        let permit = admit_export_worker(admission_started).await?;
        #[cfg(test)]
        let gate = self.compile_gate.lock().unwrap().take();
        // Move the reuse slot with the context. Cancellation cannot release it
        // while its blocking load still owns the context.
        run_admitted_export_worker(permit, admission_started, move |admission_ms, dispatched| {
            #[cfg(test)]
            if let Some((entered, release)) = gate {
                let _ = entered.send(());
                release
                    .recv()
                    .map_err(|_| AppError::internal("descriptor_export_load_export_inventory_2"))?;
            }
            let worker_queue_ms = dispatched.elapsed().as_millis() as u64;
            let started = Instant::now();
            let compiler = match compilation.as_mut() {
                Some(context) => {
                    if context.compiler.is_none() {
                        context.compiler = Some(
                            DescriptorCompilation::new(context.retention.clone())
                                .map_err(|_| AppError::Forbidden)?,
                        );
                    }
                    context.compiler.as_mut()
                }
                None => None,
            };
            let previous = compiler.as_ref().map(|compiler| compiler.stats);
            let mut directories = DescriptorDirectories::default();
            let mut final_directory_verify_ms = 0;
            let mut final_directory_stamp_count = 0;
            let runtime = (|| {
                let metadata = std::fs::symlink_metadata(&entry.root)
                    .map_err(|_| AppError::internal("descriptor_export_load_export_inventory_3"))?;
                if !metadata.is_dir() || metadata.file_type().is_symlink() {
                    return Err(AppError::Forbidden);
                }
                let root = entry.root.to_str().ok_or(AppError::Forbidden)?;
                let runtime = PluginRuntime::load_for_descriptor(root, db, compiler, &mut directories)
                    .map_err(|_| AppError::Forbidden)?;
                lifecycle::validate_grants(&runtime, &entry.grants)?;
                if let Some(final_verification) = &final_verification {
                    // Reuse the last inventory's permit and absolute deadline;
                    // there is no separate directory-only admission or wait.
                    let started = Instant::now();
                    final_directory_stamp_count = directories.len() + final_verification.previous.len();
                    let verified = (|| {
                        #[cfg(all(test, target_os = "linux"))]
                        if final_directory_stamp_count != 0 {
                            crate::plugin::descriptor_assets::test_hooks::path_checkpoint(
                                &final_verification.checkpoint,
                            );
                        }
                        directories.verify()?;
                        final_verification.previous.verify().map_err(|_| {
                            AppError::Conflict("plugin export authority changed".into())
                        })
                    })();
                    final_directory_verify_ms = started.elapsed().as_millis() as u64;
                    verified?;
                } else {
                    directories.verify()?;
                }
                Ok(runtime)
            })();
            let stats = compilation
                .as_ref()
                .and_then(|context| context.compiler.as_ref())
                .zip(previous)
                .map(|(compiler, previous)| {
                    (
                        compiler.stats.compile_time - previous.compile_time,
                        compiler.stats.compiled - previous.compiled,
                        compiler.stats.reused - previous.reused,
                    )
                });
            let elapsed = started.elapsed();
            tracing::debug!(
                admission_ms,
                worker_queue_ms,
                load_ms = elapsed.as_millis() as u64,
                read_verify_ms = ?stats.map(|(compile, _, _)| elapsed.saturating_sub(compile).as_millis()),
                compile_ms = ?stats.map(|(compile, _, _)| compile.as_millis()),
                compiled_components = ?stats.map(|(_, compiled, _)| compiled),
                reused_components = ?stats.map(|(_, _, reused)| reused),
                reuse_context = compilation.is_some(),
                pinned_asset_reads = directories.len() != 0,
                final_inventory = final_verification.is_some(),
                final_directory_verify_ms,
                final_directory_stamp_count,
                verified = runtime.is_ok(),
                "plugin descriptor export inventory load"
            );
            runtime.map(|runtime| (runtime, compilation, directories))
        }).await
    }
}

async fn admit_export_worker(admission_started: Instant) -> Result<OwnedSemaphorePermit, AppError> {
    tokio::time::timeout(ADMISSION_WAIT, EXPORT_PERMITS.clone().acquire_owned())
        .await
        .map_err(|_| {
            tracing::warn!(
                phase = "admission_timeout",
                queue_ms = admission_started.elapsed().as_millis() as u64,
                "plugin descriptor export capacity"
            );
            AppError::capacity_error("plugin_export_capacity")
        })?
        .map_err(|_| AppError::internal("descriptor_export_load_export_inventory_1"))
}

async fn run_admitted_export_worker<T: Send + 'static>(
    permit: OwnedSemaphorePermit,
    admission_started: Instant,
    work: impl FnOnce(u64, Instant) -> Result<T, AppError> + Send + 'static,
) -> Result<T, AppError> {
    let admission_ms = admission_started.elapsed().as_millis() as u64;
    let dispatched = Instant::now();
    let task = tokio::task::spawn_blocking(move || {
        let _permit = permit;
        work(admission_ms, dispatched)
    });
    tokio::time::timeout(COMPILATION_DEADLINE, task)
        .await
        .map_err(|_| {
            tracing::warn!(
                phase = "load_timeout",
                admission_ms,
                load_ms = dispatched.elapsed().as_millis() as u64,
                "plugin descriptor export capacity"
            );
            AppError::capacity_error("plugin_export_capacity")
        })?
        .map_err(|_| AppError::internal("descriptor_export_load_export_inventory_4"))?
}

#[cfg(test)]
mod tests;
