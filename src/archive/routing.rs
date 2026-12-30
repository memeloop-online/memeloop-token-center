//! Backend-qualified immutable CAS locations. Bare keys always mean legacy.
use super::{ArchiveStore, path};
use crate::error::AppError;
use object_store::{ObjectStore, path::Path};
use std::sync::Arc;

pub(super) use crate::archive_staging::LEGACY_STAGING_PREFIX;
pub(super) const LEGACY_QUALIFIED_CAS_PREFIX: &str = "stores/training/";
#[derive(Clone)]
pub(super) struct BoundObjectBackend {
    pub store: Arc<dyn ObjectStore>,
    pub identity: String,
}

pub(super) fn split(location: &str) -> Result<Option<(&str, &str)>, AppError> {
    let Some(rest) = location.strip_prefix(LEGACY_QUALIFIED_CAS_PREFIX) else {
        return Ok(None);
    };
    let (identity, key) = rest.split_once('/').ok_or_else(invalid)?;
    if identity.len() != 64
        || !identity
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return Err(invalid());
    }
    // This namespace is exclusively immutable tenant CAS. Typed staging has a
    // separate namespace; durable roots and disposable caches stay legacy.
    if !path::is_any_v1_cas_location(key) || !key.starts_with("tenants/") {
        return Err(invalid());
    }
    path::archive_path(key)?;
    Ok(Some((identity, key)))
}

/// Parse only a canonical typed staging segment, never a caller supplied bucket
/// or backend alias. The UUID/enums are the same identities persisted in SQL.
pub(super) fn split_staging(location: &str) -> Result<Option<(&str, &str)>, AppError> {
    let Some(rest) = location.strip_prefix(LEGACY_STAGING_PREFIX) else {
        return Ok(None);
    };
    let (identity, key) = rest.split_once('/').ok_or_else(invalid)?;
    let parts: Vec<_> = key.split('/').collect();
    if parts.len() < 5 || parts[0] != "staging" {
        return Err(invalid());
    }
    let kind = match parts[1] {
        "proxy" => "proxy_request",
        "synchronous" => "synchronous_request",
        "generation" => "generation_job",
        _ => return Err(invalid()),
    };
    let typed = crate::archive_staging::ArchiveStagingKey::from_database(
        kind, parts[2], parts[3], parts[4],
    )?
    .with_backend_identity(Some(identity))?;
    path::archive_path(key)?;
    if !crate::archive_staging::locator_matches_prefix(location, &typed.canonical_prefix()) {
        return Err(invalid());
    }
    Ok(Some((identity, key)))
}

fn invalid() -> AppError {
    AppError::storage("archive_backend_reference_invalid")
}

impl crate::config::Config {
    // Shared physical layout only. Control has no write rules, while the
    // original worker must have exactly one active CAS default.
    pub(crate) fn original_archive_layout(&self) -> bool {
        if self.run_migrations_on_start
            || self.archive_backend != crate::config::ArchiveBackend::S3
            || self.archive_staging_s3.is_some()
        {
            return false;
        }
        let (Some(endpoint), Some(bucket), Some(active)) = (
            self.s3_endpoint.as_deref(),
            self.s3_bucket.as_deref(),
            self.archive_object_s3.as_ref(),
        ) else {
            return false;
        };
        let distinct = |store: &crate::config::ArchiveObjectS3Config| {
            !store.bucket.trim().is_empty()
                && !store.endpoint.trim().is_empty()
                && (store.bucket != bucket
                    || store.endpoint.trim_end_matches('/') != endpoint.trim_end_matches('/'))
        };
        !endpoint.trim().is_empty()
            && !bucket.trim().is_empty()
            && distinct(active)
            && self
                .archive_historical_object_s3
                .as_ref()
                .is_none_or(distinct)
    }
}

impl ArchiveStore {
    pub(crate) fn legacy_staging_frozen(&self) -> bool {
        self.legacy_staging.is_some()
    }

    pub(super) fn historical_staging_cleanup(&self) -> Option<&BoundObjectBackend> {
        self.historical_objects.as_ref().filter(|backend| {
            self.write_rules
                .historical_staging_cleanup_identity
                .as_ref()
                == Some(&backend.identity)
        })
    }

    /// Only the typed cleanup path may opt into deleting historical staging.
    /// Raw writes, CAS and generic locator resolution remain active-only.
    pub(super) fn resolve_staging_cleanup(
        &self,
        location: &str,
    ) -> Result<(&Arc<dyn ObjectStore>, Path), AppError> {
        if location.starts_with("staging/") && self.legacy_staging_frozen() {
            return Err(AppError::storage("archive_legacy_staging_frozen"));
        }
        self.resolve_staging_inspection(location)
    }

    pub(super) fn resolve_staging_inspection(
        &self,
        location: &str,
    ) -> Result<(&Arc<dyn ObjectStore>, Path), AppError> {
        if location.starts_with("staging/")
            && let Some(old) = &self.legacy_staging
        {
            return Ok((old, path::archive_path(location)?));
        }
        if let Some((identity, key)) = split_staging(location)?
            && let Some(backend) = self.historical_staging_cleanup()
            && backend.identity == identity
        {
            return Ok((&backend.store, path::archive_path(key)?));
        }
        self.resolve(location)
    }

    pub(super) fn resolve(
        &self,
        location: &str,
    ) -> Result<(&Arc<dyn ObjectStore>, Path), AppError> {
        if location.starts_with("staging/") && self.legacy_staging.is_some() {
            return Err(invalid());
        }
        if let Some((identity, key)) = split_staging(location)? {
            return Ok((
                &self.staging_backend(identity)?.store,
                path::archive_path(key)?,
            ));
        }
        match split(location)? {
            Some((identity, key)) => Ok((
                &self.bound_backend(identity)?.store,
                path::archive_path(key)?,
            )),
            None => Ok((&self.inner, path::archive_path(location)?)),
        }
    }
    pub(super) fn resolve_read(
        &self,
        location: &str,
    ) -> Result<(&Arc<dyn ObjectStore>, Path), AppError> {
        if location.starts_with("staging/") && self.legacy_staging.is_some() {
            return self.resolve_staging_inspection(location);
        }
        // Historical SQL pointers can still own typed staging after rotation.
        // This read route never authorizes writes or retirement.
        if let Some((identity, key)) = split(location)?.or(split_staging(location)?) {
            if location.starts_with(LEGACY_STAGING_PREFIX)
                && let Some(cache) = self
                    .staging_objects
                    .as_ref()
                    .filter(|b| b.identity == identity)
            {
                return Ok((&cache.store, path::archive_path(key)?));
            }
            return Ok((
                &self.bound_backend_for_read(identity)?.store,
                path::archive_path(key)?,
            ));
        }
        self.resolve(location)
    }

    pub(super) fn bound_backend_for_read(
        &self,
        identity: &str,
    ) -> Result<&BoundObjectBackend, AppError> {
        match self.historical_objects.as_ref() {
            Some(backend) if backend.identity == identity => Ok(backend),
            _ => self.bound_backend(identity),
        }
    }

    pub(super) fn bound_backend(&self, identity: &str) -> Result<&BoundObjectBackend, AppError> {
        let backend = self
            .bound_objects
            .as_ref()
            .ok_or_else(|| AppError::storage("archive_object_backend_missing"))?;
        if backend.identity != identity {
            return Err(AppError::storage(
                "archive_object_backend_identity_mismatch",
            ));
        }
        Ok(backend)
    }

    pub(super) fn is_cache_staging(&self, location: &str) -> Result<bool, AppError> {
        Ok(split_staging(location)?.is_some_and(|(identity, _)| {
            self.staging_objects
                .as_ref()
                .is_some_and(|cache| cache.identity == identity)
        }))
    }

    pub(super) fn staging_writer(&self) -> Option<&BoundObjectBackend> {
        self.staging_objects
            .as_ref()
            .filter(|_| self.write_rules.writes_cache())
    }

    fn staging_backend(&self, identity: &str) -> Result<&BoundObjectBackend, AppError> {
        match self.staging_writer() {
            Some(cache) if cache.identity == identity => Ok(cache),
            _ => self.bound_backend(identity),
        }
    }

    /// Resolve the original binding without selecting a writer or granting cleanup.
    pub(crate) fn validate_staging_read_key(
        &self,
        key: crate::archive_staging::ArchiveStagingKey,
    ) -> Result<(), AppError> {
        self.resolve_read(&key.canonical_prefix()).map(|_| ())
    }

    pub(crate) fn validate_staging_key(
        &self,
        key: crate::archive_staging::ArchiveStagingKey,
    ) -> Result<crate::archive_staging::ArchiveStagingKey, AppError> {
        if let Some(identity) = key.backend_identity_text()
            && self
                .staging_objects
                .as_ref()
                .is_none_or(|cache| cache.identity != identity)
        {
            self.staging_backend(&identity)?;
        }
        Ok(key)
    }

    pub(crate) fn select_staging_key(
        &self,
        key: crate::archive_staging::ArchiveStagingKey,
    ) -> Result<crate::archive_staging::ArchiveStagingKey, AppError> {
        let key = if key.backend_identity.is_none() {
            key.with_backend_identity(
                self.write_rules
                    .defaults
                    .staging_backend_identity
                    .as_deref(),
            )?
        } else {
            key
        };
        if let Some(identity) = key.backend_identity_text() {
            self.staging_backend(&identity)?;
        }
        Ok(key)
    }

    pub(super) fn cas_backend_identity(&self) -> Result<Option<&str>, AppError> {
        let identity = self.write_rules.defaults.cas_backend_identity.as_deref();
        if let Some(identity) = identity {
            self.bound_backend(identity)?;
        }
        Ok(identity)
    }

    pub(crate) fn legacy_root_bridge(&self) -> bool {
        self.write_rules.staging_rollout == StagingRollout::Reader
            && self.write_rules.defaults.legacy_root_writes
    }

    // Only bound during validated 177 Worker startup. Do not enable the
    // reader-only canary, disable journal recovery, or change staged placement.
    pub(crate) fn pin_original_worker_roots(&mut self) -> Result<(), AppError> {
        let rules = &self.write_rules;
        if self.staging_objects.is_some()
            || self.legacy_staging.is_some()
            || rules.staging_rollout != StagingRollout::Standard
            || self.cas_backend_identity()?.is_none()
            || rules.defaults.staging_backend_identity.is_some()
            || !rules.rules.is_empty()
            || rules.historical_staging_cleanup_identity.is_some()
        {
            return Err(AppError::storage("archive_write_rules_invalid"));
        }
        Arc::make_mut(&mut self.write_rules)
            .defaults
            .legacy_root_writes = true;
        Ok(())
    }

    pub(crate) fn original_worker_roots(&self) -> bool {
        self.write_rules.staging_rollout == StagingRollout::Standard
            && self.write_rules.defaults.legacy_root_writes
    }

    // Old readers understand qualified CAS locators, but look up roots only in inner.
    pub(super) fn root_backend_identity(&self) -> Result<Option<&str>, AppError> {
        Ok(self
            .cas_backend_identity()?
            .filter(|_| !self.write_rules.defaults.legacy_root_writes))
    }

    #[cfg(test)]
    pub(super) fn set_write_defaults_for_test(&mut self, cas: Option<bool>, staging: Option<bool>) {
        let identity = self
            .bound_objects
            .as_ref()
            .map(|store| store.identity.clone());
        let defaults = &mut Arc::make_mut(&mut self.write_rules).defaults;
        if let Some(cas) = cas {
            defaults.cas_backend_identity = if cas { identity.clone() } else { None };
        }
        if let Some(staging) = staging {
            defaults.staging_backend_identity = if staging { identity } else { None };
        }
    }

    pub(super) fn new_cas_locator(&self, key: String) -> Result<String, AppError> {
        Ok(match self.cas_backend_identity()? {
            Some(identity) => format!("{LEGACY_QUALIFIED_CAS_PREFIX}{identity}/{key}"),
            None => key,
        })
    }
}

/// Authenticated authority for new raw response placement. Fields are private;
/// request JSON and persisted staging purpose cannot manufacture this scope.
#[derive(Clone, Copy)]
pub(crate) struct TrustedArchiveWriteScope {
    tenant: uuid::Uuid,
    key: uuid::Uuid,
}
impl From<&crate::model::AuthenticatedKey> for TrustedArchiveWriteScope {
    fn from(key: &crate::model::AuthenticatedKey) -> Self {
        Self {
            tenant: key.tenant_id,
            key: key.key_id,
        }
    }
}
#[derive(Clone, Copy, Default, PartialEq, Eq, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
enum StagingRollout {
    #[default]
    Standard,
    Reader,
    Writer,
    // After an external legacy write fence: overlay bare reads, retain cache
    // read access, and place new staging and CAS on the same durable backend.
    FrozenReader,
}

#[derive(Clone, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ArchiveWriteRules {
    version: u32,
    #[serde(default)]
    staging_rollout: StagingRollout,
    rules: Vec<ArchiveWriteRule>,
    #[serde(default)]
    historical_staging_cleanup_identity: Option<String>,
    #[serde(default)]
    defaults: ArchivePlacementDefaults,
}
#[derive(Clone, Default, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct ArchivePlacementDefaults {
    cas_backend_identity: Option<String>,
    staging_backend_identity: Option<String>,
    #[serde(default)]
    legacy_root_writes: bool,
}
#[derive(Clone, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct ArchiveWriteRule {
    tenant: uuid::Uuid,
    key: uuid::Uuid,
    purpose: String,
    backend_identity: String,
}
impl Default for ArchiveWriteRules {
    fn default() -> Self {
        Self {
            version: 1,
            staging_rollout: StagingRollout::Standard,
            rules: Vec::new(),
            historical_staging_cleanup_identity: None,
            defaults: ArchivePlacementDefaults::default(),
        }
    }
}
impl ArchiveWriteRules {
    fn writes_cache(&self) -> bool {
        matches!(
            self.staging_rollout,
            StagingRollout::Standard | StagingRollout::Writer
        )
    }

    pub(super) fn staging_only(&self) -> bool {
        matches!(
            self.staging_rollout,
            StagingRollout::Reader | StagingRollout::Writer
        )
    }

    pub(super) fn validate_cleanup_backend(
        &self,
        historical: Option<&BoundObjectBackend>,
    ) -> Result<(), AppError> {
        if let Some(identity) = &self.historical_staging_cleanup_identity
            && historical.map(|backend| &backend.identity) != Some(identity)
        {
            return Err(AppError::storage("archive_write_rules_invalid"));
        }
        Ok(())
    }

    pub(super) fn parse(input: Option<&str>, identity: Option<&str>) -> Result<Self, AppError> {
        Self::parse_backends(input, identity, identity)
    }

    pub(super) fn parse_backends(
        input: Option<&str>,
        identity: Option<&str>,
        staging: Option<&str>,
    ) -> Result<Self, AppError> {
        let rules: Self = match input {
            Some(input) => serde_json::from_str(input)
                .map_err(|_| AppError::storage("archive_write_rules_invalid"))?,
            None => Self::default(),
        };
        if rules.version != 1 {
            return Err(AppError::storage("archive_write_rules_version_invalid"));
        }
        let distinct = staging.is_some() && staging != identity;
        if rules.staging_rollout != StagingRollout::Standard && !distinct {
            return Err(AppError::storage("archive_write_rules_invalid"));
        }
        let default_cas = rules.defaults.cas_backend_identity.as_deref();
        let default_staging = rules.defaults.staging_backend_identity.as_deref();
        let target = if rules.writes_cache() {
            staging
        } else {
            identity
        };
        let same_durable = default_cas.is_some() && default_staging == default_cas;
        if rules.staging_rollout == StagingRollout::FrozenReader
            && (!same_durable || rules.historical_staging_cleanup_identity.is_some())
        {
            return Err(AppError::storage("archive_write_rules_invalid"));
        }
        // Only the reader bridge may pin roots to the unfrozen legacy store.
        // Staged promotion inherits the attempt's identity, not the CAS default.
        if rules.defaults.legacy_root_writes
            && (rules.staging_rollout != StagingRollout::Reader || !same_durable)
        {
            return Err(AppError::storage("archive_write_rules_invalid"));
        }
        if default_cas != identity && (default_cas.is_some() || (distinct && !rules.staging_only()))
            || default_staging != target && (default_staging.is_some() || target != identity)
        {
            return Err(AppError::storage("archive_write_rules_invalid"));
        }
        let mut seen = std::collections::HashSet::new();
        for rule in &rules.rules {
            if rule.purpose != "response"
                || Some(rule.backend_identity.as_str()) != target
                || !seen.insert((rule.tenant, rule.key))
            {
                return Err(AppError::storage("archive_write_rules_invalid"));
            }
        }
        Ok(rules)
    }
}
impl ArchiveStore {
    /// Only a newly generated attempt may select a new backend. Existing NULL
    /// bindings use validate_staging_key/resolve under their original lifecycle.
    pub(crate) fn new_response_staging_key(
        &self,
        owner: uuid::Uuid,
        scope: Option<TrustedArchiveWriteScope>,
    ) -> Result<crate::archive_staging::ArchiveStagingKey, AppError> {
        let key = crate::archive_staging::ArchiveStagingKey::new(
            crate::archive_staging::ArchiveStagingOwner::ProxyRequest(owner),
            crate::archive_staging::ArchiveStagingPurpose::Response,
            uuid::Uuid::now_v7(),
        )?;
        if let Some(scope) = scope
            && let Some(rule) = self
                .write_rules
                .rules
                .iter()
                .find(|r| r.tenant == scope.tenant && r.key == scope.key)
        {
            return self
                .select_staging_key(key.with_backend_identity(Some(&rule.backend_identity))?);
        }
        self.select_staging_key(key)
    }
}

impl TrustedArchiveWriteScope {
    pub(crate) fn belongs_to(self, tenant: uuid::Uuid) -> bool {
        self.tenant == tenant
    }
}
