use std::{path::PathBuf, sync::Arc, time::Duration};

use object_store::{
    ClientOptions, ObjectStore, RetryConfig,
    aws::{AmazonS3Builder, S3CopyIfNotExists},
};

use super::{
    ArchiveStore, ReadinessCache, memory_transport::SinglePutMemoryTransport, path::archive_path,
};
use crate::{
    config::{ArchiveBackend, Config},
    error::AppError,
};

// This salt is part of the identity recorded in durable locators and receipts.
const LEGACY_BACKEND_IDENTITY_DOMAIN: &str = "mtc-training-s3-v1";

fn archive_object_backend_identity(
    settings: &crate::config::ArchiveObjectS3Config,
) -> Result<String, AppError> {
    let document = serde_json::to_vec(&(
        LEGACY_BACKEND_IDENTITY_DOMAIN,
        &settings.endpoint,
        &settings.bucket,
        &settings.region,
    ))
    .map_err(|_| AppError::storage("archive_object_backend_configuration_invalid"))?;
    Ok(blake3::hash(&document).to_hex().to_string())
}

#[cfg(test)]
pub(crate) fn set_backend_defaults_for_test(config: &mut Config, cas: bool, staging: bool) {
    let identity =
        archive_object_backend_identity(config.archive_object_s3.as_ref().unwrap()).unwrap();
    config.archive_response_write_rules = Some(
        serde_json::json!({
            "version": 1,
            "rules": [],
            "defaults": {
                "cas_backend_identity": cas.then_some(identity.as_str()),
                "staging_backend_identity": staging.then_some(identity.as_str()),
            },
        })
        .to_string(),
    );
}

fn build_bound_object_backend(
    settings: &crate::config::ArchiveObjectS3Config,
    config: &Config,
) -> Result<super::routing::BoundObjectBackend, AppError> {
    let identity = archive_object_backend_identity(settings)?;
    let store = AmazonS3Builder::new()
        .with_endpoint(&settings.endpoint)
        .with_bucket_name(&settings.bucket)
        .with_region(&settings.region)
        .with_access_key_id(&settings.access_key)
        .with_secret_access_key(&settings.secret_key)
        .with_allow_http(settings.allow_http)
        .with_copy_if_not_exists(S3CopyIfNotExists::Multipart)
        .with_client_options(
            ClientOptions::new()
                .with_allow_http(settings.allow_http)
                .with_connect_timeout(Duration::from_millis(
                    config.s3_timeouts.connect_millis.into(),
                ))
                .with_timeout(Duration::from_millis(
                    config.s3_timeouts.request_millis.into(),
                )),
        )
        .with_retry(RetryConfig {
            max_retries: 3,
            retry_timeout: Duration::from_secs(10),
            ..RetryConfig::default()
        })
        .build()
        .map_err(|_| AppError::storage("archive_object_backend_configuration_invalid"))?;
    Ok(super::routing::BoundObjectBackend {
        store: Arc::new(store),
        identity,
    })
}

impl ArchiveStore {
    #[cfg(test)]
    pub(crate) fn memory_for_test() -> Self {
        super::tests::memory_store()
    }

    /// Single-PUT fixture transport: remote storage cannot retain caller credit.
    #[cfg(test)]
    pub(crate) fn single_put_memory_transport_for_test() -> Self {
        let mut archive = super::tests::memory_store();
        archive.inner = Arc::new(SinglePutMemoryTransport::default());
        archive
    }

    #[cfg(test)]
    pub(crate) fn bound_object_memory_for_test() -> Self {
        Self::bound_object_memory_with_identity_for_test("a".repeat(64))
    }

    #[cfg(test)]
    pub(crate) fn bound_object_memory_with_identity_for_test(identity: String) -> Self {
        let mut archive = super::tests::memory_store();
        archive.bound_objects = Some(super::routing::BoundObjectBackend {
            store: Arc::new(SinglePutMemoryTransport::default()),
            identity,
        });
        archive.set_write_defaults_for_test(Some(true), None);
        archive
    }

    #[cfg(test)]
    pub(crate) fn bound_staging_memory_for_test() -> Self {
        let mut archive = Self::bound_object_memory_for_test();
        archive.set_write_defaults_for_test(None, Some(true));
        archive
    }

    #[cfg(test)]
    pub(crate) fn set_response_write_rules_for_test(
        &mut self,
        input: Option<&str>,
    ) -> Result<(), AppError> {
        let rules = super::routing::ArchiveWriteRules::parse(
            input,
            self.bound_objects
                .as_ref()
                .map(|store| store.identity.as_str()),
        )?;
        rules.validate_cleanup_backend(self.historical_objects.as_ref())?;
        self.write_rules = Arc::new(rules);
        Ok(())
    }

    pub async fn from_config(config: &Config) -> Result<Self, AppError> {
        let terminal_scope = config
            .terminal_scope()
            .map_err(|error| AppError::BadRequest(error.to_string()))?;
        config
            .s3_timeouts
            .validate()
            .map_err(|_| AppError::BadRequest("invalid S3 timeout configuration".into()))?;
        let inner: Arc<dyn ObjectStore> = match config.archive_backend {
            ArchiveBackend::Memory => Arc::new(SinglePutMemoryTransport::default()),
            ArchiveBackend::Filesystem => {
                let root = config
                    .archive_path
                    .as_ref()
                    .ok_or_else(|| AppError::BadRequest("MTC_ARCHIVE_PATH is required".into()))?;
                std::fs::create_dir_all(root)
                    .map_err(|_| AppError::storage("archive_filesystem_initialization_failed"))?;
                Arc::new(
                    object_store::local::LocalFileSystem::new_with_prefix(PathBuf::from(root))
                        .map_err(|_| AppError::storage("local_storage_failed"))?,
                )
            }
            ArchiveBackend::S3 => {
                let mut builder =
                    AmazonS3Builder::new()
                        .with_bucket_name(config.s3_bucket.as_ref().ok_or_else(|| {
                            AppError::BadRequest("MTC_S3_BUCKET is required".into())
                        })?)
                        .with_region(&config.s3_region)
                        .with_allow_http(config.s3_allow_http)
                        .with_client_options(
                            ClientOptions::new()
                                .with_allow_http(config.s3_allow_http)
                                .with_connect_timeout(Duration::from_millis(
                                    config.s3_timeouts.connect_millis.into(),
                                ))
                                .with_timeout(Duration::from_millis(
                                    config.s3_timeouts.request_millis.into(),
                                )),
                        )
                        .with_retry(RetryConfig {
                            max_retries: 3,
                            retry_timeout: Duration::from_secs(10),
                            ..RetryConfig::default()
                        })
                        .with_copy_if_not_exists(S3CopyIfNotExists::Multipart);
                if let Some(endpoint) = &config.s3_endpoint {
                    builder = builder.with_endpoint(endpoint);
                }
                if let Some(access_key) = &config.s3_access_key {
                    builder = builder.with_access_key_id(access_key);
                }
                if let Some(secret_key) = &config.s3_secret_key {
                    builder = builder.with_secret_access_key(secret_key);
                }
                Arc::new(
                    builder
                        .build()
                        .map_err(|_| AppError::storage("archive_s3_configuration_is_invalid"))?,
                )
            }
        };

        let build_backend = |settings| build_bound_object_backend(settings, config);
        let bound_objects = config
            .archive_object_s3
            .as_ref()
            .map(build_backend)
            .transpose()?;
        let historical_objects = config
            .archive_historical_object_s3
            .as_ref()
            .map(build_backend)
            .transpose()?;
        let same_bucket = |a: &crate::config::ArchiveObjectS3Config,
                           b: &crate::config::ArchiveObjectS3Config| {
            a.bucket == b.bucket
                && a.endpoint.trim_end_matches('/') == b.endpoint.trim_end_matches('/')
        };
        if let (Some(active), Some(historical)) = (
            &config.archive_object_s3,
            &config.archive_historical_object_s3,
        ) && same_bucket(active, historical)
        {
            return Err(AppError::storage(
                "archive_historical_backend_identity_duplicate",
            ));
        }

        let staging_objects = config
            .archive_staging_s3
            .as_ref()
            .map(build_backend)
            .transpose()?;
        let rules = config.archive_response_write_rules.as_deref();
        let active = bound_objects.as_ref().map(|s| s.identity.as_str());
        let mut legacy_staging = None;
        let (inner, write_rules) = if let Some(cache) = &staging_objects {
            let overlaps = |s: &crate::config::ArchiveObjectS3Config| {
                config.s3_bucket.as_deref() == Some(s.bucket.as_str())
                    && config
                        .s3_endpoint
                        .as_deref()
                        .map(|url| url.trim_end_matches('/'))
                        == Some(s.endpoint.trim_end_matches('/'))
            };
            if !matches!(config.archive_backend, ArchiveBackend::S3)
                || config.archive_object_s3.as_ref().is_some_and(overlaps)
                || config.archive_staging_s3.as_ref().is_some_and(overlaps)
                || config
                    .archive_historical_object_s3
                    .as_ref()
                    .is_some_and(overlaps)
                || config.archive_staging_s3.as_ref().is_some_and(|s| {
                    config
                        .archive_object_s3
                        .iter()
                        .chain(&config.archive_historical_object_s3)
                        .any(|b| same_bucket(s, b))
                })
            {
                return Err(AppError::storage("archive_split_backend_invalid"));
            }
            let rules = super::routing::ArchiveWriteRules::parse_backends(
                rules,
                active,
                Some(&cache.identity),
            )?;
            if rules.staging_only() {
                // Both rolling phases keep the original physical root. Only
                // the separately frozen full cutover may install the overlay.
                (inner, rules)
            } else {
                let durable = bound_objects
                    .as_ref()
                    .ok_or_else(|| AppError::storage("archive_object_backend_missing"))?;
                legacy_staging = Some(inner.clone());
                (super::cutover::overlay(durable.store.clone(), inner), rules)
            }
        } else {
            (
                inner,
                super::routing::ArchiveWriteRules::parse(rules, active)?,
            )
        };
        write_rules.validate_cleanup_backend(historical_objects.as_ref())?;
        let readiness_path = archive_path(&format!("readiness/{}.bin", uuid::Uuid::now_v7()))?;
        Ok(Self {
            inner,
            bound_objects,
            staging_objects,
            legacy_staging,
            historical_objects,
            write_rules: Arc::new(write_rules),
            readiness: Arc::new(tokio::sync::Mutex::new(ReadinessCache::default())),
            reader_readiness: Arc::default(),
            readiness_path,
            readiness_deadline: Duration::from_millis(config.s3_timeouts.readiness_millis.into()),
            readiness_metrics: Arc::default(),
            write_observations: Arc::default(),
            terminal_scope: terminal_scope.map(Into::into),
        })
    }
}
