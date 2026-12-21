mod matching;
mod sources;
mod types;

use std::collections::{HashMap, HashSet};

use crate::{config::Config, db::Database, error::AppError};

use self::{
    matching::{IndexedPrices, normalized_models, source_priority},
    sources::fetch_source,
};

#[cfg(test)]
use matching::match_price;
use types::RemotePrice;
pub(crate) use types::SyncedModelPriceInput;
pub use types::{ModelPriceSyncResult, SyncCandidate, SyncCandidateSet, SyncSourceResult};

pub const MAX_SYNC_MODELS: usize = 500;
pub(crate) static MODEL_PRICE_SYNC_PERMITS: tokio::sync::Semaphore =
    tokio::sync::Semaphore::const_new(2);
const MAX_SOURCE_PRICES: usize = 20_000;
const MAX_CANDIDATES_PER_MODEL: usize = 8;

pub(crate) struct CatalogModelPriceSyncPermit(tokio::sync::SemaphorePermit<'static>);

pub(crate) fn try_reserve_catalog_model_price_sync() -> Option<CatalogModelPriceSyncPermit> {
    MODEL_PRICE_SYNC_PERMITS
        .try_acquire()
        .ok()
        .map(CatalogModelPriceSyncPermit)
}

pub fn model_price_sources(config: &Config) -> [(&'static str, &str); 3] {
    [
        ("models.dev", config.pricing_models_dev_url.as_str()),
        ("litellm", config.pricing_litellm_url.as_str()),
        ("openrouter", config.pricing_openrouter_url.as_str()),
    ]
}

pub async fn sync_model_prices(
    db: &Database,
    http: &dyn crate::http_settings::HttpClientSource,
    models: Vec<String>,
    currency: &str,
    source_specs: &[(&'static str, &str)],
    allow_test_loopback: bool,
) -> Result<ModelPriceSyncResult, AppError> {
    sync_model_prices_with_sources(
        db,
        http,
        models,
        currency,
        source_specs,
        allow_test_loopback,
    )
    .await
}

async fn sync_model_prices_with_sources(
    db: &Database,
    http: &dyn crate::http_settings::HttpClientSource,
    models: Vec<String>,
    currency: &str,
    source_specs: &[(&'static str, &str)],
    allow_test_loopback: bool,
) -> Result<ModelPriceSyncResult, AppError> {
    run_price_sync(
        db,
        http,
        models,
        currency,
        source_specs,
        allow_test_loopback,
        MAX_SYNC_MODELS,
    )
    .await
}

/// Server-owned catalog synchronization accepts the full bounded catalog,
/// fetching each source once and chunking database reads, not network requests.
pub(crate) async fn sync_catalog_model_prices(
    db: &Database,
    http: &dyn crate::http_settings::HttpClientSource,
    models: Vec<String>,
    source_specs: &[(&'static str, &str)],
    allow_test_loopback: bool,
) -> Result<ModelPriceSyncResult, AppError> {
    let permit = MODEL_PRICE_SYNC_PERMITS
        .acquire()
        .await
        .map_err(|_| AppError::internal("pricing_mod_sync_catalog_model_prices_1"))?;
    sync_catalog_model_prices_with_permit(
        db,
        http,
        models,
        source_specs,
        allow_test_loopback,
        CatalogModelPriceSyncPermit(permit),
    )
    .await
}

pub(crate) async fn sync_catalog_model_prices_with_permit(
    db: &Database,
    http: &dyn crate::http_settings::HttpClientSource,
    models: Vec<String>,
    source_specs: &[(&'static str, &str)],
    allow_test_loopback: bool,
    _permit: CatalogModelPriceSyncPermit,
) -> Result<ModelPriceSyncResult, AppError> {
    run_price_sync(
        db,
        http,
        models,
        "USD",
        source_specs,
        allow_test_loopback,
        10_000,
    )
    .await
}

async fn run_price_sync(
    db: &Database,
    http: &dyn crate::http_settings::HttpClientSource,
    mut models: Vec<String>,
    currency: &str,
    source_specs: &[(&'static str, &str)],
    allow_test_loopback: bool,
    max_models: usize,
) -> Result<ModelPriceSyncResult, AppError> {
    if models.len() > max_models {
        return Err(AppError::BadRequest(format!(
            "model price sync accepts at most {max_models} models"
        )));
    }
    models = normalized_models(models);
    if models.is_empty() {
        return Err(AppError::BadRequest(
            "model price sync requires at least one model".into(),
        ));
    }
    if !currency.eq_ignore_ascii_case("USD") {
        return Err(AppError::BadRequest(
            "public price sources currently publish USD prices only".into(),
        ));
    }

    let mut fetched = Vec::new();
    let mut source_results = Vec::new();
    let mut successful_sources = Vec::new();
    let mut failed_sources = Vec::new();
    for &(source, url) in source_specs {
        match fetch_source(http, source, url, allow_test_loopback).await {
            Ok((prices, skipped)) => {
                source_results.push(SyncSourceResult {
                    source: source.to_owned(),
                    models: prices.len(),
                    skipped,
                    error: None,
                });
                successful_sources.push(source.to_owned());
                fetched.push(IndexedPrices::new(prices));
            }
            Err(error) => {
                tracing::warn!(source, %error, "model price source synchronization failed");
                failed_sources.push(source.to_owned());
                source_results.push(SyncSourceResult {
                    source: source.to_owned(),
                    models: 0,
                    skipped: 0,
                    error: Some("source unavailable; last known prices were retained".to_owned()),
                });
            }
        }
    }
    if fetched.is_empty() {
        return Err(AppError::upstream(
            "all_configured_model_price_sources_are_unavailable",
        ));
    }

    let mut selected = HashMap::<String, RemotePrice>::new();
    let mut candidate_sets = HashMap::<String, Vec<SyncCandidate>>::new();

    for model in &models {
        for prices in &fetched {
            let (matched, candidates) = prices.match_price(model);
            if let Some(price) = matched {
                selected.insert(model.clone(), price);
                break;
            }
            if !candidates.is_empty() {
                candidate_sets
                    .entry(model.clone())
                    .or_default()
                    .extend(candidates);
            }
        }
    }

    let selected_models = models
        .iter()
        .filter(|model| selected.contains_key(*model))
        .cloned()
        .collect::<Vec<_>>();
    let mut existing = HashMap::new();
    for batch in selected_models.chunks(MAX_SYNC_MODELS) {
        existing.extend(
            db.model_price_views_for_models(currency, batch)
                .await?
                .into_iter()
                .map(|price| (price.model.clone(), price)),
        );
    }
    let mut matched = HashSet::new();
    let mut preserved = HashSet::new();
    let mut writes = Vec::with_capacity(selected.len());
    for model in &models {
        let Some(price) = selected.get(model) else {
            continue;
        };
        if let Some(current) = existing.get(model) {
            let current_tier_source = current
                .tiers
                .iter()
                .find(|tier| tier.service_tier == price.service_tier)
                .map(|tier| tier.source.as_str())
                .or_else(|| (price.service_tier == "default").then_some(current.source.as_str()));
            let preserve_manual = current_tier_source == Some("manual");
            let preserve_failed_preferred = failed_sources.iter().any(|source| {
                current_tier_source.is_some_and(|current_source| {
                    source == current_source
                        && source_priority(current_source) < source_priority(price.source)
                })
            });
            if preserve_manual || preserve_failed_preferred {
                preserved.insert(model.clone());
                continue;
            }
        }
        let cached = price
            .cached_input_per_million
            .unwrap_or(price.input_per_million);
        let cache_write = price
            .cache_write_per_million
            .unwrap_or(price.input_per_million);
        let cache_estimated =
            price.cached_input_per_million.is_none() || price.cache_write_per_million.is_none();
        writes.push(SyncedModelPriceInput {
            model: model.clone(),
            service_tier: price.service_tier.clone(),
            input_per_million: price.input_per_million,
            cached_input_per_million: cached,
            cache_write_per_million: cache_write,
            output_per_million: price.output_per_million,
            source: price.source.to_owned(),
            cache_price_estimated: cache_estimated,
        });
    }
    for batch in writes.chunks(MAX_SYNC_MODELS) {
        for written in db.upsert_synced_model_price_tiers(currency, batch).await? {
            let price = &selected[&written.model];
            if written
                .tiers
                .iter()
                .any(|tier| tier.service_tier == price.service_tier && tier.source == "manual")
            {
                preserved.insert(written.model);
            } else {
                matched.insert(written.model);
            }
        }
    }

    let mut candidates = candidate_sets
        .into_iter()
        .filter(|(model, _)| !matched.contains(model) && !preserved.contains(model))
        .map(|(model, mut candidates)| {
            candidates.truncate(MAX_CANDIDATES_PER_MODEL);
            SyncCandidateSet { model, candidates }
        })
        .collect::<Vec<_>>();
    candidates.sort_by(|left, right| left.model.cmp(&right.model));
    let ambiguous = candidates
        .iter()
        .map(|set| set.model.as_str())
        .collect::<HashSet<_>>();
    let unmatched = models
        .iter()
        .filter(|model| {
            !matched.contains(*model)
                && !preserved.contains(*model)
                && !ambiguous.contains(model.as_str())
        })
        .cloned()
        .collect();
    let source = if successful_sources.len() == 1 {
        successful_sources[0].clone()
    } else {
        "multi".to_owned()
    };
    let mut matched = matched.into_iter().collect::<Vec<_>>();
    let mut preserved = preserved.into_iter().collect::<Vec<_>>();
    matched.sort();
    preserved.sort();
    Ok(ModelPriceSyncResult {
        source,
        sources: successful_sources,
        imported: matched.len(),
        matched,
        candidates,
        unmatched,
        preserved,
        source_results,
        prices: db.list_model_prices(currency).await?,
    })
}

#[cfg(test)]
mod tests;
