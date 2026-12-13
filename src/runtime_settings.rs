use crate::{db::Database, error::AppError, http_settings::MAX_SAFE_INTEGER};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    sync::{Arc, RwLock},
    time::Duration,
};

pub(crate) const KEY: &str = "runtime";
pub(crate) type Overrides = BTreeMap<String, u64>;

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Document {
    pub revision: u64,
    pub settings: Overrides,
}

#[derive(Default)]
pub struct RuntimeSettings(RwLock<Document>);

impl RuntimeSettings {
    pub async fn load(db: &Database) -> Result<Arc<Self>, AppError> {
        Self::initialize(db, true).await
    }

    pub(crate) async fn initialize(db: &Database, background: bool) -> Result<Arc<Self>, AppError> {
        let settings = Arc::new(Self::default());
        settings.refresh(db).await?;
        if background {
            settings.start_refresh(db);
        }
        Ok(settings)
    }

    pub fn resolve(&self, key: &str, fallback: u64) -> u64 {
        self.0
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .settings
            .get(key)
            .copied()
            .unwrap_or(fallback)
    }

    pub(crate) fn publish(&self, document: Document) {
        let mut current = self.0.write().unwrap_or_else(|e| e.into_inner());
        if document.revision > current.revision {
            *current = document;
        }
    }

    pub(crate) async fn refresh(&self, db: &Database) -> Result<(), AppError> {
        let bytes = db.plugin_kv_get("system-settings", KEY).await?;
        self.publish(decode(bytes.as_deref())?);
        Ok(())
    }

    pub(crate) fn start_refresh(self: &Arc<Self>, db: &Database) {
        let weak = Arc::downgrade(self);
        let db = db.clone();
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(Duration::from_secs(5));
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            ticker.tick().await;
            loop {
                ticker.tick().await;
                let Some(settings) = weak.upgrade() else {
                    break;
                };
                if settings.refresh(&db).await.is_err() {
                    tracing::warn!("runtime settings refresh failed; retaining installed revision");
                }
            }
        });
    }
}

pub(crate) fn decode(bytes: Option<&[u8]>) -> Result<Document, AppError> {
    let document: Document = bytes
        .map(serde_json::from_slice)
        .transpose()
        .map_err(|_| AppError::internal("runtime_settings_decode"))?
        .unwrap_or_default();
    if document.revision > MAX_SAFE_INTEGER
        || (document.revision == 0 && !document.settings.is_empty())
    {
        return Err(AppError::internal("runtime_settings_revision"));
    }
    validate(&document.settings).map_err(|_| AppError::internal("runtime_settings_invalid"))?;
    Ok(document)
}

fn validate(settings: &Overrides) -> Result<(), AppError> {
    for (key, value) in settings {
        let min = match key.as_str() {
            "group_routing_preparation_timeout_millis" => 0,
            "database_max_connections"
            | "database_aux_pool_max_connections"
            | "projection_batch_limit"
            | "conversation_projection_concurrency" => 1,
            _ => return Err(AppError::BadRequest("unknown runtime setting".into())),
        };
        if !(min..=u64::from(u32::MAX)).contains(value) {
            return Err(AppError::BadRequest(format!("invalid value for {key}")));
        }
    }
    Ok(())
}
