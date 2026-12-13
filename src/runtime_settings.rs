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
    pub(crate) fn oidc_timing(
        &self,
        defaults: crate::config::OperatorOidcTiming,
    ) -> crate::config::OperatorOidcTiming {
        // Resolve a grant from one revision even if the refresh task publishes concurrently.
        let document = self.0.read().unwrap_or_else(|e| e.into_inner());
        let seconds =
            |key: &str, fallback: i64| document.settings.get(key).map_or(fallback, |v| *v as i64);
        crate::config::OperatorOidcTiming {
            session: seconds("operator_oidc_session_seconds", defaults.session),
            membership: seconds("operator_oidc_membership_seconds", defaults.membership),
            flow: seconds("operator_oidc_flow_seconds", defaults.flow),
        }
    }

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

// key, minimum, application default, dedicated projector default.
const POLICIES: &[(&str, u64, u64, Option<u64>)] = &[
    ("operator_oidc_session_seconds", 1, 93 * 24 * 60 * 60, None),
    ("operator_oidc_membership_seconds", 1, 900, None),
    ("operator_oidc_flow_seconds", 1, 300, None),
    ("group_routing_preparation_timeout_millis", 0, 250, None),
    ("database_max_connections", 1, 4, None),
    ("database_aux_pool_max_connections", 1, 2, None),
    ("projection_batch_limit", 1, 32, Some(4)),
    ("conversation_projection_concurrency", 1, 32, Some(2)),
];

impl RuntimeSettings {
    pub(crate) fn view(&self) -> serde_json::Value {
        self.view_with(|name| std::env::var(name).ok()?.trim().parse().ok())
    }

    fn view_with(&self, read: impl Fn(&str) -> Option<u64>) -> serde_json::Value {
        let document = self.0.read().unwrap_or_else(|e| e.into_inner()).clone();
        let mut effective = serde_json::Map::new();
        for &(key, min, default, projector) in POLICIES {
            let helm = read(&format!("MTC_{}", key.to_ascii_uppercase()));
            let selected = document.settings.get(key).copied();
            let source = if selected.is_some() {
                "operator"
            } else if helm.is_some() {
                "helm"
            } else {
                "application_default"
            };
            let mut item = serde_json::json!({"min":min,"max":u32::MAX,"value":selected.or(helm).unwrap_or(default),"source":source});
            if let Some(default) = projector {
                item["projector_value"] = selected.or(helm).unwrap_or(default).into();
            }
            effective.insert(key.into(), item);
        }
        serde_json::json!({"revision":document.revision,"settings":document.settings,"effective":effective})
    }
}

pub(crate) fn validate(settings: &Overrides) -> Result<(), AppError> {
    for (key, value) in settings {
        let Some(&(_, min, _, _)) = POLICIES.iter().find(|p| p.0 == key) else {
            return Err(AppError::BadRequest("unknown runtime setting".into()));
        };
        if !(min..=u64::from(u32::MAX)).contains(value) {
            return Err(AppError::BadRequest(format!("invalid value for {key}")));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn clear_reverts_to_deployment_then_role_defaults_and_old_refresh_cannot_roll_back() {
        let settings = RuntimeSettings::default();
        let key = "projection_batch_limit";
        let helm = |name: &str| (name == "MTC_PROJECTION_BATCH_LIMIT").then_some(71);
        let first = Document {
            revision: 1,
            settings: [(key.into(), 85)].into(),
        };
        settings.publish(first.clone());
        assert_eq!(settings.resolve(key, 71), 85);
        let view = settings.view_with(helm);
        assert_eq!(view["effective"][key]["source"], "operator");
        assert_eq!(view["effective"][key]["projector_value"], 85);
        settings.publish(Document {
            revision: 2,
            settings: Overrides::new(),
        });
        settings.publish(first);
        assert_eq!(settings.resolve(key, 71), 71);
        let view = settings.view_with(helm);
        assert_eq!(view["effective"][key]["source"], "helm");
        assert_eq!(view["effective"][key]["value"], 71);
        let view = settings.view_with(|_| None);
        assert_eq!(view["effective"][key]["value"], 32);
        assert_eq!(view["effective"][key]["projector_value"], 4);
        assert_eq!(view["effective"][key]["source"], "application_default");
    }
}
