use crate::{
    config::OperatorOidcTiming, db::Database, error::AppError, http_settings::MAX_SAFE_INTEGER,
};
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
    let mut document: Document = bytes
        .map(serde_json::from_slice)
        .transpose()
        .map_err(|_| AppError::internal("runtime_settings_decode"))?
        .unwrap_or_default();
    if document.revision > MAX_SAFE_INTEGER
        || (document.revision == 0 && !document.settings.is_empty())
    {
        return Err(AppError::internal("runtime_settings_revision"));
    }
    // Ignore the retired override on upgrade, but reject it on new writes.
    document
        .settings
        .remove("group_routing_preparation_timeout_millis");
    validate(&document.settings).map_err(|_| AppError::internal("runtime_settings_invalid"))?;
    Ok(document)
}

// key, minimum, application default, dedicated projector default.
const POLICIES: &[(&str, u64, u64, Option<u64>)] = &[
    (
        RuntimeSettings::RAW_BODY_BACKUP_ENABLED,
        0,
        RuntimeSettings::DEFAULT_RAW_BODY_BACKUP_ENABLED as u64,
        None,
    ),
    (
        "operator_oidc_session_seconds",
        1,
        OperatorOidcTiming::SESSION_SECONDS as u64,
        None,
    ),
    (
        "operator_oidc_membership_seconds",
        1,
        OperatorOidcTiming::MEMBERSHIP_SECONDS as u64,
        None,
    ),
    (
        "operator_oidc_flow_seconds",
        1,
        OperatorOidcTiming::FLOW_SECONDS as u64,
        None,
    ),
    (
        RuntimeSettings::OAUTH_REFRESH_AT_PERCENT,
        *crate::config::OAUTH_REFRESH_PERCENT_RANGE.start() as u64,
        crate::config::default_oauth_refresh_at_percent() as u64,
        None,
    ),
    ("database_max_connections", 1, 4, None),
    ("database_aux_pool_max_connections", 1, 2, None),
    ("projection_batch_limit", 1, 32, Some(4)),
    ("conversation_projection_concurrency", 1, 32, Some(2)),
];

impl RuntimeSettings {
    pub(crate) const OAUTH_REFRESH_AT_PERCENT: &'static str = "oauth_refresh_at_percent";
    pub const RAW_BODY_BACKUP_ENABLED: &'static str = "raw_body_backup_enabled";
    pub const DEFAULT_RAW_BODY_BACKUP_ENABLED: bool = true;

    fn maximum(key: &str) -> u64 {
        if key == Self::RAW_BODY_BACKUP_ENABLED {
            1
        } else if key == Self::OAUTH_REFRESH_AT_PERCENT {
            u64::from(*crate::config::OAUTH_REFRESH_PERCENT_RANGE.end())
        } else {
            u64::from(u32::MAX)
        }
    }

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
            let inherited = helm.unwrap_or(default);
            let mut item = serde_json::json!({
                "min": min, "max": Self::maximum(key), "value": selected.unwrap_or(inherited),
                "inherited_value": inherited, "source": source
            });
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
        if !(min..=RuntimeSettings::maximum(key)).contains(value) {
            return Err(AppError::BadRequest(format!("invalid value for {key}")));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retired_routing_timeout_does_not_invalidate_stored_settings() {
        let stored = br#"{"revision":7,"settings":{"group_routing_preparation_timeout_millis":0,"projection_batch_limit":71}}"#;
        let document = decode(Some(stored)).unwrap();
        assert_eq!(document.revision, 7);
        assert_eq!(
            document.settings,
            Overrides::from([("projection_batch_limit".into(), 71)])
        );
    }

    #[test]
    fn oauth_refresh_percent_matches_configuration_bounds() {
        let key = RuntimeSettings::OAUTH_REFRESH_AT_PERCENT;
        let view = RuntimeSettings::default().view_with(|_| None);
        let policy = &view["effective"][key];
        assert_eq!(policy["value"], 50);
        assert_eq!(policy["min"], 1);
        assert_eq!(policy["max"], 100);
        for (value, valid) in [(0, false), (1, true), (100, true), (101, false)] {
            assert_eq!(validate(&[(key.into(), value)].into()).is_ok(), valid);
        }
    }

    #[test]
    fn oidc_inheritance_preview_matches_login_configuration() {
        let settings = RuntimeSettings::default();
        let defaults = OperatorOidcTiming::load(|_, default| Ok(default)).unwrap();
        let view = settings.view_with(|_| None);
        for (key, seconds) in [
            ("operator_oidc_session_seconds", defaults.session),
            ("operator_oidc_membership_seconds", defaults.membership),
            ("operator_oidc_flow_seconds", defaults.flow),
        ] {
            let item = &view["effective"][key];
            assert_eq!(item["source"], "application_default");
            assert_eq!(item["value"], seconds);
            assert_eq!(item["inherited_value"], seconds);
        }
    }

    #[test]
    fn raw_backup_switch_preserves_zero_and_previews_clear_to_helm_or_default() {
        let key = RuntimeSettings::RAW_BODY_BACKUP_ENABLED;
        let settings = RuntimeSettings::default();
        let helm = |name: &str| (name == "MTC_RAW_BODY_BACKUP_ENABLED").then_some(0);
        let view = settings.view_with(|_| None);
        assert_eq!(view["effective"][key]["value"], 1);
        assert_eq!(view["effective"][key]["source"], "application_default");
        settings.publish(Document {
            revision: 1,
            settings: [(key.into(), 1)].into(),
        });
        let view = settings.view_with(helm);
        assert_eq!(view["effective"][key]["max"], 1);
        assert_eq!(view["effective"][key]["source"], "operator");
        assert_eq!(view["effective"][key]["value"], 1);
        assert_eq!(view["effective"][key]["inherited_value"], 0);
        settings.publish(Document {
            revision: 2,
            settings: Overrides::new(),
        });
        let view = settings.view_with(helm);
        assert_eq!(view["effective"][key]["source"], "helm");
        assert_eq!(view["effective"][key]["value"], 0);
    }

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
