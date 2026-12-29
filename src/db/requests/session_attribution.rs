//! One interpretation of persisted ingress hints for every request read surface.
use crate::{conversation::ConversationHints, model::CapturedRequestSessionIdentity};

pub(super) fn captured_identity(
    hints: &ConversationHints,
) -> Option<CapturedRequestSessionIdentity> {
    let source = hints.labels.get("mtc_session_identity_source");
    let thread_source = source
        .is_some_and(|source| crate::conversation::THREAD_ID_SOURCES.contains(&source.as_str()));
    let declared_source = source.is_some_and(|source| {
        matches!(
            source.as_str(),
            "header:x-mtc-conversation-id"
                | "compatibility_session_header"
                | "compatibility_session_body"
        )
    });
    let thread_id = thread_source.then(|| hints.session_id.clone()).flatten();
    let declared_id = declared_source.then(|| hints.session_id.clone()).flatten();
    let client_session_id = hints.labels.get("mtc_client_session_id").cloned();
    let parent_thread_id = hints.labels.get("mtc_parent_thread_id").cloned();
    // A legacy undifferentiated session hint is not evidence of a thread.
    if source.is_none() && client_session_id.is_none() && parent_thread_id.is_none() {
        return None;
    }
    Some(CapturedRequestSessionIdentity {
        thread_id,
        declared_id,
        client_session_id,
        parent_thread_id,
        source: source.cloned(),
    })
}

/// Projection jobs are transient. Once their ingress hints have expired,
/// the observation still preserves the original source and explicit ID.
/// Recover only an evidenced thread, not arbitrary labels or legacy hints.
pub(super) fn observed_thread(
    explicit_id: Option<String>,
    labels_json: Option<&str>,
) -> Option<CapturedRequestSessionIdentity> {
    #[derive(serde::Deserialize)]
    struct ObservedSource {
        mtc_session_identity_source: String,
    }
    let id = explicit_id?;
    let source: ObservedSource = serde_json::from_str(labels_json?).ok()?;
    CapturedRequestSessionIdentity::from_observation(id, source.mtc_session_identity_source)
}

impl CapturedRequestSessionIdentity {
    /// A live observation and its immutable history projection expose the
    /// same two fields. Never forward the rest of the execution labels.
    pub(crate) fn from_observation(id: String, source: String) -> Option<Self> {
        if id.is_empty() || !crate::conversation::THREAD_ID_SOURCES.contains(&source.as_str()) {
            return None;
        }
        Some(Self {
            thread_id: Some(id),
            source: Some(source),
            declared_id: None,
            client_session_id: None,
            parent_thread_id: None,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn archived_observation_needs_a_thread_source_and_exposes_no_unrelated_labels() {
        let identity = |labels| observed_thread(Some("thread-A".into()), Some(labels));
        let persisted = identity(
            r#"{"mtc_session_identity_source":"header:thread-id","mtc_client_session_id":"private","mtc_parent_thread_id":"other"}"#,
        )
        .unwrap();
        assert_eq!(persisted.thread_id.as_deref(), Some("thread-A"));
        assert!(persisted.client_session_id.is_none() && persisted.parent_thread_id.is_none());
        for labels in [
            "{}",
            "{",
            r#"{"mtc_session_identity_source":"compatibility_session_header"}"#,
            r#"{"mtc_session_identity_source":"body:prompt_cache_key"}"#,
        ] {
            assert!(identity(labels).is_none());
        }
    }

    #[test]
    fn captured_identity_preserves_provenance_without_confirming_shared_sessions() {
        let mut hints = ConversationHints {
            session_id: Some("thread-a".into()),
            ..Default::default()
        };
        assert!(captured_identity(&hints).is_none());
        hints.labels.insert(
            "mtc_session_identity_source".into(),
            "header:thread-id".into(),
        );
        hints
            .labels
            .insert("mtc_client_session_id".into(), "shared".into());
        let first = captured_identity(&hints).unwrap();
        assert_eq!(first.thread_id.as_deref(), Some("thread-a"));
        assert_eq!(first.client_session_id.as_deref(), Some("shared"));
        assert!(first.declared_id.is_none());
        hints.session_id = Some("thread-b".into());
        let second = captured_identity(&hints).unwrap();
        assert_ne!(first.thread_id, second.thread_id);
        assert_eq!(first.client_session_id, second.client_session_id);
        hints.labels.insert(
            "mtc_session_identity_source".into(),
            "body:prompt_cache_key".into(),
        );
        let cache = captured_identity(&hints).unwrap();
        assert!(cache.thread_id.is_none() && cache.declared_id.is_none());
        hints.labels.insert(
            "mtc_session_identity_source".into(),
            "compatibility_session_header".into(),
        );
        let declared = captured_identity(&hints).unwrap();
        assert!(declared.thread_id.is_none());
        assert_eq!(declared.declared_id.as_deref(), Some("thread-b"));
    }

    #[test]
    fn optional_legacy_hints_never_block_the_primary_request_surface() {
        for json in [
            None,
            Some("{}"),
            Some("{broken"),
            Some("null"),
            Some(r#"{"session_id":"legacy"}"#),
        ] {
            assert!(captured_from_json(json).is_none());
        }
        let minimal = r#"{"session_id":"thread","labels":{"mtc_session_identity_source":"header:thread-id"}}"#;
        assert_eq!(
            captured_from_json(Some(minimal))
                .unwrap()
                .thread_id
                .as_deref(),
            Some("thread")
        );
    }

    #[test]
    fn legacy_session_context_round_trip_preserves_frozen_payload_shape() {
        let old = serde_json::json!({"session_id":null,"association":"unlinked","session_name":null,"task_kind":null,"agent_id":null,"semantics_source":null});
        let context: crate::model::RequestSessionContext =
            serde_json::from_value(old.clone()).unwrap();
        assert!(context.captured.is_none());
        assert_eq!(serde_json::to_value(context).unwrap(), old);
    }
}

/// Correlated to an already-authorized native request row. The locator pins
/// the partition identity; request id alone never authorizes ingress metadata.
pub(super) const HINTS_SQL: &str = "(SELECT captured.hints_json FROM conversation_projection_outbox captured JOIN request_record_locators captured_locator ON captured_locator.id = captured.request_id AND captured_locator.tenant_id = captured.tenant_id AND captured_locator.key_id = captured.key_id WHERE captured.request_id = r.id AND captured.tenant_id = r.tenant_id AND captured.key_id = r.key_id AND captured_locator.created_at = r.created_at)";

#[derive(serde::Deserialize)]
struct PersistedIdentityHints {
    session_id: Option<String>,
    #[serde(default)]
    labels: std::collections::BTreeMap<String, String>,
}

pub(super) fn captured_from_json(json: Option<&str>) -> Option<CapturedRequestSessionIdentity> {
    let json = json?;
    let hints = match serde_json::from_str::<PersistedIdentityHints>(json) {
        Ok(hints) => hints,
        Err(_) => {
            // Optional attribution must not fail the primary request surface.
            // Fixed-size state and exponentially sampled safe counts expose
            // invalid legacy metadata without logging client declarations.
            static INVALID_HINTS: std::sync::atomic::AtomicU64 =
                std::sync::atomic::AtomicU64::new(0);
            let count = INVALID_HINTS
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
                .wrapping_add(1);
            if count.is_power_of_two() {
                tracing::warn!(
                    phase = "request_session_attribution",
                    reason = "invalid_persisted_hints",
                    occurrences = count,
                    "optional captured session attribution unavailable"
                );
            }
            return None;
        }
    };
    captured_identity(&ConversationHints {
        session_id: hints.session_id,
        labels: hints.labels,
        ..ConversationHints::default()
    })
}
