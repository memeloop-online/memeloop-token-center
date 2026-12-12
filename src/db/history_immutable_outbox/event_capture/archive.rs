use super::*;
use crate::response_archive_spool::BufferedArchivePurpose;

#[derive(Clone, Copy, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum ArchiveEventTransition {
    Gap,
    Bound,
}

impl ArchiveEventTransition {
    fn event_kind(self) -> &'static str {
        match self {
            Self::Gap => "archive_gap",
            Self::Bound => "archive_bound",
        }
    }
}

pub(crate) struct ArchiveEventAcceptance<'a> {
    pub purpose: BufferedArchivePurpose,
    pub previous_state: &'a str,
    pub transition: ArchiveEventTransition,
    pub predecessors: (bool, bool),
}

impl PreparedEventCapture {
    pub(crate) fn request_identity(&self) -> (&str, &str, &str) {
        (
            &self.draft.tenant_id,
            &self.draft.key_id,
            &self.draft.request_id,
        )
    }
}

/// A row-local FIFO of committed archive changes. Terminal predecessors
/// reference existing receipts; those payloads remain on their owners.
#[derive(serde::Serialize, serde::Deserialize)]
pub(crate) struct FrozenArchiveEvents {
    version: u8,
    entries: std::collections::VecDeque<FrozenArchiveEvent>,
}

#[derive(serde::Serialize, serde::Deserialize)]
struct FrozenArchiveEvent {
    side: String,
    previous_state: String,
    transition: ArchiveEventTransition,
    follows_operational: bool,
    follows_settled: bool,
    captures: bool,
    started: Option<PreparedEventCapture>,
    event: PreparedEventCapture,
}

impl FrozenArchiveEvents {
    pub(crate) fn read(json: &str) -> Result<Self, AppError> {
        let queue: Self = serde_json::from_str(json)
            .map_err(|_| AppError::storage("history_archive_event_envelope"))?;
        if queue.version != 1 || queue.entries.is_empty() {
            return Err(AppError::storage("history_archive_event_envelope"));
        }
        Ok(queue)
    }

    pub(crate) async fn append(
        tx: &mut Transaction<'_, Any>,
        previous: Option<&str>,
        identity: (&str, &str, &str),
        acceptance: ArchiveEventAcceptance<'_>,
        started: Option<PreparedEventCapture>,
        event: PreparedEventCapture,
    ) -> Result<String, AppError> {
        let captures = locked_capture_mode(tx).await? != "off";
        let mut queue = previous
            .map(Self::read)
            .transpose()?
            .unwrap_or_else(|| Self {
                version: 1,
                entries: Default::default(),
            });
        let next = FrozenArchiveEvent {
            side: acceptance.purpose.as_str().to_owned(),
            previous_state: acceptance.previous_state.to_owned(),
            transition: acceptance.transition,
            follows_operational: acceptance.predecessors.0,
            follows_settled: acceptance.predecessors.1,
            captures,
            started,
            event,
        };
        next.validate(identity, captures)?;
        queue.entries.push_back(next);
        serde_json::to_string(&queue)
            .map_err(|_| AppError::storage("history_archive_event_envelope"))
    }

    pub(crate) fn waits_for(&self, authority: TerminalEventAuthority) -> Result<bool, AppError> {
        let first = self
            .entries
            .front()
            .ok_or_else(|| AppError::storage("history_archive_event_envelope"))?;
        Ok(match authority {
            TerminalEventAuthority::Operational => first.follows_operational,
            TerminalEventAuthority::Settled => first.follows_settled,
        })
    }

    pub(crate) async fn publish_first(
        mut self,
        tx: &mut Transaction<'_, Any>,
        identity: (&str, &str, &str),
    ) -> Result<Option<String>, AppError> {
        let event = self
            .entries
            .pop_front()
            .ok_or_else(|| AppError::storage("history_archive_event_envelope"))?;
        let captures = locked_capture_mode(tx).await? != "off";
        event.validate(identity, captures)?;
        let event_at = event.event.draft.event_at;
        let started_at = event
            .started
            .as_ref()
            .map_or(event_at, |started| started.draft.event_at);
        PreparedEventCapture::publish_pair_inner(
            tx,
            event.started,
            Some(event.event),
            started_at,
            event_at,
            true,
        )
        .await?;
        if self.entries.is_empty() {
            Ok(None)
        } else {
            serde_json::to_string(&self)
                .map(Some)
                .map_err(|_| AppError::storage("history_archive_event_envelope"))
        }
    }
}

impl FrozenArchiveEvent {
    fn validate(&self, identity: (&str, &str, &str), captures: bool) -> Result<(), AppError> {
        let identity_matches = |item: &PreparedEventCapture| {
            let draft = &item.draft;
            (
                draft.tenant_id.as_str(),
                draft.key_id.as_str(),
                draft.request_id.as_str(),
            ) == identity
                && item.capture.is_some() == captures
        };
        // The gateway source CAS can INSERT a missing request-side spool
        // during receipt replay. Response bind/gap only updates known owners.
        let state_ok = (self.side == "request" && self.previous_state == "absent")
            || match self.transition {
                ArchiveEventTransition::Gap => matches!(
                    self.previous_state.as_str(),
                    "capturing" | "pending" | "uploading"
                ),
                ArchiveEventTransition::Bound => matches!(
                    self.previous_state.as_str(),
                    "capturing" | "uploading" | "gap"
                ),
            };
        if self.captures != captures
            || !matches!(self.side.as_str(), "request" | "response")
            || !state_ok
            || !identity_matches(&self.event)
            || self.event.draft.event_kind != self.transition.event_kind()
            || self.started.as_ref().is_some_and(|started| {
                !identity_matches(started)
                    || started.draft.event_kind != "started"
                    || started.draft.cost_micros != 0
                    || started.draft.input_tokens != 0
                    || started.draft.output_tokens != 0
                    || started.draft.status_code.is_some()
                    || started.draft.duration_ms.is_some()
                    || started.draft.error_code.is_some()
            })
        {
            return Err(AppError::storage("history_archive_event_envelope"));
        }
        Ok(())
    }
}
