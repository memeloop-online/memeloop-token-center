use super::{
    ConversationState, Database, FinishProxyRequestResult, Journal,
    ProxyRequestUpstreamAttribution, Snapshot, TokenUsage, Uuid,
};
use crate::{db::FinishMeteredSynchronousRequest, error::AppError, model::MeteredUsageReservation};
use serde::{Deserialize, Serialize};

const STAGE: &str = "audio_http_rejection";

// The HTTP library also accepts informational and nonstandard 6xx–9xx
// statuses. Neither is a terminal rejection in the settlement contract.
pub(crate) fn is_audio_rejection_status(status: i64) -> bool {
    (300..=599).contains(&status)
}

// A v1 token receipt cannot authorize a metered settlement. Keep the original
// reservation and the exact admitted seconds, without retaining either body.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct AudioRejection {
    billing_unit: String,
    unit_ceiling: i64,
    micros_per_unit: i64,
    billed_units: i64,
}

impl Journal {
    pub(crate) fn submit_audio_rejection(
        &self,
        input: FinishMeteredSynchronousRequest<'_>,
    ) -> Uuid {
        let mut snapshot = Snapshot::capture(
            input.as_proxy(),
            ProxyRequestUpstreamAttribution::KeepSelected,
            None,
            false,
            STAGE,
        );
        snapshot.version = 2;
        snapshot.audio_rejection = Some(AudioRejection {
            billing_unit: input.reservation.billing_unit.clone(),
            unit_ceiling: input.unit_ceiling,
            micros_per_unit: input.reservation.micros_per_unit,
            billed_units: input.billed_units,
        });
        self.submit_with_preparation(snapshot, (), None, async { None })
    }
}

impl Snapshot {
    pub(super) fn valid_financial_contract(&self) -> bool {
        let Some(audio) = &self.audio_rejection else {
            return self.version == 1;
        };
        self.version == 2
            && audio.billing_unit == "second"
            && audio.unit_ceiling > 0
            && audio.micros_per_unit >= 0
            && audio.billed_units == 0
            && self.reservation.reserved_tokens == 0
            && self.input_token_ceiling == 0
            && self.output_token_ceiling == 0
            && self.usage.usage() == TokenUsage::default()
            && self.usage_basis.is_none()
            && self.terminal_cause.is_none()
            && self.requested_service_tier.is_none()
            && self.first_output_ms.is_none()
            && self.duration_ms >= 0
            && self.generation_duration_ms.is_some_and(|ms| ms >= 0)
            && is_audio_rejection_status(self.status_code)
            && self.error_code.as_deref() == Some(format!("http_{}", self.status_code).as_str())
            && self.operational_fields_match()
            && self
                .operational_terminal
                .as_ref()
                .and_then(|t| t.stage.as_deref())
                == Some(STAGE)
            && (self.response_object == crate::BODY_BACKUP_DISABLED
                || self.response_object == format!("gap://{}/response", self.request_id))
            && self.attribution == ProxyRequestUpstreamAttribution::KeepSelected
            && self.claim.is_none()
            && self.financial_ack.is_none()
            && !self.transport_not_delivered
            && !self.queued_billable
            && self.supplier_summary.is_none()
            && self.conversation.is_none()
            && !self.separate_conversation
            && self.conversation_state != ConversationState::Pending
            && self.response_id.is_none()
            && self.routing_session_id.is_none()
            && self.routing_terminal_observed_at.is_none()
    }
}

impl AudioRejection {
    pub(super) async fn reconcile(
        &self,
        database: &Database,
        snapshot: &Snapshot,
    ) -> Result<FinishProxyRequestResult, AppError> {
        let reservation = MeteredUsageReservation {
            reservation: snapshot.reservation.clone(),
            unit_ceiling: self.unit_ceiling,
            billing_unit: self.billing_unit.clone(),
            micros_per_unit: self.micros_per_unit,
        };
        let input = FinishMeteredSynchronousRequest {
            request_id: snapshot.request_id,
            tenant_id: snapshot.tenant_id,
            reservation: &reservation,
            unit_ceiling: self.unit_ceiling,
            billed_units: self.billed_units,
            generation_duration_ms: snapshot.generation_duration_ms,
            status_code: snapshot.status_code,
            duration_ms: snapshot.duration_ms,
            error_code: snapshot.error_code.as_deref(),
            response_object: &snapshot.response_object,
        };
        let confirmed = FinishProxyRequestResult::Finished {
            cost_micros: 0,
            usage_invalid: false,
        };
        if database.audio_rejection_committed(input).await? {
            return Ok(confirmed);
        }
        // A competing writer may win after the read. Only the original owner
        // CAS can finish; an AlreadyFinished result alone is never an ACK.
        let result = database.finish_metered_synchronous_request(input).await?;
        if result == confirmed || database.audio_rejection_committed(input).await? {
            return Ok(confirmed);
        }
        Err(AppError::Conflict("unconfirmed audio rejection".into()))
    }
}
