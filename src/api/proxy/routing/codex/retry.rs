use crate::metrics::{CodexBadRequestClassification, CodexBadRequestRetry, Metrics};

use super::super::super::codex_transport;
use crate::plugin::provider_forward::retry::RetryPolicy;

pub(in crate::api::proxy::routing) fn policy_for<'a>(
    state: &'a super::AppState,
    route: &super::ResolvedUpstream,
) -> RetryPolicy<'a> {
    match state
        .providers
        .bound_forward_plan(&route.driver, &route.config)
    {
        Ok(None) => RetryPolicy::Legacy,
        Ok(Some(plan)) => RetryPolicy::Signed(plan.retry_refusal.as_ref()),
        Err(_) => RetryPolicy::Signed(None),
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(in crate::api::proxy) enum CodexRetryTerminal {
    Succeeded,
    Failed,
    Cancelled,
}

/// Count one terminal outcome from retry preparation through final delivery.
/// A response header alone does not establish successful completion.
#[must_use]
pub(in crate::api::proxy) struct CodexRetryTerminalGuard {
    metrics: Option<Metrics>,
}

impl CodexRetryTerminalGuard {
    pub(in crate::api::proxy::routing) fn start(metrics: &Metrics) -> Self {
        metrics.observe_codex_bad_request_retry(CodexBadRequestRetry::Started);
        Self {
            metrics: Some(metrics.clone()),
        }
    }

    pub(in crate::api::proxy) const fn inactive() -> Self {
        Self { metrics: None }
    }

    pub(in crate::api::proxy) fn complete(&mut self, terminal: CodexRetryTerminal) {
        if let Some(metrics) = self.metrics.take() {
            metrics.observe_codex_bad_request_retry(match terminal {
                CodexRetryTerminal::Succeeded => CodexBadRequestRetry::Succeeded,
                CodexRetryTerminal::Failed => CodexBadRequestRetry::Failed,
                CodexRetryTerminal::Cancelled => CodexBadRequestRetry::Cancelled,
            });
        }
    }
}

impl Drop for CodexRetryTerminalGuard {
    fn drop(&mut self) {
        self.complete(CodexRetryTerminal::Failed);
    }
}

/// One-way adapter from a transport-domain assessment to metric labels. It is
/// deliberately outside `codex_transport`: routing may observe a decision,
/// but telemetry cannot influence the decision's replay semantics.
pub(super) fn observe_bad_request_disposition(
    metrics: &Metrics,
    disposition: codex_transport::BadRequestDisposition,
) {
    let classification = match disposition {
        codex_transport::BadRequestDisposition::DefiniteTransient => {
            CodexBadRequestClassification::DefiniteTransient
        }
        codex_transport::BadRequestDisposition::DefiniteOrdinary
        | codex_transport::BadRequestDisposition::DefiniteRejection(_) => {
            CodexBadRequestClassification::DefiniteOrdinary
        }
        codex_transport::BadRequestDisposition::Unclassifiable(reason) => match reason {
            codex_transport::BadRequestUnclassifiableReason::ContentType => {
                CodexBadRequestClassification::UnclassifiableContentType
            }
            codex_transport::BadRequestUnclassifiableReason::TooLarge => {
                CodexBadRequestClassification::UnclassifiableTooLarge
            }
            codex_transport::BadRequestUnclassifiableReason::TimedOut => {
                CodexBadRequestClassification::UnclassifiableTimedOut
            }
            codex_transport::BadRequestUnclassifiableReason::ReadFailed => {
                CodexBadRequestClassification::UnclassifiableReadFailed
            }
            codex_transport::BadRequestUnclassifiableReason::InvalidJson => {
                CodexBadRequestClassification::UnclassifiableInvalidJson
            }
        },
    };
    metrics.observe_codex_bad_request_classification(classification);
}

#[cfg(test)]
mod tests {
    use super::super::super::super::lifecycle::run_bounded_proxy_lifecycle;
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn lifecycle_deadline_drops_a_retried_guard_as_failed_once() {
        let metrics = Metrics::default();
        let guard = CodexRetryTerminalGuard::start(&metrics);
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(1);
        let task = tokio::spawn(async move {
            run_bounded_proxy_lifecycle(deadline, async move {
                let _guard = guard;
                std::future::pending::<()>().await;
            })
            .await
        });
        tokio::task::yield_now().await;
        tokio::time::advance(std::time::Duration::from_secs(1)).await;
        assert!(task.await.unwrap().is_err());
        let rendered = metrics.render(&crate::metrics::RuntimeMetrics::default());
        assert!(rendered.contains(
            "memeloop_token_center_codex_bad_request_retries_total{outcome=\"failed\"} 1"
        ));
        assert!(!rendered.contains(
            "memeloop_token_center_codex_bad_request_retries_total{outcome=\"succeeded\"} 1"
        ));
    }
}
