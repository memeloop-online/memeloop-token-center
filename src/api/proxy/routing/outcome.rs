use super::*;
use crate::{db::UpstreamFailureKind, metrics::UpstreamHealthReason};

/// Health failure and permission to replay are deliberately separate facts.
/// In particular, a dispatched 503 may cool an account but grants no replay.
#[derive(Debug, PartialEq, Eq)]
pub(in crate::api::proxy) enum FailoverDisposition {
    CandidateNotDispatched,
    ConnectionNotDelivered,
    RateLimitRejected,
    QuotaRejected,
    ModelRejected,
    Stop,
}

impl FailoverDisposition {
    pub(in crate::api::proxy) fn is_definite_rejection(&self) -> bool {
        matches!(
            self,
            Self::RateLimitRejected | Self::QuotaRejected | Self::ModelRejected
        )
    }

    pub(in crate::api::proxy) fn reason(&self) -> Option<UpstreamHealthReason> {
        match self {
            Self::CandidateNotDispatched | Self::ModelRejected => {
                Some(UpstreamHealthReason::Unavailable)
            }
            Self::ConnectionNotDelivered => Some(UpstreamHealthReason::Connection),
            Self::RateLimitRejected | Self::QuotaRejected => {
                Some(UpstreamHealthReason::RateLimited)
            }
            Self::Stop => None,
        }
    }

    pub(in crate::api::proxy) fn as_str(&self) -> &'static str {
        match self {
            Self::CandidateNotDispatched => "candidate_not_dispatched",
            Self::ConnectionNotDelivered => "connection_not_delivered",
            Self::RateLimitRejected => "rate_limit_rejected",
            Self::QuotaRejected => "quota_rejected",
            Self::ModelRejected => "model_rejected_before_execution",
            Self::Stop => "no_replay_evidence",
        }
    }
}

pub(in crate::api::proxy) fn failover_disposition(
    status: Option<StatusCode>,
    error: Option<&ProxySendError>,
    quota_failure: Option<UpstreamFailureKind>,
) -> FailoverDisposition {
    match (status, error) {
        (
            None,
            Some(ProxySendError::CandidateUnavailable | ProxySendError::CredentialUnavailable),
        ) => FailoverDisposition::CandidateNotDispatched,
        (None, Some(ProxySendError::RetryableConnection(_))) => {
            FailoverDisposition::ConnectionNotDelivered
        }
        (Some(StatusCode::TOO_MANY_REQUESTS | StatusCode::FORBIDDEN), None) => {
            quota_disposition(quota_failure)
        }
        _ => FailoverDisposition::Stop,
    }
}

pub(in crate::api::proxy) fn quota_disposition(
    quota_failure: Option<UpstreamFailureKind>,
) -> FailoverDisposition {
    match quota_failure {
        Some(UpstreamFailureKind::RateLimitedUntil {
            exhausted: true, ..
        }) => FailoverDisposition::QuotaRejected,
        Some(UpstreamFailureKind::RateLimited | UpstreamFailureKind::RateLimitedUntil { .. }) => {
            FailoverDisposition::RateLimitRejected
        }
        _ => FailoverDisposition::Stop,
    }
}

pub(in crate::api::proxy) fn classify_attempt_failure(
    result: &Result<ProxyRouteResponse, ProxySendError>,
    rate_limit: Option<UpstreamFailureKind>,
) -> Option<(UpstreamFailureKind, UpstreamHealthReason)> {
    match result {
        // A complete rejected response may mark the account unavailable, but
        // it remains non-replayable across accounts.
        Ok(result) if result.codex_transient_bad_request => Some((
            UpstreamFailureKind::Unavailable,
            UpstreamHealthReason::Unavailable,
        )),
        Ok(result) => classify_response_failure(result.response.status(), rate_limit),
        Err(ProxySendError::RetryableConnection(_)) => Some((
            UpstreamFailureKind::Connection,
            UpstreamHealthReason::Connection,
        )),
        // Ambiguous delivery forbids replaying this POST, but the transport
        // failure is still account-health evidence for independent requests.
        Err(ProxySendError::NonRetryableTransport(_)) => Some((
            UpstreamFailureKind::Connection,
            UpstreamHealthReason::Connection,
        )),
        Err(
            ProxySendError::AmbiguousResponse(_)
            | ProxySendError::CandidateUnavailable
            | ProxySendError::ContinuationContextLost
            | ProxySendError::CredentialUnavailable
            | ProxySendError::Credential,
        ) => None,
    }
}

pub(in crate::api::proxy) fn attempt_failure_stage(
    result: &Result<ProxyRouteResponse, ProxySendError>,
) -> &'static str {
    match result {
        Err(ProxySendError::RetryableConnection(stage)) => stage,
        Err(ProxySendError::NonRetryableTransport(kind)) => kind.failure_stage(),
        Err(ProxySendError::ContinuationContextLost) => "continuation_context_lost",
        Err(ProxySendError::AmbiguousResponse(_)) | Ok(_) => "upstream_response",
        Err(
            ProxySendError::CandidateUnavailable
            | ProxySendError::CredentialUnavailable
            | ProxySendError::Credential,
        ) => "request_preparation",
    }
}

pub(in crate::api::proxy) fn classify_response_failure(
    status: StatusCode,
    rate_limit: Option<UpstreamFailureKind>,
) -> Option<(UpstreamFailureKind, UpstreamHealthReason)> {
    match status {
        status if status.is_success() => {
            rate_limit.map(|kind| (kind, UpstreamHealthReason::RateLimited))
        }
        StatusCode::FORBIDDEN
            if matches!(
                rate_limit,
                Some(
                    UpstreamFailureKind::RateLimited | UpstreamFailureKind::RateLimitedUntil { .. }
                )
            ) =>
        {
            Some((rate_limit.unwrap(), UpstreamHealthReason::RateLimited))
        }
        StatusCode::TOO_MANY_REQUESTS => Some((
            rate_limit.unwrap_or(UpstreamFailureKind::RateLimited),
            UpstreamHealthReason::RateLimited,
        )),
        StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN => Some((
            UpstreamFailureKind::Authentication,
            UpstreamHealthReason::Unavailable,
        )),
        status if retryable_upstream_status(status) => Some((
            UpstreamFailureKind::Unavailable,
            UpstreamHealthReason::Unavailable,
        )),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stream_quota_evidence_is_distinct_from_http_success_and_authentication() {
        for (kind, expected) in [
            (None, FailoverDisposition::Stop),
            (
                Some(UpstreamFailureKind::Authentication),
                FailoverDisposition::Stop,
            ),
            (
                Some(UpstreamFailureKind::RateLimited),
                FailoverDisposition::RateLimitRejected,
            ),
            (
                Some(UpstreamFailureKind::RateLimitedUntil {
                    exhausted: true,
                    until: 0,
                }),
                FailoverDisposition::QuotaRejected,
            ),
        ] {
            assert_eq!(
                failover_disposition(Some(StatusCode::OK), None, kind),
                FailoverDisposition::Stop
            );
            assert_eq!(quota_disposition(kind), expected);
        }
    }

    #[test]
    fn authentication_is_hard_health_evidence_but_never_replay_permission() {
        for status in [StatusCode::UNAUTHORIZED, StatusCode::FORBIDDEN] {
            assert!(matches!(
                classify_response_failure(status, None),
                Some((UpstreamFailureKind::Authentication, _))
            ));
            assert_eq!(
                failover_disposition(Some(status), None, None),
                FailoverDisposition::Stop
            );
        }
        assert!(classify_response_failure(StatusCode::BAD_REQUEST, None).is_none());
        assert!(matches!(
            classify_response_failure(StatusCode::SERVICE_UNAVAILABLE, None),
            Some((UpstreamFailureKind::Unavailable, _))
        ));
    }

    #[test]
    fn continuation_context_loss_stops_failover_without_connection_health() {
        let result: Result<ProxyRouteResponse, ProxySendError> =
            Err(ProxySendError::ContinuationContextLost);
        assert_eq!(
            failover_disposition(None, result.as_ref().err(), None),
            FailoverDisposition::Stop
        );
        assert!(classify_attempt_failure(&result, None).is_none());
        assert_eq!(attempt_failure_stage(&result), "continuation_context_lost");
    }

    #[test]
    fn only_classified403_capacity_rejection_grants_failover() {
        let kind = UpstreamFailureKind::RateLimitedUntil {
            exhausted: true,
            until: 0,
        };
        let quota = Some(kind);
        assert_eq!(
            classify_response_failure(StatusCode::FORBIDDEN, quota),
            Some((kind, UpstreamHealthReason::RateLimited))
        );
        assert_eq!(
            failover_disposition(Some(StatusCode::FORBIDDEN), None, quota),
            FailoverDisposition::QuotaRejected
        );
        for status in [StatusCode::UNAUTHORIZED, StatusCode::SERVICE_UNAVAILABLE] {
            assert_eq!(
                failover_disposition(Some(status), None, quota),
                FailoverDisposition::Stop
            );
        }
        assert_eq!(
            failover_disposition(
                Some(StatusCode::FORBIDDEN),
                None,
                Some(UpstreamFailureKind::RateLimitedUntil {
                    exhausted: false,
                    until: i64::MAX
                }),
            ),
            FailoverDisposition::RateLimitRejected
        );
        assert_eq!(
            classify_response_failure(
                StatusCode::FORBIDDEN,
                Some(UpstreamFailureKind::RateLimited)
            ),
            Some((
                UpstreamFailureKind::RateLimited,
                UpstreamHealthReason::RateLimited
            ))
        );
    }

    #[test]
    fn only_explicit_non_delivery_or_rate_limit_rejection_permits_failover() {
        assert_eq!(
            failover_disposition(Some(StatusCode::TOO_MANY_REQUESTS), None, None),
            FailoverDisposition::Stop
        );
        assert_eq!(
            failover_disposition(
                Some(StatusCode::TOO_MANY_REQUESTS),
                None,
                Some(UpstreamFailureKind::RateLimited)
            ),
            FailoverDisposition::RateLimitRejected
        );
        assert_eq!(
            failover_disposition(
                None,
                Some(&ProxySendError::RetryableConnection("proxy_connect")),
                None
            ),
            FailoverDisposition::ConnectionNotDelivered
        );
        for status in [200, 400, 401, 403, 500, 502, 503, 504] {
            assert_eq!(
                failover_disposition(Some(StatusCode::from_u16(status).unwrap()), None, None),
                FailoverDisposition::Stop
            );
        }
        for error in [
            ProxySendError::NonRetryableTransport(TransportFailureKind::Other),
            ProxySendError::AmbiguousResponse("visible_output"),
            ProxySendError::Credential,
        ] {
            assert_eq!(
                failover_disposition(None, Some(&error), None),
                FailoverDisposition::Stop
            );
        }
        assert_eq!(
            failover_disposition(
                Some(StatusCode::SERVICE_UNAVAILABLE),
                Some(&ProxySendError::RetryableConnection("connect")),
                None
            ),
            FailoverDisposition::Stop
        );
    }

    #[test]
    fn ambiguous_transport_failure_cools_account_without_permitting_replay() {
        for (kind, stage) in [
            (
                TransportFailureKind::ConnectionReset,
                "response_connection_reset",
            ),
            (TransportFailureKind::Http2Reset, "response_http2_reset"),
            (TransportFailureKind::Http2GoAway, "response_http2_goaway"),
            (TransportFailureKind::Request, "request"),
            (TransportFailureKind::Timeout, "request_timeout"),
        ] {
            let expected_code = kind.error_code();
            let result = Err(ProxySendError::NonRetryableTransport(kind));
            assert_eq!(
                classify_attempt_failure(&result, None),
                Some((
                    UpstreamFailureKind::Connection,
                    UpstreamHealthReason::Connection
                ))
            );
            assert_eq!(
                failover_disposition(None, result.as_ref().err(), None),
                FailoverDisposition::Stop
            );
            assert_eq!(attempt_failure_stage(&result), stage);
            match result {
                Err(ProxySendError::NonRetryableTransport(actual)) => {
                    assert_eq!(actual.error_code(), expected_code);
                }
                _ => panic!("transport errors must remain non-retryable"),
            }
        }
    }
}
