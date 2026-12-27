use super::codex::quota::QuotaRejection;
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
    rejection: Option<QuotaRejection>,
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
            quota_disposition(rejection)
        }
        _ => FailoverDisposition::Stop,
    }
}

pub(in crate::api::proxy) fn quota_disposition(
    rejection: Option<QuotaRejection>,
) -> FailoverDisposition {
    match rejection {
        Some(proof) if proof.is_exhausted() => FailoverDisposition::QuotaRejected,
        Some(_) => FailoverDisposition::RateLimitRejected,
        None => FailoverDisposition::Stop,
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
        // A bounded 403 preview may end before the supplier's quota code
        // arrives. Only an explicit classification can affect account health.
        StatusCode::FORBIDDEN => match rate_limit {
            Some(
                kind @ (UpstreamFailureKind::RateLimited
                | UpstreamFailureKind::RateLimitedUntil { .. }),
            ) => Some((kind, UpstreamHealthReason::RateLimited)),
            Some(UpstreamFailureKind::Authentication) => Some((
                UpstreamFailureKind::Authentication,
                UpstreamHealthReason::Unavailable,
            )),
            _ => None,
        },
        StatusCode::TOO_MANY_REQUESTS => Some((
            rate_limit.unwrap_or(UpstreamFailureKind::RateLimited),
            UpstreamHealthReason::RateLimited,
        )),
        StatusCode::UNAUTHORIZED => Some((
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

    async fn inspect_http(
        status: StatusCode,
        body: &'static [u8],
    ) -> codex::quota::SupplierRejection {
        let mut headers = HeaderMap::new();
        headers.insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        );
        codex::quota::classify_supplier_quota(UpstreamResponse::Prefetched {
            status,
            headers,
            version: ::http::Version::HTTP_2,
            content_length: Some(body.len() as u64),
            stream: Box::pin(futures_util::stream::iter([Ok(Bytes::from_static(body))])),
        })
        .await
        .quota
    }

    #[tokio::test]
    async fn stream_quota_requires_preexecution_proof_and_is_not_an_http_rejection() {
        for (body, expected) in [
            (
                r#"{"error":{"code":"rate_limit_exceeded"}}"#,
                FailoverDisposition::RateLimitRejected,
            ),
            (
                r#"{"error":{"code":"insufficient_quota"}}"#,
                FailoverDisposition::QuotaRejected,
            ),
            (
                r#"{"error":{"code":"insufficient_quota"},"accepted":true}"#,
                FailoverDisposition::Stop,
            ),
        ] {
            let mut headers = HeaderMap::new();
            headers.insert(
                header::CONTENT_TYPE,
                HeaderValue::from_static("text/event-stream"),
            );
            let response = UpstreamResponse::for_test(
                headers,
                ::http::Version::HTTP_2,
                vec![Ok(Bytes::from(format!("data: {body}\n\n")))],
            );
            let (_, quota) = codex::quota::classify_stream_quota(
                response,
                crate::provider::SseFramingLimits::default(),
                &crate::gateway_body::memory::ProxyMemoryBudget::new(4 * 1024 * 1024),
            )
            .await;
            let quota = quota.expect("retain stream quota health");
            assert_eq!(
                failover_disposition(Some(StatusCode::OK), None, quota.failover_proof()),
                FailoverDisposition::Stop
            );
            assert_eq!(quota_disposition(quota.failover_proof()), expected);
        }
    }

    #[test]
    fn authentication_is_hard_health_evidence_but_never_replay_permission() {
        assert!(classify_response_failure(StatusCode::FORBIDDEN, None).is_none());
        for (status, kind) in [
            (StatusCode::UNAUTHORIZED, None),
            (
                StatusCode::FORBIDDEN,
                Some(UpstreamFailureKind::Authentication),
            ),
        ] {
            assert!(matches!(
                classify_response_failure(status, kind),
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

    #[tokio::test]
    async fn exhausted_health_is_independent_of_403_and_429_replay_permission() {
        let kind = UpstreamFailureKind::RateLimitedUntil {
            exhausted: true,
            until: 0,
        };
        for status in [StatusCode::FORBIDDEN, StatusCode::TOO_MANY_REQUESTS] {
            let rejected =
                inspect_http(status, br#"{"error":{"code":"insufficient_quota"}}"#).await;
            let executed = inspect_http(
                status,
                br#"{"error":{"code":"insufficient_quota"},"usage":{"total_tokens":1}}"#,
            )
            .await;
            for quota in [&rejected, &executed] {
                assert_eq!(
                    classify_response_failure(status, quota.kind),
                    Some((kind, UpstreamHealthReason::RateLimited))
                );
                assert!(!quota.can_retry_same_account());
            }
            assert_eq!(
                failover_disposition(Some(status), None, rejected.failover_proof()),
                FailoverDisposition::QuotaRejected
            );
            assert_eq!(
                failover_disposition(Some(status), None, executed.failover_proof()),
                FailoverDisposition::Stop
            );
            for other in [StatusCode::UNAUTHORIZED, StatusCode::SERVICE_UNAVAILABLE] {
                assert_eq!(
                    failover_disposition(Some(other), None, rejected.failover_proof()),
                    FailoverDisposition::Stop
                );
            }
        }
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

    #[tokio::test]
    async fn only_explicit_non_delivery_or_rate_limit_rejection_permits_failover() {
        assert_eq!(
            failover_disposition(Some(StatusCode::TOO_MANY_REQUESTS), None, None),
            FailoverDisposition::Stop
        );
        let limited = inspect_http(
            StatusCode::TOO_MANY_REQUESTS,
            br#"{"error":{"code":"rate_limit_exceeded"}}"#,
        )
        .await;
        assert_eq!(
            failover_disposition(
                Some(StatusCode::TOO_MANY_REQUESTS),
                None,
                limited.failover_proof()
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
