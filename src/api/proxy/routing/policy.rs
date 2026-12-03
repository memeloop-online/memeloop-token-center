//! Request-local transport attempt policy.
use super::*;

#[cfg(test)]
pub(in crate::api::proxy) fn test_preexecution_wait(
    account: Uuid,
) -> std::sync::Arc<tokio::sync::Notify> {
    static WAITS: std::sync::LazyLock<
        std::sync::Mutex<std::collections::HashMap<Uuid, std::sync::Weak<tokio::sync::Notify>>>,
    > = std::sync::LazyLock::new(Default::default);
    let mut waits = WAITS.lock().unwrap();
    waits.retain(|_, signal| signal.strong_count() > 0);
    if let Some(signal) = waits.get(&account).and_then(std::sync::Weak::upgrade) {
        return signal;
    }
    let signal = std::sync::Arc::new(tokio::sync::Notify::new());
    waits.insert(account, std::sync::Arc::downgrade(&signal));
    signal
}

// One extra same-account POST at most across all candidates and both native
// 400 and supplier pre-execution recovery paths. This is request-local state.
pub(in crate::api::proxy) struct PreExecutionRecovery {
    used: bool,
    additional_attempts: usize,
    deadline: tokio::time::Instant,
}

impl PreExecutionRecovery {
    pub(in crate::api::proxy) fn new(deadline: tokio::time::Instant) -> Self {
        Self {
            used: false,
            additional_attempts: 0,
            deadline,
        }
    }

    pub(in crate::api::proxy) fn additional_attempts(&self) -> usize {
        self.additional_attempts
    }

    pub(super) fn can_claim(&self, within_attempt_budget: bool) -> bool {
        !self.used && within_attempt_budget
    }

    pub(super) fn claim(&mut self, within_attempt_budget: bool) -> bool {
        if !self.can_claim(within_attempt_budget) {
            return false;
        }
        self.used = true;
        self.additional_attempts += 1;
        true
    }

    pub(super) async fn wait_and_claim(
        &mut self,
        within_attempt_budget: bool,
        retry_at: Option<i64>,
    ) -> bool {
        if self.used || !within_attempt_budget {
            return false;
        }
        let delay = retry_at.map_or(super::recovery_wait::RECHECK, |at| {
            std::time::Duration::from_millis(at.saturating_sub(unix_millis()).max(0) as u64)
        });
        let Some(ready_at) = tokio::time::Instant::now().checked_add(delay) else {
            return false;
        };
        if ready_at >= self.deadline {
            return false;
        }
        // Cancellation drops this future and its retained rejection; no POST
        // starts before the complete Retry-After interval has elapsed.
        tokio::time::sleep_until(ready_at).await;
        if tokio::time::Instant::now() >= self.deadline {
            return false;
        }
        self.claim(within_attempt_budget)
    }
}

pub(crate) struct RequestAttemptBudget {
    max_attempts: usize,
    rejected_attempts: usize,
    count_rejections: bool,
    pub(in crate::api::proxy) version: u32,
}

impl RequestAttemptBudget {
    pub(crate) fn recovery_wait_deadline(
        &self,
        health: crate::config::UpstreamHealthConfig,
    ) -> tokio::time::Instant {
        let millis = health
            .unavailable_cooldown_millis
            .saturating_add(health.probe_lease_millis)
            .max(0) as u64;
        tokio::time::Instant::now() + std::time::Duration::from_millis(millis)
    }
    pub(crate) fn from_primary(
        route: &ResolvedUpstream,
        request_id: Uuid,
    ) -> Result<Self, AppError> {
        if !codex_transport::is_driver(&route.driver) {
            let budget = Self {
                max_attempts: PROXY_ROUTING_POLICY.max_attempts(),
                rejected_attempts: 0,
                count_rejections: false,
                version: 1,
            };
            budget.record_snapshot(route, request_id, "host_default");
            return Ok(budget);
        }
        let policy =
            crate::provider::CodexTransportPolicy::parse(route.config.get("transport_policy"))
                .map_err(|_| AppError::BadRequest("invalid Codex transport policy".into()))?;
        let budget = Self {
            max_attempts: policy.candidate_attempts,
            rejected_attempts: 0,
            count_rejections: route
                .config
                .pointer("/transport_policy/candidate_attempts")
                .is_some(),
            version: policy.version,
        };
        budget.record_snapshot(
            route,
            request_id,
            if route.config.get("transport_policy").is_some() {
                "account_transport_policy"
            } else {
                "codex_default"
            },
        );
        Ok(budget)
    }

    // Only explicit scalar fields cross the logging boundary. In particular,
    // never record route/config/credential Debug output or provider strings.
    fn record_snapshot(&self, route: &ResolvedUpstream, request_id: Uuid, source: &'static str) {
        tracing::info!(
            %request_id,
            route_id = %route.route_id,
            upstream_account_id = %route.account_id,
            transport_revision = route.transport_revision,
            credential_generation = route.credential_generation,
            stage = "request_attempt_budget_snapshot",
            policy_source = source,
            policy_version = self.version,
            candidate_attempts = self.max_attempts,
            "proxy request attempt budget frozen"
        );
    }

    pub(in crate::api::proxy) fn terminal_reason(&self, attempts: usize) -> Option<&'static str> {
        if attempts.saturating_sub(self.rejected_attempts) >= self.max_attempts {
            Some("upstream_attempts_exhausted")
        } else {
            None
        }
    }

    pub(in crate::api::proxy) fn note_definite_rejection(&mut self) {
        if !self.count_rejections {
            self.rejected_attempts += 1;
        }
    }

    pub(in crate::api::proxy) async fn send<F>(
        &self,
        send: F,
        _wait_for_compaction: bool,
    ) -> Result<ProxyRouteResponse, ProxySendError>
    where
        F: std::future::Future<Output = Result<ProxyRouteResponse, ProxySendError>>,
    {
        send.await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::sync::{Arc, Mutex};

    #[derive(Clone, Default)]
    struct LogBuffer(Arc<Mutex<Vec<u8>>>);

    impl std::io::Write for LogBuffer {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    fn route(driver: &str, policy: Option<Value>) -> ResolvedUpstream {
        let mut config = json!({"private_metadata": "do-not-log-config"});
        if let Some(policy) = policy {
            config["transport_policy"] = policy;
        }
        ResolvedUpstream {
            route_id: Uuid::from_u128(1),
            account_id: Uuid::from_u128(2),
            transport_revision: 42,
            credential_generation: 7,
            driver: driver.into(),
            base_url: "https://do-not-log-endpoint.invalid".into(),
            config,
            upstream_model: "do-not-log-model".into(),
            credential: crate::provider::UpstreamCredential::ApiKey {
                value: "do-not-log-credential".into(),
                header: "authorization".into(),
                prefix: "Bearer ".into(),
            },
        }
    }

    #[test]
    fn definite_rejections_do_not_spend_default_transport_budget_but_honor_explicit_policy() {
        for (policy, exhausted) in [
            (None, false),
            (Some(json!({"candidate_attempts": 3})), true),
        ] {
            let mut budget = RequestAttemptBudget::from_primary(
                &route(codex_transport::DRIVER, policy),
                Uuid::from_u128(3),
            )
            .unwrap();
            for _ in 0..3 {
                budget.note_definite_rejection();
            }
            assert_eq!(budget.terminal_reason(3).is_some(), exhausted);
            assert_eq!(
                budget.terminal_reason(6),
                Some("upstream_attempts_exhausted")
            );
        }
    }

    #[test]
    fn snapshot_logs_effective_budgets_and_only_allowlisted_fields() {
        for (driver, policy, source, attempts) in [
            ("http_json", None, "host_default", 3),
            (codex_transport::DRIVER, None, "codex_default", 3),
            (
                codex_transport::DRIVER,
                Some(json!({"candidate_attempts": 2})),
                "account_transport_policy",
                2,
            ),
        ] {
            let log = LogBuffer::default();
            let writer = log.clone();
            let subscriber = tracing_subscriber::fmt()
                .json()
                .without_time()
                .with_writer(move || writer.clone())
                .finish();
            tracing::subscriber::with_default(subscriber, || {
                let budget =
                    RequestAttemptBudget::from_primary(&route(driver, policy), Uuid::from_u128(3))
                        .unwrap();
                assert_eq!(budget.max_attempts, attempts);
            });
            let bytes = log.0.lock().unwrap();
            let event: Value = serde_json::from_slice(&bytes).unwrap();
            let fields = &event["fields"];
            assert_eq!(fields["policy_source"], source);
            assert_eq!(fields["candidate_attempts"], attempts);
            assert_eq!(fields["policy_version"], 1);
            assert_eq!(fields["transport_revision"], 42);
            assert_eq!(fields["credential_generation"], 7);
            assert_eq!(fields["request_id"], Uuid::from_u128(3).to_string());
            assert_eq!(fields["route_id"], Uuid::from_u128(1).to_string());
            assert_eq!(
                fields["upstream_account_id"],
                Uuid::from_u128(2).to_string()
            );
            assert_eq!(fields["stage"], "request_attempt_budget_snapshot");
            assert_eq!(fields.as_object().unwrap().len(), 10);
            assert!(!String::from_utf8_lossy(&bytes).contains("do-not-log"));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn later_account_policy_does_not_replenish_the_frozen_budget() {
        let mut primary = route(
            codex_transport::DRIVER,
            Some(json!({"candidate_attempts": 1})),
        );
        let budget = RequestAttemptBudget::from_primary(&primary, Uuid::from_u128(3)).unwrap();
        primary.config["transport_policy"] = json!({"candidate_attempts": 8});
        assert_eq!(
            budget.terminal_reason(1),
            Some("upstream_attempts_exhausted")
        );
        tokio::time::advance(std::time::Duration::from_millis(1000)).await;
        assert_eq!(budget.terminal_reason(0), None);
        let next = RequestAttemptBudget::from_primary(&primary, Uuid::from_u128(4)).unwrap();
        assert_eq!(next.max_attempts, 8);
        assert_eq!(next.terminal_reason(1), None);
    }

    #[tokio::test(start_paused = true)]
    async fn recovery_wait_uses_configured_health_cap() {
        let now = tokio::time::Instant::now();
        let mut health = crate::config::UpstreamHealthConfig::DEFAULT;
        health.unavailable_cooldown_millis = 100;
        health.probe_lease_millis = 200;
        let budget = RequestAttemptBudget {
            max_attempts: 2,
            rejected_attempts: 0,
            count_rejections: true,
            version: 1,
        };
        assert_eq!(
            budget.recovery_wait_deadline(health),
            now + std::time::Duration::from_millis(300)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn elapsed_time_does_not_reset_or_exhaust_attempt_limit() {
        let budget = RequestAttemptBudget {
            max_attempts: 2,
            rejected_attempts: 0,
            count_rejections: true,
            version: 1,
        };
        assert_eq!(budget.terminal_reason(1), None);
        assert_eq!(budget.terminal_reason(1), None);
        assert_eq!(
            budget.terminal_reason(2),
            Some("upstream_attempts_exhausted")
        );
        assert_eq!(
            budget.terminal_reason(3),
            Some("upstream_attempts_exhausted")
        );
        tokio::time::advance(std::time::Duration::from_secs(1)).await;
        let result = budget
            .send(
                async {
                    Err(ProxySendError::NonRetryableTransport(
                        TransportFailureKind::Request,
                    ))
                },
                false,
            )
            .await;
        assert!(matches!(
            result,
            Err(ProxySendError::NonRetryableTransport(
                TransportFailureKind::Request
            ))
        ));
        assert_eq!(budget.terminal_reason(1), None);
    }

    #[tokio::test(start_paused = true)]
    async fn ordinary_dispatched_send_outlives_selection_without_replenishing_budget() {
        let budget = RequestAttemptBudget::from_primary(
            &route(codex_transport::DRIVER, None),
            Uuid::from_u128(6),
        )
        .unwrap();
        let started = tokio::time::Instant::now();
        let result = budget
            .send(
                async {
                    tokio::time::sleep(std::time::Duration::from_secs(1_300)).await;
                    Err(ProxySendError::NonRetryableTransport(
                        TransportFailureKind::Http2Reset,
                    ))
                },
                false,
            )
            .await;
        assert_eq!(
            result.err(),
            Some(ProxySendError::NonRetryableTransport(
                TransportFailureKind::Http2Reset
            ))
        );
        assert_eq!(started.elapsed(), std::time::Duration::from_secs(1_300));
        assert_eq!(budget.terminal_reason(1), None);
        let result = budget
            .send(
                async {
                    Err(ProxySendError::NonRetryableTransport(
                        TransportFailureKind::Request,
                    ))
                },
                false,
            )
            .await;
        assert!(matches!(
            result,
            Err(ProxySendError::NonRetryableTransport(
                TransportFailureKind::Request
            ))
        ));
    }

    #[tokio::test(start_paused = true)]
    async fn dispatched_send_remains_cancellable_after_selection_deadline() {
        let budget = RequestAttemptBudget::from_primary(
            &route(codex_transport::DRIVER, None),
            Uuid::from_u128(7),
        )
        .unwrap();
        let (dropped, mut observed) = tokio::sync::oneshot::channel::<()>();
        let send = budget.send(
            async move {
                let _dropped = dropped;
                std::future::pending().await
            },
            false,
        );
        let mut send = Box::pin(send);
        tokio::select! {
            _ = &mut send => panic!("selection budget must not cancel dispatched send"),
            _ = tokio::time::sleep(std::time::Duration::from_secs(310)) => {}
        }
        assert!(matches!(
            observed.try_recv(),
            Err(tokio::sync::oneshot::error::TryRecvError::Empty)
        ));
        drop(send);
        assert!(observed.await.is_err());
    }

    #[tokio::test(start_paused = true)]
    async fn quiet_time_does_not_create_a_request_deadline() {
        let budget = RequestAttemptBudget::from_primary(
            &route(codex_transport::DRIVER, None),
            Uuid::from_u128(5),
        )
        .unwrap();
        tokio::time::advance(std::time::Duration::from_secs(1_300)).await;
        assert_eq!(budget.terminal_reason(0), None);
    }
}

#[cfg(test)]
mod preexecution_tests {
    use super::*;
    #[tokio::test(start_paused = true)]
    async fn retry_after_budget_and_cancel_never_issue_a_second_claim() {
        let mut recovery = PreExecutionRecovery::new(
            tokio::time::Instant::now() + std::time::Duration::from_secs(3),
        );
        assert!(
            !recovery
                .wait_and_claim(true, Some(unix_millis() + 4000))
                .await
        );
        assert!(!recovery.wait_and_claim(false, None).await);
        {
            let waiting = recovery.wait_and_claim(true, Some(unix_millis() + 1000));
            tokio::pin!(waiting);
            assert!(futures_util::poll!(&mut waiting).is_pending());
        }
        assert_eq!(recovery.additional_attempts(), 0);
        assert!(recovery.wait_and_claim(true, None).await);
        assert!(!recovery.claim(true));
        assert!(!recovery.wait_and_claim(true, None).await);
        assert_eq!(recovery.additional_attempts(), 1);
    }
}
