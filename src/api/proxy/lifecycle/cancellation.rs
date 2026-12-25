use super::*;
use crate::{db::Database, model::UsageReservation};

pub(in crate::api::proxy) struct CancellationGuard {
    owner: Option<Box<CancelledRequest>>,
    lost: tokio::sync::watch::Sender<bool>,
}

impl Default for CancellationGuard {
    fn default() -> Self {
        Self {
            owner: None,
            lost: tokio::sync::watch::channel(false).0,
        }
    }
}

struct CancelledRequest {
    database: Database,
    pending: std::sync::Arc<crate::proxy_lifecycle::pending_terminal::Journal>,
    context: proxy_diagnostics::Context,
    tenant_id: Uuid,
    reservation: UsageReservation,
    permit: crate::proxy_lifecycle::ProxyLifecycleActivity,
    identity: crate::db::ProxyRequestOwner,
    request_created_at: i64,
    stage: &'static str,
    all_attempts_not_delivered: bool,
    preparation: DispatchPreparation,
}

enum DispatchPreparation {
    Initial,
    RegisteringFirst(Uuid),
    MayHaveSent,
}

impl DispatchPreparation {
    fn begin(&mut self) -> Uuid {
        let fence = Uuid::now_v7();
        *self = match self {
            Self::Initial => Self::RegisteringFirst(fence),
            _ => Self::MayHaveSent,
        };
        fence
    }
}

impl CancelledRequest {
    async fn register(
        &mut self,
        reservation: &UsageReservation,
        input: i64,
        output: i64,
        tier: Option<&str>,
        checkout: Option<crate::db::AdmissionConnection>,
        first: Option<crate::db::FirstDispatch<'_>>,
    ) -> Result<crate::db::PendingProxySettlementClaim, AppError> {
        let fence = self.preparation.begin();
        // Component preparation can resize the hold before the first claim.
        // Drop must see that contract even if COMMIT wins but its reply is lost.
        let initial = matches!(self.preparation, DispatchPreparation::RegisteringFirst(_));
        if initial {
            self.reservation.clone_from(reservation);
        }
        let claim = self
            .database
            .claim_dispatch_with_fence(
                &self.identity,
                input,
                output,
                tier,
                Some(self.request_created_at),
                checkout,
                first,
                fence,
            )
            .await?;
        if !initial {
            self.reservation.clone_from(reservation);
        }
        Ok(claim)
    }
}

impl CancellationGuard {
    pub(in crate::api::proxy) fn arm(
        &mut self,
        database: Database,
        pending: std::sync::Arc<crate::proxy_lifecycle::pending_terminal::Journal>,
        context: proxy_diagnostics::Context,
        reservation: UsageReservation,
        mut permit: crate::proxy_lifecycle::ProxyLifecycleActivity,
        (identity, lease_started, request_created_at): (
            crate::db::ProxyRequestOwner,
            tokio::time::Instant,
            i64,
        ),
    ) {
        permit.track_admitted_owner(
            database.clone(),
            identity.clone(),
            lease_started,
            self.lost.clone(),
        );
        let tenant_id = identity.tenant_id;
        self.owner = Some(Box::new(CancelledRequest {
            database,
            pending,
            context,
            tenant_id,
            reservation,
            permit,
            identity,
            request_created_at,
            stage: "upstream_response_headers",
            all_attempts_not_delivered: true,
            preparation: DispatchPreparation::Initial,
        }));
    }

    pub(in crate::api::proxy) async fn prepare_dispatch(
        &mut self,
        request: &BufferedRequest<'_>,
        checkout: Option<crate::db::AdmissionConnection>,
        first: Option<crate::db::FirstDispatch<'_>>,
    ) -> Result<(), AppError> {
        let owner = self
            .owner
            .as_mut()
            .ok_or(AppError::internal("cancellation_prepare_dispatch_1"))?;
        let claim = owner
            .register(
                &request.reservation,
                request.input_token_ceiling,
                request.output_token_ceiling,
                request.requested_service_tier.as_deref(),
                checkout,
                first,
            )
            .await?;
        // No await between consuming the first registration and invalidating
        // its non-send proof. Never restore it for failover or cancellation
        // inside a send, even if the provider never returns headers.
        owner.preparation = DispatchPreparation::MayHaveSent;
        owner.stage = "upstream_response_headers";
        // Each candidate's in-flight claim starts without delivery evidence.
        // Cancellation during its send must retain financial uncertainty.
        owner.pending.register_claim(claim);
        Ok(())
    }

    pub(in crate::api::proxy) fn response_headers_received(&mut self) {
        if let Some(owner) = self.owner.as_mut() {
            owner.stage = "upstream_response_body";
        }
    }

    pub(in crate::api::proxy) fn record_transport_non_delivery(&mut self, not_delivered: bool) {
        if let Some(owner) = self.owner.as_mut() {
            owner.all_attempts_not_delivered &= not_delivered;
            owner.pending.record_transport_non_delivery(
                owner.context.request_id,
                owner.all_attempts_not_delivered,
            );
        }
    }

    pub(in crate::api::proxy) fn record_dispatch_failure(&self, response: &Response) {
        let Some(owner) = self.owner.as_ref() else {
            return;
        };
        let Some(error_code) = response.extensions().get::<crate::error::PublicErrorCode>() else {
            return;
        };
        owner.pending.submit_unobserved(
            owner.context.request_id,
            &owner.reservation,
            owner.context.elapsed_millis_at(Instant::now()),
            (i64::from(response.status().as_u16()), error_code.0),
            None,
            "upstream_response_headers",
        );
    }

    pub(in crate::api::proxy) fn disarm(&mut self) {
        if let Some(owner) = self.owner.take() {
            if owner.pending.has_claim(owner.context.request_id) {
                owner.pending.mark_unknown(owner.context.request_id);
            }
            let _ = owner
                .pending
                .attach_activity(owner.context.request_id, owner.permit);
        }
    }

    pub(in crate::api::proxy) fn handoff(
        &mut self,
    ) -> Result<crate::proxy_lifecycle::ProxyLifecycleActivity, AppError> {
        self.owner
            .take()
            .map(|owner| owner.permit)
            .ok_or(AppError::internal("cancellation_handoff_1"))
    }
}

impl Drop for CancellationGuard {
    fn drop(&mut self) {
        let Some(owner) = self.owner.take() else {
            return;
        };
        let owner = *owner;
        let request_id = owner.context.request_id;
        let permit = match owner.pending.attach_activity(request_id, owner.permit) {
            Ok(()) => return,
            Err(permit) => permit,
        };
        if owner.pending.has_claim(request_id) {
            owner.pending.submit_cancelled(
                request_id,
                &owner.reservation,
                owner.context.elapsed_millis_at(Instant::now()),
                owner.stage,
            );
            let _ = owner.pending.attach_activity(request_id, permit);
            return;
        }
        let duration_ms = owner.context.elapsed_millis_at(Instant::now());
        tracing::warn!(%request_id, stage = "request_owner_cancelled", "proxy request owner cancelled before response handoff");
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let settlement = async move {
            for delay_ms in [0, 10, 50, 200] {
                if delay_ms != 0 {
                    tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                }
                let result = owner
                    .database
                    .finish_cancelled_proxy_request(
                        request_id,
                        owner.tenant_id,
                        &owner.reservation,
                        duration_ms,
                        owner.request_created_at,
                    )
                    .await;
                match (result, &owner.preparation) {
                    (Ok(_), _) => {
                        tracing::info!(%request_id, stage = "request_cancellation_settled", "proxy cancellation settlement completed");
                        return;
                    }
                    (
                        Err(AppError::Internal {
                            code: "cancellation_drop_1",
                            ..
                        }),
                        _,
                    ) => {}
                    (Err(AppError::Conflict(_)), DispatchPreparation::RegisteringFirst(fence)) => {
                        // The ordinary cancellation CAS locks the request before
                        // checking for a claim. If COMMIT won that race, recover
                        // only our own never-returned registration, not a retry.
                        match owner
                            .pending
                            .recover_cancelled_first_claim(
                                &owner.database,
                                &owner.identity,
                                *fence,
                                &owner.reservation,
                                duration_ms,
                            )
                            .await
                        {
                            Ok(true) => {
                                let _ = owner.pending.attach_activity(request_id, permit);
                                return;
                            }
                            Ok(false) => {
                                tracing::warn!(%request_id, "cancelled first dispatch has no matching unobserved claim");
                                return;
                            }
                            Err(error) => {
                                tracing::warn!(%request_id, error_category = error.diagnostic_category(), "first dispatch cancellation lookup deferred");
                            }
                        }
                    }
                    (Err(error), _) => {
                        tracing::error!(%request_id, stage = "request_cancellation_reconcile_failed", error_category = error.diagnostic_category(), "proxy cancellation requires orphan reconciliation");
                        return;
                    }
                }
            }
            tracing::error!(%request_id, stage = "request_cancellation_reconcile_failed", "proxy cancellation requires orphan reconciliation");
        };
        runtime.spawn(async move {
            if tokio::time::timeout(MAX_PROXY_FINALIZATION_LIFETIME, settlement)
                .await
                .is_err()
            {
                tracing::error!(%request_id, stage = "request_cancellation_reconcile_timeout", "proxy cancellation requires orphan reconciliation");
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn postgres_component_resize_cancel_after_claim_commit_releases_current_hold_once() {
        use crate::db::test_support::{DISPATCH_COMMITTED, DispatchFixture};
        use crate::proxy_lifecycle::{ProxyLifecycleCounter, pending_terminal::Journal};
        use std::sync::Arc;

        let Some(f) = DispatchFixture::postgres(crate::model::EnforcementMode::Prepaid).await
        else {
            return;
        };
        let directory = tempfile::tempdir().unwrap();
        let journal = Journal::new(directory.path().to_owned(), f.database.clone());
        let counter = Arc::new(ProxyLifecycleCounter::default());
        let mut guard = CancellationGuard::default();
        let (created, assignment) = f.assign_component().await;
        guard.arm(
            f.database.clone(),
            journal.clone(),
            proxy_diagnostics::Context::for_request(f.owner.request_id),
            f.reservation.clone(),
            counter.start(),
            (f.owner.clone(), tokio::time::Instant::now(), created),
        );
        let resized = f.resize_component(assignment).await;
        assert_eq!(
            (f.reservation.reserved_tokens, resized.reserved_tokens),
            (30, 60)
        );
        let ready = Arc::new(tokio::sync::Notify::new());
        {
            let registration = guard
                .owner
                .as_mut()
                .unwrap()
                .register(&resized, 40, 20, None, None, None);
            tokio::select! {
                result = DISPATCH_COMMITTED.scope(ready.clone(), registration) => panic!("registration returned before cancellation: {result:?}"),
                () = ready.notified() => {}
            }
        }
        f.assert_pending().await;
        drop(guard);
        tokio::time::timeout(Duration::from_secs(10), async {
            counter.wait_for_idle().await;
            journal.drain().await;
        })
        .await
        .expect("cancelled resized claim must settle");
        f.assert_applied_once(0).await;
        journal.stop_for_test().await;
        f.close().await;
    }

    #[test]
    fn cancellation_cannot_claim_non_delivery_on_a_later_attempt() {
        let mut state = DispatchPreparation::Initial;
        let first = state.begin();
        assert!(matches!(state, DispatchPreparation::RegisteringFirst(f) if f == first));
        assert_ne!(state.begin(), first);
        assert!(matches!(state, DispatchPreparation::MayHaveSent));
        state.begin();
        assert!(matches!(state, DispatchPreparation::MayHaveSent));
    }
}
