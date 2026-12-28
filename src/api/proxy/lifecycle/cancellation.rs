use super::*;
use crate::{
    db::{Database, DispatchPlan},
    model::{RequestTerminalCause, UsageReservation},
};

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
    body_backup: bool,
    reservation: UsageReservation,
    permit: crate::proxy_lifecycle::ProxyLifecycleActivity,
    identity: crate::db::ProxyRequestOwner,
    request_created_at: i64,
    stage: &'static str,
    all_attempts_not_delivered: bool,
    registering: Option<Uuid>,
    deferred_reply: Option<DeferredReply>,
}

struct DeferredReply {
    status: i64,
    code: String,
    attribution: ProxyRequestUpstreamAttribution,
    cause: Option<RequestTerminalCause>,
}

impl CancelledRequest {
    async fn register(
        &mut self,
        input: i64,
        output: i64,
        tier: Option<&str>,
        checkout: Option<crate::db::AdmissionConnection>,
        plan: DispatchPlan<'_>,
    ) -> Result<
        (
            crate::db::PendingProxySettlementClaim,
            Option<UsageReservation>,
        ),
        AppError,
    > {
        let fence = Uuid::now_v7();
        self.registering = Some(fence);
        let result = self
            .database
            .claim_dispatch_with_fence(
                &self.identity,
                input,
                output,
                tier,
                Some(self.request_created_at),
                checkout,
                plan,
                fence,
            )
            .await;
        if !matches!(
            &result,
            Err(AppError::Internal {
                code: "dispatch_commit_unconfirmed",
                ..
            })
        ) {
            self.registering = None;
        }
        result
    }

    fn submit_terminal(self) {
        let request_id = self.context.request_id;
        let reply = self.deferred_reply.unwrap_or_else(|| DeferredReply {
            status: 499,
            code: "client_cancelled".into(),
            attribution: ProxyRequestUpstreamAttribution::KeepSelected,
            cause: Some(RequestTerminalCause::ClientDisconnected),
        });
        self.pending.submit_unobserved(
            request_id,
            &self.reservation,
            self.context.elapsed_millis_at(Instant::now()),
            (reply.status, &reply.code, reply.attribution),
            reply.cause,
            self.stage,
        );
        let _ = self.pending.attach_activity(request_id, self.permit);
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
        self.owner = Some(Box::new(CancelledRequest {
            database,
            pending,
            context,
            body_backup: crate::request_body_backup_allowed(),
            reservation,
            permit,
            identity,
            request_created_at,
            stage: "upstream_response_headers",
            all_attempts_not_delivered: true,
            registering: None,
            deferred_reply: None,
        }));
    }

    pub(in crate::api::proxy) async fn prepare_dispatch(
        &mut self,
        request: &BufferedRequest<'_>,
        checkout: Option<crate::db::AdmissionConnection>,
        plan: DispatchPlan<'_>,
    ) -> Result<Option<UsageReservation>, AppError> {
        let owner = self
            .owner
            .as_mut()
            .ok_or(AppError::internal("cancellation_prepare_dispatch_1"))?;
        let (input, output) = match &plan {
            DispatchPlan::Switch(next) => (next.input_token_ceiling, next.output_token_ceiling),
            _ => (request.input_token_ceiling, request.output_token_ceiling),
        };
        let (claim, resized) = owner
            .register(
                input,
                output,
                request.requested_service_tier.as_deref(),
                checkout,
                plan,
            )
            .await?;
        // Publish the matching claim and reservation before the next await.
        owner.stage = "upstream_response_headers";
        if let Some(reservation) = &resized {
            owner.reservation.clone_from(reservation);
        }
        // Each candidate's in-flight claim starts without delivery evidence.
        // Cancellation during its send must retain financial uncertainty.
        owner.pending.register_claim(claim, owner.body_backup);
        Ok(resized)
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

    pub(in crate::api::proxy) fn unresolved(&self) -> bool {
        self.owner
            .as_ref()
            .is_some_and(|owner| owner.registering.is_some())
    }

    pub(in crate::api::proxy) fn defer_reply(
        &mut self,
        response: &Response,
        attribution: ProxyRequestUpstreamAttribution,
    ) {
        let status = response.status().as_u16();
        let (code, cause) = match response.extensions().get::<crate::error::PublicErrorCode>() {
            Some(code) => (code.0.to_owned(), None),
            None => (
                format!("http_{status}"),
                Some(RequestTerminalCause::UpstreamHttpStatus),
            ),
        };
        if let Some(owner) = &mut self.owner {
            owner.deferred_reply = Some(DeferredReply {
                status: i64::from(status),
                code,
                attribution,
                cause,
            });
            owner.stage = "buffered_response_ready";
        }
    }

    pub(in crate::api::proxy) fn disarm(&mut self) {
        if self.unresolved() {
            return;
        }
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
        let mut owner = *owner;
        let request_id = owner.context.request_id;
        owner.permit = match owner.pending.attach_activity(request_id, owner.permit) {
            Ok(()) => return,
            Err(permit) => permit,
        };
        if owner.registering.is_none() && owner.pending.has_claim(request_id) {
            owner.submit_terminal();
            return;
        }
        let duration_ms = owner.context.elapsed_millis_at(Instant::now());
        tracing::warn!(%request_id, stage = "request_owner_cancelled", "proxy request owner cancelled before response handoff");
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        // Transfer the old claim to this lookup. An unresolved commit stays
        // recoverable in the database, never as a stale in-memory sender.
        let mut previous = owner.pending.take_claim(request_id);
        let settlement = async move {
            for delay_ms in [0, 10, 50, 200] {
                if delay_ms != 0 {
                    tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                }
                if let Some(fence) = owner.registering {
                    // A commit can win the race with cancellation on any attempt.
                    // A rolled-back switch leaves the previous claim in place.
                    let registered = match owner
                        .database
                        .interrupted_dispatch(&owner.identity, fence)
                        .await
                    {
                        Ok(Some((claim, reservation))) => {
                            owner.reservation = reservation;
                            Some((claim, owner.all_attempts_not_delivered))
                        }
                        Ok(None) => previous.take(),
                        Err(error) => {
                            tracing::warn!(%request_id, error_category = error.diagnostic_category(), "interrupted dispatch lookup deferred");
                            continue;
                        }
                    };
                    if let Some((claim, not_delivered)) = registered {
                        owner.pending.register_claim(claim, owner.body_backup);
                        owner
                            .pending
                            .record_transport_non_delivery(request_id, not_delivered);
                        owner.submit_terminal();
                        return;
                    }
                }
                let terminal = owner
                    .deferred_reply
                    .as_ref()
                    .map_or((499, "request_cancelled"), |reply| {
                        (reply.status, reply.code.as_str())
                    });
                let result = owner
                    .database
                    .finish_unobserved_proxy_request(
                        request_id,
                        owner.identity.tenant_id,
                        &owner.reservation,
                        duration_ms,
                        terminal,
                        Some(owner.request_created_at),
                    )
                    .await;
                match result {
                    Ok(_) => {
                        tracing::info!(%request_id, stage = "request_cancellation_settled", "proxy cancellation settlement completed");
                        return;
                    }
                    Err(AppError::Internal {
                        code: "cancellation_drop_1",
                        ..
                    }) => {}
                    // The first PostgreSQL statement may have acquired the
                    // request between our lookup and the cancellation CAS.
                    Err(AppError::Conflict(_)) if owner.registering.is_some() => continue,
                    Err(error) => {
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
    async fn postgres_interrupted_resize_uses_committed_hold_and_prior_delivery_evidence() {
        use crate::db::test_support::{DISPATCH_COMMITTED, DispatchFixture};
        use crate::proxy_lifecycle::{ProxyLifecycleCounter, pending_terminal::Journal};
        use std::sync::Arc;

        for prior_non_delivery in [None, Some(true), Some(false)] {
            let Some(f) = DispatchFixture::postgres(crate::model::EnforcementMode::Prepaid).await
            else {
                return;
            };
            let directory = tempfile::tempdir().unwrap();
            let journal = Journal::with_archive(
                directory.path().join("a".repeat(64)),
                f.database.clone(),
                crate::archive::ArchiveStore::memory_for_test(),
            );
            let counter = Arc::new(ProxyLifecycleCounter::default());
            let mut guard = CancellationGuard::default();
            let (created, assignment) = f.assign_component().await;
            crate::REQUEST_BODY_BACKUP.sync_scope(false, || {
                guard.arm(
                    f.database.clone(),
                    journal.clone(),
                    proxy_diagnostics::Context::for_request(f.owner.request_id),
                    f.reservation.clone(),
                    counter.start(),
                    (f.owner.clone(), tokio::time::Instant::now(), created),
                );
            });
            assert_eq!(f.reservation.reserved_tokens, 30);
            if let Some(not_delivered) = prior_non_delivery {
                let (claim, _) = guard
                    .owner
                    .as_mut()
                    .unwrap()
                    .register(10, 20, None, None, DispatchPlan::Current)
                    .await
                    .unwrap();
                journal.register_claim(claim, false);
                guard.record_transport_non_delivery(not_delivered);
            }
            let ready = Arc::new(tokio::sync::Notify::new());
            {
                let mut switch = f.component_switch(assignment);
                if prior_non_delivery.is_some() {
                    switch.next_assignment = (Uuid::now_v7(), Uuid::now_v7());
                }
                let registration = guard.owner.as_mut().unwrap().register(
                    40,
                    20,
                    None,
                    None,
                    DispatchPlan::Switch(switch),
                );
                tokio::select! {
                    result = DISPATCH_COMMITTED.scope(ready.clone(), registration) => panic!("registration returned before cancellation: {result:?}"),
                    () = ready.notified() => {}
                }
            }
            f.assert_pending().await;
            if prior_non_delivery == Some(false) {
                guard.defer_reply(
                    &StatusCode::TOO_MANY_REQUESTS.into_response(),
                    ProxyRequestUpstreamAttribution::LastDispatched(Some((
                        assignment.0,
                        assignment.1,
                        "receipt-model".into(),
                    ))),
                );
                guard.disarm();
            }
            drop(guard);
            tokio::time::timeout(Duration::from_secs(10), async {
                counter.wait_for_idle().await;
                journal.drain().await;
            })
            .await
            .expect("cancelled resized claim must settle");
            if prior_non_delivery == Some(false) {
                f.assert_pending().await;
                let receipts = journal.receipt_jsons_for_test();
                assert_eq!(receipts.len(), 1);
                assert_eq!(receipts[0]["status_code"], 429);
                assert_eq!(
                    receipts[0]["attribution"]["ids"],
                    serde_json::json!([assignment.0, assignment.1, "receipt-model"])
                );
                assert_eq!(receipts[0]["response_object"], crate::BODY_BACKUP_DISABLED);
                assert_eq!(
                    receipts[0]["terminal_cause"],
                    RequestTerminalCause::UpstreamHttpStatus.as_str()
                );
                assert_eq!(receipts[0]["reservation"]["reserved_tokens"], 60);
                assert_eq!(receipts[0]["claim"]["input_token_ceiling"], 40);
                assert!(receipts[0]["financial_ack"].is_null());
            } else {
                f.assert_applied_once(0).await;
            }
            journal.stop_for_test().await;
            f.close().await;
        }
    }
}
