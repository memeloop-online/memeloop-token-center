//! Results live only for one materialization page and one archive backend.
use super::*;
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};
use tokio::sync::OnceCell;

type SupplierSummary = Option<crate::supplier_error::SupplierError>;
type SummaryCell = Arc<OnceCell<SupplierSummary>>;

#[derive(Default)]
pub(crate) struct SummaryBatch {
    values: Mutex<BTreeMap<(Uuid, Uuid), SummaryCell>>,
}
impl SummaryBatch {
    pub(crate) async fn get_or_load<F, Fut>(
        &self,
        tenant: Uuid,
        request: Uuid,
        load: F,
    ) -> Result<SupplierSummary, AppError>
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = Result<SupplierSummary, AppError>>,
    {
        let entry = {
            let mut values = self
                .values
                .lock()
                .map_err(|_| AppError::storage("history_summary_batch_lock"))?;
            Arc::clone(values.entry((tenant, request)).or_default())
        };
        // Absence is also a result. A failure leaves this key available for
        // retry without serializing lookups for unrelated requests.
        Ok(entry.get_or_try_init(load).await?.clone())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn summary_batch_shares_one_in_flight_load_per_identity() {
        let batch = SummaryBatch::default();
        let tenant = Uuid::now_v7();
        let request = Uuid::now_v7();
        let calls = std::cell::Cell::new(0);
        let load = || async {
            calls.set(calls.get() + 1);
            tokio::task::yield_now().await;
            Ok(None)
        };
        let (first, second, independent) = tokio::join!(
            batch.get_or_load(tenant, request, load),
            batch.get_or_load(tenant, request, load),
            batch.get_or_load(Uuid::now_v7(), request, load),
        );
        assert!(first.unwrap().is_none());
        assert!(second.unwrap().is_none());
        assert!(independent.unwrap().is_none());
        assert_eq!(calls.get(), 2);
    }

    #[tokio::test]
    async fn summary_batch_reuses_absence_and_keeps_scope_and_errors() {
        let batch = SummaryBatch::default();
        let tenant = Uuid::now_v7();
        let request = Uuid::now_v7();
        let calls = std::cell::Cell::new(0);
        for _ in 0..64 {
            assert!(
                batch
                    .get_or_load(tenant, request, || async {
                        calls.set(calls.get() + 1);
                        Ok(None)
                    })
                    .await
                    .unwrap()
                    .is_none()
            );
        }
        assert_eq!(calls.get(), 1);
        assert!(
            batch
                .get_or_load(Uuid::now_v7(), request, || async {
                    Err(AppError::storage("fixture_failure"))
                })
                .await
                .is_err()
        );
        let other = Uuid::now_v7();
        assert!(
            batch
                .get_or_load(tenant, other, || async {
                    Err(AppError::storage("fixture_failure"))
                })
                .await
                .is_err()
        );
        batch
            .get_or_load(tenant, other, || async {
                calls.set(calls.get() + 1);
                Ok(None)
            })
            .await
            .unwrap();
        assert_eq!(calls.get(), 2);
    }
}
