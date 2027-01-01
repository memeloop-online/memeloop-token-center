//! Cancellation owns the checked-out socket until the complete SQL result.
//!
//! No detached query task or SQL replay: dropping a future/stream drops its
//! RequestConnection, while fully consumed operations use normal pool reuse.
use std::{
    fmt,
    sync::{
        Arc,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
};

use futures_util::{TryStreamExt, future::BoxFuture, stream::BoxStream};
use sqlx::{
    Any, AnyPool as SqlxPool, Either, Execute, Executor, SqlSafeStr, SqlStr, Transaction,
    any::{AnyConnectOptions, AnyPoolOptions, AnyQueryResult, AnyRow, AnyStatement, AnyTypeInfo},
};

use super::{AppError, ConnectionProfile, DatabaseBackend, request_connection::RequestConnection};

#[derive(Default)]
struct WriteEvidence {
    confirmed: Option<std::time::Instant>,
    invalidated: Option<std::time::Instant>,
}

/// In-process phase counters; no SQL, body data or connection URL is retained.
#[derive(Default)]
pub(super) struct PoolDiagnostics {
    pub(super) label: &'static str,
    write_evidence: std::sync::Mutex<WriteEvidence>,
    waiters: AtomicUsize,
    wait_epoch: std::sync::OnceLock<tokio::time::Instant>,
    reported_window: AtomicU64,
    initializing: AtomicUsize,
    initialization_cancelled: AtomicU64,
    initialization_failed: AtomicU64,
    returned: AtomicU64,
    discarded_protocol: AtomicU64,
    pub(super) direct_owned: AtomicUsize,
    pub(super) direct_query: AtomicUsize,
    pub(super) direct_stream: AtomicUsize,
    pub(super) return_requested: AtomicU64,
    pub(super) cancel_detached: AtomicU64,
    pub(super) transaction_transfers: AtomicU64,
    pub(super) begin_inflight: AtomicUsize,
    begin_completed: AtomicU64,
    begin_failed: AtomicU64,
    begin_cancelled: AtomicU64,
}

impl super::Database {
    // Only callers that know a durable mutation committed may publish evidence.
    // Never hold up a request for diagnostics. Use the start as a lower bound:
    // an operation overlapping an incident cannot prove subsequent recovery.
    pub(super) fn observe_committed_write(&self, started: std::time::Instant) {
        if let Ok(mut evidence) = self.pool.diagnostics.write_evidence.try_lock() {
            evidence.confirmed = evidence.confirmed.max(Some(started));
        }
    }

    // A readiness timeout need not produce a driver error. Keep a fence rather
    // than clearing a value that a still-in-flight older write could republish.
    pub(crate) fn invalidate_write_evidence(&self) {
        let mut evidence = self
            .pool
            .diagnostics
            .write_evidence
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        evidence.invalidated = evidence
            .invalidated
            .max(evidence.confirmed)
            .max(Some(std::time::Instant::now()));
    }

    pub(crate) fn last_confirmed_write(&self) -> Option<std::time::Instant> {
        let evidence = self.pool.diagnostics.write_evidence.try_lock().ok()?;
        evidence
            .confirmed
            .filter(|started| evidence.invalidated.is_none_or(|failed| *started > failed))
    }
}

impl PoolDiagnostics {
    pub(super) fn new(label: &'static str) -> Arc<Self> {
        Arc::new(Self {
            label,
            ..Self::default()
        })
    }
    pub(super) fn initializing(self: &Arc<Self>) -> InitializationGuard {
        self.initializing.fetch_add(1, Ordering::Relaxed);
        InitializationGuard {
            diagnostics: self.clone(),
            completed: false,
        }
    }
    pub(super) fn released(&self, reusable: bool) {
        self.returned.fetch_add(1, Ordering::Relaxed);
        if !reusable {
            self.discarded_protocol.fetch_add(1, Ordering::Relaxed);
        }
    }
    pub(super) fn begin(self: &Arc<Self>) -> BeginGuard {
        self.begin_inflight.fetch_add(1, Ordering::Relaxed);
        BeginGuard {
            diagnostics: self.clone(),
            completed: false,
        }
    }
    // Thousands of background writers can reach the same observation tick.
    // Report the pool snapshot once per acquisition interval, not per writer.
    fn report_wait(
        &self,
        observation: u64,
        timed_out: bool,
        interval: std::time::Duration,
    ) -> bool {
        if timed_out {
            return true;
        }
        if observation != 1 && !observation.is_multiple_of(6) {
            return false;
        }
        if crate::api::current_proxy_request_id().is_some() {
            return true;
        }
        let epoch = self.wait_epoch.get_or_init(tokio::time::Instant::now);
        let window = epoch.elapsed().as_nanos() / interval.as_nanos().max(1) + 1;
        let window = u64::try_from(window).unwrap_or(u64::MAX);
        self.reported_window.fetch_max(window, Ordering::Relaxed) < window
    }
    pub(super) fn observe_phases(&self) {
        tracing::warn!(
            pool_label = self.label,
            direct_owned = self.direct_owned.load(Ordering::Relaxed),
            direct_query = self.direct_query.load(Ordering::Relaxed),
            direct_stream = self.direct_stream.load(Ordering::Relaxed),
            begin_inflight = self.begin_inflight.load(Ordering::Relaxed),
            begin_completed_total = self.begin_completed.load(Ordering::Relaxed),
            begin_failed_total = self.begin_failed.load(Ordering::Relaxed),
            begin_cancelled_total = self.begin_cancelled.load(Ordering::Relaxed),
            return_requested_total = self.return_requested.load(Ordering::Relaxed),
            cancel_detached_total = self.cancel_detached.load(Ordering::Relaxed),
            transaction_transfers_total = self.transaction_transfers.load(Ordering::Relaxed),
            request_id = crate::api::current_proxy_request_id()
                .map(|id| id.to_string())
                .as_deref()
                .unwrap_or("absent"),
            "database connection ownership phases"
        );
    }
    pub(super) fn snapshot(&self) -> (usize, usize, u64, u64, u64, u64) {
        (
            self.waiters.load(Ordering::Relaxed),
            self.initializing.load(Ordering::Relaxed),
            self.initialization_cancelled.load(Ordering::Relaxed),
            self.initialization_failed.load(Ordering::Relaxed),
            self.returned.load(Ordering::Relaxed),
            self.discarded_protocol.load(Ordering::Relaxed),
        )
    }
}

pub(super) struct BeginGuard {
    diagnostics: Arc<PoolDiagnostics>,
    completed: bool,
}
impl BeginGuard {
    pub(super) fn finish(&mut self, success: bool) {
        self.completed = true;
        if success {
            &self.diagnostics.begin_completed
        } else {
            &self.diagnostics.begin_failed
        }
        .fetch_add(1, Ordering::Relaxed);
    }
}
impl Drop for BeginGuard {
    fn drop(&mut self) {
        self.diagnostics
            .begin_inflight
            .fetch_sub(1, Ordering::Relaxed);
        if !self.completed {
            self.diagnostics
                .begin_cancelled
                .fetch_add(1, Ordering::Relaxed);
        }
    }
}

pub(super) struct InitializationGuard {
    diagnostics: Arc<PoolDiagnostics>,
    completed: bool,
}
impl InitializationGuard {
    pub(super) fn finish(&mut self, success: bool) {
        self.completed = true;
        if !success {
            self.diagnostics
                .initialization_failed
                .fetch_add(1, Ordering::Relaxed);
        }
    }
}
impl Drop for InitializationGuard {
    fn drop(&mut self) {
        self.diagnostics
            .initializing
            .fetch_sub(1, Ordering::Relaxed);
        if !self.completed {
            self.diagnostics
                .initialization_cancelled
                .fetch_add(1, Ordering::Relaxed);
        }
    }
}
struct AcquisitionGuard<'a>(&'a AtomicUsize);
impl Drop for AcquisitionGuard<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

#[derive(Clone)]
pub(crate) struct RequestPool {
    inner: SqlxPool,
    pub(super) profile: ConnectionProfile,
    billing_checkouts: Arc<tokio::sync::Semaphore>,
    backend: DatabaseBackend,
    diagnostics: Arc<PoolDiagnostics>,
    pub(super) group_reads: Arc<super::queued_reads::GroupReads>,
    pub(super) dispatch_reads: Arc<super::queued_reads::DispatchReads>,
    // Scoped thread totals and native window summaries share one slot.
    // Reserve the other observation slot for ordinary reads.
    pub(super) long_read: Arc<tokio::sync::Semaphore>,
    pub(super) scoped_threads: Arc<ScopedThreads>,
}

type ThreadScope = (uuid::Uuid, uuid::Uuid, Arc<str>);

// Keep only identities, never query results. The mutex protects admission and
// cancellation, not the wait for a connection or any database work.
#[derive(Default)]
pub(super) struct ScopedThreads(std::sync::Mutex<std::collections::HashSet<ThreadScope>>);

pub(super) struct ThreadRead<'a>(&'a ScopedThreads, ThreadScope);

impl ScopedThreads {
    // Admit two waves of up to 32 independent lookups. This bounds retained
    // identities and FIFO waiters; it does not increase DB concurrency.
    const CAPACITY: usize = 64;

    pub(super) fn enter(
        &self,
        tenant: uuid::Uuid,
        key: uuid::Uuid,
        thread: &str,
    ) -> Result<ThreadRead<'_>, AppError> {
        let scope = (tenant, key, Arc::<str>::from(thread));
        let mut active = self.0.lock().unwrap_or_else(|e| e.into_inner());
        if active.len() >= Self::CAPACITY || !active.insert(scope.clone()) {
            return Err(AppError::Overloaded);
        }
        Ok(ThreadRead(self, scope))
    }

    #[cfg(test)]
    pub(super) fn len(&self) -> usize {
        self.0.lock().unwrap_or_else(|e| e.into_inner()).len()
    }
}

impl Drop for ThreadRead<'_> {
    fn drop(&mut self) {
        let Self(reads, scope) = self;
        reads
            .0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(scope);
    }
}

impl fmt::Debug for RequestPool {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.inner.fmt(formatter)
    }
}

impl From<SqlxPool> for RequestPool {
    fn from(inner: SqlxPool) -> Self {
        let backend = if inner.connect_options().database_url.scheme() == "sqlite" {
            DatabaseBackend::Sqlite
        } else {
            DatabaseBackend::PostgreSql
        };
        Self {
            billing_checkouts: Arc::new(tokio::sync::Semaphore::new(
                inner.options().get_max_connections() as usize,
            )),
            inner,
            backend,
            profile: ConnectionProfile::Serve,
            diagnostics: PoolDiagnostics::new("unclassified"),
            group_reads: Default::default(),
            dispatch_reads: Default::default(),
            long_read: Arc::new(tokio::sync::Semaphore::new(1)),
            scoped_threads: Default::default(),
        }
    }
}

// Both summary consumers have a 15s read budget. Include PG mode/scope
// lookups and admission in that same interval, even if a proxy hides a reset.
pub(super) struct SummaryRead<'a> {
    pool: &'a RequestPool,
    deadline: Option<tokio::time::Instant>,
}

impl SummaryRead<'_> {
    pub(super) async fn wait<T, E: Into<AppError>>(
        &self,
        read: impl Future<Output = Result<T, E>>,
    ) -> Result<T, AppError> {
        match self.deadline {
            Some(end) => tokio::time::timeout_at(end, read)
                .await
                .map_err(|_| AppError::Overloaded)?,
            None => read.await,
        }
        .map_err(Into::into)
    }

    pub(super) async fn fetch_all(
        &self,
        query: sqlx::query::Query<'_, Any, sqlx::any::AnyArguments>,
    ) -> Result<Vec<AnyRow>, AppError> {
        if self.deadline.is_none() {
            return Ok(query.fetch_all(self.pool).await?);
        }
        // Queue before checkout. The direct executor owns the PG socket:
        // dropping this future on timeout or disconnect cancels the read.
        self.wait(async {
            let _permit = self
                .pool
                .long_read
                .acquire()
                .await
                .map_err(|_| AppError::Overloaded)?;
            query.fetch_all(self.pool).await.map_err(|error| {
                if crate::error::sqlx_error_kind(&error) == "query_cancelled" {
                    AppError::Overloaded
                } else {
                    error.into()
                }
            })
        })
        .await
    }
}

impl RequestPool {
    pub(super) fn summary_read(&self) -> SummaryRead<'_> {
        SummaryRead {
            pool: self,
            deadline: matches!(self.backend, DatabaseBackend::PostgreSql)
                .then(|| tokio::time::Instant::now() + std::time::Duration::from_secs(15)),
        }
    }

    pub(super) fn configured(
        mut self,
        profile: ConnectionProfile,
        diagnostics: Arc<PoolDiagnostics>,
    ) -> Self {
        self.profile = profile;
        self.diagnostics = diagnostics;
        self
    }
    pub(super) fn diagnostics(&self) -> &Arc<PoolDiagnostics> {
        &self.diagnostics
    }
    #[cfg(test)]
    pub(crate) async fn connect(url: &str) -> Result<Self, sqlx::Error> {
        SqlxPool::connect(url).await.map(Self::from)
    }

    pub(super) fn try_acquire(&self) -> Option<RequestConnection> {
        self.inner.try_acquire().map(|connection| {
            RequestConnection::new(connection, self.backend, self.diagnostics.clone())
        })
    }

    pub(crate) async fn acquire(&self) -> Result<RequestConnection, sqlx::Error> {
        self.diagnostics.waiters.fetch_add(1, Ordering::Relaxed);
        let _waiting = AcquisitionGuard(&self.diagnostics.waiters);
        self.inner.acquire().await.map(|connection| {
            RequestConnection::new(connection, self.backend, self.diagnostics.clone())
        })
    }

    // Pool timeout means no application SQL was sent. Direct Executor callers
    // need the same cancellable PostgreSQL wait as auth/write acquisition;
    // retrying an executing query here would risk duplicate financial writes.
    async fn acquire_for_executor(&self) -> Result<RequestConnection, sqlx::Error> {
        if !matches!(self.backend, DatabaseBackend::PostgreSql) {
            return self.acquire().await;
        }
        self.acquire_queued("executor_acquire").await
    }

    pub(super) async fn acquire_queued(
        &self,
        operation: &'static str,
    ) -> Result<RequestConnection, sqlx::Error> {
        // Dashboard reads must not outlive the normal SQLx checkout budget
        // when PostgreSQL has no free sessions. Forwarding keeps its FIFO turn.
        if matches!(self.profile, ConnectionProfile::Observation) {
            return self.acquire().await;
        }
        self.wait_for_connection(operation, false).await
    }

    pub(super) async fn acquire_forwarding_billing(
        &self,
    ) -> Result<RequestConnection, sqlx::Error> {
        self.wait_for_connection("write_transaction", true).await
    }

    async fn wait_for_connection(
        &self,
        operation: &'static str,
        billing: bool,
    ) -> Result<RequestConnection, sqlx::Error> {
        self.diagnostics.waiters.fetch_add(1, Ordering::Relaxed);
        let _waiting = AcquisitionGuard(&self.diagnostics.waiters);
        let started = tokio::time::Instant::now();
        let budget = self.options().get_acquire_timeout();
        let mut observations = 0_u64;
        loop {
            // A coalesced candidate/detail read can unblock a whole cohort.
            // Keep at most one pool-width of forwarding checkouts ahead of it.
            // The permit covers only the pre-SQL wait, never BEGIN or dispatch.
            let mut acquire = std::pin::pin!(async {
                let _slot = if billing {
                    Some(tokio::select! {
                        permit = self.billing_checkouts.acquire() => permit.map_err(|_| sqlx::Error::PoolClosed)?,
                        _ = self.inner.close_event() => return Err(sqlx::Error::PoolClosed),
                    })
                } else {
                    None
                };
                self.inner.acquire_waiting_for_slot().await
            });
            loop {
                // The observation timer borrows the same future. Only an actual
                // setup timeout may restart acquisition, never a queue tick.
                let retry = match tokio::time::timeout(budget, &mut acquire).await {
                    Err(_) => false,
                    Ok(Err(sqlx::Error::PoolTimedOut)) => true,
                    Ok(result) => {
                        return result.map(|connection| {
                            RequestConnection::new(
                                connection,
                                self.backend,
                                self.diagnostics.clone(),
                            )
                        });
                    }
                };
                observations += 1;
                if self.diagnostics.report_wait(observations, retry, budget) {
                    tracing::warn!(
                        active_pooled_transactions = self.inner.active_transactions(),
                        pool_label = self.diagnostics.label,
                        "database pooled transaction ownership"
                    );
                    self.diagnostics.observe_phases();
                    let (waiters, initializing, cancelled, failed, returned, discarded) =
                        self.diagnostics.snapshot();
                    tracing::warn!(
                        pool_label = self.diagnostics.label,
                        pool_acquire_waiters = waiters,
                        pool_session_initializing = initializing,
                        pool_session_initialization_cancelled = cancelled,
                        pool_session_initialization_failed = failed,
                        pool_return_callbacks = returned,
                        pool_protocol_discards = discarded,
                        operation,
                        request_id = crate::api::current_proxy_request_id()
                            .map(|id| id.to_string())
                            .as_deref()
                            .unwrap_or("absent"),
                        phase = "acquire",
                        error_kind = if retry { "pool_timeout" } else { "pool_wait" },
                        elapsed_ms = started.elapsed().as_millis() as u64,
                        pool_max = self.options().get_max_connections(),
                        pool_size = self.size(),
                        pool_idle = self.num_idle(),
                        "waiting for PostgreSQL connection before sending SQL"
                    );
                }
                if retry {
                    break;
                }
            }
        }
    }

    pub(crate) async fn begin(&self) -> Result<Transaction<'static, Any>, sqlx::Error> {
        let connection = self.acquire().await?;
        let mut phase = self.diagnostics.begin();
        let result = Transaction::begin(connection.into_pool(), None).await;
        phase.finish(result.is_ok());
        result
    }

    pub(crate) async fn begin_with(
        &self,
        statement: impl SqlSafeStr,
    ) -> Result<Transaction<'static, Any>, sqlx::Error> {
        let connection = self.acquire().await?;
        let mut phase = self.diagnostics.begin();
        let result =
            Transaction::begin(connection.into_pool(), Some(statement.into_sql_str())).await;
        phase.finish(result.is_ok());
        result
    }

    pub(crate) fn options(&self) -> &AnyPoolOptions {
        self.inner.options()
    }
    pub(crate) fn connect_options(&self) -> Arc<AnyConnectOptions> {
        self.inner.connect_options()
    }
    pub(super) fn active_transactions(&self) -> usize {
        self.inner.active_transactions()
    }

    pub(crate) fn size(&self) -> u32 {
        self.inner.size()
    }
    pub(crate) fn num_idle(&self) -> usize {
        self.inner.num_idle()
    }
    pub(crate) fn is_closed(&self) -> bool {
        self.inner.is_closed()
    }
    pub(crate) async fn close(&self) {
        self.inner.close().await
    }
}

impl<'pool> Executor<'pool> for &'pool RequestPool {
    type Database = Any;

    fn fetch_many<'e, 'q: 'e, E>(
        self,
        query: E,
    ) -> BoxStream<'e, Result<Either<AnyQueryResult, AnyRow>, sqlx::Error>>
    where
        'pool: 'e,
        E: 'q + Execute<'q, Any>,
    {
        // Yield directly like SQLx's pool executor. The stream owns the
        // checkout until EOF; cancellation drops the unfinished connection.
        Box::pin(sqlx_core::try_stream! {
            let mut connection = self.acquire_for_executor().await?;
            connection.query_phase(true);
            {
                let mut rows = (&mut *connection).fetch_many(query);
                while let Some(row) = rows.try_next().await? {
                    r#yield!(row);
                }
            }
            connection.finish();
            Ok(())
        })
    }

    fn fetch_optional<'e, 'q: 'e, E>(
        self,
        query: E,
    ) -> BoxFuture<'e, Result<Option<AnyRow>, sqlx::Error>>
    where
        'pool: 'e,
        E: 'q + Execute<'q, Any>,
    {
        Box::pin(async move {
            let mut connection = self.acquire_for_executor().await?;
            connection.query_phase(false);
            let row = (&mut *connection).fetch_optional(query).await?;
            connection.finish();
            Ok(row)
        })
    }

    fn prepare_with<'e>(
        self,
        sql: SqlStr,
        parameters: &'e [AnyTypeInfo],
    ) -> BoxFuture<'e, Result<AnyStatement, sqlx::Error>>
    where
        'pool: 'e,
    {
        Box::pin(async move {
            let mut connection = self.acquire_for_executor().await?;
            connection.query_phase(false);
            let statement = (&mut *connection).prepare_with(sql, parameters).await?;
            connection.finish();
            Ok(statement)
        })
    }
}

#[cfg(test)]
mod http1_cancel_tests;
#[cfg(test)]
mod summary_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use sqlx::Row;
    use std::time::Duration;

    #[test]
    fn scoped_reads_bound_waiters_and_release_each_identity_independently() {
        let reads = ScopedThreads::default();
        let tenant = uuid::Uuid::now_v7();
        let key = uuid::Uuid::now_v7();
        let first = reads.enter(tenant, key, "same").unwrap();
        let _other_key = reads.enter(tenant, uuid::Uuid::now_v7(), "same").unwrap();
        let _other_tenant = reads.enter(uuid::Uuid::now_v7(), key, "same").unwrap();
        let queued: Vec<_> = (3..ScopedThreads::CAPACITY)
            .map(|i| reads.enter(tenant, key, &i.to_string()).unwrap())
            .collect();
        assert_eq!(reads.len(), ScopedThreads::CAPACITY);
        assert!(matches!(
            reads.enter(tenant, key, "extra"),
            Err(AppError::Overloaded)
        ));
        drop(first);
        let _replacement = reads.enter(tenant, key, "extra").unwrap();
        drop(queued);
        assert_eq!(reads.len(), 3);
        assert!(reads.enter(tenant, key, "same").is_ok());
    }

    #[tokio::test]
    async fn postgres_any_statement_cache_respects_zero_and_eviction_on_one_backend() {
        let Ok(url) = std::env::var("MTC_TEST_POSTGRES_URL") else {
            return;
        };
        sqlx::any::install_default_drivers();
        for (scheme, capacity) in [("postgres", "0"), ("postgresql", "00"), ("postgres", "2")] {
            let mut endpoint = url::Url::parse(&url).unwrap();
            endpoint.set_scheme(scheme).unwrap();
            endpoint
                .query_pairs_mut()
                .append_pair("statement-cache-capacity", "1")
                .append_pair("statement-cache-capacity", capacity);
            let pool = AnyPoolOptions::new()
                .max_connections(1)
                .connect(endpoint.as_str())
                .await
                .unwrap();
            // pg_prepared_statements is session-local. Keep a single checkout
            // and inspect the server, not Any's default cached_statements_size().
            let mut conn = pool.acquire().await.unwrap();
            for n in 0..12_i64 {
                let one: i64 = sqlx::query_scalar("SELECT $1::bigint /* mtc_cache_one */")
                    .bind(n)
                    .fetch_one(&mut *conn)
                    .await
                    .unwrap();
                assert_eq!(one, n);
                let all: Vec<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                    "SELECT $1::bigint /* mtc_cache_many_{n} */"
                )))
                .bind(n)
                .fetch_all(&mut *conn)
                .await
                .unwrap();
                assert_eq!(all, [n]);
                sqlx::query("SELECT $1::bigint /* mtc_cache_transient */")
                    .bind(n)
                    .persistent(false)
                    .execute(&mut *conn)
                    .await
                    .unwrap();
            }
            let counts: (i64, i64) = sqlx::query_as(
                "SELECT count(*), count(*) FILTER (WHERE statement LIKE '%mtc_cache_transient%')
                 FROM pg_prepared_statements WHERE statement LIKE 'SELECT $1::bigint /* mtc_cache_%'",
            )
            .persistent(false)
            .fetch_one(&mut *conn)
            .await
            .unwrap();
            assert_eq!(counts, (capacity.parse::<i64>().unwrap(), 0));
        }
    }

    #[tokio::test]
    async fn postgres_paused_returning_stream_retains_transaction_until_drop_but_execute_commits() {
        let Ok(url) = std::env::var("MTC_TEST_POSTGRES_URL") else {
            return;
        };
        sqlx::any::install_default_drivers();
        let pool = RequestPool::from(
            AnyPoolOptions::new()
                .max_connections(1)
                .connect(&url)
                .await
                .unwrap(),
        );
        let observer = AnyPoolOptions::new()
            .max_connections(1)
            .connect(&url)
            .await
            .unwrap();
        let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&pool)
            .await
            .unwrap();
        sqlx::raw_sql("CREATE TEMP TABLE executor_consume_probe(n BIGINT); CREATE FUNCTION pg_temp.executor_consume_trigger() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN PERFORM pg_advisory_xact_lock(NEW.n); RETURN NEW; END $$; CREATE TRIGGER executor_consume_trigger BEFORE INSERT ON executor_consume_probe FOR EACH ROW EXECUTE FUNCTION pg_temp.executor_consume_trigger();").execute(&pool).await.unwrap();
        let key = (uuid::Uuid::now_v7().as_u128() & i64::MAX as u128) as i64;
        let mut rows = sqlx::Executor::fetch_many(&pool, sqlx::query("INSERT INTO executor_consume_probe SELECT $1 FROM generate_series(1,256) RETURNING repeat('x',65536)").bind(key));
        assert!(rows.try_next().await.unwrap().is_some());
        assert_eq!(pool.diagnostics.direct_owned.load(Ordering::Relaxed), 1);
        assert_eq!(pool.diagnostics.direct_stream.load(Ordering::Relaxed), 1);
        let held: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM pg_locks WHERE pid=$1 AND locktype='advisory' AND granted",
        )
        .bind(pid)
        .fetch_one(&observer)
        .await
        .unwrap();
        assert!(
            held > 0,
            "paused consumer must expose the trigger transaction while its RETURNING output is not drained"
        );
        drop(rows);
        assert_eq!(pool.diagnostics.direct_owned.load(Ordering::Relaxed), 0);
        assert_eq!(pool.diagnostics.direct_stream.load(Ordering::Relaxed), 0);
        assert_eq!(pool.diagnostics.cancel_detached.load(Ordering::Relaxed), 1);
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let present: i64 =
                    sqlx::query_scalar("SELECT COUNT(*) FROM pg_stat_activity WHERE pid=$1")
                        .bind(pid)
                        .fetch_one(&observer)
                        .await
                        .unwrap();
                if present == 0 {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("cancelled stream closes its owned backend without replay");
        // A fully consumed execute has a different boundary: ReadyForQuery must
        // be consumed before the connection can be returned for reuse.
        let committed_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&pool)
            .await
            .unwrap();
        sqlx::raw_sql("CREATE TEMP TABLE executor_execute_probe(n BIGINT)")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("INSERT INTO executor_execute_probe VALUES ($1)")
            .bind(key)
            .execute(&pool)
            .await
            .unwrap();
        let state: String = sqlx::query_scalar("SELECT state FROM pg_stat_activity WHERE pid=$1")
            .bind(committed_pid)
            .fetch_one(&observer)
            .await
            .unwrap();
        assert_eq!(
            state, "idle",
            "completed execute must not leave an idle transaction"
        );
        let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM executor_execute_probe")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(
            count, 1,
            "SQL executes once despite cancellation of the earlier stream"
        );
        pool.close().await;
        observer.close().await;
        super::return_health_tests::postgres_return_health_timeout_releases_slot(&url).await;
    }

    #[tokio::test(start_paused = true)]
    async fn queue_wait_reports_share_one_window_per_pool() {
        let first = PoolDiagnostics::default();
        let second = PoolDiagnostics::default();
        let interval = Duration::from_millis(37);
        assert!(first.report_wait(1, false, interval));
        assert!(first.report_wait(2, true, interval));
        assert!(!first.report_wait(1, false, interval));
        assert!(second.report_wait(1, false, interval));
        tokio::time::advance(interval).await;
        assert!(first.report_wait(6, false, interval));
    }

    #[tokio::test]
    async fn diagnostics_distinguish_cancelled_session_initialization_from_slot_waiting() {
        sqlx::any::install_default_drivers();
        let diagnostics = PoolDiagnostics::new("raw-persistence");
        let paused = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let initialization_diagnostics = diagnostics.clone();
        let pause_initialization = paused.clone();
        let inner = AnyPoolOptions::new()
            .min_connections(0)
            .max_connections(1)
            .acquire_timeout(Duration::from_millis(20))
            .after_connect(move |_connection, _| {
                let mut initialization = initialization_diagnostics.initializing();
                let paused = pause_initialization.clone();
                Box::pin(async move {
                    if paused.load(Ordering::Relaxed) {
                        std::future::pending::<()>().await;
                    }
                    initialization.finish(true);
                    Ok(())
                })
            })
            .connect_lazy("sqlite::memory:")
            .unwrap();
        let pool =
            RequestPool::from(inner).configured(ConnectionProfile::Serve, diagnostics.clone());
        assert!(matches!(
            pool.acquire().await,
            Err(sqlx::Error::PoolTimedOut)
        ));
        assert!(matches!(
            tokio::time::timeout(
                Duration::from_secs(2),
                pool.inner.acquire_waiting_for_slot()
            )
            .await
            .expect("an unresponsive after_connect must retain the setup deadline"),
            Err(sqlx::Error::PoolTimedOut)
        ));
        let (waiting, initializing, cancelled, failed, _, _) = diagnostics.snapshot();
        assert_eq!((waiting, initializing, failed), (0, 0, 0));
        assert!(
            cancelled > 0,
            "cancelled after-connect work is distinct from held slots"
        );
        paused.store(false, Ordering::Relaxed);
        let connection = pool.acquire().await.unwrap();
        connection.finish();
        assert_eq!(diagnostics.snapshot().0, 0);
        pool.close().await;
    }

    async fn held_test_pool() -> (RequestPool, RequestConnection) {
        sqlx::any::install_default_drivers();
        let inner = AnyPoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        let mut pool = RequestPool::from(inner);
        sqlx::query("CREATE TABLE executions (n BIGINT NOT NULL)")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("INSERT INTO executions VALUES (0)")
            .execute(&pool)
            .await
            .unwrap();
        // Exercise only the PostgreSQL pre-SQL waiting policy on a real held
        // pool slot; SQL itself stays portable and no PostgreSQL is simulated.
        pool.backend = DatabaseBackend::PostgreSql;
        let held = pool.acquire().await.unwrap();
        (pool, held)
    }

    // Advance only the held-slot wait. SQLite setup and queries use real time.
    async fn assert_still_queued<T>(pool: &RequestPool, pending: &mut tokio::task::JoinHandle<T>) {
        tokio::time::pause();
        let outcome = tokio::time::timeout(pool.options().get_acquire_timeout() * 3, pending).await;
        tokio::time::resume();
        assert!(outcome.is_err());
        assert_eq!(pool.diagnostics.snapshot().0, 1);
    }

    #[tokio::test]
    async fn queued_executor_observes_close_while_only_slot_remains_held() {
        let (pool, mut held) = held_test_pool().await;
        let mut waiter = std::pin::pin!(pool.acquire_for_executor());
        assert!(futures_util::poll!(&mut waiter).is_pending());
        let mut closing = std::pin::pin!(pool.close());
        assert!(futures_util::poll!(&mut closing).is_pending());
        assert!(matches!(
            tokio::time::timeout(Duration::from_secs(2), waiter).await,
            Ok(Err(sqlx::Error::PoolClosed))
        ));
        assert_eq!(pool.diagnostics.snapshot().0, 0);
        held.return_to_pool().await;
        closing.await;
    }

    #[tokio::test]
    async fn forwarding_burst_leaves_a_turn_for_shared_reads_and_cancels_cleanly() {
        let (pool, mut held) = held_test_pool().await;
        let clone = pool.clone();
        let mut first = Box::pin(pool.acquire_forwarding_billing());
        let mut cancelled = Box::pin(clone.acquire_forwarding_billing());
        let mut second = Box::pin(clone.acquire_forwarding_billing());
        let mut reader = Box::pin(pool.acquire_for_executor());
        assert!(futures_util::poll!(&mut first).is_pending());
        assert!(futures_util::poll!(&mut cancelled).is_pending());
        assert!(futures_util::poll!(&mut second).is_pending());
        assert!(futures_util::poll!(&mut reader).is_pending());
        drop(cancelled);
        assert_eq!(pool.diagnostics.snapshot().0, 3);
        held.return_to_pool().await;
        let mut acquired = first.await.unwrap();
        assert!(futures_util::poll!(&mut second).is_pending());
        acquired.return_to_pool().await;
        tokio::time::timeout(Duration::from_secs(2), reader)
            .await
            .expect("shared read queued behind the whole billing burst")
            .unwrap()
            .return_to_pool()
            .await;
        second.await.unwrap().return_to_pool().await;
        assert_eq!(pool.billing_checkouts.available_permits(), 1);
        assert_eq!(pool.diagnostics.snapshot().0, 0);
    }

    #[tokio::test]
    async fn observation_times_out_while_forwarding_keeps_its_fifo_position() {
        let (pool, mut held) = held_test_pool().await;
        let mut dashboard = pool.clone();
        dashboard.profile = ConnectionProfile::Observation;
        let mut first = std::pin::pin!(pool.acquire_for_executor());
        let mut second = std::pin::pin!(pool.acquire_queued("write_transaction"));
        assert!(futures_util::poll!(&mut first).is_pending());
        assert!(futures_util::poll!(&mut second).is_pending());
        // Poll only the older waiter after its timeout. A cancelled and
        // re-created SQLx acquisition would now be behind the younger waiter.
        tokio::time::pause();
        assert!(matches!(
            tokio::time::timeout(
                pool.options().get_acquire_timeout() * 2,
                dashboard.acquire_for_executor()
            )
            .await,
            Ok(Err(sqlx::Error::PoolTimedOut))
        ));
        for _ in 0..2 {
            tokio::time::advance(pool.options().get_acquire_timeout() * 2).await;
            assert!(futures_util::poll!(&mut first).is_pending());
        }
        tokio::time::resume();
        assert_eq!(pool.diagnostics.snapshot().0, 2);
        held.return_to_pool().await;
        let mut acquired = tokio::time::timeout(Duration::from_secs(2), &mut first)
            .await
            .expect("the unpolled younger waiter must not own the slot")
            .unwrap();
        assert_eq!(pool.diagnostics.snapshot().0, 1);
        acquired.return_to_pool().await;
        second.await.unwrap().return_to_pool().await;
        pool.close().await;
    }

    #[tokio::test]
    async fn executor_waits_past_acquire_timeouts_then_executes_only_once() {
        for operation in ["many", "optional", "prepare"] {
            let (pool, mut held) = held_test_pool().await;
            let client = pool.clone();
            let mut pending = tokio::spawn(async move {
                match operation {
                    "many" => {
                        let rows = sqlx::query("UPDATE executions SET n = n + 1 RETURNING n")
                            .fetch_all(&client)
                            .await
                            .unwrap();
                        assert_eq!(rows.len(), 1);
                        assert_eq!(rows[0].get::<i64, _>("n"), 1);
                    }
                    "optional" => {
                        let row = sqlx::query("UPDATE executions SET n = n + 1 RETURNING n")
                            .fetch_optional(&client)
                            .await
                            .unwrap()
                            .unwrap();
                        assert_eq!(row.get::<i64, _>("n"), 1);
                    }
                    _ => {
                        client
                            .prepare(sqlx::AssertSqlSafe("SELECT n FROM executions").into_sql_str())
                            .await
                            .unwrap();
                    }
                }
            });
            assert_still_queued(&pool, &mut pending).await;
            assert_eq!(
                sqlx::query_scalar::<_, i64>("SELECT n FROM executions")
                    .fetch_one(&mut *held)
                    .await
                    .unwrap(),
                0
            );
            held.return_to_pool().await;
            tokio::time::timeout(Duration::from_secs(2), pending)
                .await
                .unwrap()
                .unwrap();
            let actual: i64 = sqlx::query_scalar("SELECT n FROM executions")
                .fetch_one(&pool)
                .await
                .unwrap();
            assert_eq!(actual, if operation == "prepare" { 0 } else { 1 });
            pool.close().await;
        }
    }

    #[tokio::test]
    async fn cancelled_executor_wait_sends_no_sql_and_closed_pool_is_not_retried() {
        let (pool, mut held) = held_test_pool().await;
        let client = pool.clone();
        let mut pending = tokio::spawn(async move {
            sqlx::query("UPDATE executions SET n = n + 1")
                .execute(&client)
                .await
        });
        assert_still_queued(&pool, &mut pending).await;
        pending.abort();
        assert!(pending.await.unwrap_err().is_cancelled());
        assert_eq!(
            pool.diagnostics.snapshot().0,
            0,
            "cancelled waiter is not retained"
        );

        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT n FROM executions")
                .fetch_one(&mut *held)
                .await
                .unwrap(),
            0
        );
        held.return_to_pool().await;
        assert!(matches!(
            sqlx::query("SELECT nonexistent FROM executions")
                .fetch_optional(&pool)
                .await,
            Err(sqlx::Error::Database(_))
        ));
        pool.close().await;
        assert!(matches!(
            sqlx::query("SELECT n FROM executions")
                .fetch_optional(&pool)
                .await,
            Err(sqlx::Error::PoolClosed)
        ));
    }
}

#[cfg(test)]
mod return_health_tests;
