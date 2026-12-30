//! Dedicated history-delivery sockets. Normal request pools are unchanged.
use super::*;

impl Database {
    pub(crate) fn history_delivery_pool(&self) -> Self {
        let mut database = self
            .clone()
            .with_auxiliary_pool_max_connections(1)
            .independent_persistence_pool();
        if matches!(self.backend, DatabaseBackend::Sqlite) {
            return database;
        }
        // Do not inherit the ordinary Serve after_connect hook: it deliberately
        // resets statement/lock timeouts to zero. Every replacement connection
        // on this dedicated pool receives the finite delivery limits instead.
        let options = self.pool.connect_options().as_ref().clone();
        let pool = sqlx::any::AnyPoolOptions::new()
            .min_connections(0)
            .max_connections(1)
            .acquire_timeout(std::time::Duration::from_secs(5))
            .idle_timeout(Some(std::time::Duration::from_secs(60)))
            .max_lifetime(Some(std::time::Duration::from_secs(300)))
            .after_connect(|connection, _| Box::pin(async move {
                sqlx::query("SELECT set_config('application_name','mtc-history-incremental-delivery',false), set_config('statement_timeout','15000',false), set_config('lock_timeout','1000',false), set_config('idle_in_transaction_session_timeout','30000',false), set_config('client_connection_check_interval','1000',false)")
                    .execute(connection).await?;
                Ok(())
            }))
            .connect_lazy_with(options);
        database.pool = super::super::request_pool::RequestPool::from(pool);
        database
    }
}
