pub(crate) mod allocation;
mod clickhouse;
mod contract;
pub(crate) mod delivery;
pub(crate) mod event_original;
pub(crate) mod exact_native;
pub mod migration;
mod monitoring;
mod native_collections;
pub(crate) mod native_original;
mod query;
mod session_tasks;
mod sessions;
mod statistics;
mod target;
pub(crate) use statistics::StatisticsAccumulator;
pub(crate) use target::HistoryTargetIdentity;
mod usage;

pub use clickhouse::ClickHouse;
pub use contract::*;
pub use query::*;
pub(crate) use session_tasks::ThreadUsage;

pub(crate) const READ_MODEL_VERSION: i64 = 6;

pub const SCHEMA: &str = include_str!("schema.sql");

#[cfg(test)]
mod tests;

pub(crate) use sessions::SessionDirectory;

/// A full identity and existing revision; never allocates a revision.
#[derive(Clone, Debug, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ExactHistoryExport {
    pub identity: HistoryIdentity,
    pub revision: i64,
}
// Preserve the existing event command and its callers.
pub(crate) type ExactEventExport = ExactHistoryExport;

impl ExactHistoryExport {
    pub(crate) fn matches(&self, row: &HistorySnapshot) -> bool {
        row.identity == self.identity && row.revision == self.revision
    }
}
