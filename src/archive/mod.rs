#[cfg(test)]
pub(crate) mod multipart_test_gate;
#[cfg(test)]
pub(crate) mod retry_test_gate;
use std::{sync::Arc, time::Duration};

use object_store::ObjectStore;

#[cfg(test)]
use std::pin::Pin;

#[cfg(test)]
use crate::{
    config::{ArchiveBackend, Config},
    error::AppError,
};
#[cfg(test)]
use bytes::Bytes;
#[cfg(test)]
use futures_util::{Stream, TryStreamExt, stream};
#[cfg(test)]
use object_store::{ObjectStoreExt, PutPayload, memory::InMemory, path::Path};

mod backend;
#[cfg(test)]
pub(crate) use backend::set_backend_defaults_for_test;
pub mod cache_command;
mod carrier_ownership;
mod cas;
pub(crate) mod compressed;
mod conversation;
mod conversation_stream;
mod cutover;
mod download;
mod durable_roots;
mod history_roots;
mod memory_transport;
mod multipart;
mod objects;
mod path;
mod quota_reset_receipts;
mod raw_cache;
mod raw_capture;
mod raw_reader_authority;
pub(crate) mod request_source_recovery;
mod write_observation;
pub(crate) use raw_capture::RawPublicationSettlement;
pub use raw_reader_authority::{CanonicalRawProof, RawReaderAuthority};
#[cfg(test)]
mod raw_capture_tests;
mod readiness;
mod routing;

/// A reserved locator namespace, including malformed members. Never fall
/// through to a legacy object read based on a parse failure.
pub(crate) fn has_backend_qualified_locator_prefix(locator: &str) -> bool {
    has_qualified_cas_prefix(locator) || locator.starts_with(routing::LEGACY_STAGING_PREFIX)
}

pub(crate) fn has_qualified_cas_prefix(locator: &str) -> bool {
    locator.starts_with(routing::LEGACY_QUALIFIED_CAS_PREFIX)
}
pub(crate) use routing::TrustedArchiveWriteScope;
#[cfg(test)]
mod routing_tests;
#[cfg(test)]
mod rustfs_contract_tests;
pub(crate) mod scratch_scope;
mod semantic_manifest;
mod semantic_publication;
pub(crate) mod semantic_reader;
mod semantic_view;
pub(crate) use semantic_publication::SemanticBindingProof;
pub use semantic_publication::{SemanticArchiveAuthority, SemanticPublication};
pub(crate) use semantic_view::SemanticViewPage;
mod session_body_archive;
pub(crate) use session_body_archive::same_raw_bytes;
mod staging;
mod supplier_summary;
mod terminal_receipts;
pub(crate) use terminal_receipts::{TERMINAL_RECEIPT_READ_LIMIT, valid_receipt_namespace};
mod text;

pub(crate) use carrier_ownership::CarrierObjectOwner;
pub use cas::CasArchiveObject;
pub use conversation::{
    ConversationBodyReference, ConversationManifest, ConversationMedia, ConversationPrefix,
    RawConversationCapture, RawConversationFormat,
};
pub use download::ArchiveDownload;
#[cfg(test)]
use download::{validate_download_range, verified_download_stream};
pub use history_roots::HistoryArchiveRoot;
pub(crate) use multipart::ARCHIVE_MULTIPART_PART_BYTES;
pub use multipart::{ArchiveWriter, StagedArchiveObject};
#[cfg(test)]
use path::content_location;
pub(crate) use path::is_tenant_cas_location;
pub use raw_cache::CacheFifoPass;
pub use raw_capture::{RawResponseAttempt, RawResponseAttemptCapture};
pub use semantic_manifest::{
    SemanticAtomBody, SemanticCoverage, SemanticCoverageState, SemanticHead, SemanticInstancePage,
    SemanticManifestV2, SemanticNode, SemanticTurnInstance,
};
pub(crate) use session_body_archive::PreparedSessionBody;
pub use staging::{ArchiveStagingObjectStore, StagingCleanupScope};

#[derive(Clone)]
pub struct ArchiveStore {
    terminal_scope: Option<Arc<[String]>>,
    inner: Arc<dyn ObjectStore>,
    bound_objects: Option<routing::BoundObjectBackend>,
    staging_objects: Option<routing::BoundObjectBackend>,
    legacy_staging: Option<std::sync::Arc<dyn object_store::ObjectStore>>,
    historical_objects: Option<routing::BoundObjectBackend>,
    write_rules: Arc<routing::ArchiveWriteRules>,
    readiness: Arc<tokio::sync::Mutex<ReadinessCache>>,
    reader_readiness: Arc<tokio::sync::Mutex<ReadinessCache>>,
    readiness_path: object_store::path::Path,
    readiness_deadline: Duration,
    readiness_metrics: Arc<readiness::ReadinessMetrics>,
    write_observations: Arc<write_observation::WriteObservations>,
}

struct ReadinessCache {
    last_success_at: Option<tokio::time::Instant>,
    failure_grace_until: Option<tokio::time::Instant>,
    next_check_at: Option<tokio::time::Instant>,
    refresh_jitter: Duration,
}

impl Default for ReadinessCache {
    fn default() -> Self {
        Self {
            last_success_at: None,
            failure_grace_until: None,
            next_check_at: None,
            refresh_jitter: readiness::refresh_jitter(uuid::Uuid::now_v7().as_u128() as u64),
        }
    }
}

#[cfg(test)]
mod compressed_tests;
#[cfg(test)]
mod tests;

#[cfg(test)]
mod scoped_routing_contract_tests;
