//! Source-owned contract for the pending import identity namespace.
use super::*;

pub(super) fn receipt() -> CapabilityNode {
    CapabilityNode {
        id: "archive.exact_import_receipt.v1",
        semantic_version: "1.0.0",
        prerequisites: &["schema.legacy163.v1"],
        migration_source_digest: {
            let mut hash = blake3::Hasher::new();
            hash.update(include_bytes!(
                "../../../migrations/postgres/0168_exact_import_receipt.sql"
            ));
            hash.update(include_bytes!(
                "../../../migrations/sqlite/0168_exact_import_receipt.sql"
            ));
            hash.finalize().to_hex().to_string()
        },
        columns: [
            ("request_id", "text", false),
            ("intent_id", "text", false),
            ("authority_json", "text", false),
            ("authority_sha256", "text", false),
            ("state", "text", false),
            ("created_at", "bigint", false),
            ("activated_at", "bigint", true),
        ]
        .into_iter()
        .map(|(name, postgres_type, nullable)| ColumnContract {
            table: "exact_import_receipts",
            name,
            postgres_type,
            nullable,
        })
        .collect(),
    }
}
