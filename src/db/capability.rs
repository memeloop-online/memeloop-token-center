//! Versioned, binary-owned schema capabilities. Reports are observations, never
//! authorization tokens or substitutes for migration ledger entries.
use serde::{Deserialize, Serialize};
pub(super) mod catalog;
pub(super) mod exact_import;
mod history;
pub mod permissions;
mod sqlite;
#[cfg(test)]
mod tests;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CapabilityRole {
    Gateway,
    Control,
    Worker,
    HistoryReader,
    Maintenance,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SchemaTrack {
    Legacy163,
    Linear164,
    Linear165,
    Linear166,
    Linear167,
    Linear168,
    Linear169,
    Linear170,
    Linear171,
    Linear172,
    Linear173,
    Linear174,
    Linear175,
    Linear176,
    Linear177,
    Linear178,
    Linear179,
    StartedDuty { generation: i64 },
}
impl SchemaTrack {
    pub(crate) fn linear_generation(&self) -> i64 {
        match self {
            Self::Legacy163 => 163,
            Self::Linear164 => 164,
            Self::Linear165 => 165,
            Self::Linear166 => 166,
            Self::Linear167 => 167,
            Self::Linear168 => 168,
            Self::Linear169 => 169,
            Self::Linear170 => 170,
            Self::Linear171 => 171,
            Self::Linear172 => 172,
            Self::Linear173 => 173,
            Self::Linear174 => 174,
            Self::Linear175 => 175,
            Self::Linear176 => 176,
            Self::Linear177 => 177,
            Self::Linear178 => 178,
            Self::Linear179 => 179,
            Self::StartedDuty { generation } => *generation,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct ColumnContract {
    pub table: &'static str,
    pub name: &'static str,
    pub postgres_type: &'static str,
    pub nullable: bool,
}
#[derive(Clone, Debug, Serialize)]
pub struct CapabilityNode {
    pub id: &'static str,
    pub semantic_version: &'static str,
    pub prerequisites: &'static [&'static str],
    pub migration_source_digest: String,
    pub columns: Vec<ColumnContract>,
}
#[derive(Clone, Debug, Serialize)]
pub struct CapabilityManifest {
    pub format_version: u32,
    pub role_operations: Vec<(CapabilityRole, Vec<permissions::RelationOperations>)>,
    pub nodes: Vec<CapabilityNode>,
}
#[derive(Clone, Debug, Serialize)]
pub struct CatalogSignature {
    pub object: String,
    pub signature: String,
}
#[derive(Clone, Debug, Serialize)]
pub struct CapabilityReport {
    pub manifest_digest: String,
    pub database_identity: String,
    pub role: CapabilityRole,
    pub track: SchemaTrack,
    pub object_signatures: Vec<CatalogSignature>,
    pub available_capabilities: Vec<String>,
    pub verified_at: i64,
}
impl CapabilityManifest {
    pub fn digest(&self) -> Result<String, serde_json::Error> {
        serde_json::to_vec(self).map(|bytes| blake3::hash(&bytes).to_hex().to_string())
    }
}
/// Static source authority; deployment configuration cannot replace it.
pub fn manifest() -> CapabilityManifest {
    let version = crate::db::migrations::POSTGRES_MIGRATIONS
        .last()
        .expect("PostgreSQL migration catalog")
        .version;
    CapabilityManifest {
        format_version: 1,
        role_operations: [
            CapabilityRole::Gateway,
            CapabilityRole::Worker,
            CapabilityRole::Control,
            CapabilityRole::HistoryReader,
            CapabilityRole::Maintenance,
        ]
        .into_iter()
        .map(|role| (role, permissions::requirements_at(role, version)))
        .collect(),
        nodes: vec![
            CapabilityNode {
                id: "schema.legacy163.v1",
                semantic_version: "1.0.0",
                prerequisites: &[],
                migration_source_digest: blake3::hash(include_bytes!(
                    "../../migrations/common/0163_history_event_backfill_cursor.sql"
                ))
                .to_hex()
                .to_string(),
                columns: vec![],
            },
            CapabilityNode {
                id: "proxy.started_pending.v1",
                semantic_version: "1.0.0",
                prerequisites: &["schema.legacy163.v1"],
                migration_source_digest: blake3::hash(include_bytes!(
                    "../../migrations/common/0164_proxy_started_obligation.sql"
                ))
                .to_hex()
                .to_string(),
                columns: vec![ColumnContract {
                    table: "request_records",
                    name: "started_event_pending",
                    postgres_type: "bigint",
                    nullable: false,
                }],
            },
            history::baseline_receipt(),
            exact_import::receipt(),
            CapabilityNode {
                id: "operator.identity_links.v1",
                semantic_version: "1.0.0",
                prerequisites: &["schema.legacy163.v1"],
                migration_source_digest: blake3::hash(include_bytes!(
                    "../../migrations/common/0170_operator_identity_links.sql"
                ))
                .to_hex()
                .to_string(),
                columns: ["link_id", "issuer", "subject", "service_principal_id"]
                    .into_iter()
                    .map(|name| ColumnContract {
                        table: "operator_identity_links",
                        name,
                        postgres_type: "text",
                        nullable: false,
                    })
                    .collect(),
            },
            CapabilityNode {
                id: "operator.browser_sessions.v1",
                semantic_version: "1.0.0",
                prerequisites: &["operator.identity_links.v1"],
                migration_source_digest: blake3::hash(include_bytes!(
                    "../../migrations/common/0171_operator_browser_sessions.sql"
                ))
                .to_hex()
                .to_string(),
                columns: [
                    ("token_hash", "text"),
                    ("payload", "text"),
                    ("expires_at", "bigint"),
                ]
                .into_iter()
                .map(|(name, postgres_type)| ColumnContract {
                    table: "operator_browser_sessions",
                    name,
                    postgres_type,
                    nullable: false,
                })
                .collect(),
            },
            CapabilityNode {
                id: "operator.human_grants.v1",
                semantic_version: "1.0.0",
                prerequisites: &["operator.browser_sessions.v1"],
                migration_source_digest: blake3::hash(include_bytes!(
                    "../../migrations/common/0172_operator_human_grants.sql"
                ))
                .to_hex()
                .to_string(),
                columns: [
                    ("grant_id", false),
                    ("issuer", false),
                    ("selector_kind", false),
                    ("selector_id", false),
                    ("principal_id", false),
                    ("scopes_json", false),
                    ("tenant_external_id", true),
                ]
                .into_iter()
                .map(|(name, nullable)| ColumnContract {
                    table: "operator_human_grants",
                    name,
                    postgres_type: "text",
                    nullable,
                })
                .collect(),
            },
            CapabilityNode {
                id: "archive.existing_session_anchor.v1",
                semantic_version: "1.0.0",
                prerequisites: &["archive.exact_import_receipt.v1"],
                migration_source_digest: blake3::hash(include_bytes!(
                    "../../migrations/common/0169_existing_session_archive_anchor.sql"
                ))
                .to_hex()
                .to_string(),
                columns: [
                    "request_id",
                    "intent_id",
                    "observation_id",
                    "cluster_id",
                    "tenant_id",
                    "principal_id",
                    "key_id",
                    "observation_created_at",
                    "leaf_node_hash",
                    "publication_json",
                ]
                .into_iter()
                .map(|name| ColumnContract {
                    table: "existing_session_archive_anchors",
                    name,
                    postgres_type: if name == "observation_created_at" {
                        "bigint"
                    } else {
                        "text"
                    },
                    nullable: false,
                })
                .collect(),
            },
            CapabilityNode {
                id: "oauth.rejected_generation.v1",
                semantic_version: "1.0.0",
                prerequisites: &["schema.legacy163.v1"],
                migration_source_digest: blake3::hash(include_bytes!(
                    "../../migrations/common/0166_oauth_rejected_generation.sql"
                ))
                .to_hex()
                .to_string(),
                columns: [
                    ("upstream_account_id", "text", false),
                    ("credential_generation", "bigint", false),
                    ("observed_at", "bigint", false),
                    ("verification_started_at", "bigint", true),
                    ("verification_finished_at", "bigint", true),
                    ("verification_error_code", "text", true),
                ]
                .into_iter()
                .map(|(name, postgres_type, nullable)| ColumnContract {
                    table: "upstream_oauth_rejected_generations",
                    name,
                    postgres_type,
                    nullable,
                })
                .collect(),
            },
            CapabilityNode {
                id: "routing.key_pair_signal.v1",
                semantic_version: "1.0.0",
                prerequisites: &["schema.legacy163.v1"],
                migration_source_digest: blake3::hash(include_bytes!(
                    "../../migrations/common/0167_key_overload_routing_signal.sql"
                ))
                .to_hex()
                .to_string(),
                columns: [
                    ("has_explicit_session", "bigint", false),
                    ("key_pair_signal", "text", true),
                    ("key_credential_generation", "bigint", true),
                    ("upstream_credential_generation", "bigint", true),
                    ("upstream_transport_revision", "bigint", true),
                    ("upstream_model", "text", true),
                    ("key_endpoint", "text", true),
                ]
                .into_iter()
                .map(|(name, postgres_type, nullable)| ColumnContract {
                    table: "session_routing_terminals",
                    name,
                    postgres_type,
                    nullable,
                })
                .collect(),
            },
            CapabilityNode {
                id: "model.native_request_window.v1",
                semantic_version: "1.0.0",
                prerequisites: &["schema.legacy163.v1"],
                migration_source_digest: blake3::hash(include_bytes!(
                    "../../migrations/common/0173_request_locator_window.sql"
                ))
                .to_hex()
                .to_string(),
                columns: Vec::new(),
            },
            CapabilityNode {
                id: "history.deferred_request_events.v1",
                semantic_version: "1.0.0",
                prerequisites: &["proxy.started_pending.v1", "model.native_request_window.v1"],
                migration_source_digest: blake3::hash(
                    concat!(
                        include_str!("../../migrations/common/0174_deferred_request_events.sql"),
                        include_str!(
                            "../../migrations/postgres/0174_deferred_request_events_guard.sql"
                        ),
                        include_str!(
                            "../../migrations/sqlite/0174_deferred_request_events_guard.sql"
                        ),
                    )
                    .as_bytes(),
                )
                .to_hex()
                .to_string(),
                // The resumable preparation may stage these columns before ledger 174.
                // The registered capability validates the more exact 174 catalog.
                columns: Vec::new(),
            },
            CapabilityNode {
                id: "history.deferred_archive_events.v1",
                semantic_version: "1.0.0",
                prerequisites: &["history.deferred_request_events.v1"],
                migration_source_digest: blake3::hash(
                    concat!(
                        include_str!("../../migrations/common/0175_deferred_archive_events.sql"),
                        include_str!(
                            "../../migrations/postgres/0175_deferred_archive_events_guard.sql"
                        ),
                        include_str!(
                            "../../migrations/sqlite/0175_deferred_archive_events_guard.sql"
                        ),
                    )
                    .as_bytes(),
                )
                .to_hex()
                .to_string(),
                columns: Vec::new(),
            },
        ],
    }
}

impl CapabilityReport {
    pub fn require(&self, id: &str) -> Result<(), sqlx::Error> {
        if self
            .available_capabilities
            .iter()
            .any(|available| available == id)
        {
            Ok(())
        } else {
            Err(sqlx::Error::Protocol(format!(
                "required capability unavailable: {id}"
            )))
        }
    }
}

/// Separate known Rust conversion receipts without weakening SQL sequence checks.
fn sql_schema_rows(rows: Vec<sqlx::any::AnyRow>) -> Result<Vec<sqlx::any::AnyRow>, sqlx::Error> {
    use sqlx::Row;
    let mut schema = Vec::with_capacity(rows.len());
    for row in rows {
        if !crate::db::migrations::is_data_conversion_receipt(
            row.try_get("version")?,
            &row.try_get::<String, _>("name")?,
        ) {
            schema.push(row);
        }
    }
    Ok(schema)
}

/// PostgreSQL forward authority, independent of the issued migration 164.
fn started_duty_manifest() -> CapabilityManifest {
    let mut manifest = manifest();
    for (role, operations) in &mut manifest.role_operations {
        operations.extend(permissions::started_duty_requirements(*role));
    }
    for node in &mut manifest.nodes {
        if node.id == "proxy.started_pending.v1" {
            node.id = "proxy.started_duty.v1";
            node.migration_source_digest = crate::db::migrations::started_duty::source_digest();
            // The full thin-table catalog is verified by started_duty::verified.
            node.columns.clear();
        }
        if node.id == "history.deferred_request_events.v1" {
            node.prerequisites = &["proxy.started_duty.v1", "model.native_request_window.v1"];
        }
    }
    manifest
}
