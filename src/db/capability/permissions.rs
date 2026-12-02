//! Operations performed by the schema capability's lifecycle publishers and
//! readers. These checks do not claim to audit unrelated application features.
use super::CapabilityRole;
#[derive(Clone, Debug, serde::Serialize)]
pub struct RelationOperations {
    pub table: &'static str,
    pub operations: &'static [&'static str],
}
pub fn requirements(role: CapabilityRole) -> Vec<RelationOperations> {
    let read = &["SELECT"][..];
    let append = &["SELECT", "INSERT"][..];
    let update = &["SELECT", "UPDATE"][..];
    let publish = &["SELECT", "INSERT", "UPDATE"][..];
    let queue = &["SELECT", "INSERT", "UPDATE", "DELETE"][..];
    let rows = match role {
        CapabilityRole::Gateway => vec![
            ("request_records", publish),
            ("request_record_locators", append),
            ("usage_reservations", publish),
            ("request_events", append),
            ("terminal_projection_outbox", publish),
            ("request_history_state", read),
        ],
        CapabilityRole::PluginCollector => vec![
            ("schema_migrations", read),
            ("plugin_kv", read),
            ("plugin_configurations", read),
            ("application_plugin_head", read),
            ("application_plugin_revisions", read),
            ("application_plugin_candidates", read),
            ("plugin_service_data_snapshots", publish),
        ],
        CapabilityRole::Worker => vec![
            ("request_records", update),
            ("request_record_locators", read),
            ("usage_reservations", update),
            ("request_events", append),
            ("terminal_projection_outbox", queue),
            ("request_history_state", read),
        ],
        CapabilityRole::Control => vec![
            ("request_records", read),
            ("request_record_locators", read),
            ("usage_reservations", read),
            ("request_events", read),
            ("terminal_projection_outbox", read),
            ("request_history_state", read),
        ],
        CapabilityRole::HistoryReader => vec![
            ("request_records", read),
            ("request_events", read),
            ("request_history_state", read),
            ("request_history_baseline_runs", read),
        ],
        CapabilityRole::Maintenance => vec![
            ("schema_migrations", read),
            ("request_records", read),
            ("request_history_state", read),
            ("request_history_baseline_runs", read),
        ],
    };
    rows.into_iter()
        .map(|(table, operations)| RelationOperations { table, operations })
        .collect()
}

/// New relations are required only once their migration is registered.
pub fn requirements_at(role: CapabilityRole, version: i64) -> Vec<RelationOperations> {
    let mut rows = requirements(role);
    if role == CapabilityRole::PluginCollector {
        return rows;
    }
    if version >= 166
        && matches!(
            role,
            CapabilityRole::Gateway | CapabilityRole::Control | CapabilityRole::Worker
        )
    {
        rows.push(RelationOperations {
            table: "upstream_oauth_rejected_generations",
            operations: &["SELECT", "INSERT", "UPDATE"],
        });
    }
    if version >= 167 {
        match role {
            CapabilityRole::Gateway => rows.push(RelationOperations {
                table: "session_routing_terminals",
                operations: &["SELECT", "INSERT", "UPDATE"],
            }),
            CapabilityRole::Worker => rows.push(RelationOperations {
                table: "session_routing_terminals",
                operations: &["SELECT", "DELETE"],
            }),
            _ => {}
        }
    }
    if version >= 168 {
        rows.push(RelationOperations {
            table: "request_identity_claims",
            operations: if matches!(role, CapabilityRole::HistoryReader) {
                &["SELECT"]
            } else {
                &["SELECT", "INSERT"]
            },
        });
        rows.push(RelationOperations {
            table: "exact_import_receipts",
            operations: if matches!(role, CapabilityRole::Maintenance) {
                &["SELECT", "INSERT"]
            } else {
                &["SELECT"]
            },
        });
    }
    rows
}
