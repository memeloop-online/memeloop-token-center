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
    if version >= 178 && matches!(role, CapabilityRole::Worker | CapabilityRole::Control) {
        rows.push(RelationOperations {
            table: "upstream_quota_history",
            operations: if matches!(role, CapabilityRole::Worker) {
                &["SELECT", "INSERT", "UPDATE"]
            } else {
                &["SELECT"]
            },
        });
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
    if version >= 169 {
        rows.push(RelationOperations {
            table: "existing_session_archive_anchors",
            operations: if matches!(role, CapabilityRole::Maintenance) {
                &["SELECT", "INSERT"]
            } else {
                &["SELECT"]
            },
        });
    }
    if (170..172).contains(&version) && matches!(role, CapabilityRole::Control) {
        rows.push(RelationOperations {
            table: "operator_identity_links",
            operations: &["SELECT", "INSERT", "DELETE"],
        });
    }
    if version >= 171 && matches!(role, CapabilityRole::Control) {
        rows.push(RelationOperations {
            table: "operator_browser_sessions",
            operations: &["SELECT", "INSERT", "DELETE"],
        });
    }
    if version >= 172 && matches!(role, CapabilityRole::Control) {
        rows.push(RelationOperations {
            table: "operator_human_grants",
            // PostgreSQL locking reads during refresh admission require UPDATE.
            operations: &["SELECT", "INSERT", "UPDATE", "DELETE"],
        });
    }
    rows
}

/// Additional operations of the verified forward started-duty track.
pub fn started_duty_requirements(role: CapabilityRole) -> Vec<RelationOperations> {
    let reader = matches!(
        role,
        CapabilityRole::Control | CapabilityRole::HistoryReader
    );
    vec![
        RelationOperations {
            table: "request_started_event_duties",
            operations: if reader {
                &["SELECT"]
            } else {
                &["SELECT", "INSERT", "UPDATE", "DELETE"]
            },
        },
        RelationOperations {
            table: "request_started_duty_receipt",
            operations: if reader {
                &["SELECT"]
            } else {
                &["SELECT", "UPDATE"]
            },
        },
        RelationOperations {
            table: "request_started_duty_scan",
            operations: if reader {
                &["SELECT"]
            } else {
                &["SELECT", "UPDATE"]
            },
        },
    ]
}
