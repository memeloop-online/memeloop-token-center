//! SQLite runtime verification uses its own ledger and catalog, never PG roles.
use crate::db::{
    Database, DatabaseBackend,
    migrations::{SQLITE_MIGRATIONS, forward_114},
};
use sqlx::Row;

impl Database {
    pub(in crate::db) async fn verify_sqlite_runtime(&self) -> Result<bool, sqlx::Error> {
        if !matches!(self.backend, DatabaseBackend::Sqlite) {
            return Ok(false);
        }
        let mut tx = self.pool.begin().await?;
        let ledger: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='schema_migrations'",
        )
        .fetch_one(&mut *tx)
        .await?;
        if ledger == 0 {
            return Ok(false);
        }
        let rows = sqlx::query("SELECT version,name FROM schema_migrations ORDER BY version")
            .fetch_all(&mut *tx)
            .await?;
        let rows = super::sql_schema_rows(rows)?;
        // The released #458 contract permits this exact forward replay after 116.
        // It is not a registered migration: require both its ledger identity and DDL.
        let mut canonical_rows = Vec::with_capacity(rows.len());
        for row in rows {
            if forward_114::is_receipt(row.try_get("version")?, &row.try_get::<String, _>("name")?)
            {
                verify_forward_114(&mut tx).await?;
                continue;
            }
            canonical_rows.push(row);
        }
        let rows = canonical_rows;
        let last = rows
            .last()
            .map(|r| r.try_get::<i64, _>("version"))
            .transpose()?;
        if last.is_none_or(|v| v < 166) {
            return Ok(false);
        }
        let migrations: Vec<_> = SQLITE_MIGRATIONS
            .iter()
            .filter(|migration| Some(migration.version) <= last)
            .collect();
        if rows.len() != migrations.len() {
            return Err(sqlx::Error::Protocol(
                "SQLite runtime migration ledger differs".into(),
            ));
        }
        for (row, migration) in rows.iter().zip(migrations) {
            if row.try_get::<i64, _>("version")? != migration.version
                || row.try_get::<String, _>("name")? != migration.name
            {
                return Err(sqlx::Error::Protocol(
                    "SQLite runtime migration identity differs".into(),
                ));
            }
        }
        for table in [
            "request_records",
            "request_record_locators",
            "usage_reservations",
            "request_events",
            "terminal_projection_outbox",
            "request_history_state",
            "request_history_baseline_runs",
        ] {
            let exists: i64 = sqlx::query_scalar(
                "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name=$1",
            )
            .bind(table)
            .fetch_one(&mut *tx)
            .await?;
            if exists != 1 {
                return Err(sqlx::Error::Protocol(
                    "SQLite runtime relation missing".into(),
                ));
            }
        }
        let columns = sqlx::query("PRAGMA table_info(request_records)")
            .fetch_all(&mut *tx)
            .await?;
        let marker = columns
            .iter()
            .find(|r| {
                r.try_get::<String, _>("name")
                    .is_ok_and(|name| name == "started_event_pending")
            })
            .ok_or_else(|| sqlx::Error::Protocol("SQLite runtime started marker missing".into()))?;
        if marker.try_get::<String, _>("type")?.to_uppercase() != "BIGINT"
            || marker.try_get::<i64, _>("notnull")? != 1
            || marker
                .try_get::<Option<String>, _>("dflt_value")?
                .as_deref()
                != Some("0")
        {
            return Err(sqlx::Error::Protocol(
                "SQLite runtime started marker differs".into(),
            ));
        }
        let index:Option<String>=sqlx::query_scalar("SELECT sql FROM sqlite_master WHERE type='index' AND name='request_records_started_pending' AND tbl_name='request_records'").fetch_optional(&mut *tx).await?;
        let normalize = |value: &str| {
            value
                .chars()
                .filter(|c| !c.is_whitespace() && *c != ';')
                .collect::<String>()
                .to_lowercase()
        };
        if index.as_deref().map(normalize)
            != Some(normalize(
                "CREATE INDEX request_records_started_pending ON request_records (created_at, id) WHERE started_event_pending = 1",
            ))
        {
            return Err(sqlx::Error::Protocol(
                "SQLite runtime started index differs".into(),
            ));
        }
        let columns = sqlx::query("PRAGMA table_info(upstream_oauth_rejected_generations)")
            .fetch_all(&mut *tx)
            .await?;
        let node = super::manifest()
            .nodes
            .into_iter()
            .find(|node| node.id == "oauth.rejected_generation.v1")
            .expect("owned capability");
        for expected in node.columns {
            let column = columns
                .iter()
                .find(|row| {
                    row.try_get::<String, _>("name")
                        .is_ok_and(|name| name == expected.name)
                })
                .ok_or_else(|| {
                    sqlx::Error::Protocol("SQLite OAuth evidence column missing".into())
                })?;
            // SQLite TEXT PRIMARY KEY reports notnull=0 despite its key contract.
            let primary = expected.name == "upstream_account_id";
            if column.try_get::<String, _>("type")?.to_lowercase() != expected.postgres_type
                || (primary && column.try_get::<i64, _>("pk")? != 1)
                || (!primary && (column.try_get::<i64, _>("notnull")? == 0) != expected.nullable)
            {
                return Err(sqlx::Error::Protocol(
                    "SQLite OAuth evidence column differs".into(),
                ));
            }
        }
        if last.is_some_and(|v| v >= 167) {
            let columns = sqlx::query("PRAGMA table_info(session_routing_terminals)")
                .fetch_all(&mut *tx)
                .await?;
            let node = super::manifest()
                .nodes
                .into_iter()
                .find(|node| node.id == "routing.key_pair_signal.v1")
                .expect("owned capability");
            for expected in node.columns {
                let column = columns
                    .iter()
                    .find(|row| {
                        row.try_get::<String, _>("name")
                            .is_ok_and(|name| name == expected.name)
                    })
                    .ok_or_else(|| {
                        sqlx::Error::Protocol("SQLite key pair signal column missing".into())
                    })?;
                if column.try_get::<String, _>("type")?.to_lowercase() != expected.postgres_type
                    || (column.try_get::<i64, _>("notnull")? == 0) != expected.nullable
                    || (expected.name == "has_explicit_session"
                        && column
                            .try_get::<Option<String>, _>("dflt_value")?
                            .as_deref()
                            != Some("1"))
                {
                    return Err(sqlx::Error::Protocol(
                        "SQLite key pair signal column differs".into(),
                    ));
                }
            }
        }
        if last.is_some_and(|v| v >= 167) {
            let actual: Option<String> = sqlx::query_scalar("SELECT sql FROM sqlite_master WHERE type='index' AND name='session_routing_terminals_key_pair_idx' AND tbl_name='session_routing_terminals'").fetch_optional(&mut *tx).await?;
            let expected =
                include_str!("../../../migrations/common/0167_key_overload_routing_signal.sql")
                    .split_once("CREATE INDEX")
                    .map(|(_, tail)| format!("CREATE INDEX{tail}"));
            if actual.as_deref().map(normalize) != expected.as_deref().map(normalize) {
                return Err(sqlx::Error::Protocol(
                    "SQLite key pair index differs".into(),
                ));
            }
        }
        if last.is_some_and(|v| v >= 168) {
            super::exact_import::verify_sqlite(&mut tx).await?;
        }
        if last.is_some_and(|v| v >= 169) {
            let sql: Option<String> = sqlx::query_scalar("SELECT sql FROM sqlite_master WHERE type='table' AND name='existing_session_archive_anchors'").fetch_optional(&mut *tx).await?;
            let expected =
                include_str!("../../../migrations/common/0169_existing_session_archive_anchor.sql")
                    .split_once("CREATE TABLE")
                    .map(|(_, s)| format!("CREATE TABLE{s}"));
            if sql.as_deref().map(normalize) != expected.as_deref().map(normalize) {
                return Err(sqlx::Error::Protocol(
                    "SQLite existing session archive anchor differs".into(),
                ));
            }
        }
        for (version, table, source) in [
            (
                170,
                "operator_identity_links",
                include_str!("../../../migrations/common/0170_operator_identity_links.sql"),
            ),
            (
                171,
                "operator_browser_sessions",
                include_str!("../../../migrations/common/0171_operator_browser_sessions.sql"),
            ),
            (
                172,
                "operator_human_grants",
                include_str!("../../../migrations/common/0172_operator_human_grants.sql"),
            ),
        ] {
            if last.is_some_and(|v| v >= version) {
                let actual: Option<String> = sqlx::query_scalar(
                    "SELECT sql FROM sqlite_master WHERE type='table' AND name=$1",
                )
                .bind(table)
                .fetch_optional(&mut *tx)
                .await?;
                let expected = source.split(';').next().unwrap();
                if actual.as_deref().map(normalize) != Some(normalize(expected)) {
                    return Err(sqlx::Error::Protocol(
                        "SQLite operator schema differs".into(),
                    ));
                }
            }
        }
        if last.is_some_and(|version| version >= 173) {
            let actual: Option<String> = sqlx::query_scalar("SELECT sql FROM sqlite_master WHERE type='index' AND name='request_record_locators_created_tenant_id_idx'")
                .fetch_optional(&mut *tx).await?;
            let expected =
                include_str!("../../../migrations/common/0173_request_locator_window.sql");
            if actual.as_deref().map(normalize) != Some(normalize(expected)) {
                return Err(sqlx::Error::Protocol(
                    "SQLite locator window index differs".into(),
                ));
            }
        }
        if last.is_some_and(|version| version >= 174) {
            crate::db::migrations::validate_sqlite_deferred_event_capability(&mut tx).await?;
        }
        if last.is_some_and(|version| version >= 175) {
            crate::db::migrations::validate_sqlite_archive_event_capability(&mut tx).await?;
        }
        if last.is_some_and(|version| version >= 176) {
            let column = sqlx::query(
                r#"SELECT type, "notnull", dflt_value, pk FROM pragma_table_info('archive_staging_attempts') WHERE name='historical_retirement'"#,
            )
            .fetch_optional(&mut *tx)
            .await?;
            let Some(column) = column else {
                return Err(sqlx::Error::Protocol(
                    "SQLite historical retirement column missing".into(),
                ));
            };
            if !column
                .try_get::<String, _>("type")?
                .eq_ignore_ascii_case("TEXT")
                || column.try_get::<i64, _>("notnull")? != 0
                || column.try_get::<Option<String>, _>("dflt_value")?.is_some()
                || column.try_get::<i64, _>("pk")? != 0
            {
                return Err(sqlx::Error::Protocol(
                    "SQLite historical retirement column signature differs".into(),
                ));
            }
        }
        if last.is_some_and(|version| version >= 177) {
            let columns: i64 = sqlx::query_scalar(
                "SELECT COUNT(*) FROM pragma_table_info('model_routes')
                 WHERE name='context_window' AND upper(type)='BIGINT'
                   AND [notnull]=0 AND dflt_value IS NULL AND pk=0",
            )
            .fetch_one(&mut *tx)
            .await?;
            if columns != 1 {
                return Err(sqlx::Error::Protocol(
                    "SQLite model route context window column signature differs".into(),
                ));
            }
        }
        if last.is_some_and(|version| version >= 179) {
            let columns: i64 = sqlx::query_scalar(
                "SELECT COUNT(*) FROM pragma_table_info('request_record_locators')
                 WHERE name='request_bound_receipt' AND upper(type)='TEXT'
                   AND [notnull]=0 AND dflt_value IS NULL AND pk=0",
            )
            .fetch_one(&mut *tx)
            .await?;
            if columns != 1 {
                return Err(sqlx::Error::Protocol(
                    "SQLite request bound receipt column signature differs".into(),
                ));
            }
        }
        tx.commit().await?;
        self.install_schema_track(if last == Some(166) {
            super::SchemaTrack::Linear166
        } else {
            if last == Some(179) {
                super::SchemaTrack::Linear179
            } else if last == Some(178) {
                super::SchemaTrack::Linear178
            } else if last == Some(177) {
                super::SchemaTrack::Linear177
            } else if last == Some(176) {
                super::SchemaTrack::Linear176
            } else if last == Some(175) {
                super::SchemaTrack::Linear175
            } else if last == Some(174) {
                super::SchemaTrack::Linear174
            } else if last == Some(173) {
                super::SchemaTrack::Linear173
            } else if last == Some(172) {
                super::SchemaTrack::Linear172
            } else if last == Some(171) {
                super::SchemaTrack::Linear171
            } else if last == Some(170) {
                super::SchemaTrack::Linear170
            } else if last == Some(169) {
                super::SchemaTrack::Linear169
            } else if last == Some(168) {
                super::SchemaTrack::Linear168
            } else {
                super::SchemaTrack::Linear167
            }
        })?;
        Ok(true)
    }
}

async fn verify_forward_114(tx: &mut sqlx::Transaction<'_, sqlx::Any>) -> Result<(), sqlx::Error> {
    let statements: Vec<_> = forward_114::SQL
        .split(';')
        .map(str::trim)
        .filter(|sql| !sql.is_empty())
        .collect();
    for ((kind, name), expected) in [
        ("table", "ledger_resource_route_switches"),
        ("index", "ledger_resource_route_switches_tenant_created_idx"),
    ]
    .into_iter()
    .zip(statements)
    {
        let actual: Option<String> = sqlx::query_scalar(
            "SELECT sql FROM sqlite_master WHERE type=$1 AND name=$2 AND tbl_name='ledger_resource_route_switches'",
        )
        .bind(kind)
        .bind(name)
        .fetch_optional(&mut **tx)
        .await?;
        // sqlite_master preserves the released CREATE statements without their
        // terminal semicolons. Keep string literals and constraints byte-exact.
        if actual.as_deref().map(str::trim) != Some(expected) {
            return Err(sqlx::Error::Protocol(
                "SQLite forward migration 114 structure differs".into(),
            ));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use crate::db::Database;

    #[tokio::test]
    async fn sqlite_178_upgrade_keeps_legacy_locator_receipts_unknown() {
        use crate::db::capability::SchemaTrack;
        let directory = tempfile::tempdir().unwrap();
        let url = format!(
            "sqlite://{}?mode=rwc",
            directory.path().join("v178.db").display()
        );
        let db = Database::connect_with_max(&url, 1).await.unwrap();
        db.migrate().await.unwrap();
        sqlx::raw_sql(
            "ALTER TABLE request_record_locators DROP COLUMN request_bound_receipt;
                       DELETE FROM schema_migrations WHERE version=179;",
        )
        .execute(&db.pool)
        .await
        .unwrap();
        db.close().await;

        let old = Database::connect_with_max(&url, 1).await.unwrap();
        assert!(old.verify_sqlite_runtime().await.unwrap());
        assert_eq!(old.schema_track.get(), Some(&SchemaTrack::Linear178));
        assert!(!old.supports_request_bound_receipt());
        let legacy_insert = "INSERT INTO request_record_locators(id,created_at,tenant_id,key_id) VALUES($1,1,'tenant','key')";
        sqlx::query(sqlx::AssertSqlSafe(legacy_insert))
            .bind("before")
            .execute(&old.pool)
            .await
            .unwrap();
        // A serving connection pins 178 on open. Upgrade separately, then
        // verify a fresh runtime while the old writer is still connected.
        let migrator = Database::connect_for_migration(&url, 1).await.unwrap();
        migrator.migrate().await.unwrap();
        migrator.close().await;
        let db = Database::connect_with_max(&url, 1).await.unwrap();
        assert_eq!(db.schema_track.get(), Some(&SchemaTrack::Linear179));
        assert!(db.supports_request_bound_receipt());
        sqlx::query(sqlx::AssertSqlSafe(legacy_insert))
            .bind("after")
            .execute(&old.pool)
            .await
            .unwrap();
        let unknown: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM request_record_locators WHERE id IN ('before','after') AND request_bound_receipt IS NULL",
        ).fetch_one(&db.pool).await.unwrap();
        assert_eq!(unknown, 2);
        assert!(
            old.verify_sqlite_runtime().await.is_err(),
            "a pinned runtime must restart"
        );
        sqlx::query("ALTER TABLE request_record_locators DROP COLUMN request_bound_receipt")
            .execute(&db.pool)
            .await
            .unwrap();
        assert!(db.verify_sqlite_runtime().await.is_err());
    }

    #[tokio::test]
    async fn sqlite_176_verifies_retirement_and_keeps_archive_events_enabled() {
        let db = Database::connect_with_max("sqlite::memory:", 1)
            .await
            .unwrap();
        db.migrate().await.unwrap();
        assert_eq!(
            db.schema_track.get(),
            Some(&crate::db::capability::SchemaTrack::Linear179)
        );
        let db = db
            .with_deferred_request_events(crate::config::DeferredRequestEvents::TerminalAndArchive)
            .unwrap();
        assert!(db.can_drain_archive_events());
        sqlx::query("ALTER TABLE archive_staging_attempts DROP COLUMN historical_retirement")
            .execute(&db.pool)
            .await
            .unwrap();
        assert!(db.verify_sqlite_runtime().await.is_err());
    }

    #[tokio::test]
    async fn sqlite_runtime_accepts_only_exact_optional_historical_114() {
        use crate::db::migrations::forward_114;
        let directory = tempfile::tempdir().unwrap();
        let url = format!(
            "sqlite://{}?mode=rwc",
            directory.path().join("forward-114-runtime.db").display()
        );
        // Run the alternating DDL and catalog checks on one SQLite connection.
        let db = Database::connect_with_max(&url, 1).await.unwrap();
        db.migrate().await.unwrap();
        sqlx::query("INSERT INTO schema_migrations (version,name,applied_at) VALUES ($1,$2,0)")
            .bind(forward_114::VERSION)
            .bind(forward_114::NAME)
            .execute(&db.pool)
            .await
            .unwrap();
        assert!(
            db.verify_sqlite_runtime().await.is_err(),
            "a name alone is not DDL proof"
        );
        sqlx::raw_sql(forward_114::SQL)
            .execute(&db.pool)
            .await
            .unwrap();
        assert!(db.verify_sqlite_runtime().await.unwrap());
        sqlx::query("DROP INDEX ledger_resource_route_switches_tenant_created_idx")
            .execute(&db.pool)
            .await
            .unwrap();
        assert!(db.verify_sqlite_runtime().await.is_err());
        sqlx::query("CREATE INDEX ledger_resource_route_switches_tenant_created_idx ON ledger_resource_route_switches(tenant_id,created_at,operation_id)")
            .execute(&db.pool).await.unwrap();
        assert!(
            db.verify_sqlite_runtime().await.is_err(),
            "index direction is part of the contract"
        );
        sqlx::query("DROP TABLE ledger_resource_route_switches")
            .execute(&db.pool)
            .await
            .unwrap();
        sqlx::raw_sql(forward_114::SQL)
            .execute(&db.pool)
            .await
            .unwrap();
        sqlx::query("ALTER TABLE ledger_resource_route_switches DROP COLUMN actor_service_id")
            .execute(&db.pool)
            .await
            .unwrap();
        assert!(
            db.verify_sqlite_runtime().await.is_err(),
            "table shape is part of the contract"
        );
        sqlx::query("DROP TABLE ledger_resource_route_switches")
            .execute(&db.pool)
            .await
            .unwrap();
        sqlx::raw_sql(forward_114::SQL)
            .execute(&db.pool)
            .await
            .unwrap();
        sqlx::query("UPDATE schema_migrations SET name='unrecognized historical migration' WHERE version=114")
            .execute(&db.pool).await.unwrap();
        assert!(db.verify_sqlite_runtime().await.is_err());
        sqlx::query("UPDATE schema_migrations SET version=142,name=$1 WHERE version=114")
            .bind(forward_114::NAME)
            .execute(&db.pool)
            .await
            .unwrap();
        assert!(db.verify_sqlite_runtime().await.is_err());
        sqlx::query("DELETE FROM schema_migrations WHERE version=142")
            .execute(&db.pool)
            .await
            .unwrap();
        sqlx::query("DELETE FROM schema_migrations WHERE version=165")
            .execute(&db.pool)
            .await
            .unwrap();
        assert!(db.verify_sqlite_runtime().await.is_err());
    }

    #[tokio::test]
    async fn sqlite_upgrade_rejects_missing_preexisting_marker_index() {
        let directory = tempfile::tempdir().unwrap();
        let url = format!(
            "sqlite://{}?mode=rwc",
            directory.path().join("upgrade.db").display()
        );
        let db = Database::connect(&url).await.unwrap();
        // Build the actual prior prefix: removing only v165 from a modern
        // catalog leaves a broken ledger and never reaches the index check.
        let mut tx = db.pool.begin().await.unwrap();
        sqlx::query(
            "CREATE TABLE schema_migrations (version BIGINT PRIMARY KEY, name TEXT NOT NULL, applied_at BIGINT NOT NULL)",
        )
        .execute(&mut *tx)
        .await
        .unwrap();
        crate::db::migrations::apply_migration_range(
            &mut tx,
            crate::db::migrations::SQLITE_MIGRATIONS,
            i64::MIN,
            164,
        )
        .await
        .unwrap();
        // migrate() also establishes this v1 compatibility index outside the
        // SQL registry. The empty fixture needs no routing-grant backfill.
        sqlx::query(
            "CREATE UNIQUE INDEX upstream_accounts_oauth_session_idx ON upstream_accounts (oauth_session_id) WHERE oauth_session_id IS NOT NULL",
        )
        .execute(&mut *tx)
        .await
        .unwrap();
        tx.commit().await.unwrap();
        db.close().await;
        // Reopen the prior prefix before introducing the specific catalog drift.
        let db = Database::connect(&url).await.unwrap();
        sqlx::query("DROP INDEX request_records_started_pending")
            .execute(&db.pool)
            .await
            .unwrap();
        db.close().await;
        let old = Database::connect(&url).await.unwrap();
        assert!(old.legacy163_mode().is_err());
        let error = old.migrate().await.unwrap_err();
        assert!(
            matches!(error, sqlx::Error::Protocol(ref message) if message == "SQLite runtime started index differs"),
            "upgrade must reject the missing started index: {error}"
        );
        assert!(old.legacy163_mode().is_err());
        old.close().await;
        assert!(Database::connect(&url).await.is_err());
    }
    #[tokio::test]
    async fn sqlite_runtime_reopen_and_independent_pool_verify_same_track() {
        let directory = tempfile::tempdir().unwrap();
        let url = format!(
            "sqlite://{}?mode=rwc",
            directory.path().join("runtime.db").display()
        );
        let db = Database::connect(&url).await.unwrap();
        assert!(
            db.legacy163_mode().is_err(),
            "empty DB cannot authorize runtime"
        );
        db.migrate().await.unwrap();
        assert!(!db.legacy163_mode().unwrap());
        // AppState legitimately records its Rust conversion after SQL migration.
        db.convert_sealed_state(b"sqlite-runtime-test-pepper")
            .await
            .unwrap();
        db.close().await;
        let reopened = Database::connect(&url).await.unwrap();
        let independent = Database::connect(&url).await.unwrap();
        assert!(!reopened.legacy163_mode().unwrap());
        assert!(!independent.legacy163_mode().unwrap());
        reopened
            .publish_pending_proxy_started_events()
            .await
            .unwrap();
        independent
            .publish_pending_proxy_started_events()
            .await
            .unwrap();
        // The explicit migration entry can repair an already-registered schema
        // step; ordinary runtime connections must still reject that gap.
        sqlx::query("DROP TABLE request_history_activation")
            .execute(&reopened.pool)
            .await
            .unwrap();
        sqlx::query("DELETE FROM schema_migrations WHERE version=160")
            .execute(&reopened.pool)
            .await
            .unwrap();
        assert!(Database::connect(&url).await.is_err());
        let repair = Database::connect_for_migration(&url, 1).await.unwrap();
        assert!(repair.legacy163_mode().is_err());
        repair.migrate().await.unwrap();
        assert!(!repair.legacy163_mode().unwrap());
        repair.close().await;
        let repaired = Database::connect(&url).await.unwrap();
        assert!(!repaired.legacy163_mode().unwrap());
        repaired.close().await;
        let receipt_name: String =
            sqlx::query_scalar("SELECT name FROM schema_migrations WHERE version=142")
                .fetch_one(&reopened.pool)
                .await
                .unwrap();
        // An unknown identity at that reserved version is not an exemption.
        let mut tx = reopened.pool.begin().await.unwrap();
        sqlx::query(
            "UPDATE schema_migrations SET name='unrecognized conversion' WHERE version=142",
        )
        .execute(&mut *tx)
        .await
        .unwrap();
        tx.commit().await.unwrap();
        assert!(Database::connect(&url).await.is_err());
        sqlx::query("UPDATE schema_migrations SET name=$1 WHERE version=142")
            .bind(receipt_name)
            .execute(&reopened.pool)
            .await
            .unwrap();
        reopened.close().await;
        independent.close().await;
        let corrupt = Database::connect(&url).await.unwrap();
        sqlx::query("DROP INDEX request_records_started_pending")
            .execute(&corrupt.pool)
            .await
            .unwrap();
        corrupt.close().await;
        assert!(
            Database::connect(&url).await.is_err(),
            "drifted migrated catalog must fail closed"
        );
    }
}
