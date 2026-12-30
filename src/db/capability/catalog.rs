use super::*;
use crate::db::{Database, DatabaseBackend, migrations::POSTGRES_MIGRATIONS};
use sqlx::{AnyConnection, Connection, Row};

fn drift(message: &str) -> sqlx::Error {
    sqlx::Error::Protocol(format!("capability catalog rejected: {message}"))
}

const RETIREMENT_COLUMN: &str = "EXISTS (SELECT 1 FROM pg_attribute a
    WHERE a.attrelid=to_regclass('archive_staging_attempts') AND a.attname='historical_retirement'
    AND a.atttypid='text'::regtype AND NOT a.attnotnull AND NOT a.attisdropped)";
const CONTEXT_COLUMN: &str = "EXISTS (SELECT 1 FROM pg_attribute a
    WHERE a.attrelid=to_regclass('model_routes') AND a.attname='context_window'
    AND a.atttypid='bigint'::regtype AND NOT a.attnotnull AND NOT a.atthasdef AND NOT a.attisdropped)";

// Use the startup requirements in a single query, not a round trip for each
// privilege on every health probe. An absent relation or NULL must fail closed.
pub(in crate::db) async fn recheck_prior_service(
    c: &mut AnyConnection,
    track: SchemaTrack,
    role: CapabilityRole,
) -> Result<(), sqlx::Error> {
    let mut required = permissions::requirements_at(role, track.linear_generation());
    if role == CapabilityRole::Worker {
        required.push(permissions::RelationOperations {
            table: "conversation_projection_outbox",
            operations: &["SELECT", "UPDATE"],
        });
    }
    if matches!(track, SchemaTrack::StartedDuty { .. }) {
        required.extend(permissions::started_duty_requirements(role));
    }
    let ok: bool = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT {RETIREMENT_COLUMN} AND {CONTEXT_COLUMN} AND NOT EXISTS (
            SELECT 1 FROM jsonb_array_elements($1::text::jsonb) AS req(item)
            CROSS JOIN LATERAL jsonb_array_elements_text(item->'operations') AS ops(privilege)
            LEFT JOIN pg_class c ON c.oid=to_regclass(item->>'table')
            WHERE c.oid IS NULL OR c.relkind NOT IN ('r','p')
              OR has_table_privilege(c.oid, ops.privilege) IS NOT TRUE)"
    )))
    .bind(serde_json::to_string(&required).map_err(|_| drift("invalid service capabilities"))?)
    .fetch_one(c)
    .await?;
    if !ok {
        return Err(drift("service relation or permission changed"));
    }
    Ok(())
}

async fn verify_postgres_historical_staging_column(
    c: &mut AnyConnection,
) -> Result<(), sqlx::Error> {
    let valid: bool =
        sqlx::query_scalar(sqlx::AssertSqlSafe(format!("SELECT {RETIREMENT_COLUMN}")))
            .fetch_one(c)
            .await?;
    if !valid {
        return Err(drift("historical retirement column signature differs"));
    }
    Ok(())
}

pub(in crate::db) async fn inspect(
    c: &mut AnyConnection,
    role: CapabilityRole,
) -> Result<Option<CapabilityReport>, sqlx::Error> {
    let ledger: bool = sqlx::query_scalar("SELECT to_regclass('schema_migrations') IS NOT NULL")
        .fetch_one(&mut *c)
        .await?;
    if !ledger {
        return Ok(None);
    }
    let rows = sqlx::query("SELECT version,name FROM schema_migrations ORDER BY version")
        .fetch_all(&mut *c)
        .await?;
    let rows = super::sql_schema_rows(rows)?;
    let mut canonical_rows = Vec::with_capacity(rows.len());
    for row in rows {
        let version: i64 = row.try_get("version")?;
        let name: String = row.try_get("name")?;
        if version == crate::db::migrations::forward_114::VERSION {
            if !crate::db::migrations::forward_114::is_receipt(version, &name) {
                return Err(drift("optional migration 114 identity differs"));
            }
            crate::db::migrations::forward_114::verify_postgres(c).await?;
            continue;
        }
        canonical_rows.push(row);
    }
    let rows = canonical_rows;
    let versions: Vec<i64> = rows
        .iter()
        .map(|r| r.try_get("version"))
        .collect::<Result<_, _>>()?;
    if versions.last().is_none_or(|v| *v < 163) {
        return Ok(None);
    }
    let last = *versions.last().unwrap();
    if !POSTGRES_MIGRATIONS
        .iter()
        .any(|migration| migration.version == last)
    {
        return Err(drift("unsupported migration sequence"));
    }
    let started_duty = crate::db::migrations::started_duty::verified(c).await?;
    let expected: Vec<_> = POSTGRES_MIGRATIONS
        .iter()
        .filter(|m| {
            m.version <= last && (m.version != 164 || versions.contains(&164) || !started_duty)
        })
        .collect();
    if rows.len() != expected.len() {
        return Err(drift("migration ledger gap"));
    }
    for (row, migration) in rows.iter().zip(expected) {
        if row.try_get::<i64, _>("version")? != migration.version
            || row.try_get::<String, _>("name")? != migration.name
        {
            return Err(drift("migration identity differs"));
        }
    }
    let track = match last {
        163 => SchemaTrack::Legacy163,
        164 => SchemaTrack::Linear164,
        165 => SchemaTrack::Linear165,
        166 => SchemaTrack::Linear166,
        167 => SchemaTrack::Linear167,
        168 => SchemaTrack::Linear168,
        169 => SchemaTrack::Linear169,
        170 => SchemaTrack::Linear170,
        171 => SchemaTrack::Linear171,
        172 => SchemaTrack::Linear172,
        173 => SchemaTrack::Linear173,
        174 => SchemaTrack::Linear174,
        175 => SchemaTrack::Linear175,
        176 => SchemaTrack::Linear176,
        177 => SchemaTrack::Linear177,
        178 => SchemaTrack::Linear178,
        _ => return Err(drift("unsupported runtime schema track")),
    };
    let track = if started_duty {
        SchemaTrack::StartedDuty { generation: last }
    } else {
        track
    };
    let mut signatures = Vec::new();
    for requirement in permissions::requirements_at(role, last) {
        let table = requirement.table;
        let row = sqlx::query("SELECT c.oid::bigint AS oid,c.relkind::text AS kind FROM pg_class c WHERE c.oid=to_regclass($1)")
            .bind(table).fetch_optional(&mut *c).await?.ok_or_else(||drift("required relation missing"))?;
        let kind: String = row.try_get("kind")?;
        if !["r", "p"].contains(&kind.as_str()) {
            return Err(drift("required relation incompatible"));
        }
        for operation in requirement.operations {
            let allowed: bool =
                sqlx::query_scalar("SELECT has_table_privilege(to_regclass($1),$2)")
                    .bind(table)
                    .bind(*operation)
                    .fetch_one(&mut *c)
                    .await?;
            if !allowed {
                return Err(drift(&format!(
                    "role {role:?} requires {operation} on {table}"
                )));
            }
        }
        signatures.push(CatalogSignature {
            object: table.into(),
            signature: format!(
                "{}:{kind}:{}",
                row.try_get::<i64, _>("oid")?,
                requirement.operations.join(",")
            ),
        });
    }
    if started_duty {
        for requirement in permissions::started_duty_requirements(role) {
            for operation in requirement.operations {
                let allowed: bool =
                    sqlx::query_scalar("SELECT has_table_privilege(to_regclass($1),$2)")
                        .bind(requirement.table)
                        .bind(*operation)
                        .fetch_one(&mut *c)
                        .await?;
                if !allowed {
                    return Err(drift("started duty role privilege missing"));
                }
            }
        }
    }
    let manifest = if started_duty {
        started_duty_manifest()
    } else {
        manifest()
    };
    for node in manifest.nodes.iter().skip(1) {
        for column in &node.columns {
            if node.id == "proxy.started_pending.v1" && started_duty {
                continue;
            }
            let row=sqlx::query("SELECT format_type(a.atttypid,a.atttypmod) AS typ,a.attnotnull FROM pg_attribute a WHERE a.attrelid=to_regclass($1) AND a.attname=$2 AND NOT a.attisdropped")
                .bind(column.table).bind(column.name).fetch_optional(&mut *c).await?;
            let required = last
                >= match node.id {
                    "proxy.started_pending.v1" => 164,
                    "history.baseline_receipt.v1" => 165,
                    "oauth.rejected_generation.v1" => 166,
                    "routing.key_pair_signal.v1" => 167,
                    "archive.exact_import_receipt.v1" => 168,
                    "archive.existing_session_anchor.v1" => 169,
                    "operator.identity_links.v1" => 170,
                    "operator.browser_sessions.v1" => 171,
                    "operator.human_grants.v1" => 172,
                    _ => return Err(drift("unknown capability node")),
                };
            if required {
                let row = row.ok_or_else(|| drift("required capability column missing"))?;
                if row.try_get::<String, _>("typ")? != column.postgres_type
                    || row.try_get::<bool, _>("attnotnull")? == column.nullable
                {
                    return Err(drift("column signature differs"));
                }
                signatures.push(CatalogSignature {
                    object: format!("{}.{}", column.table, column.name),
                    signature: format!("{}:nullable={}", column.postgres_type, column.nullable),
                });
            } else if row.is_some() {
                return Err(drift("unregistered capability column; provenance required"));
            }
        }
    }
    if last >= 173 {
        crate::db::migrations::validate_locator_window_capability(c).await?;
    }
    if last >= 174 {
        crate::db::migrations::validate_deferred_event_capability(c).await?;
    }
    if last >= 175 {
        crate::db::migrations::validate_archive_event_capability(c).await?;
    }
    if last >= 176 {
        verify_postgres_historical_staging_column(c).await?;
        signatures.push(CatalogSignature {
            object: "archive_staging_attempts.historical_retirement".into(),
            signature: "text:nullable=true".into(),
        });
    }
    if last >= 177 {
        let valid: bool =
            sqlx::query_scalar(sqlx::AssertSqlSafe(format!("SELECT {CONTEXT_COLUMN}")))
                .fetch_one(&mut *c)
                .await?;
        if !valid {
            return Err(drift("model route context window column signature differs"));
        }
        signatures.push(CatalogSignature {
            object: "model_routes.context_window".into(),
            signature: "bigint:nullable=true".into(),
        });
    }
    if last >= 168 {
        super::exact_import::verify_postgres(c).await?;
    }
    if last >= 164 {
        crate::db::migrations::validate_started_capability(c).await?;
    }
    if last >= 167 {
        let default: Option<String> = sqlx::query_scalar("SELECT pg_get_expr(d.adbin,d.adrelid) FROM pg_attribute a JOIN pg_attrdef d ON d.adrelid=a.attrelid AND d.adnum=a.attnum WHERE a.attrelid=to_regclass('session_routing_terminals') AND a.attname='has_explicit_session' AND NOT a.attisdropped").fetch_optional(&mut *c).await?;
        if default.as_deref() != Some("1") {
            return Err(drift("key pair scope default differs"));
        }
        let index = sqlx::query("SELECT i.indisvalid,i.indisready,i.indnkeyatts::bigint AS keys,i.indnatts::bigint AS attrs,pg_get_indexdef(i.indexrelid) AS definition,pg_get_expr(i.indpred,i.indrelid) AS predicate FROM pg_index i JOIN pg_class c ON c.oid=i.indexrelid WHERE i.indrelid=to_regclass('session_routing_terminals') AND c.relname='session_routing_terminals_key_pair_idx'").fetch_optional(&mut *c).await?.ok_or_else(||drift("key pair index missing"))?;
        let source =
            include_str!("../../../migrations/common/0167_key_overload_routing_signal.sql");
        let columns = source
            .split("ON session_routing_terminals ")
            .nth(1)
            .and_then(|tail| tail.split(" WHERE ").next())
            .ok_or_else(|| drift("owned key pair index declaration"))?;
        let normalize = |text: &str| {
            text.chars()
                .filter(|c| !c.is_whitespace() && *c != ';')
                .collect::<String>()
                .to_lowercase()
        };
        let keys = columns.split(',').count() as i64;
        if !index.try_get::<bool, _>("indisvalid")?
            || !index.try_get::<bool, _>("indisready")?
            || index.try_get::<i64, _>("keys")? != keys
            || index.try_get::<i64, _>("attrs")? != keys
            || !normalize(&index.try_get::<String, _>("definition")?).contains(&normalize(columns))
            || normalize(&index.try_get::<String, _>("predicate")?).trim_matches(['(', ')'])
                != "key_pair_signalisnotnull"
        {
            return Err(drift("key pair index signature differs"));
        }
    }
    let identity:String=sqlx::query_scalar("SELECT current_database()||':'||(SELECT oid::text FROM pg_database WHERE datname=current_database())||':'||current_schema()").fetch_one(&mut *c).await?;
    Ok(Some(CapabilityReport {
        manifest_digest: manifest
            .digest()
            .map_err(|_| drift("manifest serialization"))?,
        database_identity: identity,
        role,
        track,
        object_signatures: signatures,
        available_capabilities: {
            let mut ids = vec!["schema.legacy163.v1".to_owned()];
            if started_duty {
                ids.push("proxy.started_duty.v1".to_owned());
            } else if last >= 164 {
                ids.push("proxy.started_pending.v1".to_owned());
            }
            if last >= 165 {
                ids.push("history.baseline_receipt.v1".to_owned());
            }
            if last >= 166 {
                ids.push("oauth.rejected_generation.v1".to_owned());
            }
            if last >= 168 {
                ids.push("archive.exact_import_receipt.v1".to_owned());
            }
            if last >= 169 {
                ids.push("archive.existing_session_anchor.v1".to_owned());
            }
            if last >= 167 {
                ids.push("routing.key_pair_signal.v1".to_owned());
            }
            if last >= 170 {
                ids.push("operator.identity_links.v1".to_owned());
            }
            if last >= 171 {
                ids.push("operator.browser_sessions.v1".to_owned());
            }
            if last >= 172 {
                ids.push("operator.human_grants.v1".to_owned());
            }
            if last >= 173 {
                ids.push("model.native_request_window.v1".to_owned());
            }
            if last >= 174 {
                ids.push("history.deferred_request_events.v1".to_owned());
            }
            if last >= 175 {
                ids.push("history.deferred_archive_events.v1".to_owned());
            }
            ids
        },
        verified_at: crate::db::unix_millis(),
    }))
}
impl Database {
    pub(crate) fn install_schema_track(&self, track: SchemaTrack) -> Result<(), sqlx::Error> {
        if let Some(existing) = self.schema_track.get() {
            if *existing != track {
                return Err(drift("verified track changed; new runtime required"));
            }
            return Ok(());
        }
        self.schema_track
            .set(track)
            .map_err(|_| drift("concurrent schema verification; retry initialization"))
    }

    /// Consumer readiness is established independently of producer activation.
    /// It covers drain, ordering against statistics writes and history transitions.
    pub(crate) fn can_drain_deferred_terminal_events(&self) -> bool {
        #[cfg(test)]
        {
            self.deferred_operational_events_test.0
        }
        #[cfg(not(test))]
        {
            self.schema_track
                .get()
                .is_some_and(|track| track.linear_generation() >= 174)
        }
    }

    /// Keep old synchronous producers until every publisher can drain and
    /// fence deferred events. A local schema check alone cannot attest that.
    pub(crate) fn should_defer_terminal_events(&self) -> bool {
        #[cfg(test)]
        {
            self.can_drain_deferred_terminal_events() && self.deferred_operational_events_test.1
        }
        #[cfg(not(test))]
        {
            self.can_drain_deferred_terminal_events()
                && self.deferred_request_events != crate::config::DeferredRequestEvents::Off
        }
    }

    pub(crate) fn legacy163_mode(&self) -> Result<bool, sqlx::Error> {
        self.schema_track
            .get()
            .map(|track| track.linear_generation() == 163)
            .ok_or_else(|| drift("runtime schema capability has not been verified"))
    }

    /// Explicit compatibility startup. This never substitutes for `migrate`:
    /// operators requesting a linear upgrade retain the original resume path.
    pub async fn validate_legacy163_startup(
        &self,
        role: CapabilityRole,
    ) -> Result<CapabilityReport, sqlx::Error> {
        let report = self
            .verify_capabilities(role)
            .await?
            .ok_or_else(|| drift("legacy startup requires an existing verified database"))?;
        if report.track.linear_generation() != 163 {
            return Err(drift("legacy startup requires exact163"));
        }
        Ok(report)
    }

    pub async fn verify_startup_capabilities(
        &self,
        role: CapabilityRole,
    ) -> Result<Option<CapabilityReport>, sqlx::Error> {
        let report = self.verify_capabilities(role).await?;
        if matches!(self.backend, DatabaseBackend::PostgreSql) && report.is_none() {
            return Err(drift(
                "PostgreSQL startup requires a proven supported schema",
            ));
        }
        if matches!(self.backend, DatabaseBackend::PostgreSql)
            && matches!(role, CapabilityRole::Gateway | CapabilityRole::Worker)
            && report.as_ref().is_some_and(|r| {
                r.track.linear_generation() >= 164
                    && !matches!(r.track, SchemaTrack::StartedDuty { .. })
            })
        {
            return Err(drift("PostgreSQL started duty forward migration required"));
        }
        if role == CapabilityRole::Control
            && self
                .schema_track
                .get()
                .is_none_or(|track| track.linear_generation() < 172)
        {
            return Err(drift(
                "Control requires verified operator human grants schema 172",
            ));
        }
        if matches!(role, CapabilityRole::Gateway | CapabilityRole::Control)
            && self
                .schema_track
                .get()
                .is_none_or(|track| track.linear_generation() < 177)
        {
            return Err(drift(
                "Gateway and Control require verified model route context window schema 177",
            ));
        }
        self.verify_generation_receipt_capture().await?;
        Ok(report)
    }

    /// Verify only the receipts and catalog used by the exact archive writer.
    /// This does not certify the full serving schema or install its track.
    pub(crate) async fn verify_reviewed_session_archive_schema(&self) -> Result<(), sqlx::Error> {
        use crate::db::migrations;
        let mut tx = self.pool.begin().await?;
        let (registry, postgres) = match self.backend {
            DatabaseBackend::PostgreSql => {
                sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
                    .execute(&mut *tx)
                    .await?;
                (POSTGRES_MIGRATIONS, true)
            }
            DatabaseBackend::Sqlite => (migrations::SQLITE_MIGRATIONS, false),
        };
        let rows: Vec<(i64, String)> = sqlx::query_as(
            "SELECT version,name FROM schema_migrations WHERE version IN (174,175,176) ORDER BY version",
        )
        .fetch_all(&mut *tx)
        .await?;
        let expected = registry
            .iter()
            .filter(|migration| matches!(migration.version, 174..=176))
            .map(|migration| (migration.version, migration.name));
        if !rows
            .iter()
            .map(|(version, name)| (*version, name.as_str()))
            .eq(expected)
        {
            return Err(drift(
                "reviewed session fields requires migrations 174 through 176",
            ));
        }
        if postgres {
            migrations::validate_started_capability(&mut tx).await?;
            migrations::validate_deferred_event_capability(&mut tx).await?;
            migrations::validate_archive_event_capability(&mut tx).await?;
            verify_postgres_historical_staging_column(&mut tx).await?;
        } else {
            migrations::validate_sqlite_deferred_event_capability(&mut tx).await?;
            migrations::validate_sqlite_archive_event_capability(&mut tx).await?;
            let columns: i64 = sqlx::query_scalar(
                "SELECT CAST(COUNT(*) AS BIGINT)
                 FROM pragma_table_info('archive_staging_attempts')
                 WHERE name='historical_retirement' AND upper(type)='TEXT'
                   AND [notnull]=0 AND dflt_value IS NULL AND pk=0",
            )
            .fetch_one(&mut *tx)
            .await?;
            let started: i64 = sqlx::query_scalar(
                "SELECT CAST(COUNT(*) AS BIGINT)
                 FROM pragma_table_info('request_records')
                 WHERE name='started_event_pending' AND upper(type)='BIGINT' AND [notnull]=1",
            )
            .fetch_one(&mut *tx)
            .await?;
            if columns != 1 || started != 1 {
                return Err(drift("reviewed session fields column signature differs"));
            }
        }
        tx.commit().await?;
        Ok(())
    }

    pub async fn verify_capabilities(
        &self,
        role: CapabilityRole,
    ) -> Result<Option<CapabilityReport>, sqlx::Error> {
        if !matches!(self.backend, DatabaseBackend::PostgreSql) {
            if !self.verify_sqlite_runtime().await? {
                return Err(drift(
                    "SQLite runtime requires completed supported migrations",
                ));
            }
            return Ok(None);
        }
        let mut c = self.pool.acquire().await?;
        let mut tx = c.begin().await?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            .execute(&mut *tx)
            .await?;
        let report = inspect(&mut tx, role).await?;
        tx.commit().await?;
        c.finish();
        if let Some(report) = &report {
            self.install_schema_track(report.track)?;
        }
        Ok(report)
    }
}
