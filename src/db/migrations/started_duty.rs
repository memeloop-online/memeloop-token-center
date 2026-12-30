//! Forward replacement for the partition-wide 164 pending index.
//!
//! This receipt authenticates its own catalog; it never registers migration 164.
//! Installation belongs to the existing migration session/transaction lock.
use sqlx::{AnyConnection, Row};

const DUTY_DDL: &str = "CREATE TABLE request_started_event_duties (
    request_id TEXT NOT NULL,
    created_at BIGINT NOT NULL,
    tenant_id TEXT NOT NULL,
    key_id TEXT NOT NULL,
    reservation_id TEXT NOT NULL,
    protocol TEXT NOT NULL,
    model TEXT NOT NULL,
    request_object TEXT NOT NULL,
    legacy_marker BOOLEAN NOT NULL,
    event_envelope_json TEXT NOT NULL,
    PRIMARY KEY (created_at, request_id),
    UNIQUE (request_id)
)";
const RECEIPT_DDL: &str = "CREATE TABLE request_started_duty_receipt (
    singleton BIGINT PRIMARY KEY CHECK (singleton=1),
    contract TEXT NOT NULL,
    source_digest TEXT NOT NULL,
    legacy_column BOOLEAN NOT NULL,
    legacy_writers_active BOOLEAN NOT NULL,
    legacy_sweep_complete BOOLEAN NOT NULL
)";
const SCAN_DDL: &str = "CREATE TABLE request_started_duty_scan (
    singleton BIGINT PRIMARY KEY CHECK(singleton=1),
    leaf_oid BIGINT NOT NULL,
    after_id TEXT NOT NULL,
    after_at BIGINT NOT NULL
)";
const CONTRACT: &str = "proxy.started-duty.v1/replaces-164";

fn rejected() -> sqlx::Error {
    sqlx::Error::Protocol("started duty replacement catalog or receipt differs".into())
}

pub(in crate::db) async fn install(c: &mut AnyConnection) -> Result<(), sqlx::Error> {
    if verified(c).await? {
        return Ok(());
    }
    // Never ALTER or enumerate the partition tree here. Existing marker columns
    // are compatibility inputs, not prerequisites for new obligations.
    let legacy_column: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid=to_regclass('request_records') AND attname='started_event_pending' AND NOT attisdropped)")
        .fetch_one(&mut *c).await?;
    if legacy_column {
        let exact:bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM pg_attribute a JOIN pg_attrdef d ON d.adrelid=a.attrelid AND d.adnum=a.attnum WHERE a.attrelid=to_regclass('request_records') AND a.attname='started_event_pending' AND NOT a.attisdropped AND a.atttypid='bigint'::regtype AND a.attnotnull AND a.attidentity='' AND a.attgenerated='' AND pg_get_expr(d.adbin,d.adrelid) IN ('0','0::bigint'))")
            .fetch_one(&mut *c).await?;
        if !exact {
            return Err(rejected());
        }
    }
    sqlx::raw_sql(DUTY_DDL).execute(&mut *c).await?;
    sqlx::raw_sql(RECEIPT_DDL).execute(&mut *c).await?;
    sqlx::raw_sql(SCAN_DDL).execute(&mut *c).await?;
    sqlx::query("INSERT INTO request_started_duty_scan VALUES(1,0,'',0)")
        .execute(&mut *c)
        .await?;
    sqlx::query("INSERT INTO request_started_duty_receipt(singleton,contract,source_digest,legacy_column,legacy_writers_active,legacy_sweep_complete) VALUES(1,$1,$2,$3,$3,NOT $3)")
        .bind(CONTRACT).bind(source_digest())
        .bind(legacy_column).execute(&mut *c).await?;
    if !verified(c).await? {
        return Err(rejected());
    }
    Ok(())
}

/// Absence is the original linear track. Partial/foreign installation is an
/// error, so a missing 164 receipt can only be accepted with this exact proof.
pub(in crate::db) async fn verified(c: &mut AnyConnection) -> Result<bool, sqlx::Error> {
    let rows = sqlx::raw_sql(CATALOG).fetch_all(&mut *c).await?;
    let installed = check_catalog(&rows)?;
    if installed {
        check_receipt(c, false).await?;
    }
    Ok(installed)
}

// Resolve all names through the same search_path as the subsequent reads.
// Keep one row per target, including missing or non-table relations. A separate
// statement is necessary: PostgreSQL resolves FROM names even in dead branches.
const CATALOG: &str = "
    SELECT t.name, t.rel IS NOT NULL AS present,
        (SELECT json_agg(json_build_array(a.attname, format_type(a.atttypid,a.atttypmod),
                    a.attnotnull, a.attidentity, a.attgenerated) ORDER BY a.attnum)::text
         FROM pg_attribute a JOIN pg_class c ON c.oid=a.attrelid
         WHERE a.attrelid=t.rel AND c.relkind='r' AND a.attnum>0 AND NOT a.attisdropped) AS columns,
        (SELECT json_agg(pg_get_constraintdef(oid) ORDER BY pg_get_constraintdef(oid))::text
         FROM pg_constraint WHERE conrelid=t.rel) AS keys
    FROM (SELECT name, to_regclass(name) AS rel FROM (VALUES
        ('request_started_duty_scan'), ('request_started_event_duties'),
        ('request_started_duty_receipt')) AS targets(name)) t";

fn check_catalog(rows: &[sqlx::any::AnyRow]) -> Result<bool, sqlx::Error> {
    let singleton_keys = ["CHECK ((singleton = 1))", "PRIMARY KEY (singleton)"];
    let expected = [
        (
            "request_started_duty_scan",
            singleton_keys,
            &[
                ("singleton", "bigint"),
                ("leaf_oid", "bigint"),
                ("after_id", "text"),
                ("after_at", "bigint"),
            ][..],
        ),
        (
            "request_started_event_duties",
            [
                "PRIMARY KEY (created_at, request_id)",
                "UNIQUE (request_id)",
            ],
            &[
                ("request_id", "text"),
                ("created_at", "bigint"),
                ("tenant_id", "text"),
                ("key_id", "text"),
                ("reservation_id", "text"),
                ("protocol", "text"),
                ("model", "text"),
                ("request_object", "text"),
                ("legacy_marker", "boolean"),
                ("event_envelope_json", "text"),
            ][..],
        ),
        (
            "request_started_duty_receipt",
            singleton_keys,
            &[
                ("singleton", "bigint"),
                ("contract", "text"),
                ("source_digest", "text"),
                ("legacy_column", "boolean"),
                ("legacy_writers_active", "boolean"),
                ("legacy_sweep_complete", "boolean"),
            ][..],
        ),
    ];
    let mut present = 0;
    for (table, keys, columns) in expected {
        let row = rows
            .iter()
            .find(|row| row.try_get::<&str, _>("name").ok() == Some(table))
            .ok_or_else(rejected)?;
        if !row.try_get::<bool, _>("present")? {
            continue;
        }
        present += 1;
        let actual_keys: Vec<String> =
            serde_json::from_str(row.try_get("keys")?).map_err(|_| rejected())?;
        let actual_columns: Vec<(String, String, bool, String, String)> =
            serde_json::from_str(row.try_get("columns")?).map_err(|_| rejected())?;
        if actual_keys != keys || actual_columns.len() != columns.len() {
            return Err(rejected());
        }
        for ((name, kind, required, identity, generated), &(expected_name, expected_kind)) in
            actual_columns.into_iter().zip(columns)
        {
            if name != expected_name
                || kind != expected_kind
                || !required
                || !identity.is_empty()
                || !generated.is_empty()
            {
                return Err(rejected());
            }
        }
    }
    match present {
        0 => Ok(false),
        n if n == expected.len() => Ok(true),
        _ => Err(rejected()),
    }
}

/// The ledger aggregate always contributes one row, even on an empty database.
/// Both batches contain only static SQL and are fully drained (including any
/// error from the zero-row archive projection).
pub(super) async fn readiness(
    c: &mut AnyConnection,
    progress: &crate::db::DatabaseReadinessProgress,
    prior_service: Option<(
        crate::db::capability::SchemaTrack,
        crate::db::capability::CapabilityRole,
    )>,
) -> Result<crate::db::DatabaseSchemaStatus, sqlx::Error> {
    use crate::db::{
        DatabaseReadinessPhase, DatabaseReadinessStage, archive_staging::ARCHIVE_SHAPE,
    };

    let extra = if prior_service.is_some() {
        ", json_agg(name ORDER BY version)::text AS names, to_regclass('upstream_quota_history') IS NULL AS history_absent"
    } else {
        ""
    };
    let rows = sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "SELECT COALESCE(json_agg(version ORDER BY version)::text, '[]') AS versions{extra} FROM schema_migrations; {CATALOG}"
    ))).fetch_all(&mut *c).await?;
    let (ledger, catalog) = rows.split_first().ok_or_else(rejected)?;
    let versions: Vec<i64> =
        serde_json::from_str(ledger.try_get("versions")?).map_err(|_| rejected())?;
    let installed = check_catalog(catalog)?;
    let required = if let Some((track, role)) = prior_service {
        // A service that started before quota history was installed can only
        // serve its verified catalog. Never infer this mode from a missing row
        // on a current deployment, or carry it across another schema change.
        let (last, prior) = super::POSTGRES_MIGRATIONS
            .split_last()
            .ok_or_else(rejected)?;
        let names: Vec<String> =
            serde_json::from_str(ledger.try_get("names")?).map_err(|_| rejected())?;
        if last.version != super::UPSTREAM_QUOTA_HISTORY.version
            || prior.last().map(|m| m.version) != Some(track.linear_generation())
            || versions.last().copied() != Some(track.linear_generation())
            || installed
                != matches!(
                    track,
                    crate::db::capability::SchemaTrack::StartedDuty { .. }
                )
            || !ledger.try_get::<bool, _>("history_absent")?
            || versions.len() != names.len()
            || versions.iter().zip(&names).any(|(&v, name)| {
                !super::is_data_conversion_receipt(v, name)
                    && !super::forward_114::is_receipt(v, name)
                    && !prior
                        .binary_search_by_key(&v, |m| m.version)
                        .is_ok_and(|i| prior[i].name == name.as_str())
            })
        {
            return Err(sqlx::Error::Protocol(
                "service schema changed; restart required".into(),
            ));
        }
        crate::db::capability::catalog::recheck_prior_service(c, track, role).await?;
        prior
    } else {
        super::POSTGRES_MIGRATIONS
    };
    let status = super::migration_status(required, &versions, installed);
    if status.is_ready() {
        progress
            .enter(
                DatabaseReadinessStage::ArchiveMarker,
                DatabaseReadinessPhase::Query,
            )
            .await;
        crate::db::archive_staging::require_archive_marker(versions.binary_search(&35).is_ok())?;
        progress
            .enter(
                DatabaseReadinessStage::ArchiveShape,
                DatabaseReadinessPhase::Query,
            )
            .await;
    }
    if installed {
        check_receipt(c, status.is_ready()).await?;
    } else if status.is_ready() {
        sqlx::raw_sql(ARCHIVE_SHAPE).execute(c).await?;
    }
    Ok(status)
}

async fn check_receipt(c: &mut AnyConnection, archive: bool) -> Result<(), sqlx::Error> {
    const RECEIPT: &str = "SELECT singleton,contract,source_digest,legacy_column,legacy_writers_active,legacy_sweep_complete,
        (SELECT COUNT(*) FROM request_started_duty_scan WHERE singleton=1 AND leaf_oid>=0) AS scan_rows
        FROM request_started_duty_receipt";
    let rows = if archive {
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            "{RECEIPT}; {}",
            crate::db::archive_staging::ARCHIVE_SHAPE
        )))
        .fetch_all(c)
        .await?
    } else {
        sqlx::raw_sql(RECEIPT).fetch_all(c).await?
    };
    if rows.len() != 1
        || rows[0].try_get::<i64, _>("scan_rows")? != 1
        || rows[0].try_get::<i64, _>("singleton")? != 1
        || rows[0].try_get::<String, _>("contract")? != CONTRACT
        || rows[0].try_get::<String, _>("source_digest")? != source_digest()
        || (rows[0].try_get::<bool, _>("legacy_writers_active")?
            && (!rows[0].try_get::<bool, _>("legacy_column")?
                || rows[0].try_get::<bool, _>("legacy_sweep_complete")?))
        || (!rows[0].try_get::<bool, _>("legacy_column")?
            && !rows[0].try_get::<bool, _>("legacy_sweep_complete")?)
    {
        return Err(rejected());
    }
    Ok(())
}

pub(in crate::db) fn source_digest() -> String {
    let mut digest = blake3::Hasher::new();
    for ddl in [DUTY_DDL, RECEIPT_DDL, SCAN_DDL] {
        digest.update(ddl.as_bytes());
    }
    digest.finalize().to_hex().to_string()
}

#[cfg(test)]
#[tokio::test]
async fn postgres_capability_batched_readiness_rechecks_catalog_receipt_and_archive() {
    use crate::config::RuntimeRole;
    use crate::db::{
        Database, DatabaseReadinessProgress, capability::CapabilityRole,
        test_support::PostgresTestDatabase,
    };

    let url = std::env::var("MTC_TEST_POSTGRES_URL").unwrap();
    let isolated = PostgresTestDatabase::create(&url).await;
    let db = Database::connect_with_max(isolated.url(), 2).await.unwrap();
    db.migrate().await.unwrap();
    assert!(!db.original_worker_schema());
    let progress = DatabaseReadinessProgress::new();
    let mut c = db.pool.acquire().await.unwrap();
    assert!(readiness(&mut c, &progress, None).await.unwrap().is_ready());
    drop(c);
    for mutation in [
        "DROP TABLE request_started_duty_scan",
        "ALTER TABLE request_started_event_duties ALTER COLUMN model DROP NOT NULL",
        "ALTER TABLE request_started_duty_scan DROP CONSTRAINT request_started_duty_scan_pkey",
        "UPDATE request_started_duty_receipt SET source_digest='invalid'",
        "DELETE FROM request_started_duty_scan",
        "ALTER TABLE archive_staging_attempts RENAME COLUMN backend_identity TO renamed",
    ] {
        let mut tx = db.pool.begin().await.unwrap();
        sqlx::raw_sql(sqlx::AssertSqlSafe(mutation))
            .execute(&mut *tx)
            .await
            .unwrap();
        assert!(
            readiness(&mut tx, &progress, None).await.is_err(),
            "{mutation}"
        );
        tx.rollback().await.unwrap();
    }
    let mut tx = db.pool.begin().await.unwrap();
    sqlx::raw_sql("DROP TABLE request_started_duty_receipt, request_started_event_duties, request_started_duty_scan")
        .execute(&mut *tx).await.unwrap();
    assert_eq!(
        readiness(&mut tx, &progress, None)
            .await
            .unwrap()
            .missing_migration_count,
        1
    );
    sqlx::query("INSERT INTO schema_migrations(version,name,applied_at) VALUES(164,'linear',0)")
        .execute(&mut *tx)
        .await
        .unwrap();
    assert!(
        readiness(&mut tx, &progress, None)
            .await
            .unwrap()
            .is_ready()
    );
    tx.rollback().await.unwrap();
    // Start a fresh pool against the exact prior catalog. A current pool
    // losing a migration must not silently turn into a reader.
    sqlx::raw_sql(
        "DROP TABLE upstream_quota_history; DELETE FROM schema_migrations WHERE version=178",
    )
    .execute(&db.pool)
    .await
    .unwrap();
    sqlx::query("INSERT INTO schema_migrations(version,name,applied_at) VALUES($1,$2,0) ON CONFLICT DO NOTHING")
        .bind(super::plaintext_sweep::SWEEP_VERSION)
        .bind(super::plaintext_sweep::SWEEP_NAME)
        .execute(&db.pool).await.unwrap();
    let control = Some(RuntimeRole::Control);
    let worker = Some(RuntimeRole::Worker);
    let mut config = crate::config::Config::for_test(isolated.url().to_owned());
    assert!(matches!(
        Box::pin(crate::AppState::initialize_for_role(
            config.clone(),
            RuntimeRole::Worker
        ))
        .await,
        Err(crate::InitializationError::Database(_))
    ));
    assert!(
        sqlx::query_scalar::<_, bool>(
            "SELECT to_regclass('upstream_quota_history') IS NULL
            AND NOT EXISTS (SELECT FROM schema_migrations WHERE version=178)"
        )
        .fetch_one(&db.pool)
        .await
        .unwrap()
    );
    config.run_migrations_on_start = false;
    assert!(matches!(
        Box::pin(crate::AppState::initialize(config.clone())).await,
        Err(crate::InitializationError::WorkerRole)
    ));
    assert!(matches!(
        Box::pin(crate::AppState::initialize_for_role(
            config.clone(),
            RuntimeRole::ConversationProjector
        ))
        .await,
        Err(crate::InitializationError::WorkerRole)
    ));
    assert!(matches!(
        Box::pin(crate::AppState::initialize_for_role(
            config,
            RuntimeRole::Worker
        ))
        .await,
        Err(crate::InitializationError::Archive)
    ));
    for role in [control, worker] {
        assert!(db.readiness_for_service(&progress, role).await.is_err());
    }
    let reader = Database::connect_with_max(isolated.url(), 2).await.unwrap();
    let report = reader
        .verify_startup_capabilities(CapabilityRole::Control)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(report.track.linear_generation(), 177);
    assert!(!reader.supports_quota_history());
    assert!(reader.readiness_check_observed(&progress).await.is_err());
    reader
        .readiness_for_service(&progress, control)
        .await
        .unwrap();
    let observation = reader.observation_reader();
    observation
        .readiness_for_service(&progress, control)
        .await
        .unwrap();
    observation.close().await;
    let writer = Database::connect_with_max(isolated.url(), 2).await.unwrap();
    writer
        .verify_startup_capabilities(CapabilityRole::Worker)
        .await
        .unwrap();
    assert!(writer.original_worker_schema());
    assert!(!writer.supports_quota_history());
    Box::pin(
        crate::db::quota_observations::tests::verify_scoped_supplier_usage_recovery(
            &writer,
            "worker-177",
            b"quota-observation-worker-test-pepper",
        ),
    )
    .await;
    for role in [
        None,
        Some(RuntimeRole::Gateway),
        Some(RuntimeRole::All),
        Some(RuntimeRole::ConversationProjector),
    ] {
        assert!(writer.readiness_for_service(&progress, role).await.is_err());
    }
    writer
        .readiness_for_service(&progress, worker)
        .await
        .unwrap();
    let observation = writer.observation_reader();
    observation
        .readiness_for_service(&progress, worker)
        .await
        .unwrap();
    observation.close().await;
    // A verified Control catalog is not sufficient for the full worker.
    for mutation in [
        "ALTER TABLE conversation_projection_outbox RENAME TO unavailable_queue",
        "ALTER TABLE session_routing_terminals RENAME TO unavailable_terminals",
    ] {
        let mut tx = writer.pool.begin().await.unwrap();
        sqlx::raw_sql(sqlx::AssertSqlSafe(mutation))
            .execute(&mut *tx)
            .await
            .unwrap();
        assert!(
            readiness(
                &mut tx,
                &progress,
                Some((report.track, CapabilityRole::Worker))
            )
            .await
            .is_err()
        );
        tx.rollback().await.unwrap();
    }
    writer.close().await;
    for mutation in [
        "CREATE TABLE upstream_quota_history (unexpected int)",
        "UPDATE schema_migrations SET name='wrong' WHERE version=177",
        "UPDATE schema_migrations SET name='wrong' WHERE version=142",
        "ALTER TABLE model_routes ALTER COLUMN context_window SET DEFAULT 0",
        "ALTER TABLE archive_staging_attempts RENAME COLUMN historical_retirement TO renamed",
        "ALTER TABLE operator_human_grants RENAME TO unavailable_grants",
        "INSERT INTO schema_migrations(version,name,applied_at) VALUES(178,'upstream_quota_history',0)",
        "DELETE FROM schema_migrations WHERE version=176",
        "ALTER TABLE archive_staging_attempts RENAME COLUMN backend_identity TO renamed",
        "DELETE FROM request_started_duty_scan",
    ] {
        let mut tx = reader.pool.begin().await.unwrap();
        sqlx::raw_sql(sqlx::AssertSqlSafe(mutation))
            .execute(&mut *tx)
            .await
            .unwrap();
        assert!(
            !readiness(
                &mut tx,
                &progress,
                Some((report.track, CapabilityRole::Control))
            )
            .await
            .is_ok_and(|status| status.is_ready()),
            "{mutation}"
        );
        tx.rollback().await.unwrap();
    }
    reader.close().await;
    db.close().await;
    isolated.cleanup().await;
}

impl crate::db::Database {
    /// Explicit rolling-upgrade handoff. The operator must already have stopped
    /// every old producer AND publisher. Producers writing a legacy marker hold
    /// this receipt FOR SHARE until commit, so markers precede the final sweep.
    /// Retrying never restarts an in-progress/completed sweep.
    pub async fn retire_legacy_started_publishers(&self) -> Result<(), sqlx::Error> {
        if !matches!(self.backend, crate::db::DatabaseBackend::PostgreSql) {
            return Ok(());
        }
        let mut tx = self.pool.begin().await?;
        sqlx::query("SELECT pg_advisory_xact_lock(734627102948311)")
            .execute(&mut *tx)
            .await?;
        if !verified(&mut tx).await? {
            return Err(rejected());
        }
        let changed=sqlx::query("UPDATE request_started_duty_receipt SET legacy_writers_active=false,legacy_sweep_complete=false WHERE singleton=1 AND legacy_writers_active")
            .execute(&mut *tx).await?;
        if changed.rows_affected() == 1 {
            sqlx::query("UPDATE request_started_duty_scan SET leaf_oid=0,after_id='',after_at=0 WHERE singleton=1").execute(&mut *tx).await?;
        }
        tx.commit().await
    }
}
