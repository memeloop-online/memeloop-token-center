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

async fn exists(c: &mut AnyConnection, name: &str) -> Result<bool, sqlx::Error> {
    sqlx::query_scalar("SELECT to_regclass($1) IS NOT NULL")
        .bind(name)
        .fetch_one(c)
        .await
}

pub(in crate::db) async fn install(c: &mut AnyConnection) -> Result<(), sqlx::Error> {
    let duties = exists(c, "request_started_event_duties").await?;
    let receipt = exists(c, "request_started_duty_receipt").await?;
    let scan = exists(c, "request_started_duty_scan").await?;
    if duties || receipt || scan {
        if !verified(c).await? {
            return Err(rejected());
        }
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
    let duties = exists(c, "request_started_event_duties").await?;
    let receipt = exists(c, "request_started_duty_receipt").await?;
    let scan = exists(c, "request_started_duty_scan").await?;
    if !duties && !receipt && !scan {
        return Ok(false);
    }
    if !duties || !receipt || !scan {
        return Err(rejected());
    }
    for (table, expected) in [
        (
            "request_started_duty_scan",
            &[
                ("singleton", "bigint"),
                ("leaf_oid", "bigint"),
                ("after_id", "text"),
                ("after_at", "bigint"),
            ][..],
        ),
        (
            "request_started_event_duties",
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
            &[
                ("singleton", "bigint"),
                ("contract", "text"),
                ("source_digest", "text"),
                ("legacy_column", "boolean"),
                ("legacy_writers_active", "boolean"),
                ("legacy_sweep_complete", "boolean"),
            ][..],
        ),
    ] {
        let rows = sqlx::query("SELECT a.attname::text AS name,format_type(a.atttypid,a.atttypmod) AS kind,a.attnotnull AS required,a.attidentity::text AS identity,a.attgenerated::text AS generated FROM pg_attribute a JOIN pg_class c ON c.oid=a.attrelid WHERE a.attrelid=to_regclass($1) AND c.relkind='r' AND a.attnum>0 AND NOT a.attisdropped ORDER BY a.attnum")
            .bind(table).fetch_all(&mut *c).await?;
        if rows.len() != expected.len() {
            return Err(rejected());
        }
        for (row, (name, kind)) in rows.iter().zip(expected) {
            if row.try_get::<String, _>("name")? != *name
                || row.try_get::<String, _>("kind")? != *kind
                || !row.try_get::<bool, _>("required")?
                || !row.try_get::<String, _>("identity")?.is_empty()
                || !row.try_get::<String, _>("generated")?.is_empty()
            {
                return Err(rejected());
            }
        }
    }
    let keys: Vec<String> = sqlx::query_scalar("SELECT pg_get_constraintdef(oid) FROM pg_constraint WHERE conrelid=to_regclass('request_started_event_duties') ORDER BY pg_get_constraintdef(oid)")
        .fetch_all(&mut *c).await?;
    if keys
        != [
            "PRIMARY KEY (created_at, request_id)",
            "UNIQUE (request_id)",
        ]
    {
        return Err(rejected());
    }
    let receipt_keys: Vec<String> = sqlx::query_scalar("SELECT pg_get_constraintdef(oid) FROM pg_constraint WHERE conrelid=to_regclass('request_started_duty_receipt') ORDER BY pg_get_constraintdef(oid)")
        .fetch_all(&mut *c).await?;
    if receipt_keys != ["CHECK ((singleton = 1))", "PRIMARY KEY (singleton)"] {
        return Err(rejected());
    }
    let scan_keys:Vec<String>=sqlx::query_scalar("SELECT pg_get_constraintdef(oid) FROM pg_constraint WHERE conrelid=to_regclass('request_started_duty_scan') ORDER BY pg_get_constraintdef(oid)").fetch_all(&mut *c).await?;
    if scan_keys != ["CHECK ((singleton = 1))", "PRIMARY KEY (singleton)"] {
        return Err(rejected());
    }
    let scan_rows: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM request_started_duty_scan WHERE singleton=1 AND leaf_oid>=0",
    )
    .fetch_one(&mut *c)
    .await?;
    if scan_rows != 1 {
        return Err(rejected());
    }
    let rows =
        sqlx::query("SELECT singleton,contract,source_digest,legacy_column,legacy_writers_active,legacy_sweep_complete FROM request_started_duty_receipt")
            .fetch_all(c)
            .await?;
    if rows.len() != 1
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
    Ok(true)
}

pub(in crate::db) fn source_digest() -> String {
    let mut digest = blake3::Hasher::new();
    for ddl in [DUTY_DDL, RECEIPT_DDL, SCAN_DDL] {
        digest.update(ddl.as_bytes());
    }
    digest.finalize().to_hex().to_string()
}

impl crate::db::Database {
    /// Explicit rolling-upgrade handoff. The operator must already have stopped
    /// every old producer AND publisher. New producers hold this receipt FOR
    /// SHARE until commit, so all pre-handoff markers precede the final sweep.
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
