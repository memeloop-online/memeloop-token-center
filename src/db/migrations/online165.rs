use sqlx::{Any, Transaction};

/// Accept only the complete original 165 column contract. The caller alone
/// writes the original migration receipt in this same linear transaction.
pub(super) async fn apply(
    tx: &mut Transaction<'_, Any>,
    original_sql: &'static str,
) -> Result<(), sqlx::Error> {
    // Keep the inspected catalog stable until the caller commits its receipt.
    sqlx::query("LOCK TABLE request_history_baseline_runs IN ACCESS SHARE MODE")
        .execute(&mut **tx)
        .await?;
    let (present, exact): (i64, i64) = sqlx::query_as(
        "WITH expected(name, type_oid) AS (VALUES          ('read_model_version', 'pg_catalog.int8'::regtype),          ('activation_epoch', 'pg_catalog.int8'::regtype),          ('chunk_count', 'pg_catalog.int8'::regtype),          ('manifest_hash', 'pg_catalog.text'::regtype),          ('sources_complete', 'pg_catalog.text'::regtype),          ('parity_json', 'pg_catalog.text'::regtype),          ('target_identity', 'pg_catalog.text'::regtype))          SELECT COUNT(a.attname), COUNT(a.attname) FILTER (WHERE          a.atttypid=e.type_oid AND a.atttypmod=-1 AND a.attndims=0          AND NOT a.attnotnull AND NOT a.atthasdef          AND a.attidentity='' AND a.attgenerated=''          AND NOT EXISTS(SELECT 1 FROM pg_attrdef d WHERE d.adrelid=a.attrelid AND d.adnum=a.attnum))          FROM expected e LEFT JOIN pg_attribute a ON          a.attrelid='request_history_baseline_runs'::regclass          AND a.attname=e.name AND a.attnum>0 AND NOT a.attisdropped"
    ).fetch_one(&mut **tx).await?;
    match (present, exact) {
        (0, 0) => sqlx::raw_sql(original_sql)
            .execute(&mut **tx)
            .await
            .map(|_| ()),
        (7, 7) => Ok(()),
        _ => Err(sqlx::Error::Protocol(
            "migration165 incompatible or incomplete columns".into(),
        )),
    }
}
