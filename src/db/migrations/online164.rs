use super::*;

const SOURCE: &str = include_str!("../../../migrations/common/0164_proxy_started_obligation.sql");
fn conflict() -> sqlx::Error {
    sqlx::Error::Protocol("migration164 incompatible or incomplete catalog".into())
}
async fn column_ok(c: &mut AnyConnection) -> Result<bool, sqlx::Error> {
    sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM pg_attribute a JOIN pg_attrdef d ON d.adrelid=a.attrelid AND d.adnum=a.attnum WHERE a.attrelid='request_records'::regclass AND a.attname='started_event_pending' AND NOT a.attisdropped AND a.atttypid='bigint'::regtype AND a.attnotnull AND pg_get_expr(d.adbin,d.adrelid) IN ('0','0::bigint'))")
        .fetch_one(c).await
}
async fn index_ok(c: &mut AnyConnection, table: &str, name: &str) -> Result<bool, sqlx::Error> {
    sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM pg_index i JOIN pg_class x ON x.oid=i.indexrelid JOIN pg_am am ON am.oid=x.relam WHERE i.indrelid=to_regclass($1) AND i.indexrelid=to_regclass($2) AND i.indisvalid AND i.indisready AND i.indislive AND NOT i.indisunique AND NOT i.indisprimary AND am.amname='btree' AND i.indnkeyatts=2 AND i.indnatts=2 AND i.indexprs IS NULL AND pg_get_indexdef(i.indexrelid,1,true)='created_at' AND pg_get_indexdef(i.indexrelid,2,true)='id' AND pg_get_expr(i.indpred,i.indrelid)='(started_event_pending = 1)')")
        .bind(table).bind(name).fetch_one(c).await
}
pub(super) async fn verify(c: &mut AnyConnection) -> Result<(), sqlx::Error> {
    if !column_ok(c).await?
        || !index_ok(c, "request_records", "request_records_started_pending").await?
    {
        return Err(conflict());
    }
    let covered: bool=sqlx::query_scalar("SELECT NOT EXISTS(SELECT 1 FROM pg_partition_tree('request_records') t WHERE t.isleaf AND NOT EXISTS(SELECT 1 FROM pg_index i JOIN pg_inherits h ON h.inhrelid=i.indexrelid WHERE i.indrelid=t.relid AND h.inhparent='request_records_started_pending'::regclass AND i.indisvalid AND i.indisready))").fetch_one(c).await?;
    if !covered {
        return Err(conflict());
    }
    Ok(())
}
pub(super) async fn apply(c: &mut AnyConnection, source: &str) -> Result<(), sqlx::Error> {
    if source != SOURCE {
        return Err(conflict());
    }
    let exists: bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM pg_attribute WHERE attrelid='request_records'::regclass AND attname='started_event_pending' AND NOT attisdropped)").fetch_one(&mut *c).await?;
    if !exists {
        sqlx::raw_sql(SOURCE).execute(&mut *c).await?;
    }
    verify(c).await
}
