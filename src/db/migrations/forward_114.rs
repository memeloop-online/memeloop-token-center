//! Optional forward-replay contract shipped in v0.1.4/v0.1.5 (#458).
//! This is not a registered migration: fresh databases deliberately omit 114.
pub(crate) const VERSION: i64 = 114;
pub(crate) const NAME: &str = "audited ledger resource route switches";
pub(crate) const SQL: &str = r#"
CREATE TABLE ledger_resource_route_switches (
    operation_id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    route_id TEXT NOT NULL,
    source_upstream_account_id TEXT NOT NULL,
    target_upstream_account_id TEXT NOT NULL,
    expected_route_updated_at BIGINT NOT NULL,
    expected_source_updated_at BIGINT NOT NULL,
    expected_target_updated_at BIGINT NOT NULL,
    expected_grant_revision BIGINT NOT NULL,
    before_snapshot_json TEXT NOT NULL,
    after_snapshot_json TEXT NOT NULL,
    status TEXT NOT NULL,
    actor_service_id TEXT,
    created_at BIGINT NOT NULL,
    applied_at BIGINT,
    rolled_back_at BIGINT,
    rollback_updated_at BIGINT,
    FOREIGN KEY (tenant_id) REFERENCES tenants(id) ON DELETE RESTRICT,
    CHECK (source_upstream_account_id <> target_upstream_account_id),
    CHECK (expected_route_updated_at >= 0),
    CHECK (expected_source_updated_at >= 0),
    CHECK (expected_target_updated_at >= 0),
    CHECK (expected_grant_revision >= 0),
    CHECK (status IN ('planned', 'applied', 'rolled_back'))
);

CREATE INDEX ledger_resource_route_switches_tenant_created_idx
    ON ledger_resource_route_switches (tenant_id, created_at DESC, operation_id);
"#;

pub(crate) fn is_receipt(version: i64, name: &str) -> bool {
    version == VERSION && name == NAME
}

/// Validate the released optional entity without executing or rewriting its DDL.
/// Migration callers hold their existing writer lock; runtime callers only read catalogs.
pub(crate) async fn verify_postgres(
    connection: &mut sqlx::AnyConnection,
) -> Result<(), sqlx::Error> {
    use sqlx::Row;
    let rejected =
        || sqlx::Error::Protocol("PostgreSQL forward migration 114 structure differs".into());
    let columns: Vec<(String, String, bool)> = sqlx::query("SELECT attname::text AS name,format_type(atttypid,atttypmod) AS kind,attnotnull AS required FROM pg_attribute WHERE attrelid=to_regclass('ledger_resource_route_switches') AND attnum>0 AND NOT attisdropped ORDER BY attnum")
        .fetch_all(&mut *connection).await?.into_iter()
        .map(|row| Ok((row.try_get("name")?,row.try_get("kind")?,row.try_get("required")?)))
        .collect::<Result<_,sqlx::Error>>()?;
    let expected = [
        ("operation_id", "text", true),
        ("tenant_id", "text", true),
        ("route_id", "text", true),
        ("source_upstream_account_id", "text", true),
        ("target_upstream_account_id", "text", true),
        ("expected_route_updated_at", "bigint", true),
        ("expected_source_updated_at", "bigint", true),
        ("expected_target_updated_at", "bigint", true),
        ("expected_grant_revision", "bigint", true),
        ("before_snapshot_json", "text", true),
        ("after_snapshot_json", "text", true),
        ("status", "text", true),
        ("actor_service_id", "text", false),
        ("created_at", "bigint", true),
        ("applied_at", "bigint", false),
        ("rolled_back_at", "bigint", false),
        ("rollback_updated_at", "bigint", false),
    ];
    if columns.len() != expected.len()
        || !columns
            .iter()
            .zip(expected)
            .all(|((name, kind, required), (n, k, r))| name == n && kind == k && *required == r)
    {
        return Err(rejected());
    }
    let ordinary: bool = sqlx::query_scalar("SELECT relkind='r' AND NOT relispartition FROM pg_class WHERE oid=to_regclass('ledger_resource_route_switches')")
        .fetch_one(&mut *connection).await?;
    let defaults: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM pg_attrdef WHERE adrelid=to_regclass('ledger_resource_route_switches')")
        .fetch_one(&mut *connection).await?;
    let invalid: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM pg_constraint WHERE conrelid=to_regclass('ledger_resource_route_switches') AND (NOT convalidated OR condeferrable)")
        .fetch_one(&mut *connection).await?;
    // PostgreSQL adds parentheses and explicit casts when deparsing these simple
    // expressions. Keep identifiers/operators/literals exact after that normalization.
    fn normalized(value: &str) -> String {
        // pg_get_constraintdef emits quoted SQL literals. Splitting at every
        // quote also preserves doubled quotes: the intervening outside part is empty.
        value
            .split('\'')
            .enumerate()
            .map(|(index, part)| {
                if index % 2 == 1 {
                    part.to_owned()
                } else {
                    part.replace("::text", "")
                        .replace("::bigint", "")
                        .chars()
                        .filter(|c| !c.is_whitespace() && *c != '(' && *c != ')')
                        .collect()
                }
            })
            .collect::<Vec<_>>()
            .join("'")
    }
    let actual: Vec<String> = sqlx::query_scalar("SELECT pg_get_constraintdef(oid) FROM pg_constraint WHERE conrelid=to_regclass('ledger_resource_route_switches')")
        .fetch_all(&mut *connection).await?;
    let mut actual: Vec<_> = actual.iter().map(|value| normalized(value)).collect();
    let mut expected: Vec<_> = [
        "PRIMARY KEY (operation_id)",
        "FOREIGN KEY (tenant_id) REFERENCES tenants(id) ON DELETE RESTRICT",
        "CHECK (source_upstream_account_id <> target_upstream_account_id)",
        "CHECK (expected_route_updated_at >= 0)",
        "CHECK (expected_source_updated_at >= 0)",
        "CHECK (expected_target_updated_at >= 0)",
        "CHECK (expected_grant_revision >= 0)",
        "CHECK (status = ANY (ARRAY['planned'::text, 'applied'::text, 'rolled_back'::text]))",
    ]
    .iter()
    .map(|value| normalized(value))
    .collect();
    actual.sort();
    expected.sort();
    let valid_index: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM pg_index i JOIN pg_class c ON c.oid=i.indexrelid JOIN pg_am a ON a.oid=c.relam WHERE i.indrelid=to_regclass('ledger_resource_route_switches') AND c.relname='ledger_resource_route_switches_tenant_created_idx' AND a.amname='btree' AND i.indisvalid AND i.indisready AND NOT i.indisunique AND i.indnkeyatts=3 AND i.indnatts=3 AND i.indkey::text='2 14 1' AND i.indoption::text='0 3 0' AND i.indclass[0]=(SELECT oid FROM pg_opclass WHERE opcname='text_ops' AND opcnamespace='pg_catalog'::regnamespace AND opcmethod=c.relam) AND i.indclass[1]=(SELECT oid FROM pg_opclass WHERE opcname='int8_ops' AND opcnamespace='pg_catalog'::regnamespace AND opcmethod=c.relam) AND i.indclass[2]=i.indclass[0] AND i.indcollation[0]=(SELECT attcollation FROM pg_attribute WHERE attrelid=i.indrelid AND attnum=2) AND i.indcollation[1]=0 AND i.indcollation[2]=(SELECT attcollation FROM pg_attribute WHERE attrelid=i.indrelid AND attnum=1) AND i.indpred IS NULL AND i.indexprs IS NULL)")
        .fetch_one(&mut *connection).await?;
    let index_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM pg_index WHERE indrelid=to_regclass('ledger_resource_route_switches')")
        .fetch_one(&mut *connection).await?;
    if !ordinary
        || defaults != 0
        || invalid != 0
        || actual != expected
        || !valid_index
        || index_count != 2
    {
        return Err(rejected());
    }
    Ok(())
}
