//! Source-owned contract for the pending import identity namespace.
use super::*;

pub(super) fn receipt() -> CapabilityNode {
    CapabilityNode {
        id: "archive.exact_import_receipt.v1",
        semantic_version: "1.0.0",
        prerequisites: &["schema.legacy163.v1"],
        migration_source_digest: {
            let mut hash = blake3::Hasher::new();
            hash.update(include_bytes!(
                "../../../migrations/postgres/0168_exact_import_receipt.sql"
            ));
            hash.update(include_bytes!(
                "../../../migrations/sqlite/0168_exact_import_receipt.sql"
            ));
            hash.finalize().to_hex().to_string()
        },
        columns: [
            ("request_id", "text", false),
            ("intent_id", "text", false),
            ("authority_json", "text", false),
            ("authority_sha256", "text", false),
            ("state", "text", false),
            ("created_at", "bigint", false),
            ("activated_at", "bigint", true),
        ]
        .into_iter()
        .map(|(name, postgres_type, nullable)| ColumnContract {
            table: "exact_import_receipts",
            name,
            postgres_type,
            nullable,
        })
        .chain([
            ColumnContract {
                table: "request_identity_claims",
                name: "request_id",
                postgres_type: "text",
                nullable: false,
            },
            ColumnContract {
                table: "request_identity_claims",
                name: "kind",
                postgres_type: "text",
                nullable: false,
            },
        ])
        .collect(),
    }
}

pub(in crate::db) async fn verify_postgres(c: &mut sqlx::AnyConnection) -> Result<(), sqlx::Error> {
    use sqlx::Row;
    let sql = include_str!("../../../migrations/postgres/0168_exact_import_receipt.sql");
    let bodies: Vec<_> = sql.split("$$").collect();
    for (name, expected) in [
        ("guard_native_exact_import_identity", bodies[1]),
        ("guard_unlinked_exact_import_identity", bodies[3]),
    ] {
        let body: Option<String> = sqlx::query_scalar("SELECT p.prosrc FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace WHERE n.nspname=current_schema() AND p.proname=$1 AND p.pronargs=0")
            .bind(name).fetch_optional(&mut *c).await?;
        if body.as_deref() != Some(expected) {
            return Err(sqlx::Error::Protocol(
                "exact import guard body differs".into(),
            ));
        }
    }
    for (name, table, function, bits) in [
        (
            "request_locator_exact_import_guard",
            "request_record_locators",
            "guard_native_exact_import_identity",
            7i64,
        ),
        (
            "unlinked_exact_import_insert_guard",
            "session_archive_unlinked_requests",
            "guard_unlinked_exact_import_identity",
            7,
        ),
        (
            "unlinked_exact_import_update_guard",
            "session_archive_unlinked_requests",
            "guard_unlinked_exact_import_identity",
            19,
        ),
    ] {
        let row=sqlx::query("SELECT t.tgenabled::text AS enabled,t.tgtype::bigint AS bits,
                t.tgqual IS NULL AS unconditional,
                t.tgfoid=(SELECT p.oid FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace WHERE n.nspname=current_schema() AND p.proname=$3 AND p.pronargs=0) AS function_matches,
                CASE WHEN $4::bigint=19 THEN t.tgattr::text=(SELECT a.attnum::text FROM pg_attribute a WHERE a.attrelid=t.tgrelid AND a.attname='archive_request_id' AND NOT a.attisdropped) ELSE t.tgattr::text='' END AS columns_match
                FROM pg_trigger t WHERE t.tgrelid=to_regclass($1) AND t.tgname=$2 AND NOT t.tgisinternal")
            .bind(table).bind(name).bind(function).bind(bits).fetch_optional(&mut *c).await?
            .ok_or_else(|| sqlx::Error::Protocol("exact import guard missing".into()))?;
        if row.try_get::<String, _>("enabled")? != "O"
            || row.try_get::<i64, _>("bits")? != bits
            || !row.try_get::<bool, _>("function_matches")?
            || !row.try_get::<bool, _>("unconditional")?
            || !row.try_get::<bool, _>("columns_match")?
        {
            return Err(sqlx::Error::Protocol("exact import trigger differs".into()));
        }
    }
    Ok(())
}

pub(in crate::db) async fn verify_sqlite(c: &mut sqlx::AnyConnection) -> Result<(), sqlx::Error> {
    use sqlx::Row;
    for expected in receipt().columns {
        let statement = match expected.table {
            "exact_import_receipts" => "PRAGMA table_info(exact_import_receipts)",
            "request_identity_claims" => "PRAGMA table_info(request_identity_claims)",
            _ => return Err(sqlx::Error::Protocol("unknown exact import table".into())),
        };
        let columns = sqlx::query(statement).fetch_all(&mut *c).await?;
        let row = columns
            .iter()
            .find(|row| {
                row.try_get::<String, _>("name")
                    .is_ok_and(|s| s == expected.name)
            })
            .ok_or_else(|| sqlx::Error::Protocol("exact import receipt column missing".into()))?;
        let primary = expected.name == "request_id";
        if row.try_get::<String, _>("type")?.to_lowercase() != expected.postgres_type
            || (primary && row.try_get::<i64, _>("pk")? != 1)
            || (!primary && (row.try_get::<i64, _>("notnull")? == 0) != expected.nullable)
        {
            return Err(sqlx::Error::Protocol(
                "exact import receipt column differs".into(),
            ));
        }
    }
    let normalize = |s: &str| {
        s.chars()
            .filter(|c| !c.is_whitespace() && *c != ';')
            .collect::<String>()
            .to_lowercase()
    };
    let sql = include_str!("../../../migrations/sqlite/0168_exact_import_receipt.sql");
    for definition in sql.split("CREATE TRIGGER ").skip(1) {
        let name = definition.split_whitespace().next().unwrap();
        let expected = format!("CREATE TRIGGER {definition}");
        let actual: Option<String> =
            sqlx::query_scalar("SELECT sql FROM sqlite_master WHERE type='trigger' AND name=$1")
                .bind(name)
                .fetch_optional(&mut *c)
                .await?;
        if actual.as_deref().map(normalize) != Some(normalize(&expected)) {
            return Err(sqlx::Error::Protocol("exact import trigger differs".into()));
        }
    }
    Ok(())
}
