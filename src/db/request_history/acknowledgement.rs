use super::*;

// Only the compact receipt is latest-only. Every revision still needs its
// own delivery proof and participates in allocation accounting.
const POSTGRES_RECEIPTS: &str = "INSERT INTO request_history_identities AS i
        (source,request_id,tenant_id,key_id,created_at,head_revision,acknowledged_revision,acknowledged_hash)
     SELECT source,request_id,tenant_id,key_id,created_at,revision,revision,hash
     FROM jsonb_to_recordset($1::jsonb) AS r(
        source text,request_id text,tenant_id text,key_id text,
        created_at bigint,revision bigint,hash text)
     ON CONFLICT(source,request_id) DO UPDATE SET
        head_revision=CASE WHEN excluded.head_revision>i.head_revision
            THEN excluded.head_revision ELSE i.head_revision END,
        acknowledged_revision=CASE WHEN i.acknowledged_revision>=excluded.acknowledged_revision
            THEN i.acknowledged_revision ELSE excluded.acknowledged_revision END,
        acknowledged_hash=CASE WHEN i.acknowledged_revision>=excluded.acknowledged_revision
            THEN i.acknowledged_hash ELSE excluded.acknowledged_hash END
     WHERE i.tenant_id=excluded.tenant_id AND i.key_id=excluded.key_id
        AND i.created_at=excluded.created_at";

pub(super) async fn record_receipts<'a>(
    tx: &mut Transaction<'_, Any>,
    acknowledged: impl IntoIterator<Item = &'a HistorySnapshot>,
) -> Result<(), HistoryError> {
    let mut latest = std::collections::BTreeMap::new();
    for snapshot in acknowledged {
        let id = &snapshot.identity;
        let winner = latest
            .entry((&id.source, id.request_id))
            .or_insert(snapshot);
        if winner.identity != *id {
            return Err(AppError::storage("history_identity_changed").into());
        }
        if snapshot.revision > winner.revision {
            *winner = snapshot;
        }
    }
    if latest.is_empty() {
        return Ok(());
    }
    if tx.as_mut().backend_name() == "PostgreSQL" {
        #[derive(serde::Serialize)]
        struct Receipt<'a> {
            source: &'a str,
            request_id: String,
            tenant_id: String,
            key_id: String,
            created_at: i64,
            revision: i64,
            hash: String,
        }
        let receipts = latest
            .values()
            .map(|snapshot| {
                let id = &snapshot.identity;
                Ok(Receipt {
                    source: id.source.as_str(),
                    request_id: id.request_id.to_string(),
                    tenant_id: id.tenant_id.to_string(),
                    key_id: id.key_id.to_string(),
                    created_at: id.created_at,
                    revision: snapshot.revision,
                    hash: crate::request_history::canonical_hash(snapshot)?,
                })
            })
            .collect::<Result<Vec<_>, HistoryError>>()?;
        let input = serde_json::to_string(&receipts)?;
        let result = sqlx::query(POSTGRES_RECEIPTS)
            .bind(input)
            .execute(&mut **tx)
            .await?;
        if result.rows_affected() != receipts.len() as u64 {
            return Err(AppError::storage("history_identity_changed").into());
        }
        return Ok(());
    }
    for snapshot in latest.into_values() {
        let id = &snapshot.identity;
        let result = sqlx::query(
            "INSERT INTO request_history_identities AS i
                (source,request_id,tenant_id,key_id,created_at,head_revision,acknowledged_revision,acknowledged_hash)
             VALUES ($1,$2,$3,$4,$5,$6,$6,$7)
             ON CONFLICT(source,request_id) DO UPDATE SET
                head_revision=CASE WHEN excluded.head_revision>i.head_revision
                    THEN excluded.head_revision ELSE i.head_revision END,
                acknowledged_revision=CASE WHEN i.acknowledged_revision>=excluded.acknowledged_revision
                    THEN i.acknowledged_revision ELSE excluded.acknowledged_revision END,
                acknowledged_hash=CASE WHEN i.acknowledged_revision>=excluded.acknowledged_revision
                    THEN i.acknowledged_hash ELSE excluded.acknowledged_hash END
             WHERE i.tenant_id=excluded.tenant_id AND i.key_id=excluded.key_id
                AND i.created_at=excluded.created_at",
        )
        .bind(&id.source)
        .bind(id.request_id.to_string())
        .bind(id.tenant_id.to_string())
        .bind(id.key_id.to_string())
        .bind(id.created_at)
        .bind(snapshot.revision)
        .bind(crate::request_history::canonical_hash(snapshot)?)
        .execute(&mut **tx)
        .await?;
        if result.rows_affected() != 1 {
            return Err(AppError::storage("history_identity_changed").into());
        }
    }
    Ok(())
}

// Lock the legacy row before the immutable one, as older workers do. The
// materialized input is also how both deletes share one delivery parameter.
// A NULL legacy row needs proof from the actual immutable DELETE, not merely
// a matching row visible at the beginning of the statement.
const POSTGRES_ACK: &str = "
WITH input AS MATERIALIZED (
    SELECT $1::bigint AS revision, $2::text AS source, $3::text AS request_id,
           $4::text AS tenant_id, $5::text AS key_id, $6::bigint AS created_at,
           $7::text AS frozen,
           (SELECT snapshot FROM request_history_export
            WHERE revision=$1 AND source=$2 AND request_id=$3 AND tenant_id=$4
              AND key_id=$5 AND created_at=$6 FOR UPDATE) AS previous
), immutable AS (
    DELETE FROM request_history_immutable_outbox i USING input p
    WHERE (i.revision,i.source,i.request_id,i.tenant_id,i.key_id,i.created_at)
        = (p.revision,p.source,p.request_id,p.tenant_id,p.key_id,p.created_at)
      AND i.delivery_snapshot=p.frozen RETURNING 1
), legacy AS (
    DELETE FROM request_history_export e USING input p
    WHERE (e.revision,e.source,e.request_id,e.tenant_id,e.key_id,e.created_at)
        = (p.revision,p.source,p.request_id,p.tenant_id,p.key_id,p.created_at)
      AND (e.snapshot=p.frozen OR (e.snapshot IS NULL AND EXISTS (SELECT 1 FROM immutable)))
    RETURNING 1
)
SELECT (SELECT count(*) FROM immutable) + (SELECT count(*) FROM legacy),
       CASE WHEN previous <> frozen THEN previous END FROM input";

const DELETE_LEGACY: &str = "DELETE FROM request_history_export WHERE revision=$1 AND source=$2
    AND request_id=$3 AND tenant_id=$4 AND key_id=$5 AND created_at=$6 AND snapshot=$7";

pub(super) async fn remove_delivery(
    tx: &mut Transaction<'_, Any>,
    snapshot: &HistorySnapshot,
) -> Result<bool, HistoryError> {
    let id = &snapshot.identity;
    let bind = |sql: &'static str| {
        sqlx::query(sql)
            .bind(snapshot.revision)
            .bind(&id.source)
            .bind(id.request_id.to_string())
            .bind(id.tenant_id.to_string())
            .bind(id.key_id.to_string())
            .bind(id.created_at)
    };
    let frozen = serde_json::to_string(snapshot)?;
    let (mut acknowledged, previous): (bool, Option<String>) = if tx.as_mut().backend_name()
        == "PostgreSQL"
    {
        let row = bind(POSTGRES_ACK)
            .bind(&frozen)
            .fetch_one(&mut **tx)
            .await?;
        (row.try_get::<i64, _>(0)? != 0, row.try_get(1)?)
    } else {
        // SQLite cannot use a data-modifying CTE. The transaction's
        // writer lock covers both journals and the compatibility check.
        let immutable = bind("DELETE FROM request_history_immutable_outbox WHERE revision=$1 AND source=$2 AND request_id=$3 AND tenant_id=$4 AND key_id=$5 AND created_at=$6 AND delivery_snapshot=$7")
                .bind(&frozen).execute(&mut **tx).await?.rows_affected() != 0;
        let deleted = bind("DELETE FROM request_history_export WHERE revision=$1 AND source=$2 AND request_id=$3 AND tenant_id=$4 AND key_id=$5 AND created_at=$6 AND (snapshot=$7 OR (snapshot IS NULL AND $8=1))")
                .bind(&frozen).bind(i64::from(immutable)).execute(&mut **tx).await?.rows_affected() != 0;
        if deleted {
            return Ok(true);
        }
        let row = bind("SELECT snapshot FROM request_history_export WHERE revision=$1 AND source=$2 AND request_id=$3 AND tenant_id=$4 AND key_id=$5 AND created_at=$6")
                .fetch_optional(&mut **tx).await?;
        (
            immutable,
            row.map(|r| r.try_get::<Option<String>, _>(0))
                .transpose()?
                .flatten(),
        )
    };
    // A pre-upgrade snapshot may omit a newly defaulted field. Compare
    // decoded content, then delete only the exact observed legacy bytes.
    if let Some(previous) = previous {
        let decoded: HistorySnapshot = serde_json::from_str(&previous)?;
        if crate::request_history::canonical_hash(&decoded)?
            == crate::request_history::canonical_hash(snapshot)?
        {
            acknowledged |= bind(DELETE_LEGACY)
                .bind(previous)
                .execute(&mut **tx)
                .await?
                .rows_affected()
                != 0;
        }
    }
    Ok(acknowledged)
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn acknowledge_once(db: &Database, snapshot: &HistorySnapshot) -> bool {
        let mut tx = db.pool.begin().await.unwrap();
        let removed = remove_delivery(&mut tx, snapshot).await.unwrap();
        tx.commit().await.unwrap();
        removed
    }

    fn receipt_snapshot(request_id: u128, revision: i64) -> HistorySnapshot {
        HistorySnapshot {
            identity: HistoryIdentity {
                source: "receipt-batch".into(),
                tenant_id: Uuid::from_u128(1),
                key_id: Uuid::from_u128(2),
                request_id: Uuid::from_u128(request_id),
                created_at: 42,
            },
            revision,
            filter_cost_micros: None,
            payload: Some(serde_json::json!({"revision": revision})),
            statistics: None,
            read_model: Value::Null,
        }
    }

    async fn exercise_receipt_batches(db: &Database) {
        let old = receipt_snapshot(0x30, 20);
        let new = receipt_snapshot(0x30, 21);
        let other = receipt_snapshot(0x20, 7);
        let mut tx = db.pool.begin().await.unwrap();
        record_receipts(&mut tx, std::iter::empty::<&HistorySnapshot>())
            .await
            .unwrap();
        record_receipts(&mut tx, [&old, &other, &new, &old])
            .await
            .unwrap();
        tx.commit().await.unwrap();

        let rows = sqlx::query_as::<_, (String, i64, i64, String)>(
            "SELECT request_id,head_revision,acknowledged_revision,acknowledged_hash
             FROM request_history_identities WHERE source=$1 ORDER BY request_id",
        )
        .bind(&old.identity.source)
        .fetch_all(&db.pool)
        .await
        .unwrap();
        assert_eq!(
            rows,
            vec![
                (
                    other.identity.request_id.to_string(),
                    other.revision,
                    other.revision,
                    crate::request_history::canonical_hash(&other).unwrap(),
                ),
                (
                    new.identity.request_id.to_string(),
                    new.revision,
                    new.revision,
                    crate::request_history::canonical_hash(&new).unwrap(),
                ),
            ]
        );

        let existing = receipt_snapshot(0x10, 50);
        let valid = receipt_snapshot(0x01, 3);
        let mut tx = db.pool.begin().await.unwrap();
        record_receipts(&mut tx, [&existing]).await.unwrap();
        tx.commit().await.unwrap();

        let mut wrong = existing.clone();
        wrong.identity.tenant_id = Uuid::from_u128(3);
        wrong.revision = 51;
        wrong.payload = Some(serde_json::json!({"revision": 51}));
        let mut tx = db.pool.begin().await.unwrap();
        assert!(record_receipts(&mut tx, [&valid, &wrong]).await.is_err());
        tx.rollback().await.unwrap();

        let valid_count: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM request_history_identities WHERE source=$1 AND request_id=$2",
        )
        .bind(&valid.identity.source)
        .bind(valid.identity.request_id.to_string())
        .fetch_one(&db.pool)
        .await
        .unwrap();
        assert_eq!(valid_count, 0);
        let receipt = sqlx::query_as::<_, (i64, i64, String)>(
            "SELECT head_revision,acknowledged_revision,acknowledged_hash
             FROM request_history_identities WHERE source=$1 AND request_id=$2",
        )
        .bind(&existing.identity.source)
        .bind(existing.identity.request_id.to_string())
        .fetch_one(&db.pool)
        .await
        .unwrap();
        assert_eq!(
            receipt,
            (
                existing.revision,
                existing.revision,
                crate::request_history::canonical_hash(&existing).unwrap(),
            )
        );
    }

    async fn exercise(url: &str) {
        let db = Database::connect(url).await.unwrap();
        db.migrate().await.unwrap();
        let mut tx = db.pool.begin().await.unwrap();
        let id = HistoryIdentity {
            source: "native".into(),
            tenant_id: Uuid::now_v7(),
            key_id: Uuid::now_v7(),
            request_id: Uuid::now_v7(),
            created_at: 42,
        };
        let snapshot = HistorySnapshot {
            identity: id.clone(),
            revision: (id.request_id.as_u128() & i64::MAX as u128) as i64,
            filter_cost_micros: None,
            payload: Some(serde_json::json!({"message": "x".repeat(8192)})),
            statistics: None,
            read_model: Value::Null,
        };
        let frozen = serde_json::to_string(&snapshot).unwrap();
        assert_eq!(POSTGRES_ACK.matches("$7").count(), 1);
        eprintln!(
            "ACK JSON bind bytes: legacy={} postgres={}",
            frozen.len() * 3,
            frozen.len()
        );
        let insert = |sql: &'static str| {
            sqlx::query(sql)
                .bind(snapshot.revision)
                .bind(&id.source)
                .bind(id.request_id.to_string())
                .bind(id.tenant_id.to_string())
                .bind(id.key_id.to_string())
                .bind(id.created_at)
        };
        const LEGACY: &str = "INSERT INTO request_history_export(revision,source,request_id,tenant_id,key_id,created_at,snapshot) VALUES($1,$2,$3,$4,$5,$6,$7)";
        const IMMUTABLE: &str = "INSERT INTO request_history_immutable_outbox(revision,source,request_id,tenant_id,key_id,created_at,delivery_snapshot,snapshot) VALUES($1,$2,$3,$4,$5,$6,$7,'{}')";
        insert(LEGACY)
            .bind(None::<String>)
            .execute(&mut *tx)
            .await
            .unwrap();
        assert!(!remove_delivery(&mut tx, &snapshot).await.unwrap());
        insert(IMMUTABLE)
            .bind(&frozen)
            .execute(&mut *tx)
            .await
            .unwrap();
        let mut wrong = snapshot.clone();
        wrong.identity.tenant_id = Uuid::now_v7();
        assert!(!remove_delivery(&mut tx, &wrong).await.unwrap());
        let mut stale = snapshot.clone();
        stale.revision -= 1;
        assert!(!remove_delivery(&mut tx, &stale).await.unwrap());
        assert!(remove_delivery(&mut tx, &snapshot).await.unwrap());
        assert!(!remove_delivery(&mut tx, &snapshot).await.unwrap());

        record_receipts(&mut tx, [&snapshot, &stale]).await.unwrap();
        record_receipts(&mut tx, [&stale]).await.unwrap();
        let receipt = sqlx::query("SELECT head_revision,acknowledged_revision,acknowledged_hash FROM request_history_identities WHERE source=$1 AND request_id=$2")
            .bind(&id.source).bind(id.request_id.to_string()).fetch_one(&mut *tx).await.unwrap();
        assert_eq!(receipt.get::<i64, _>(0), snapshot.revision);
        assert_eq!(receipt.get::<i64, _>(1), snapshot.revision);
        assert_eq!(
            receipt.get::<String, _>(2),
            crate::request_history::canonical_hash(&snapshot).unwrap()
        );
        assert!(record_receipts(&mut tx, [&snapshot, &wrong]).await.is_err());

        // A correction with different content must survive a matching
        // immutable ACK, even if it reused the same journal revision.
        let mut corrected = snapshot.clone();
        corrected.payload = None;
        insert(LEGACY)
            .bind(serde_json::to_string(&corrected).unwrap())
            .execute(&mut *tx)
            .await
            .unwrap();
        insert(IMMUTABLE)
            .bind(&frozen)
            .execute(&mut *tx)
            .await
            .unwrap();
        assert!(remove_delivery(&mut tx, &snapshot).await.unwrap());
        assert!(remove_delivery(&mut tx, &corrected).await.unwrap());

        let mut old = serde_json::to_value(&snapshot).unwrap();
        old.as_object_mut().unwrap().remove("read_model");
        insert(LEGACY)
            .bind(old.to_string())
            .execute(&mut *tx)
            .await
            .unwrap();
        assert!(remove_delivery(&mut tx, &snapshot).await.unwrap());
        assert!(!remove_delivery(&mut tx, &snapshot).await.unwrap());
        tx.rollback().await.unwrap();

        exercise_receipt_batches(&db).await;

        // Race two prepared deliveries. Whichever freezes first must be
        // returned to both writers, including when the bytes differ.
        let freeze = |proposal: String, envelope: &'static str| {
            sqlx::query_scalar::<_, Option<String>>(
                crate::db::history_immutable_outbox::FREEZE_DELIVERY,
            )
            .bind(proposal)
            .bind(snapshot.revision)
            .bind(envelope)
            .bind(&id.source)
            .bind(id.request_id.to_string())
            .bind(id.tenant_id.to_string())
            .bind(id.key_id.to_string())
            .bind(id.created_at)
            .fetch_optional(&db.pool)
        };
        for other in [frozen.clone(), serde_json::to_string(&corrected).unwrap()] {
            insert(IMMUTABLE)
                .bind(None::<String>)
                .execute(&db.pool)
                .await
                .unwrap();
            assert_eq!(freeze(frozen.clone(), "changed").await.unwrap(), None);
            let (left, right) =
                tokio::join!(freeze(frozen.clone(), "{}"), freeze(other.clone(), "{}"));
            let first = left.unwrap().unwrap().unwrap_or_else(|| frozen.clone());
            let second = right.unwrap().unwrap().unwrap_or(other);
            assert_eq!(first, second);
            assert_eq!(freeze(first.clone(), "{}").await.unwrap(), Some(None));
            let winner: HistorySnapshot = serde_json::from_str(&first).unwrap();
            let (left, right) = tokio::join!(
                acknowledge_once(&db, &winner),
                acknowledge_once(&db, &winner)
            );
            assert_ne!(left, right);
        }
        if matches!(db.backend, DatabaseBackend::PostgreSql) {
            insert(LEGACY)
                .bind(&frozen)
                .execute(&db.pool)
                .await
                .unwrap();
            let mut correction = db.pool.begin().await.unwrap();
            sqlx::query("UPDATE request_history_export SET snapshot=$1 WHERE revision=$2")
                .bind(serde_json::to_string(&corrected).unwrap())
                .bind(snapshot.revision)
                .execute(&mut *correction)
                .await
                .unwrap();
            // The ACK cannot consume the snapshot superseded under this lock.
            let (removed, commit) =
                tokio::join!(acknowledge_once(&db, &snapshot), correction.commit());
            commit.unwrap();
            assert!(!removed);
            assert!(acknowledge_once(&db, &corrected).await);
        }
    }

    #[tokio::test]
    async fn sqlite_history_ack_proves_null_and_preserves_different_bytes() {
        let directory = tempfile::tempdir().unwrap();
        exercise(&format!(
            "sqlite://{}?mode=rwc",
            directory.path().join("ack.db").display()
        ))
        .await;
    }

    #[tokio::test]
    async fn postgres_history_ack_proves_null_and_preserves_different_bytes() {
        if let Ok(postgres) = std::env::var("MTC_TEST_POSTGRES_URL") {
            let admin = sqlx::PgPool::connect(&postgres).await.unwrap();
            let schema = format!("history_ack_{}", Uuid::now_v7().simple());
            sqlx::query(sqlx::AssertSqlSafe(format!("CREATE SCHEMA {schema}")))
                .execute(&admin)
                .await
                .unwrap();
            let mut isolated = url::Url::parse(&postgres).unwrap();
            isolated
                .query_pairs_mut()
                .append_pair("options", &format!("-csearch_path={schema}"));
            exercise(isolated.as_str()).await;
            sqlx::query(sqlx::AssertSqlSafe(format!("DROP SCHEMA {schema} CASCADE")))
                .execute(&admin)
                .await
                .unwrap();
        }
    }
}
