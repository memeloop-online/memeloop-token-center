use super::*;
use futures_util::{FutureExt, TryStreamExt};
use std::time::Duration;

fn envelope(
    identity: &crate::request_history::HistoryIdentity,
    revision: i64,
    size: usize,
) -> Value {
    serde_json::json!({"version":1,"source":identity.source,"revision":revision,"request_id":identity.request_id,"tenant_id":identity.tenant_id,"key_id":identity.key_id,"created_at":identity.created_at,"payload":null,"read_model":null,"statistics":null,"filter_cost_micros":null,"originals":{"event":{"error_code":"x".repeat(size)}}})
}

async fn command_only_contract(db: &Database) {
    db.migrate().await.unwrap();
    for (index, size) in [0, 65536, 2 * 1024 * 1024].into_iter().enumerate() {
        let identity = crate::request_history::HistoryIdentity {
            source: "event".into(),
            request_id: Uuid::now_v7(),
            tenant_id: Uuid::now_v7(),
            key_id: Uuid::now_v7(),
            created_at: 42,
        };
        let revision = 100 + index as i64;
        let value = envelope(&identity, revision, size);
        let frozen = serde_json::to_string(&value).unwrap();
        let mut tx = db.pool.begin().await.unwrap();
        insert_envelope_in_transaction(&mut tx, &identity, revision, &value)
            .await
            .unwrap();
        insert_envelope_in_transaction(&mut tx, &identity, revision, &value)
            .await
            .unwrap();
        // Exercise the exact helper SQL through the protocol executor. A large
        // snapshot must yield a command result and no returned DataRow.
        let postgres = matches!(db.backend, DatabaseBackend::PostgreSql);
        let statement = immutable_envelope_insert_sql(postgres);
        assert_eq!(
            statement.matches("RETURNING").count(),
            usize::from(postgres)
        );
        if postgres {
            assert!(statement.contains("INSERT INTO request_history_identities"));
            assert!(
                statement.contains("RETURNING 1 ) INSERT INTO request_history_immutable_outbox")
            );
        }
        let mut output = sqlx::Executor::fetch_many(
            &mut *tx,
            sqlx::query(sqlx::AssertSqlSafe(statement))
                .bind(revision)
                .bind(&identity.source)
                .bind(identity.request_id.to_string())
                .bind(identity.tenant_id.to_string())
                .bind(identity.key_id.to_string())
                .bind(identity.created_at)
                .bind(&frozen),
        );
        let mut commands = 0;
        while let Some(result) = output.try_next().await.unwrap() {
            match result {
                sqlx::Either::Left(done) => {
                    assert_eq!(done.rows_affected(), 0, "retry must not rewrite the row");
                    commands += 1;
                }
                sqlx::Either::Right(_) => panic!("immutable capture returned a snapshot DataRow"),
            }
        }
        drop(output);
        assert_eq!(commands, 1);
        tx.commit().await.unwrap();
        for field in [
            "source",
            "request_id",
            "tenant_id",
            "key_id",
            "created_at",
            "snapshot",
        ] {
            let mut tx = db.pool.begin().await.unwrap();
            let mut wrong = identity.clone();
            let mut changed = value.clone();
            match field {
                "source" => wrong.source = "native".into(),
                "request_id" => wrong.request_id = Uuid::now_v7(),
                "tenant_id" => wrong.tenant_id = Uuid::now_v7(),
                "key_id" => wrong.key_id = Uuid::now_v7(),
                "created_at" => wrong.created_at += 1,
                _ => changed["different_bytes"] = Value::Bool(true),
            };
            let expected = match field {
                "tenant_id" | "key_id" | "created_at" => "history_identity_changed",
                _ => "history_envelope_revision_conflict",
            };
            assert!(
                matches!(
                    insert_envelope_in_transaction(&mut tx, &wrong, revision, &changed).await,
                    Err(AppError::Storage { code, .. }) if code == expected
                ),
                "{field}"
            );
            tx.rollback().await.unwrap();
            let stored: String = sqlx::query_scalar(
                "SELECT snapshot FROM request_history_immutable_outbox WHERE revision=$1",
            )
            .bind(revision)
            .fetch_one(&db.pool)
            .await
            .unwrap();
            assert_eq!(stored, frozen);
        }
        // JSON-equivalent text with different bytes must retain the old Rust
        // String equality contract, regardless of database collation.
        sqlx::query("UPDATE request_history_immutable_outbox SET snapshot=$1 WHERE revision=$2")
            .bind(format!(" {frozen}"))
            .bind(revision)
            .execute(&db.pool)
            .await
            .unwrap();
        let mut tx = db.pool.begin().await.unwrap();
        assert!(
            insert_envelope_in_transaction(&mut tx, &identity, revision, &value)
                .await
                .is_err()
        );
        tx.rollback().await.unwrap();
        let stored: String = sqlx::query_scalar(
            "SELECT snapshot FROM request_history_immutable_outbox WHERE revision=$1",
        )
        .bind(revision)
        .fetch_one(&db.pool)
        .await
        .unwrap();
        assert_eq!(stored, format!(" {frozen}"));
        println!(
            "IMMUTABLE_COMMAND_ONLY bytes={} data_rows=0 commands=1 identity_and_byte_conflicts_rejected=true",
            frozen.len()
        );
    }
}

async fn native_capture_keeps_owner_and_ack(db: &Database) {
    let identity = crate::request_history::HistoryIdentity {
        source: "native".into(),
        request_id: Uuid::now_v7(),
        tenant_id: Uuid::now_v7(),
        key_id: Uuid::now_v7(),
        created_at: 42,
    };
    let mut tx = db.pool.begin().await.unwrap();
    insert_envelope_in_transaction(&mut tx, &identity, 902, &envelope(&identity, 902, 0))
        .await
        .unwrap();
    sqlx::query(
        "UPDATE request_history_identities SET acknowledged_revision=902, acknowledged_hash='ack'
         WHERE source='native' AND request_id=$1",
    )
    .bind(identity.request_id.to_string())
    .execute(&mut *tx)
    .await
    .unwrap();
    let older = envelope(&identity, 901, 0);
    insert_envelope_in_transaction(&mut tx, &identity, 901, &older)
        .await
        .unwrap();
    let mut wrong = identity.clone();
    wrong.key_id = Uuid::now_v7();
    // A free revision must not allow an insert when the owner CTE returned
    // nothing. Check before rollback so a stray insert cannot go unnoticed.
    assert!(matches!(
        insert_envelope_in_transaction(&mut tx, &wrong, 903, &envelope(&wrong, 903, 0)).await,
        Err(AppError::Storage {
            code: "history_identity_changed",
            ..
        })
    ));
    let state: (i64, i64, String, String, i64) = sqlx::query_as(
        "SELECT head_revision, acknowledged_revision, acknowledged_hash,
                (SELECT snapshot FROM request_history_immutable_outbox WHERE revision=901),
                (SELECT COUNT(*) FROM request_history_immutable_outbox WHERE revision=903)
         FROM request_history_identities WHERE source='native' AND request_id=$1 AND key_id=$2",
    )
    .bind(identity.request_id.to_string())
    .bind(identity.key_id.to_string())
    .fetch_one(&mut *tx)
    .await
    .unwrap();
    assert_eq!(state, (902, 902, "ack".into(), older.to_string(), 0));
    tx.rollback().await.unwrap();
}

#[tokio::test]
async fn immutable_capture_command_only_keeps_identity_and_exact_bytes() {
    let root = tempfile::tempdir().unwrap();
    let db = Database::connect(&format!(
        "sqlite://{}?mode=rwc",
        root.path().join("command.db").display()
    ))
    .await
    .unwrap();
    command_only_contract(&db).await;
}

#[tokio::test]
#[ignore = "requires the CI PostgreSQL service"]
async fn request_history_real_services_acceptance_postgres_immutable_capture_command_only_keeps_identity_and_exact_bytes()
 {
    let postgres = std::env::var("MTC_TEST_POSTGRES_URL").unwrap();
    let admin = sqlx::PgPool::connect(&postgres).await.unwrap();
    let schema = format!("history_command_{}", Uuid::now_v7().simple());
    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE SCHEMA {schema}")))
        .execute(&admin)
        .await
        .unwrap();
    let mut url = url::Url::parse(&postgres).unwrap();
    url.query_pairs_mut()
        .append_pair("options", &format!("-csearch_path={schema}"));
    let connection = Database::connect(url.as_str()).await;
    let result = std::panic::AssertUnwindSafe(async {
        let db = connection.as_ref().unwrap();
        command_only_contract(db).await;
        native_capture_keeps_owner_and_ack(db).await;
        tokio::time::timeout(Duration::from_secs(10), concurrent_retry_contract(db))
            .await
            .expect("retry must block on the first writer and finish after commit");
    })
    .catch_unwind()
    .await;
    // Both transactions are scoped to the contract. Even on timeout or panic
    // they drop before we drain the pool and remove the isolated schema.
    if let Ok(db) = connection {
        db.close().await;
    }
    let dropped = sqlx::query(sqlx::AssertSqlSafe(format!("DROP SCHEMA {schema} CASCADE")))
        .execute(&admin)
        .await;
    admin.close().await;
    if let Err(panic) = result {
        std::panic::resume_unwind(panic);
    }
    dropped.unwrap();
}

async fn concurrent_retry_contract(db: &Database) {
    // Only the first writer blocking this exact retry is a valid barrier.
    let identity = crate::request_history::HistoryIdentity {
        source: "event".into(),
        request_id: Uuid::now_v7(),
        tenant_id: Uuid::now_v7(),
        key_id: Uuid::now_v7(),
        created_at: 42,
    };
    let value = envelope(&identity, 999, 2 * 1024 * 1024);
    let mut first = db.pool.begin().await.unwrap();
    insert_envelope_in_transaction(&mut first, &identity, 999, &value)
        .await
        .unwrap();
    let tuple_before: String = sqlx::query_scalar(
        "SELECT ctid::text FROM request_history_immutable_outbox WHERE revision=999",
    )
    .fetch_one(&mut *first)
    .await
    .unwrap();
    let mut second = db.pool.begin().await.unwrap();
    let waiter: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *second)
        .await
        .unwrap();
    {
        let retry = insert_envelope_in_transaction(&mut second, &identity, 999, &value);
        tokio::pin!(retry);
        tokio::select! {
            result = &mut retry => {
                result.unwrap();
                panic!("retry completed before the first writer committed");
            }
            () = async {
                loop {
                    let blocked: bool = sqlx::query_scalar(
                        "SELECT pg_backend_pid() = ANY(pg_blocking_pids($1))",
                    )
                    .bind(waiter)
                    .fetch_one(&mut *first)
                    .await
                    .unwrap();
                    if blocked {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(25)).await;
                }
            } => {}
        }
        first.commit().await.unwrap();
        retry.await.unwrap();
    }
    second.commit().await.unwrap();
    let stored: String = sqlx::query_scalar(
        "SELECT snapshot FROM request_history_immutable_outbox WHERE revision=999",
    )
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(stored, serde_json::to_string(&value).unwrap());
    let tuple_after: String = sqlx::query_scalar(
        "SELECT ctid::text FROM request_history_immutable_outbox WHERE revision=999",
    )
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(tuple_before, tuple_after);
}
