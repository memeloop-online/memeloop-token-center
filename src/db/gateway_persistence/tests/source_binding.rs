use super::*;

#[tokio::test]
async fn postgres_source_binding_uses_owned_partition_and_preserves_replay() {
    let Ok(url) = std::env::var("MTC_TEST_POSTGRES_URL") else {
        return;
    };
    let isolated = crate::db::test_support::PostgresTestDatabase::create(&url).await;
    let database = Database::connect(isolated.url()).await.unwrap();
    let fixture = Fixture::with_database(database, tempfile::tempdir().unwrap()).await;
    let db = &fixture.database;
    let request_id = Uuid::now_v7();
    let locator =
        crate::gateway_body::request_spool::request_body_object_key(&request_id.to_string())
            .unwrap();
    let reservation = db
        .start_proxy_request(StartProxyRequest {
            request_id,
            key: &fixture.key,
            price: &fixture.price,
            input_token_ceiling: 7,
            output_token_ceiling: 11,
            protocol: "openai",
            model: "isolation",
            request_object: &locator,
            upstream_account_id: None,
            model_route_id: None,
        })
        .await
        .unwrap();
    let identity = ArchiveSpoolIdentity {
        request_id,
        tenant_id: fixture.key.tenant_id,
        reservation_id: reservation.id,
    };
    let created_at: i64 =
        sqlx::query_scalar("SELECT created_at FROM request_record_locators WHERE id=$1")
            .bind(request_id.to_string())
            .fetch_one(&db.pool)
            .await
            .unwrap();
    let historical = created_at - 30 * 86_400_000;
    // The locator remains the single authority when history contains another
    // physical row bearing the same request UUID in a different partition.
    sqlx::query("INSERT INTO request_records (id,tenant_id,key_id,created_at,protocol,model,input_tokens,output_tokens,cost_micros,request_object,reservation_id) SELECT id,tenant_id,key_id,$2,protocol,model,0,0,0,request_object,reservation_id FROM request_records WHERE id=$1 AND created_at=$3")
        .bind(request_id.to_string()).bind(historical).bind(created_at).execute(&db.pool).await.unwrap();
    let mut wrong = identity;
    wrong.tenant_id = Uuid::now_v7();
    assert!(
        !db.record_request_source_state(
            wrong,
            &locator,
            2,
            *blake3::hash(b"{}").as_bytes(),
            None,
            false
        )
        .await
        .unwrap()
    );
    wrong = identity;
    wrong.reservation_id = Uuid::now_v7();
    assert!(
        !db.record_request_source_state(
            wrong,
            &locator,
            2,
            *blake3::hash(b"{}").as_bytes(),
            None,
            false
        )
        .await
        .unwrap()
    );
    sqlx::query("UPDATE request_records SET request_object='different-source' WHERE id=$1 AND created_at=$2")
        .bind(request_id.to_string()).bind(created_at).execute(&db.pool).await.unwrap();
    assert!(
        !db.record_request_source_state(
            identity,
            &locator,
            2,
            *blake3::hash(b"{}").as_bytes(),
            None,
            false
        )
        .await
        .unwrap()
    );
    sqlx::query("UPDATE request_records SET request_object=$3 WHERE id=$1 AND created_at=$2")
        .bind(request_id.to_string())
        .bind(created_at)
        .bind(&locator)
        .execute(&db.pool)
        .await
        .unwrap();
    let absent: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM archive_staging_attempts WHERE attempt_id=$1")
            .bind(request_id.to_string())
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(absent, 0, "ownership mismatch writes no staging state");
    let request_version = "SELECT xmin::text FROM request_records WHERE id=$1 AND created_at=$2";
    let before: String = sqlx::query_scalar(request_version)
        .bind(request_id.to_string())
        .bind(created_at)
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert!(
        db.record_request_source_state(
            identity,
            &locator,
            2,
            *blake3::hash(b"{}").as_bytes(),
            None,
            false
        )
        .await
        .unwrap()
    );
    let stage_version = "SELECT xmin::text FROM archive_staging_attempts WHERE attempt_id=$1";
    let stage_before: String = sqlx::query_scalar(stage_version)
        .bind(request_id.to_string())
        .fetch_one(&db.pool)
        .await
        .unwrap();
    let mut tx = db.begin_write_transaction().await.unwrap();
    db.locked_source_owner(&mut tx, identity, &locator)
        .await
        .unwrap()
        .unwrap();
    db.locked_source_stage(&mut tx, identity)
        .await
        .unwrap()
        .unwrap();
    for sql in [
        "SELECT id FROM request_records WHERE id=$1 FOR NO KEY UPDATE NOWAIT",
        "SELECT attempt_id FROM archive_staging_attempts WHERE attempt_id=$1 FOR NO KEY UPDATE NOWAIT",
    ] {
        let error = sqlx::query(sql)
            .bind(request_id.to_string())
            .execute(&db.gateway_persistence.pool)
            .await
            .unwrap_err();
        assert_eq!(
            error.as_database_error().unwrap().code().as_deref(),
            Some("55P03")
        );
    }
    tx.commit().await.unwrap();
    let stage_after: String = sqlx::query_scalar(stage_version)
        .bind(request_id.to_string())
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!(
        stage_before, stage_after,
        "locking must not rewrite the stage"
    );
    assert!(
        db.record_request_source_state(
            identity,
            &locator,
            2,
            *blake3::hash(b"{}").as_bytes(),
            Some(true),
            false
        )
        .await
        .unwrap()
    );
    let after: String = sqlx::query_scalar(request_version)
        .bind(request_id.to_string())
        .bind(created_at)
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!(before, after, "source binding must not rewrite the request");
    assert!(
        !db.record_request_source_state(
            identity,
            &locator,
            2,
            *blake3::hash(b"{}").as_bytes(),
            Some(true),
            false
        )
        .await
        .unwrap()
    );
    let events: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM request_events WHERE request_id=$1 AND event_kind='archive_bound'",
    )
    .bind(request_id.to_string())
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(events, 1, "metadata replay emits one bound event");
    let status: String = sqlx::query_scalar("SELECT status FROM usage_reservations WHERE id=$1")
        .bind(reservation.id.to_string())
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!(status, "reserved");
    let plan = sqlx::query_scalar::<_, String>(sqlx::AssertSqlSafe(format!(
        "EXPLAIN (FORMAT TEXT) {PG_SOURCE_OWNER}"
    )))
    .bind(request_id.to_string())
    .bind(fixture.key.tenant_id.to_string())
    .bind(reservation.id.to_string())
    .bind(&locator)
    .bind(created_at)
    .bind(fixture.key.key_id.to_string())
    .fetch_all(&db.pool)
    .await
    .unwrap();
    let relation_scans: Vec<_> = plan
        .iter()
        .filter(|line| line.contains("Scan ") && line.contains("request_records_"))
        .collect();
    assert_eq!(
        relation_scans.len(),
        1,
        "source ownership targets one physical partition: {plan:?}"
    );
    println!("SOURCE_BINDING_PARTITION_PLAN {}", plan.join("\n"));
    db.close().await;
    isolated.cleanup().await;
}

#[tokio::test]
async fn sqlite_source_binding_requires_the_exact_locator_owned_row() {
    let fixture = Fixture::new().await;
    let db = &fixture.database;
    let request_id = Uuid::now_v7();
    let locator =
        crate::gateway_body::request_spool::request_body_object_key(&request_id.to_string())
            .unwrap();
    let reservation = db
        .start_proxy_request(StartProxyRequest {
            request_id,
            key: &fixture.key,
            price: &fixture.price,
            input_token_ceiling: 7,
            output_token_ceiling: 11,
            protocol: "openai",
            model: "isolation",
            request_object: &locator,
            upstream_account_id: None,
            model_route_id: None,
        })
        .await
        .unwrap();
    let identity = ArchiveSpoolIdentity {
        request_id,
        tenant_id: fixture.key.tenant_id,
        reservation_id: reservation.id,
    };
    let digest = *blake3::hash(b"{}").as_bytes();
    for wrong in [
        ArchiveSpoolIdentity {
            tenant_id: Uuid::now_v7(),
            ..identity
        },
        ArchiveSpoolIdentity {
            reservation_id: Uuid::now_v7(),
            ..identity
        },
    ] {
        assert!(
            !db.record_request_source_state(wrong, &locator, 2, digest, None, false)
                .await
                .unwrap()
        );
    }
    // Each locator coordinate must identify the same physical record.
    for statement in [
        "UPDATE request_record_locators SET created_at = created_at + 1 WHERE id = $1",
        "UPDATE request_record_locators SET key_id = $2 WHERE id = $1",
        "UPDATE request_records SET request_object = 'different-source' WHERE id = $1",
    ] {
        let mut tx = db.begin_write_transaction().await.unwrap();
        let query = sqlx::query(statement).bind(request_id.to_string());
        let query = if statement.contains("$2") {
            query.bind(Uuid::now_v7().to_string())
        } else {
            query
        };
        query.execute(&mut *tx).await.unwrap();
        tx.commit().await.unwrap();
        assert!(
            !db.record_request_source_state(identity, &locator, 2, digest, None, false)
                .await
                .unwrap()
        );
        sqlx::query("UPDATE request_record_locators SET created_at = (SELECT created_at FROM request_records WHERE id = $1), key_id = $2 WHERE id = $1")
            .bind(request_id.to_string()).bind(fixture.key.key_id.to_string()).execute(&db.pool).await.unwrap();
        sqlx::query("UPDATE request_records SET request_object = $2 WHERE id = $1")
            .bind(request_id.to_string())
            .bind(&locator)
            .execute(&db.pool)
            .await
            .unwrap();
    }
    let absent: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM archive_staging_attempts WHERE attempt_id = $1")
            .bind(request_id.to_string())
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(
        absent, 0,
        "mismatched ownership must create no staging state"
    );
    assert!(
        db.record_request_source_state(identity, &locator, 2, digest, None, false)
            .await
            .unwrap()
    );
    assert!(
        db.record_request_source_state(identity, &locator, 2, digest, Some(true), false)
            .await
            .unwrap()
    );
    assert!(
        !db.record_request_source_state(identity, &locator, 2, digest, Some(true), false)
            .await
            .unwrap()
    );
    let bound: (String, i64, String) = sqlx::query_as("SELECT state, body_byte_count, body_blake3 FROM request_archive_spools WHERE request_id = $1")
        .bind(request_id.to_string()).fetch_one(&db.pool).await.unwrap();
    assert_eq!(
        bound,
        ("bound".into(), 2, blake3::hash(b"{}").to_hex().to_string())
    );
    let events: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM request_events WHERE request_id = $1 AND event_kind = 'archive_bound'")
        .bind(request_id.to_string()).fetch_one(&db.pool).await.unwrap();
    assert_eq!(events, 1);
    db.close().await;
}
