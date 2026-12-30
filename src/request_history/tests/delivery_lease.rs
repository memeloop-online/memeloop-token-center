use super::*;
use crate::db::{Database, test_support::PostgresTestDatabase};
use std::sync::Arc;
use tokio::{sync::Notify, time::Duration};

async fn freeze(pool: &sqlx::PgPool, row: &HistorySnapshot) {
    let id = &row.identity;
    sqlx::query(
        "INSERT INTO request_history_immutable_outbox
            (revision,source,request_id,tenant_id,key_id,created_at,snapshot,delivery_snapshot)
         VALUES ($1,'native',$2,$3,$4,$5,'{}',$6)",
    )
    .bind(row.revision)
    .bind(id.request_id.to_string())
    .bind(id.tenant_id.to_string())
    .bind(id.key_id.to_string())
    .bind(id.created_at)
    .bind(serde_json::to_string(row).unwrap())
    .execute(pool)
    .await
    .unwrap();
}

#[tokio::test]
#[ignore = "existing CI supplies the real PostgreSQL service"]
async fn request_history_real_services_acceptance_worker_and_pinned_share_delivery() {
    let url = std::env::var("MTC_TEST_POSTGRES_URL").unwrap();
    let fixture = PostgresTestDatabase::create(&url).await;
    let db = Database::connect_with_max(fixture.url(), 1).await.unwrap();
    db.migrate().await.unwrap();
    db.history_start().await.unwrap();
    let pool = sqlx::PgPool::connect(fixture.url()).await.unwrap();
    let mut pinned = batchable_snapshot(20, 0);
    pinned.statistics = Some(HistoryStatistics {
        status: "success".into(),
        input_tokens: 1,
        output_tokens: 2,
        cache_known_read_tokens: None,
        cache_known_input_tokens: None,
        cost_micros: Some(0),
        currency: Some("USD".into()),
    });
    pinned.read_model["archive"] = json!({"request_object":"reviewed","response_object":null});
    let id = &pinned.identity;
    sqlx::query(
        "INSERT INTO request_history_identities
         (source,request_id,tenant_id,key_id,created_at,head_revision)
         VALUES ('native',$1,$2,$3,$4,20)",
    )
    .bind(id.request_id.to_string())
    .bind(id.tenant_id.to_string())
    .bind(id.key_id.to_string())
    .bind(id.created_at)
    .execute(&pool)
    .await
    .unwrap();
    freeze(&pool, &pinned).await;
    freeze(&pool, &batchable_snapshot(21, 0)).await;

    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let (sent, mut calls) = tokio::sync::mpsc::unbounded_channel();
    let router = axum::Router::new().route(
        "/",
        axum::routing::post({
            let entered = entered.clone();
            let release = release.clone();
            move |body: String| {
                let (sent, entered, release) = (sent.clone(), entered.clone(), release.clone());
                async move {
                    let revisions: Vec<_> = body
                        .lines()
                        .map(|line| {
                            serde_json::from_str::<serde_json::Value>(line).unwrap()["revision"]
                                .as_i64()
                                .unwrap()
                        })
                        .collect();
                    sent.send(revisions.clone()).unwrap();
                    if revisions == [20] {
                        entered.notify_one();
                        release.notified().await;
                    }
                    if revisions == [22] {
                        "ambiguous insert"
                    } else {
                        ""
                    }
                }
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let client = ClickHouse::new(
        reqwest::Client::new(),
        &endpoint,
        "default".into(),
        "default".into(),
        String::new(),
    )
    .unwrap();

    let stale = db.history_pending_scoped(2, None, None).await.unwrap();
    assert_eq!(stale.len(), 2);
    let stale_db = db.history_delivery_pool();
    let binding = stale_db.history_check_export_target(&client).await.unwrap();
    let mut stale_lease = stale_db
        .history_delivery_lease(&binding)
        .await
        .unwrap()
        .unwrap();
    let exact = db.history_delivery_pool();
    let scope = ExactHistoryExport {
        identity: id.clone(),
        revision: 20,
    };
    let pin = exact_native::ArchivePin {
        revision: 20,
        request: "reviewed",
        response: None,
    };
    let a = migration::export_batch_scoped(
        &db,
        &exact,
        &client,
        1,
        std::slice::from_ref(&scope),
        Some(pin),
    );
    let b = async {
        entered.notified().await;
        assert_eq!(calls.try_recv().unwrap(), [20]);
        // HTTP must not hold the forwarding/identity locks or the only normal connection.
        sqlx::query("SELECT head_revision FROM request_history_identities FOR UPDATE NOWAIT")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(migration::export_page(&db, &client, 2).await.unwrap(), 1);
        assert_eq!(calls.try_recv().unwrap(), [21]);
        assert_eq!(db.history_pending_count().await.unwrap(), 1);
        assert_eq!(migration::export_page(&db, &client, 1).await.unwrap(), 0);
        assert!(calls.try_recv().is_err());
        release.notify_one();
    };
    let (report, ()) = tokio::time::timeout(Duration::from_secs(10), async { tokio::join!(a, b) })
        .await
        .unwrap();
    assert_eq!(report.map_err(|f| f.error).unwrap().acked, 1);
    assert_eq!(db.history_pending_count().await.unwrap(), 0);
    // B prepared both rows before A committed and may now acquire both locks.
    assert!(
        Database::history_claim_delivery(&mut stale_lease, &stale, &[0, 1], false)
            .await
            .unwrap()
            .is_empty()
    );
    stale_lease.rollback().await.unwrap();

    // A compact ACK for 20 is not an ACK for an older outstanding revision.
    let mut older = pinned.clone();
    older.revision = 19;
    freeze(&pool, &older).await;
    let mut lease = exact
        .history_delivery_lease(&binding)
        .await
        .unwrap()
        .unwrap();
    assert!(
        Database::history_claim_delivery(&mut lease, &[older], &[0], true)
            .await
            .unwrap()
            .is_empty(),
        "a scoped native request cannot deliver a superseded head"
    );
    lease.rollback().await.unwrap();
    assert_eq!(migration::export_page(&db, &client, 1).await.unwrap(), 1);
    assert_eq!(calls.try_recv().unwrap(), [19]);
    let head = db
        .history_native_heads(std::slice::from_ref(id))
        .await
        .unwrap();
    assert_eq!(head[0].acknowledged_revision, Some(20));
    assert_eq!(
        head[0].acknowledged_hash,
        Some(canonical_hash(&pinned).unwrap())
    );

    // The ordinary exporter must use the same finite SQL/lock limits as
    // scoped delivery. A competing DELETE lock outlives the ACK timeout.
    let blocked = batchable_snapshot(24, 0);
    freeze(&pool, &blocked).await;
    let mut blocker = pool.begin().await.unwrap();
    sqlx::query(
        "SELECT revision FROM request_history_immutable_outbox WHERE revision=24 FOR UPDATE",
    )
    .fetch_one(&mut *blocker)
    .await
    .unwrap();
    let result = tokio::time::timeout(
        Duration::from_secs(5),
        migration::export_page(&db, &client, 1),
    )
    .await
    .expect("ordinary ACK exceeded the dedicated lock budget");
    let Err(HistoryError::Sql(error)) = result else {
        panic!("expected PostgreSQL lock timeout");
    };
    assert_eq!(
        error.as_database_error().unwrap().code().as_deref(),
        Some("55P03")
    );
    assert_eq!(calls.try_recv().unwrap(), [24]);
    assert_eq!(db.history_pending_count().await.unwrap(), 1);
    let mut lease = exact
        .history_delivery_lease(&binding)
        .await
        .unwrap()
        .unwrap();
    let claimed = Database::history_claim_delivery(&mut lease, &[blocked], &[0], false)
        .await
        .unwrap();
    assert!(
        claimed.contains(&0),
        "failed ACK retained its advisory lock"
    );
    lease.rollback().await.unwrap();
    blocker.rollback().await.unwrap();

    // All ACK statements succeed, then PostgreSQL rejects COMMIT. The caller
    // cannot count the provisional DELETEs or retry the POST in this invocation.
    freeze(&pool, &batchable_snapshot(23, 0)).await;
    sqlx::raw_sql(
        "CREATE FUNCTION reject_history_ack() RETURNS trigger LANGUAGE plpgsql AS $$
             BEGIN RAISE EXCEPTION 'deferred ACK rejected'; END $$;
         CREATE CONSTRAINT TRIGGER reject_history_ack AFTER DELETE ON request_history_immutable_outbox
         DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION reject_history_ack()",
    ).execute(&pool).await.unwrap();
    let Err(failure) = migration::export_batch(&db, &exact, &client, 1).await else {
        panic!("failed COMMIT reported success");
    };
    assert_eq!(failure.stage, "acknowledge");
    assert_eq!(failure.acked, None);
    let HistoryError::Sql(error) = failure.error else {
        panic!("expected PostgreSQL COMMIT rejection");
    };
    assert_eq!(
        error.as_database_error().unwrap().code().as_deref(),
        Some("P0001")
    );
    assert_eq!(calls.try_recv().unwrap(), [23]);
    assert_eq!(db.history_pending_count().await.unwrap(), 2);
    freeze(&pool, &batchable_snapshot(22, 0)).await;
    assert!(matches!(
        migration::export_page(&db, &client, 1).await,
        Err(HistoryError::Unavailable)
    ));
    assert_eq!(calls.try_recv().unwrap(), [22]);
    assert!(calls.try_recv().is_err());
    assert_eq!(db.history_pending_count().await.unwrap(), 3);
    let receipts: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM request_history_identities WHERE acknowledged_revision IN (22,23,24)",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(receipts, 0);

    // Deterministically expose a new epoch at the first sub-batch's commit.
    // Both owner and ceiling remain NULL, as after a fence/resume cycle.
    sqlx::raw_sql(
        "DROP TRIGGER reject_history_ack ON request_history_immutable_outbox;
         CREATE FUNCTION next_history_epoch() RETURNS trigger LANGUAGE plpgsql AS $$
             BEGIN
               UPDATE request_history_delivery_control SET epoch=epoch+1 WHERE id=1;
               RETURN OLD;
             END $$;
         CREATE TRIGGER next_history_epoch AFTER DELETE ON request_history_immutable_outbox
         FOR EACH ROW EXECUTE FUNCTION next_history_epoch()",
    )
    .execute(&pool)
    .await
    .unwrap();
    for revision in [10, 11] {
        freeze(&pool, &batchable_snapshot(revision, 600_000)).await;
    }
    let Err(failure) = migration::export_batch(&db, &exact, &client, 2).await else {
        panic!("the second HTTP batch adopted a new fence");
    };
    assert_eq!(failure.stage, "lease_validate");
    assert!(matches!(failure.error, HistoryError::Changed));
    assert_eq!(failure.acked, Some(1));
    assert_eq!(calls.try_recv().unwrap(), [10]);
    assert!(calls.try_recv().is_err());
    assert_eq!(db.history_pending_count().await.unwrap(), 4);
    server.abort();
    stale_db.close().await;
    exact.close().await;
    db.close().await;
    pool.close().await;
    fixture.cleanup().await;
}
