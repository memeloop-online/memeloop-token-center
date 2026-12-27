use super::*;

async fn reviewed_body_completion(url: &str) {
    let db = Database::connect(url).await.unwrap();
    db.migrate().await.unwrap();
    let db = db
        .with_terminal_stats_write_enabled(true)
        .with_deferred_request_events(crate::config::DeferredRequestEvents::TerminalAndArchive)
        .unwrap();
    let (key, reservation, id) = deferred_success(&db).await;
    let at: i64 =
        sqlx::query_scalar("SELECT created_at FROM terminal_projection_outbox WHERE request_id=$1")
            .bind(id.to_string())
            .fetch_one(&db.pool)
            .await
            .unwrap();
    // Like recover-session-body, start with no serving schema track.
    let reader = Database::connect_for_conversation_projector(url, 2, 2)
        .await
        .unwrap();
    reader
        .verify_reviewed_session_archive_schema()
        .await
        .unwrap();
    let writer = reader.clone().with_terminal_stats_write_enabled(true);
    writer
        .resume_reviewed_body_completion(id, key.tenant_id, key.key_id, at)
        .await
        .unwrap();
    let batch = TerminalRecoveryBatch {
        from_created_at: at,
        to_created_at: at + 1,
        after: None,
        limit: 1,
        events_only: false,
        apply: true,
    };
    assert_eq!(
        db.recover_terminal_stats_batch(batch)
            .await
            .unwrap()
            .applied,
        1
    );
    reader
        .resume_reviewed_body_completion(id, key.tenant_id, key.key_id, at)
        .await
        .unwrap();
    writer
        .resume_reviewed_body_completion(id, key.tenant_id, key.key_id, at + 1)
        .await
        .unwrap();
    let status = "SELECT o.finished_event_pending,t.attempts,t.projected_at
                  FROM proxy_operational_terminals o JOIN terminal_projection_outbox t
                  ON t.request_id=o.request_id WHERE t.request_id=$1";
    let before: (i64, i64, Option<i64>) = sqlx::query_as(status)
        .bind(id.to_string())
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!(before, (1, 1, None));
    for _ in 0..2 {
        writer
            .resume_reviewed_body_completion(id, key.tenant_id, key.key_id, at)
            .await
            .unwrap();
        let after: (i64, i64, Option<i64>) = sqlx::query_as(status)
            .bind(id.to_string())
            .fetch_one(&db.pool)
            .await
            .unwrap();
        assert!(matches!(after, (0, 2, Some(_))));
    }
    let events: Vec<String> = sqlx::query_scalar(
        "SELECT event_kind FROM request_events WHERE request_id=$1
         AND event_kind IN ('finished','projected') ORDER BY event_at,event_id",
    )
    .bind(id.to_string())
    .fetch_all(&db.pool)
    .await
    .unwrap();
    assert_eq!(events, ["finished", "projected"]);
    assert_counts_for_event(&db, id, reservation.id, 1, "finished").await;
    reader.close().await;
    db.close().await;
}

#[tokio::test]
async fn sqlite_reviewed_body_completion() {
    let dir = tempfile::tempdir().unwrap();
    reviewed_body_completion(&format!(
        "sqlite://{}/pair.db?mode=rwc",
        dir.path().display()
    ))
    .await;
}

#[tokio::test]
#[ignore = "dedicated PostgreSQL workflow"]
async fn postgres_reviewed_body_completion() {
    let url = std::env::var("MTC_TEST_POSTGRES_URL").unwrap();
    let isolated = PostgresTestDatabase::create(&url).await;
    reviewed_body_completion(isolated.url()).await;
    isolated.cleanup().await;
}
