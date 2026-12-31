use super::*;

type LeaseState = (
    Option<String>,
    Option<i64>,
    Option<String>,
    Option<i64>,
    i64,
    Option<String>,
    Option<String>,
    Option<i64>,
);
async fn lease_state(db: &Database, request: Uuid) -> LeaseState {
    sqlx::query_as("SELECT lease_owner,lease_expires_at,terminal_lease_owner,terminal_lease_expires_at,attempts,semantic_snapshot_json,semantic_payload_snapshot_json,projected_at FROM conversation_projection_outbox WHERE request_id=$1")
        .bind(request.to_string()).fetch_one(&db.pool).await.unwrap()
}

async fn active_primary_contract(database_url: String) {
    let fixture = Fixture::new_with_source_order(
        database_url.clone(),
        false,
        None,
        None,
        ArchiveBeforeTerminal::Bound,
        true,
    )
    .await;
    let db = &fixture.state.db;
    // A distinct pool represents another worker, not another call with A's owner.
    let competitor = Database::connect(&database_url).await.unwrap();
    let request = fixture.request_id;
    sqlx::query("UPDATE conversation_projection_outbox SET projected_at=NULL,lease_owner=NULL,lease_expires_at=NULL,terminal_lease_owner=NULL,terminal_lease_expires_at=NULL,semantic_snapshot_json=NULL,semantic_payload_snapshot_json=NULL WHERE request_id=$1")
        .bind(request.to_string()).execute(&db.pool).await.unwrap();
    let owner = Uuid::now_v7();
    assert_eq!(
        db.claim_conversation_archive_tasks(owner, 1).await.unwrap()[0].request_id,
        request
    );
    let locators = db.session_body_locators(request).await.unwrap().unwrap();
    let prepared = fixture
        .state
        .archive
        .prepare_session_body_streamed(
            fixture.key.tenant_id,
            request,
            ConversationHints::default(),
            locators.request,
            locators.response,
            true,
        )
        .await
        .unwrap()
        .unwrap();
    assert!(
        db.prepare_archived_session_body_archive(
            owner,
            request,
            prepared.atoms,
            &prepared.nodes,
            &prepared.media
        )
        .await
        .unwrap()
    );
    let before = lease_state(db, request).await;
    assert!(before.5.is_some());
    assert!(
        competitor
            .claim_conversation_archive_tasks(Uuid::now_v7(), 32)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        lease_state(db, request).await,
        before,
        "B must not change attempts, owner or snapshot while A is active"
    );
    let neighbor = Uuid::now_v7();
    sqlx::query("INSERT INTO conversation_projection_outbox (request_id,tenant_id,key_id,principal_id,request_json,hints_json,observed_at) SELECT $1,tenant_id,key_id,principal_id,request_json,hints_json,observed_at+1 FROM conversation_projection_outbox WHERE request_id=$2")
        .bind(neighbor.to_string()).bind(request.to_string()).execute(&db.pool).await.unwrap();
    let adjacent = competitor
        .claim_conversation_archive_tasks(Uuid::now_v7(), 1)
        .await
        .unwrap();
    assert_eq!(adjacent.len(), 1);
    assert_eq!(
        adjacent[0].request_id, neighbor,
        "a protected first row must not hide eligible neighbors"
    );
    assert_eq!(lease_state(db, request).await, before);
    sqlx::query("UPDATE conversation_projection_outbox SET projected_at=1 WHERE request_id=$1")
        .bind(neighbor.to_string())
        .execute(&db.pool)
        .await
        .unwrap();
    assert!(db.ensure_session_body_claim(owner, request).await.unwrap());
    assert!(
        db.archive_claimed_conversation_task(owner, request)
            .await
            .unwrap()
    );

    // Both durable snapshot columns have identical claim ownership rules.
    for payload in [false, true] {
        let a = Uuid::now_v7();
        sqlx::query("UPDATE conversation_projection_outbox SET projected_at=NULL,lease_owner=$2,lease_expires_at=$3,terminal_lease_owner=NULL,terminal_lease_expires_at=NULL,semantic_snapshot_json=$4,semantic_payload_snapshot_json=$5 WHERE request_id=$1")
            .bind(request.to_string()).bind(a.to_string()).bind(unix_millis()+300000)
            .bind(if payload { None } else { before.5.as_deref() })
            .bind(if payload { before.5.as_deref() } else { None })
            .execute(&db.pool).await.unwrap();
        let protected = lease_state(db, request).await;
        assert!(db.ensure_session_body_claim(a, request).await.unwrap());
        assert!(
            competitor
                .claim_conversation_archive_tasks(Uuid::now_v7(), 1)
                .await
                .unwrap()
                .is_empty()
        );
        assert_eq!(lease_state(db, request).await, protected);
        let near_expiry = unix_millis() + 45_000;
        sqlx::query(
            "UPDATE conversation_projection_outbox SET lease_expires_at=$1 WHERE request_id=$2",
        )
        .bind(near_expiry)
        .bind(request.to_string())
        .execute(&db.pool)
        .await
        .unwrap();
        assert!(db.ensure_session_body_claim(a, request).await.unwrap());
        assert!(lease_state(db, request).await.1.unwrap() > near_expiry);
        // Controlled fixture expiry, never production time/lease mutation.
        sqlx::query(
            "UPDATE conversation_projection_outbox SET lease_expires_at=0 WHERE request_id=$1",
        )
        .bind(request.to_string())
        .execute(&db.pool)
        .await
        .unwrap();
        assert!(!db.ensure_session_body_claim(a, request).await.unwrap());
        let b = Uuid::now_v7();
        assert_eq!(
            competitor
                .claim_conversation_archive_tasks(b, 1)
                .await
                .unwrap()[0]
                .request_id,
            request
        );
        assert!(!db.ensure_session_body_claim(a, request).await.unwrap());
        assert!(
            competitor
                .ensure_session_body_claim(b, request)
                .await
                .unwrap()
        );

        // The special pinned primary still uses its independent terminal lease.
        sqlx::query("UPDATE conversation_projection_outbox SET lease_owner='terminal-v118',lease_expires_at=9223372036854775807,terminal_lease_owner=NULL,terminal_lease_expires_at=NULL WHERE request_id=$1").bind(request.to_string()).execute(&db.pool).await.unwrap();
        let terminal_owner = Uuid::now_v7();
        assert_eq!(
            competitor
                .claim_conversation_archive_tasks(terminal_owner, 1)
                .await
                .unwrap()[0]
                .request_id,
            request
        );
        let claimed = lease_state(db, request).await;
        assert!(
            db.ensure_session_body_claim(terminal_owner, request)
                .await
                .unwrap()
        );
        assert_eq!(claimed.0.as_deref(), Some("terminal-v118"));
        assert_eq!(
            claimed.2.as_deref(),
            Some(terminal_owner.to_string().as_str())
        );
        assert!(
            db.claim_conversation_archive_tasks(Uuid::now_v7(), 1)
                .await
                .unwrap()
                .is_empty()
        );
        assert_eq!(lease_state(db, request).await, claimed);
    }
    competitor.pool.close().await;
}

#[tokio::test]
async fn sqlite_active_primary_snapshot_cannot_be_claimed_as_terminal() {
    run_sqlite(active_primary_contract).await;
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn postgres_active_primary_snapshot_cannot_be_claimed_as_terminal() {
    run_postgres(
        Some("active primary lease contract requires PostgreSQL"),
        active_primary_contract,
    )
    .await;
}
