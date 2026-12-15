use memeloop_token_center::{db::unix_millis, model::AuthenticatedKey};
use sqlx::AnyPool;
use uuid::Uuid;

// Direct request fixtures bypass the proxy, which normally owns and renews the lease.
pub async fn lease_request(pool: &AnyPool, key: &AuthenticatedKey, request_id: Uuid) {
    let leased = sqlx::query(
        "UPDATE request_records SET proxy_owner_token = $1, proxy_owner_expires_at = $2
         WHERE id = $3 AND tenant_id = $4 AND key_id = $5 AND completed_at IS NULL",
    )
    .bind(Uuid::now_v7().to_string())
    .bind(unix_millis() + 300_000)
    .bind(request_id.to_string())
    .bind(key.tenant_id.to_string())
    .bind(key.key_id.to_string())
    .execute(pool)
    .await
    .expect("lease active logical-session request");
    assert_eq!(leased.rows_affected(), 1);
}
