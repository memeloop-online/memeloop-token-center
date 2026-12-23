use crate::db::request_pool::RequestPool as AnyPool;
use sqlx::{Any, Row, Transaction};
use uuid::Uuid;

use crate::error::AppError;

const CREDENTIAL_SUBJECT: &str = "credential";
const ROUTE_SUBJECT: &str = "route";

// Rolling upgrade/rollback bridge for writers that still UPDATE generation.
// FOR KEY SHARE would allow that non-key UPDATE. FOR SHARE excludes it but
// lets all new writers proceed together. Keep discovery in a later statement
// so READ COMMITTED sees the legacy writer's committed edges after a wait.
async fn share_legacy_fence(
    tx: &mut Transaction<'_, Any>,
    tenant_id: &str,
) -> Result<(), AppError> {
    if tx.as_mut().backend_name() != "PostgreSQL" {
        return Ok(());
    }
    const SHARE: &str =
        "SELECT tenant_id FROM routing_relation_write_locks WHERE tenant_id = $1 FOR SHARE";
    if sqlx::query(SHARE)
        .bind(tenant_id)
        .fetch_optional(&mut **tx)
        .await?
        .is_none()
    {
        // Tenants created after migration 48 may have no row. If another
        // transaction inserts first, lock its row under a fresh snapshot.
        sqlx::query(
            "INSERT INTO routing_relation_write_locks (tenant_id, generation) \
             SELECT id, 0 FROM tenants WHERE id = $1 ON CONFLICT (tenant_id) DO NOTHING",
        )
        .bind(tenant_id)
        .execute(&mut **tx)
        .await?;
        sqlx::query(SHARE)
            .bind(tenant_id)
            .fetch_optional(&mut **tx)
            .await?
            .ok_or(AppError::NotFound)?;
    }
    Ok(())
}

// SQLite already holds BEGIN IMMEDIATE. On PostgreSQL take transaction locks
// in phases: create identity, routes, catalog accounts, then reverse endpoints.
// Sort inside each batch so opposite input orders cannot deadlock.
async fn lock_keys(
    tx: &mut Transaction<'_, Any>,
    tenant_id: &str,
    keys: Vec<String>,
    shared: bool,
) -> Result<(), AppError> {
    if keys.is_empty() || tx.as_mut().backend_name() != "PostgreSQL" {
        return Ok(());
    }
    let sql = if shared {
        "SELECT pg_advisory_xact_lock_shared(hashtextextended($1 || value, 0)) \
         FROM jsonb_array_elements_text($2::jsonb) ORDER BY value COLLATE \"C\""
    } else {
        "SELECT pg_advisory_xact_lock(hashtextextended($1 || value, 0)) \
         FROM jsonb_array_elements_text($2::jsonb) ORDER BY value COLLATE \"C\""
    };
    sqlx::query(sql)
        .bind(format!("mtc:routing:{tenant_id}:"))
        .bind(serde_json::json!(keys).to_string())
        .execute(&mut **tx)
        .await?;
    Ok(())
}

pub(super) async fn lock_create(
    tx: &mut Transaction<'_, Any>,
    tenant_id: &str,
    key: Option<&super::RouteCreateIdempotencyKey>,
    fingerprint: &str,
) -> Result<(), AppError> {
    share_legacy_fence(tx, tenant_id).await?;
    let identity = match key {
        Some(key) => format!("request:{:?}", key.as_bytes()),
        None => format!("equivalent:{fingerprint}"),
    };
    lock_keys(tx, tenant_id, vec![identity], false).await
}

pub(crate) async fn lock_catalog(
    tx: &mut Transaction<'_, Any>,
    tenant_id: &str,
    account_id: Uuid,
) -> Result<(), AppError> {
    share_legacy_fence(tx, tenant_id).await?;
    lock_keys(tx, tenant_id, vec![format!("account:{account_id}")], false).await
}

pub(crate) async fn lock_route(
    tx: &mut Transaction<'_, Any>,
    tenant_id: &str,
    route_id: Uuid,
    accounts: &[Uuid],
    included: &[Uuid],
) -> Result<(), AppError> {
    share_legacy_fence(tx, tenant_id).await?;
    lock_route_candidates(tx, tenant_id, route_id, accounts, included).await
}

// Create already acquired the compatibility fence before replay lookup.
pub(super) async fn lock_route_candidates(
    tx: &mut Transaction<'_, Any>,
    tenant_id: &str,
    route_id: Uuid,
    accounts: &[Uuid],
    included: &[Uuid],
) -> Result<(), AppError> {
    if tx.as_mut().backend_name() != "PostgreSQL" {
        return Ok(());
    }
    lock_keys(tx, tenant_id, vec![format!("route:{route_id}")], false).await?;
    // Cover removed as well as added candidates, including group evidence.
    let mut ids: Vec<String> = sqlx::query_scalar(
        "SELECT upstream_account_id FROM model_route_upstream_accounts \
         WHERE tenant_id = $1 AND model_route_id = $2 \
         UNION SELECT upstream_account_id FROM upstream_account_provider_groups \
         WHERE tenant_id = $1 AND provider_group_id IN (\
           SELECT provider_group_id FROM model_route_included_provider_groups \
           WHERE tenant_id = $1 AND model_route_id = $2 \
           UNION SELECT jsonb_array_elements_text($3::jsonb)) \
         UNION SELECT upstream_account_id FROM managed_model_routes \
         WHERE tenant_id = $1 AND model_route_id = $2",
    )
    .bind(tenant_id)
    .bind(route_id.to_string())
    .bind(serde_json::json!(included).to_string())
    .fetch_all(&mut **tx)
    .await?;
    ids.extend(accounts.iter().map(ToString::to_string));
    ids.sort_unstable();
    ids.dedup();
    lock_keys(
        tx,
        tenant_id,
        ids.iter().map(|id| format!("account:{id}")).collect(),
        true,
    )
    .await
}

pub(crate) async fn lock_endpoints(
    tx: &mut Transaction<'_, Any>,
    tenant_id: &str,
    credentials: &[Uuid],
    groups: &[Uuid],
) -> Result<(), AppError> {
    let keys = credentials
        .iter()
        .map(|id| format!("credential:{id}"))
        .chain(groups.iter().map(|id| format!("group:{id}")))
        .collect();
    lock_keys(tx, tenant_id, keys, false).await
}

// A route editor can add an edge between discovery and acquiring the
// endpoint. Never replace an expanded set without owning every route lock.
pub(crate) async fn lock_reverse_routes(
    tx: &mut Transaction<'_, Any>,
    tenant_id: &str,
    endpoint: Uuid,
    group: bool,
    requested: &[Uuid],
) -> Result<(), AppError> {
    share_legacy_fence(tx, tenant_id).await?;
    if tx.as_mut().backend_name() != "PostgreSQL" {
        return Ok(());
    }
    let sql = if group {
        "SELECT model_route_id FROM model_route_group_memberships WHERE tenant_id = $1 AND route_group_id = $2"
    } else {
        "SELECT model_route_id FROM routing_grants WHERE tenant_id = $1 AND key_id = $2 AND model_route_id IS NOT NULL"
    };
    let discover = || {
        sqlx::query_scalar::<_, String>(sql)
            .bind(tenant_id)
            .bind(endpoint.to_string())
    };
    let mut routes = discover().fetch_all(&mut **tx).await?;
    routes.extend(requested.iter().map(ToString::to_string));
    routes.sort_unstable();
    routes.dedup();
    lock_keys(
        tx,
        tenant_id,
        routes.iter().map(|id| format!("route:{id}")).collect(),
        false,
    )
    .await?;
    if group {
        lock_endpoints(tx, tenant_id, &[], &[endpoint]).await?;
    } else {
        lock_endpoints(tx, tenant_id, &[endpoint], &[]).await?;
    }
    if discover()
        .fetch_all(&mut **tx)
        .await?
        .iter()
        .any(|id| routes.binary_search(id).is_err())
    {
        return Err(AppError::Conflict(
            "reload routing before replacing its members".into(),
        ));
    }
    Ok(())
}

pub(crate) async fn credential_grant_revision(
    pool: &AnyPool,
    tenant_id: &str,
    key_id: Uuid,
) -> Result<i64, AppError> {
    relation_revision(pool, tenant_id, CREDENTIAL_SUBJECT, key_id).await
}

pub(crate) async fn route_grant_revision(
    pool: &AnyPool,
    tenant_id: &str,
    route_id: Uuid,
) -> Result<i64, AppError> {
    relation_revision(pool, tenant_id, ROUTE_SUBJECT, route_id).await
}

pub(crate) async fn compare_and_bump_credential_grant_revision(
    tx: &mut Transaction<'_, Any>,
    tenant_id: &str,
    key_id: Uuid,
    expected_revision: i64,
    should_bump: bool,
) -> Result<i64, AppError> {
    compare_and_bump_relation_revision(
        tx,
        tenant_id,
        CREDENTIAL_SUBJECT,
        key_id,
        expected_revision,
        should_bump,
    )
    .await
}

pub(crate) async fn compare_and_bump_route_grant_revision(
    tx: &mut Transaction<'_, Any>,
    tenant_id: &str,
    route_id: Uuid,
    expected_revision: i64,
    should_bump: bool,
) -> Result<i64, AppError> {
    compare_and_bump_relation_revision(
        tx,
        tenant_id,
        ROUTE_SUBJECT,
        route_id,
        expected_revision,
        should_bump,
    )
    .await
}

pub(crate) async fn bump_credential_grant_revisions(
    tx: &mut Transaction<'_, Any>,
    tenant_id: &str,
    key_ids: &[Uuid],
) -> Result<(), AppError> {
    bump_relation_revisions(tx, tenant_id, CREDENTIAL_SUBJECT, key_ids).await
}

pub(crate) async fn bump_route_grant_revisions(
    tx: &mut Transaction<'_, Any>,
    tenant_id: &str,
    route_ids: &[Uuid],
) -> Result<(), AppError> {
    bump_relation_revisions(tx, tenant_id, ROUTE_SUBJECT, route_ids).await
}

async fn relation_revision(
    pool: &AnyPool,
    tenant_id: &str,
    subject_kind: &str,
    subject_id: Uuid,
) -> Result<i64, AppError> {
    let revision = sqlx::query(
        "SELECT revision FROM routing_grant_relation_revisions \
         WHERE tenant_id = $1 AND subject_kind = $2 AND subject_id = $3",
    )
    .bind(tenant_id)
    .bind(subject_kind)
    .bind(subject_id.to_string())
    .fetch_optional(pool)
    .await?
    .map(|row| row.try_get("revision"))
    .transpose()?
    .unwrap_or(0);
    Ok(revision)
}

async fn compare_and_bump_relation_revision(
    tx: &mut Transaction<'_, Any>,
    tenant_id: &str,
    subject_kind: &str,
    subject_id: Uuid,
    expected_revision: i64,
    should_bump: bool,
) -> Result<i64, AppError> {
    if expected_revision < 0 {
        return Err(AppError::BadRequest(
            "expected_grant_revision must be non-negative".into(),
        ));
    }
    ensure_relation_revision(tx, tenant_id, subject_kind, subject_id).await?;
    if !should_bump {
        let current: i64 = sqlx::query(
            "SELECT revision FROM routing_grant_relation_revisions \
             WHERE tenant_id = $1 AND subject_kind = $2 AND subject_id = $3",
        )
        .bind(tenant_id)
        .bind(subject_kind)
        .bind(subject_id.to_string())
        .fetch_one(&mut **tx)
        .await?
        .try_get("revision")?;
        if current != expected_revision {
            return Err(AppError::Conflict(
                "routing grants changed; reload before saving".into(),
            ));
        }
        return Ok(current);
    }
    let updated = sqlx::query(
        "UPDATE routing_grant_relation_revisions SET revision = revision + 1 \
         WHERE tenant_id = $1 AND subject_kind = $2 AND subject_id = $3 \
           AND revision = $4 AND revision < 9223372036854775807",
    )
    .bind(tenant_id)
    .bind(subject_kind)
    .bind(subject_id.to_string())
    .bind(expected_revision)
    .execute(&mut **tx)
    .await?;
    if updated.rows_affected() != 1 {
        return Err(AppError::Conflict(
            "routing grants changed; reload before saving".into(),
        ));
    }
    Ok(expected_revision + 1)
}

async fn bump_relation_revisions(
    tx: &mut Transaction<'_, Any>,
    tenant_id: &str,
    subject_kind: &str,
    subject_ids: &[Uuid],
) -> Result<(), AppError> {
    for subject_id in subject_ids {
        ensure_relation_revision(tx, tenant_id, subject_kind, *subject_id).await?;
        let updated = sqlx::query(
            "UPDATE routing_grant_relation_revisions SET revision = revision + 1 \
             WHERE tenant_id = $1 AND subject_kind = $2 AND subject_id = $3 \
               AND revision < 9223372036854775807",
        )
        .bind(tenant_id)
        .bind(subject_kind)
        .bind(subject_id.to_string())
        .execute(&mut **tx)
        .await?;
        if updated.rows_affected() != 1 {
            return Err(AppError::Conflict(
                "routing grant revision is exhausted".into(),
            ));
        }
    }
    Ok(())
}

async fn ensure_relation_revision(
    tx: &mut Transaction<'_, Any>,
    tenant_id: &str,
    subject_kind: &str,
    subject_id: Uuid,
) -> Result<(), AppError> {
    let (key_id, route_id) = if subject_kind == CREDENTIAL_SUBJECT {
        (Some(subject_id.to_string()), None)
    } else if subject_kind == ROUTE_SUBJECT {
        (None, Some(subject_id.to_string()))
    } else {
        return Err(AppError::internal(
            "grant_revisions_ensure_relation_revision_1",
        ));
    };
    sqlx::query(
        "INSERT INTO routing_grant_relation_revisions \
         (tenant_id, subject_kind, subject_id, key_id, model_route_id, revision) \
         VALUES ($1, $2, $3, $4, $5, 0) \
         ON CONFLICT (tenant_id, subject_kind, subject_id) DO NOTHING",
    )
    .bind(tenant_id)
    .bind(subject_kind)
    .bind(subject_id.to_string())
    .bind(key_id)
    .bind(route_id)
    .execute(&mut **tx)
    .await?;
    Ok(())
}
