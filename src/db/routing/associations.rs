use std::collections::BTreeSet;

use serde_json::Value;
use sqlx::{Any, Row, Transaction};
use uuid::Uuid;

use super::super::{AppError, DatabaseBackend, unix_millis};
use super::grant_revisions::bump_credential_grant_revisions;

const ASSOCIATION_CHUNK_SIZE: usize = 64;

pub(super) struct RouteRelationSnapshot {
    pub(super) credential_ids: Vec<Uuid>,
    pub(super) route_group_ids: Vec<Uuid>,
}

pub(super) struct RouteAssociationReplacement<'a> {
    pub(super) route_id: Uuid,
    pub(super) tenant_id: &'a str,
    pub(super) upstream_model: &'a str,
    pub(super) models: &'a super::types::Overrides,
    pub(super) upstream_ids: &'a [Uuid],
    pub(super) included_provider_group_ids: &'a [Uuid],
    pub(super) excluded_provider_group_ids: &'a [Uuid],
    pub(super) route_group_ids: &'a [Uuid],
    pub(super) credential_ids: &'a [Uuid],
    pub(super) custom_model_confirmed: bool,
}

pub(super) async fn route_relation_snapshot(
    tx: &mut Transaction<'_, Any>,
    tenant_id: &str,
    route_id: Uuid,
) -> Result<RouteRelationSnapshot, AppError> {
    Ok(RouteRelationSnapshot {
        credential_ids: select_relation_ids(
            tx,
            "SELECT key_id AS id FROM routing_grants WHERE tenant_id = $1 AND model_route_id = $2 ORDER BY key_id",
            tenant_id,
            route_id,
        )
        .await?,
        route_group_ids: select_relation_ids(
            tx,
            "SELECT route_group_id AS id FROM model_route_group_memberships WHERE tenant_id = $1 AND model_route_id = $2 ORDER BY route_group_id",
            tenant_id,
            route_id,
        )
        .await?,
    })
}

pub(super) async fn finish_route_relation_replace(
    tx: &mut Transaction<'_, Any>,
    tenant_id: &str,
    old: RouteRelationSnapshot,
    credential_ids: &[Uuid],
    route_group_ids: &[Uuid],
    now: i64,
) -> Result<(), AppError> {
    let old_credentials = old.credential_ids.into_iter().collect::<BTreeSet<_>>();
    let new_credentials = credential_ids.iter().copied().collect::<BTreeSet<_>>();
    let affected_credentials = old_credentials
        .symmetric_difference(&new_credentials)
        .copied()
        .collect::<Vec<_>>();
    bump_credential_grant_revisions(tx, tenant_id, &affected_credentials).await?;
    let old_route_groups = old.route_group_ids.into_iter().collect::<BTreeSet<_>>();
    let new_route_groups = route_group_ids.iter().copied().collect::<BTreeSet<_>>();
    let affected_route_groups = old_route_groups
        .symmetric_difference(&new_route_groups)
        .copied()
        .collect::<Vec<_>>();
    bump_route_group_relation_timestamps(tx, tenant_id, &affected_route_groups, now).await
}

pub(crate) async fn bump_route_group_relation_timestamps(
    tx: &mut Transaction<'_, Any>,
    tenant_id: &str,
    route_group_ids: &[Uuid],
    now: i64,
) -> Result<(), AppError> {
    for group_id in route_group_ids {
        let updated = sqlx::query(
            "UPDATE route_groups SET updated_at = CASE WHEN updated_at >= $1 THEN updated_at + 1 ELSE $1 END \
             WHERE tenant_id = $2 AND id = $3 AND updated_at < 9223372036854775807",
        )
        .bind(now)
        .bind(tenant_id)
        .bind(group_id.to_string())
        .execute(&mut **tx)
        .await?;
        if updated.rows_affected() != 1 {
            return Err(AppError::Conflict(
                "route group changed; reload before saving".into(),
            ));
        }
    }
    Ok(())
}

pub(crate) async fn bump_model_route_relation_timestamps(
    tx: &mut Transaction<'_, Any>,
    tenant_id: &str,
    route_ids: &[Uuid],
    now: i64,
) -> Result<(), AppError> {
    for route_id in route_ids {
        let updated = sqlx::query(
            "UPDATE model_routes SET updated_at = CASE WHEN updated_at >= $1 THEN updated_at + 1 ELSE $1 END \
             WHERE tenant_id = $2 AND id = $3 AND updated_at < 9223372036854775807",
        )
        .bind(now)
        .bind(tenant_id)
        .bind(route_id.to_string())
        .execute(&mut **tx)
        .await?;
        if updated.rows_affected() != 1 {
            return Err(AppError::Conflict(
                "model route changed; reload before saving".into(),
            ));
        }
    }
    Ok(())
}

async fn select_relation_ids(
    tx: &mut Transaction<'_, Any>,
    sql: &'static str,
    tenant_id: &str,
    route_id: Uuid,
) -> Result<Vec<Uuid>, AppError> {
    sqlx::query(sql)
        .bind(tenant_id)
        .bind(route_id.to_string())
        .fetch_all(&mut **tx)
        .await?
        .into_iter()
        .map(|row| super::super::parse_uuid(row.try_get("id")?))
        .collect()
}

pub(super) async fn replace_route_associations(
    tx: &mut Transaction<'_, Any>,
    replacement: RouteAssociationReplacement<'_>,
) -> Result<(), AppError> {
    let RouteAssociationReplacement {
        route_id,
        tenant_id,
        upstream_model,
        models,
        upstream_ids,
        included_provider_group_ids,
        excluded_provider_group_ids,
        route_group_ids,
        credential_ids,
        custom_model_confirmed,
    } = replacement;
    for id in upstream_ids {
        if models.is_custom(id, custom_model_confirmed) {
            ensure_explicit_custom_reservation_bounds(
                tx,
                tenant_id,
                models.names.get(id).map_or(upstream_model, String::as_str),
                std::slice::from_ref(id),
            )
            .await?;
        }
    }
    sqlx::query(
        "DELETE FROM model_route_group_catalog_evidence \
         WHERE tenant_id = $1 AND model_route_id = $2 AND ($3 = 0 OR NOT EXISTS (\
           SELECT 1 FROM model_routes route \
           WHERE route.tenant_id = model_route_group_catalog_evidence.tenant_id \
             AND route.id = model_route_group_catalog_evidence.model_route_id \
             AND route.upstream_model = model_route_group_catalog_evidence.upstream_model \
             AND route.protocol = model_route_group_catalog_evidence.protocol\
         ))",
    )
    .bind(tenant_id)
    .bind(route_id.to_string())
    .bind(i64::from(custom_model_confirmed))
    .execute(&mut **tx)
    .await?;
    for table in [
        "model_route_upstream_accounts",
        "model_route_included_provider_groups",
        "model_route_excluded_provider_groups",
        "model_route_group_memberships",
    ] {
        let sql = format!("DELETE FROM {table} WHERE tenant_id = $1 AND model_route_id = $2");
        sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(tenant_id)
            .bind(route_id.to_string())
            .execute(&mut **tx)
            .await?;
    }
    sqlx::query("DELETE FROM routing_grants WHERE tenant_id = $1 AND model_route_id = $2")
        .bind(tenant_id)
        .bind(route_id.to_string())
        .execute(&mut **tx)
        .await?;
    let now = unix_millis();
    insert_upstream_accounts(
        tx,
        tenant_id,
        route_id,
        (upstream_model, models),
        upstream_ids,
        now,
        custom_model_confirmed,
    )
    .await?;
    insert_included_provider_groups(
        tx,
        tenant_id,
        route_id,
        included_provider_group_ids,
        now,
        custom_model_confirmed,
    )
    .await?;
    for (table, group_ids) in [
        (
            "model_route_excluded_provider_groups",
            excluded_provider_group_ids,
        ),
        ("model_route_group_memberships", route_group_ids),
    ] {
        let group_column = if table == "model_route_group_memberships" {
            "route_group_id"
        } else {
            "provider_group_id"
        };
        insert_four_column_associations(
            tx,
            &format!(
                "INSERT INTO {table} (tenant_id, model_route_id, {group_column}, created_at) VALUES "
            ),
            tenant_id,
            route_id,
            group_ids,
            now,
        )
        .await?;
    }
    insert_credential_grants(tx, tenant_id, route_id, credential_ids, now).await?;
    Ok(())
}

/// Preserve existing transport metadata when saving an explicit custom route.
/// Selecting a model is not authorization to invent its financial exposure.
/// Missing bounds remain missing: the route may be saved, but admission waits
/// for authenticated model metadata or a separately configured verified bound.
pub(in crate::db) async fn ensure_explicit_custom_reservation_bounds(
    tx: &mut Transaction<'_, Any>,
    tenant_id: &str,
    upstream_model: &str,
    account_ids: &[Uuid],
) -> Result<(), AppError> {
    for account_id in account_ids {
        let account = sqlx::query(
            "SELECT driver, config_json, updated_at FROM upstream_accounts WHERE tenant_id = $1 AND id = $2",
        )
        .bind(tenant_id)
        .bind(account_id.to_string())
        .fetch_optional(&mut **tx)
        .await?
        .ok_or(AppError::NotFound)?;
        let driver: String = account.try_get("driver")?;
        if driver != "openai-codex" {
            continue;
        }
        let config_json: String = account.try_get("config_json")?;
        let previous_updated_at: i64 = account.try_get("updated_at")?;
        let mut config: Value = serde_json::from_str(&config_json).map_err(|_| {
            AppError::internal("associations_ensure_explicit_custom_reservation_bounds_1")
        })?;
        let object = config.as_object_mut().ok_or(AppError::internal(
            "associations_ensure_explicit_custom_reservation_bounds_1",
        ))?;
        let current = object.get("reservation_token_bounds");
        let legacy = object.get("output_token_limits");
        let (bounds, needs_normalization) = match (current, legacy) {
            (Some(Value::Object(bounds)), None) => (bounds.clone(), false),
            (None, Some(Value::Object(bounds))) => (bounds.clone(), true),
            (None, None) => (serde_json::Map::new(), true),
            _ => {
                return Err(AppError::internal(
                    "associations_ensure_explicit_custom_reservation_bounds_2",
                ));
            }
        };
        let has_valid_bound = bounds.get(upstream_model).is_some_and(|bound| {
            bound
                .as_i64()
                .is_some_and(|bound| (1..=1_000_000_000).contains(&bound))
        });
        if !has_valid_bound {
            if bounds.contains_key(upstream_model) {
                return Err(AppError::internal(
                    "associations_ensure_explicit_custom_reservation_bounds_3",
                ));
            }
            // No evidence is not an upper bound. In particular, never use the
            // parser's integer safety maximum as a billable output quantity.
            continue;
        } else if !needs_normalization {
            continue;
        }
        object.remove("output_token_limits");
        object.insert("reservation_token_bounds".to_owned(), Value::Object(bounds));
        let next_config = serde_json::to_string(&config).map_err(|_| {
            AppError::internal("associations_ensure_explicit_custom_reservation_bounds_2")
        })?;
        let next_updated_at = unix_millis().max(previous_updated_at.saturating_add(1));
        let updated = sqlx::query(
            "UPDATE upstream_accounts SET config_json = $1, updated_at = $2 WHERE tenant_id = $3 AND id = $4 AND updated_at = $5",
        )
        .bind(next_config)
        .bind(next_updated_at)
        .bind(tenant_id)
        .bind(account_id.to_string())
        .bind(previous_updated_at)
        .execute(&mut **tx)
        .await?;
        if updated.rows_affected() != 1 {
            return Err(AppError::Conflict(
                "upstream account changed while saving the route".into(),
            ));
        }
    }
    Ok(())
}

async fn insert_upstream_accounts(
    tx: &mut Transaction<'_, Any>,
    tenant_id: &str,
    route_id: Uuid,
    (upstream_model, models): (&str, &super::types::Overrides),
    account_ids: &[Uuid],
    now: i64,
    custom_model_confirmed: bool,
) -> Result<(), AppError> {
    for chunk in account_ids.chunks(ASSOCIATION_CHUNK_SIZE) {
        let sql = format!(
            "INSERT INTO model_route_upstream_accounts (tenant_id, model_route_id, upstream_account_id, upstream_model, scheduling_weight, created_at, catalog_policy) VALUES {}",
            values_placeholders(6, chunk.len(), Some(5))
        );
        let mut query = sqlx::query(sqlx::AssertSqlSafe(sql));
        for account_id in chunk {
            let catalog_policy = if models.is_custom(account_id, custom_model_confirmed) {
                "explicit_custom"
            } else {
                "required"
            };
            query = query
                .bind(tenant_id)
                .bind(route_id.to_string())
                .bind(account_id.to_string())
                .bind(
                    models
                        .names
                        .get(account_id)
                        .map_or(upstream_model, String::as_str),
                )
                .bind(now)
                .bind(catalog_policy);
        }
        query.execute(&mut **tx).await?;
    }
    Ok(())
}

async fn insert_included_provider_groups(
    tx: &mut Transaction<'_, Any>,
    tenant_id: &str,
    route_id: Uuid,
    group_ids: &[Uuid],
    now: i64,
    custom_model_confirmed: bool,
) -> Result<(), AppError> {
    let catalog_policy = if custom_model_confirmed {
        "explicit_custom"
    } else {
        "required"
    };
    for chunk in group_ids.chunks(ASSOCIATION_CHUNK_SIZE) {
        let sql = format!(
            "INSERT INTO model_route_included_provider_groups (tenant_id, model_route_id, provider_group_id, created_at, catalog_policy) VALUES {}",
            values_placeholders(5, chunk.len(), None)
        );
        let mut query = sqlx::query(sqlx::AssertSqlSafe(sql));
        for group_id in chunk {
            query = query
                .bind(tenant_id)
                .bind(route_id.to_string())
                .bind(group_id.to_string())
                .bind(now)
                .bind(catalog_policy);
        }
        query.execute(&mut **tx).await?;
    }
    Ok(())
}

async fn insert_four_column_associations(
    tx: &mut Transaction<'_, Any>,
    prefix: &str,
    tenant_id: &str,
    route_id: Uuid,
    ids: &[Uuid],
    now: i64,
) -> Result<(), AppError> {
    for chunk in ids.chunks(ASSOCIATION_CHUNK_SIZE) {
        let sql = format!("{prefix}{}", values_placeholders(4, chunk.len(), None));
        let mut query = sqlx::query(sqlx::AssertSqlSafe(sql));
        for id in chunk {
            query = query
                .bind(tenant_id)
                .bind(route_id.to_string())
                .bind(id.to_string())
                .bind(now);
        }
        query.execute(&mut **tx).await?;
    }
    Ok(())
}

async fn insert_credential_grants(
    tx: &mut Transaction<'_, Any>,
    tenant_id: &str,
    route_id: Uuid,
    key_ids: &[Uuid],
    now: i64,
) -> Result<(), AppError> {
    for chunk in key_ids.chunks(ASSOCIATION_CHUNK_SIZE) {
        let sql = format!(
            "INSERT INTO routing_grants (tenant_id, key_id, model_route_id, route_group_id, created_at) VALUES {}",
            values_placeholders(4, chunk.len(), Some(4))
        );
        let mut query = sqlx::query(sqlx::AssertSqlSafe(sql));
        for key_id in chunk {
            query = query
                .bind(tenant_id)
                .bind(key_id.to_string())
                .bind(route_id.to_string())
                .bind(now);
        }
        query.execute(&mut **tx).await?;
    }
    Ok(())
}

/// Builds closed, numeric placeholders. `literal_position` inserts the only
/// supported SQL literal (`100` scheduling weight or `NULL` route group)
/// without consuming a bind position.
fn values_placeholders(width: usize, rows: usize, literal_position: Option<usize>) -> String {
    let bound_width = width;
    (0..rows)
        .map(|row| {
            let mut bind = row * bound_width + 1;
            let values = (1..=width + usize::from(literal_position.is_some()))
                .map(|position| {
                    if literal_position == Some(position) {
                        if position == 4 {
                            "NULL".to_owned()
                        } else {
                            "100".to_owned()
                        }
                    } else {
                        let placeholder = format!("${bind}");
                        bind += 1;
                        placeholder
                    }
                })
                .collect::<Vec<_>>()
                .join(", ");
            format!("({values})")
        })
        .collect::<Vec<_>>()
        .join(", ")
}

pub(in crate::db) async fn ensure_route_has_eligible_candidate(
    tx: &mut Transaction<'_, Any>,
    backend: DatabaseBackend,
    tenant_id: &str,
    route_id: Uuid,
) -> Result<(), AppError> {
    let sql = match backend {
        DatabaseBackend::PostgreSql => {
            route_sql!("SELECT account.id FROM ", " eligible
         JOIN upstream_accounts account ON account.tenant_id = eligible.tenant_id AND account.id = eligible.upstream_account_id AND account.status = 'active'
         JOIN upstream_credentials credential ON credential.upstream_account_id = account.id AND credential.generation = account.credential_generation AND credential.revoked_at IS NULL AND (credential.expires_at IS NULL OR credential.expires_at > $3)
         WHERE eligible.tenant_id = $1 AND eligible.model_route_id = $2
         ORDER BY account.id LIMIT 1 FOR UPDATE OF account, credential")
        }
        DatabaseBackend::Sqlite => {
            route_sql!("SELECT account.id FROM ", " eligible
         JOIN upstream_accounts account ON account.tenant_id = eligible.tenant_id AND account.id = eligible.upstream_account_id AND account.status = 'active'
         JOIN upstream_credentials credential ON credential.upstream_account_id = account.id AND credential.generation = account.credential_generation AND credential.revoked_at IS NULL AND (credential.expires_at IS NULL OR credential.expires_at > $3)
         WHERE eligible.tenant_id = $1 AND eligible.model_route_id = $2
         ORDER BY account.id LIMIT 1")
        }
    };
    let candidate = sqlx::query(sql)
        .bind(tenant_id)
        .bind(route_id.to_string())
        .bind(unix_millis())
        .fetch_optional(&mut **tx)
        .await?;
    if candidate.is_none() {
        return Err(AppError::BadRequest(
            "the route has no eligible upstream for this model; sync the model catalog or explicitly confirm a custom model".into(),
        ));
    }
    Ok(())
}

pub(super) async fn tenant_id(
    tx: &mut Transaction<'_, Any>,
    external_id: &str,
) -> Result<String, AppError> {
    sqlx::query("SELECT id FROM tenants WHERE external_id = $1")
        .bind(external_id)
        .fetch_optional(&mut **tx)
        .await?
        .ok_or(AppError::NotFound)?
        .try_get("id")
        .map_err(Into::into)
}

pub(super) async fn require_members_tenant(
    tx: &mut Transaction<'_, Any>,
    table: &str,
    ids: &[Uuid],
    tenant_id: &str,
) -> Result<(), AppError> {
    let sql = match table {
        "upstream_accounts" => "SELECT 1 FROM upstream_accounts WHERE tenant_id = $1 AND id = $2",
        "provider_groups" => "SELECT 1 FROM provider_groups WHERE tenant_id = $1 AND id = $2",
        "route_groups" => "SELECT 1 FROM route_groups WHERE tenant_id = $1 AND id = $2",
        "key_records" => "SELECT 1 FROM key_records WHERE tenant_id = $1 AND id = $2",
        "model_routes" => {
            "SELECT 1 FROM model_routes WHERE archived_at IS NULL AND tenant_id = $1 AND id = $2"
        }
        _ => return Err(AppError::internal("associations_require_members_tenant_1")),
    };
    for id in ids {
        if sqlx::query(sql)
            .bind(tenant_id)
            .bind(id.to_string())
            .fetch_optional(&mut **tx)
            .await?
            .is_none()
        {
            return Err(AppError::NotFound);
        }
    }
    Ok(())
}

pub(super) async fn select_ids(
    pool: &crate::db::request_pool::RequestPool,
    sql: &'static str,
    tenant_id: &str,
    route_id: Uuid,
) -> Result<Vec<Uuid>, AppError> {
    sqlx::query(sql)
        .bind(tenant_id)
        .bind(route_id.to_string())
        .fetch_all(pool)
        .await?
        .into_iter()
        .map(|row| super::super::parse_uuid(row.try_get("id")?))
        .collect()
}

pub(super) async fn candidate_upstream_ids(
    pool: &crate::db::request_pool::RequestPool,
    tenant_id: &str,
    route_id: Uuid,
) -> Result<Vec<Uuid>, AppError> {
    let rows = sqlx::query(route_sql!("SELECT DISTINCT candidate.upstream_account_id AS id FROM ", " candidate JOIN upstream_accounts account ON account.id = candidate.upstream_account_id AND account.tenant_id = candidate.tenant_id AND account.status = 'active' WHERE candidate.tenant_id = $1 AND candidate.model_route_id = $2 ORDER BY id"))
        .bind(tenant_id).bind(route_id.to_string()).fetch_all(pool).await?;
    rows.into_iter()
        .map(|row| super::super::parse_uuid(row.try_get("id")?))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn five_hundred_associations_are_chunked_into_bounded_statements() {
        assert_eq!(500_usize.div_ceil(ASSOCIATION_CHUNK_SIZE), 8);
        assert_eq!(
            values_placeholders(6, 1, Some(5)),
            "($1, $2, $3, $4, 100, $5, $6)"
        );
        assert_eq!(values_placeholders(4, 1, Some(4)), "($1, $2, $3, NULL, $4)");
    }
}
