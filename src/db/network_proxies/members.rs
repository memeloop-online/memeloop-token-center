use super::*;
use crate::db::transport_proxy_management::Member;

pub(crate) async fn load_group_members<'connection, Executor>(
    executor: Executor,
    group_id: &str,
    _key: &[u8],
) -> Result<Vec<Member>, AppError>
where
    Executor: sqlx::Executor<'connection, Database = Any>,
{
    let rows = sqlx::query("SELECT p.id, p.name, p.version, p.proxy_url FROM network_proxy_group_members m JOIN network_proxies p ON p.id = m.proxy_id JOIN transport_proxy_groups g ON g.id = m.group_id AND g.tenant_id = p.tenant_id WHERE m.group_id = $1 ORDER BY m.position")
        .bind(group_id).fetch_all(executor).await?;
    rows.into_iter()
        .map(|row| {
            Ok(Member {
                version: row.try_get("version")?,
                id: parse_uuid(row.try_get("id")?)?,
                label: row.try_get("name")?,
                proxy_url: row.try_get::<String, _>("proxy_url")?,
            })
        })
        .collect()
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn store_group_members(
    database: &Database,
    tx: &mut Transaction<'_, Any>,
    group: &str,
    tenant: &str,
    members: &[Member],
    probe_target: Option<&str>,
    probe_attempts: i64,
    update_probe: bool,
    key: &[u8],
) -> Result<(), AppError> {
    sqlx::query("DELETE FROM network_proxy_group_members WHERE group_id = $1")
        .bind(group)
        .execute(&mut **tx)
        .await?;
    for (position, member) in members.iter().enumerate() {
        let previous = sqlx::query("SELECT * FROM network_proxies WHERE id = $1")
            .bind(member.id.to_string())
            .fetch_optional(&mut **tx)
            .await?;
        if let Some(previous) = previous {
            if previous.try_get::<String, _>("tenant_id")? != tenant {
                return Err(AppError::NotFound);
            }
            let old: String = previous.try_get::<String, _>("proxy_url")?;
            let enabled = if update_probe {
                i64::from(probe_target.is_some())
            } else {
                previous.try_get("probe_enabled")?
            };
            let target = if update_probe {
                probe_target.unwrap_or("https://openai.com/").to_owned()
            } else {
                previous.try_get("probe_target")?
            };
            let attempts = if update_probe {
                probe_attempts
            } else {
                previous.try_get("probe_attempts")?
            };
            let probe_changed = enabled != previous.try_get::<i64, _>("probe_enabled")?
                || target != previous.try_get::<String, _>("probe_target")?
                || attempts != previous.try_get::<i64, _>("probe_attempts")?;
            if old != member.proxy_url
                || previous.try_get::<String, _>("name")? != member.label
                || probe_changed
            {
                sqlx::query("UPDATE network_proxies SET name = $1, proxy_url = $2, version = version + 1, updated_at = $3, probe_enabled = $5, probe_target = $6, probe_attempts = $7, last_probe_status = NULL, last_probe_checked_at = NULL, last_probe_latency_ms = NULL, probe_successes = 0 WHERE id = $4")
                    .bind(&member.label).bind(&member.proxy_url)
                    .bind(unix_millis()).bind(member.id.to_string()).bind(enabled).bind(target).bind(attempts).execute(&mut **tx).await?;
                database
                    .refresh_network_proxy_references(
                        tx,
                        member.id,
                        &old,
                        &previous.try_get::<String, _>("name")?,
                        Some(group),
                        key,
                    )
                    .await?;
            }
        } else {
            sqlx::query("INSERT INTO network_proxies (id, tenant_id, name, version, proxy_url, probe_enabled, probe_target, probe_attempts, created_at, updated_at) VALUES ($1,$2,$3,1,$4,$5,$6,$7,$8,$8)")
                .bind(member.id.to_string()).bind(tenant).bind(&member.label).bind(member.proxy_url.clone())
                .bind(i64::from(probe_target.is_some())).bind(probe_target.unwrap_or("https://openai.com/"))
                .bind(probe_attempts).bind(unix_millis()).execute(&mut **tx).await?;
        }
        sqlx::query("INSERT INTO network_proxy_group_members (group_id, proxy_id, position) VALUES ($1,$2,$3)")
            .bind(group).bind(member.id.to_string()).bind(position as i64).execute(&mut **tx).await?;
    }
    Ok(())
}
