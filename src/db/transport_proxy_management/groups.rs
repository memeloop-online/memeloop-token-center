use super::*;

impl Database {
    pub(crate) async fn list_transport_groups(&self, external: &str) -> Result<Value, AppError> {
        let items = self.transport_group_views(external, None).await?;
        Ok(serde_json::json!({"items":items}))
    }

    pub(crate) async fn get_transport_group(
        &self,
        id: Uuid,
        external: &str,
    ) -> Result<Value, AppError> {
        self.transport_group_views(external, Some(id))
            .await?
            .pop()
            .ok_or(AppError::NotFound)
    }

    async fn transport_group_views(
        &self,
        external: &str,
        id: Option<Uuid>,
    ) -> Result<Vec<Value>, AppError> {
        let rows = sqlx::query(
            "WITH groups_in_scope AS (
                SELECT g.id, g.tenant_id, g.name, g.version, g.probe_url, g.probe_attempts,
                       g.last_probe_status, g.last_probe_checked_at, g.created_at, g.updated_at,
                       g.members_normalized, COUNT(b.account_id) AS bound_account_count
                FROM transport_proxy_groups g JOIN tenants t ON t.id = g.tenant_id
                LEFT JOIN transport_proxy_bindings b ON b.group_id = g.id
                WHERE t.external_id = $1 AND g.id = COALESCE($2, g.id)
                GROUP BY g.id
            )
            SELECT g.*, m.proxy_id, p.name AS member_label, p.version AS member_version, p.proxy_url
            FROM groups_in_scope g
            LEFT JOIN network_proxy_group_members m ON m.group_id = g.id
            LEFT JOIN network_proxies p ON p.id = m.proxy_id AND p.tenant_id = g.tenant_id
            ORDER BY g.name, g.id, m.position",
        )
        .bind(external)
        .bind(id.map(|value| value.to_string()))
        .fetch_all(&self.pool)
        .await?;
        let mut items = Vec::new();
        let mut rows = rows.iter().peekable();
        while let Some(group) = rows.peek().copied() {
            let group_id: String = group.try_get("id")?;
            if group.try_get::<i64, _>("members_normalized")? != 1 {
                return Err(AppError::ProxyGroupConflict(
                    "proxy_group_migration_required",
                ));
            }
            let mut members = Vec::new();
            while let Some(row) = rows.peek().copied() {
                if row.try_get::<String, _>("id")? != group_id {
                    break;
                }
                rows.next();
                if let Some(id) = row.try_get::<Option<String>, _>("proxy_id")? {
                    members.push(Member {
                        id: parse_uuid(id)?,
                        label: row.try_get("member_label")?,
                        version: row.try_get("member_version")?,
                        proxy_url: row.try_get("proxy_url")?,
                    });
                }
            }
            items.push(view(group, external, members)?);
        }
        Ok(items)
    }

    pub(crate) async fn create_transport_group(
        &self,
        body: CreateGroup,
        actor: Option<Uuid>,
        key: &[u8],
    ) -> Result<Value, AppError> {
        validate_name(&body.name)?;
        for member in &body.members {
            if let Some(proxy) = &member.proxy_url {
                crate::network::validate_managed_codex_proxy(proxy).await?;
            }
        }
        let (probe_url, probe_attempts) = probe_settings(body.probe_url, body.probe_attempts)?;
        let mut tx = self.begin_write_transaction().await?;
        lock(&mut tx).await?;
        let tenant_id = tenant(&mut tx, &body.tenant_external_id).await?;
        let members = self
            .resolve_proxy_members(&mut tx, &tenant_id, body.members, &[], key)
            .await?;
        let id = Uuid::now_v7();
        available_name(&mut tx, &tenant_id, &body.name, id).await?;
        let now = unix_millis();
        sqlx::query("INSERT INTO transport_proxy_groups (id, tenant_id, name, version, members_ciphertext, members_normalized, probe_url, probe_attempts, created_at, updated_at) VALUES ($1, $2, $3, 1, '', 1, $4, $5, $6, $6)")
            .bind(id.to_string()).bind(&tenant_id).bind(&body.name).bind(&probe_url).bind(probe_attempts).bind(now).execute(&mut *tx).await?;
        store_group_members(
            self,
            &mut tx,
            &id.to_string(),
            &tenant_id,
            &members,
            probe_url.as_deref(),
            probe_attempts,
            probe_url.is_some(),
            key,
        )
        .await?;
        budget(&mut tx, key).await?;
        audit(&mut tx, &tenant_id, id, "create", 1, actor).await?;
        let row = sqlx::query(
            "SELECT g.*, CAST(0 AS BIGINT) AS bound_account_count FROM transport_proxy_groups g WHERE id = $1",
        )
        .bind(id.to_string())
        .fetch_one(&mut *tx)
        .await?;
        let result = view(&row, &body.tenant_external_id, members)?;
        tx.commit().await?;
        Ok(result)
    }

    pub(crate) async fn update_transport_group(
        &self,
        id: Uuid,
        body: UpdateGroup,
        actor: Option<Uuid>,
        key: &[u8],
    ) -> Result<Value, AppError> {
        validate_name(&body.name)?;
        for member in &body.members {
            if let Some(proxy) = &member.proxy_url {
                crate::network::validate_managed_codex_proxy(proxy).await?;
            }
        }
        let mut tx = self.begin_write_transaction().await?;
        lock(&mut tx).await?;
        let tenant_id = tenant(&mut tx, &body.tenant_external_id).await?;
        let row =
            sqlx::query("SELECT * FROM transport_proxy_groups WHERE id = $1 AND tenant_id = $2")
                .bind(id.to_string())
                .bind(&tenant_id)
                .fetch_optional(&mut *tx)
                .await?
                .ok_or(AppError::NotFound)?;
        let version: i64 = row.try_get("version")?;
        if version != body.expected_version {
            return Err(conflict("proxy_group_version_conflict"));
        }
        let previous = load_group_members(&mut *tx, &id.to_string(), key).await?;
        available_name(&mut tx, &tenant_id, &body.name, id).await?;
        let next = self
            .resolve_proxy_members(&mut tx, &tenant_id, body.members, &previous, key)
            .await?;
        let destructive = previous.iter().any(|old| {
            !next
                .iter()
                .any(|member| member.id == old.id && member.proxy_url == old.proxy_url)
        });
        let accounts = sqlx::query("SELECT account_id, version, initial_member_id FROM transport_proxy_bindings WHERE group_id = $1 ORDER BY account_id")
            .bind(id.to_string()).fetch_all(&mut *tx).await?;
        if let Some(replacement) = body.replacement_member_id
            && !next.iter().any(|member| member.id == replacement)
        {
            return Err(invalid());
        }
        let replacement_member_id = body
            .replacement_member_id
            .or_else(|| destructive.then_some(next[0].id));
        let version = version
            .checked_add(1)
            .ok_or(AppError::internal("groups_update_transport_group_1"))?;
        let (probe_url, probe_attempts) = probe_settings(body.probe_url, body.probe_attempts)?;
        let update_probe = probe_url != row.try_get::<Option<String>, _>("probe_url")?
            || probe_attempts != row.try_get::<i64, _>("probe_attempts")?;
        sqlx::query("UPDATE transport_proxy_groups SET name = $1, version = $2, probe_url = $3, probe_attempts = $4, updated_at = $5 WHERE id = $6")
            .bind(&body.name).bind(version).bind(&probe_url).bind(probe_attempts).bind(unix_millis()).bind(id.to_string()).execute(&mut *tx).await?;
        store_group_members(
            self,
            &mut tx,
            &id.to_string(),
            &tenant_id,
            &next,
            probe_url.as_deref(),
            probe_attempts,
            update_probe,
            key,
        )
        .await?;
        for account in accounts {
            let account_id = parse_uuid(account.try_get("account_id")?)?;
            let initial = parse_uuid(account.try_get("initial_member_id")?)?;
            let retained = next.iter().find(|member| {
                member.id == initial
                    && previous
                        .iter()
                        .any(|old| old.id == initial && old.proxy_url == member.proxy_url)
            });
            let base = retained
                .or_else(|| {
                    next.iter()
                        .find(|member| Some(member.id) == replacement_member_id)
                })
                .ok_or_else(invalid)?;
            let binding_version: i64 = account.try_get("version")?;
            let stamp = BindingStamp {
                mode: None,
                selection_version: revision(&mut tx).await?,
                binding_version,
                group_id: Some(id),
                group_version: Some(version),
            };
            self.write_transport_account(
                &mut tx,
                account_id,
                &tenant_id,
                &stamp,
                &base.proxy_url,
                None,
                key,
            )
            .await?;
            selection::rebase_selection(
                &mut tx,
                account_id,
                &previous,
                &next,
                base.id,
                replacement_member_id,
                key,
            )
            .await?;
            sqlx::query("UPDATE transport_proxy_bindings SET initial_member_id = $1, replacement_member_id = $2, updated_at = $3 WHERE account_id = $4")
                .bind(base.id.to_string()).bind(replacement_member_id.map(|id| id.to_string())).bind(unix_millis()).bind(account_id.to_string()).execute(&mut *tx).await?;
        }
        budget(&mut tx, key).await?;
        audit(&mut tx, &tenant_id, id, "update", version, actor).await?;
        let row = sqlx::query("SELECT g.*, (SELECT COUNT(*) FROM transport_proxy_bindings b WHERE b.group_id = g.id) AS bound_account_count FROM transport_proxy_groups g WHERE id = $1")
            .bind(id.to_string()).fetch_one(&mut *tx).await?;
        let result = view(&row, &body.tenant_external_id, next)?;
        tx.commit().await?;
        Ok(result)
    }

    pub(crate) async fn delete_transport_group(
        &self,
        id: Uuid,
        body: DeleteGroup,
        actor: Option<Uuid>,
    ) -> Result<(), AppError> {
        let mut tx = self.begin_write_transaction().await?;
        lock(&mut tx).await?;
        let tenant_id = tenant(&mut tx, &body.tenant_external_id).await?;
        let version: i64 = sqlx::query_scalar(
            "SELECT version FROM transport_proxy_groups WHERE id = $1 AND tenant_id = $2",
        )
        .bind(id.to_string())
        .bind(&tenant_id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(AppError::NotFound)?;
        if version != body.expected_version {
            return Err(conflict("proxy_group_version_conflict"));
        }
        let count: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM transport_proxy_bindings WHERE group_id = $1")
                .bind(id.to_string())
                .fetch_one(&mut *tx)
                .await?;
        if count != 0 {
            return Err(conflict("proxy_group_in_use"));
        }
        sqlx::query("DELETE FROM transport_proxy_groups WHERE id = $1")
            .bind(id.to_string())
            .execute(&mut *tx)
            .await?;
        audit(&mut tx, &tenant_id, id, "delete", version, actor).await?;
        tx.commit().await?;
        Ok(())
    }
}
