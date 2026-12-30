use super::*;

const IDENTITY_FORWARD_PAGE: &str = "SELECT request_id FROM conversation_projection_outbox WHERE request_id > $1 ORDER BY request_id ASC LIMIT $2";
const IDENTITY_HISTORY_PAGE: &str = "SELECT request_id FROM conversation_projection_outbox WHERE request_id < $1 ORDER BY request_id DESC LIMIT $2";
const IDENTITY_LATEST_PAGE: &str =
    "SELECT request_id FROM conversation_projection_outbox ORDER BY request_id DESC LIMIT $1";

fn trusted_thread(hints: &ConversationHints) -> bool {
    super::super::session_attribution::captured_identity(hints)
        .and_then(|identity| identity.thread_id)
        .is_some_and(|id| Uuid::parse_str(&id).is_ok())
}

impl Database {
    /// Publish only the bounded identity already captured in the durable
    /// receipt. Missing/slow body archives must not erase a declared chat.
    /// The body worker enriches this observation later under the same lease.
    pub(crate) async fn update_claimed_conversation_identity(
        &self,
        lease_owner: Uuid,
        request_id: Uuid,
    ) -> Result<(), AppError> {
        let sql = "SELECT tenant_id, key_id, principal_id, hints_json, key_snapshot_json, client_name, upstream_response_id, observed_at FROM conversation_projection_outbox WHERE request_id = $1 AND projected_at IS NULL AND COALESCE(terminal_lease_owner, lease_owner) = $2 AND COALESCE(terminal_lease_expires_at, lease_expires_at) >= $3";
        let Some(row) = sqlx::query(sql)
            .bind(request_id.to_string())
            .bind(lease_owner.to_string())
            .bind(unix_millis())
            .fetch_optional(&self.pool)
            .await?
        else {
            return Ok(());
        };
        let paths = self
            .prepare_identity_candidate_paths(request_id, &row)
            .await?;
        let Some(paths) = paths else {
            return Ok(());
        };
        match self
            .publish_identity(request_id, Some(lease_owner), sql, &paths)
            .await
        {
            Ok(_) => Ok(()),
            Err(error) => {
                if error.is_stats_writer_busy() {
                    self.defer_busy_session_body_archive(lease_owner, request_id)
                        .await?;
                } else if error.retry_after_confirmed_rollback() {
                    self.try_schedule_rolled_back_conversation_retry(
                        request_id,
                        lease_owner,
                        &error,
                    )
                    .await;
                }
                Err(error.into())
            }
        }
    }

    /// Claim and page readers share the same publication boundary. A delta
    /// and its immutable history receipt commit together. A merge or a
    /// replacement aggregate restarts from the locked eligibility check,
    /// never by upgrading the shared gate or retrying a failed commit.
    async fn publish_identity(
        &self,
        request_id: Uuid,
        owner: Option<Uuid>,
        sql: &str,
        paths: &prefix_storage::PreparedCandidatePaths,
    ) -> Result<bool, ConversationContentError> {
        use crate::db::stats_lock::{
            try_lock_request_stats_rebuild_in_transaction,
            try_lock_request_stats_writer_in_transaction,
        };
        let mut independent = matches!(self.backend, DatabaseBackend::PostgreSql);
        let lock = match (self.backend, owner) {
            (DatabaseBackend::PostgreSql, Some(_)) => " FOR UPDATE",
            (DatabaseBackend::PostgreSql, None) => " FOR UPDATE OF c SKIP LOCKED",
            _ => "",
        };
        loop {
            let mut transaction = self.begin_write_transaction().await?;
            let mut facts_first = false;
            let result: Result<bool, ConversationContentError> = async {
                tracing::debug!(target: "mtc_identity_update", stage = "stats_lock_start",
                    %request_id, independent, "conversation identity progress");
                let acquired = if independent {
                    try_lock_request_stats_writer_in_transaction(&mut transaction).await?
                } else {
                    try_lock_request_stats_rebuild_in_transaction(&mut transaction).await?
                };
                if !acquired {
                    return Err(ConversationContentError::WriterBusy(if independent {
                        "stats_shared_busy"
                    } else {
                        "stats_exclusive_busy"
                    }));
                }
                tracing::debug!(target: "mtc_identity_update", stage = "row_lock_start",
                    %request_id, independent, "conversation identity progress");
                let mut query = sqlx::query(sqlx::AssertSqlSafe(format!("{sql}{lock}")))
                    .bind(request_id.to_string());
                if let Some(owner) = owner {
                    query = query.bind(owner.to_string()).bind(unix_millis());
                }
                let Some(row) = query.fetch_optional(&mut *transaction).await? else {
                    return Ok(false);
                };
                // Only the bounded identity page may run ahead of notification.
                // Never borrow a body lease or restart this shortcut exclusively.
                facts_first = owner.is_none()
                    && row
                        .try_get::<Option<i64>, _>("terminal_projected_at")?
                        .is_none();
                tracing::debug!(target: "mtc_identity_update", stage = "archive_start",
                    %request_id, independent, "conversation identity progress");
                self.update_conversation_identity_row_in_transaction(
                    &mut transaction,
                    request_id,
                    row,
                    paths,
                    independent,
                    facts_first,
                )
                .await?;
                Ok(true)
            }
            .await;
            match result {
                Ok(true) => {
                    tracing::debug!(target: "mtc_identity_update", stage = "commit_start",
                        %request_id, independent, "conversation identity progress");
                    transaction.commit().await.map_err(AppError::from)?;
                    return Ok(true);
                }
                other => {
                    transaction.rollback().await.map_err(AppError::from)?;
                    if independent
                        && matches!(other, Err(ConversationContentError::RequiresRebuild))
                    {
                        if facts_first {
                            // This receipt was checked. Leave a contested move
                            // or a merge for the normal post-notification path.
                            return Ok(true);
                        }
                        independent = false;
                        continue;
                    }
                    return other;
                }
            }
        }
    }

    async fn prepare_identity_candidate_paths(
        &self,
        request_id: Uuid,
        row: &sqlx::any::AnyRow,
    ) -> Result<Option<prefix_storage::PreparedCandidatePaths>, AppError> {
        let hints: ConversationHints =
            serde_json::from_str(&row.try_get::<String, _>("hints_json")?)
                .map_err(|_| AppError::internal("conversation_identity_hints"))?;
        if hints
            .session_id
            .as_deref()
            .is_none_or(|value| value.trim().is_empty())
        {
            return Ok(None);
        }
        let tenant: String = row.try_get("tenant_id")?;
        let mut connection = self.pool.acquire().await?;
        let mut read = sqlx::Connection::begin(&mut *connection).await?;
        let candidates = fetch_conversation_candidates(
            &mut read,
            &tenant,
            &row.try_get::<String, _>("principal_id")?,
            &row.try_get::<String, _>("key_id")?,
            &hints,
            false,
            row.try_get("observed_at")?,
            &request_id.to_string(),
        )
        .await?;
        read.commit().await?;
        let paths = prefix_storage::PreparedCandidatePaths::load(
            &mut connection,
            tenant,
            &candidates,
            None,
            Default::default(),
        )
        .await?;
        connection.finish();
        Ok(Some(paths))
    }

    /// The page boundary precedes all eligibility work. LIMIT on the old
    /// join/anti-join bounded results but still scanned the entire backlog.
    pub(crate) async fn update_declared_conversation_identity_pages(
        &self,
        live_after: Option<&str>,
        history_before: Option<&str>,
        limit: i64,
    ) -> Result<(Option<String>, Option<String>), AppError> {
        let started = std::time::Instant::now();
        let budget = limit;
        let live_budget = (budget + 1) / 2;
        tracing::debug!(target: "mtc_identity_update", stage = "live_page_start",
            ?live_after, ?history_before, budget, "conversation identity progress");
        let live: Vec<String> = if let Some(after) = live_after {
            sqlx::query_scalar(IDENTITY_FORWARD_PAGE)
                .bind(after)
                .bind(live_budget)
                .fetch_all(&self.pool)
                .await?
        } else {
            sqlx::query_scalar(IDENTITY_LATEST_PAGE)
                .bind(live_budget)
                .fetch_all(&self.pool)
                .await?
        };
        let next_live = if live_after.is_some() {
            live.last()
        } else {
            live.first()
        }
        .cloned()
        .or_else(|| live_after.map(str::to_owned));
        tracing::debug!(target: "mtc_identity_update", stage = "live_page_done",
            count = live.len(), ?next_live, elapsed_ms = started.elapsed().as_millis() as u64,
            "conversation identity progress");
        // Only the initial descending page has already visited the newest
        // receipt. On wrap, include the live high-water mark: its terminal
        // may have become ready without another request arriving.
        let before = match live_after {
            None => history_before.or_else(|| live.last().map(String::as_str)),
            Some(_) => history_before,
        };
        let history_budget = budget - live.len() as i64;
        let history: Vec<String> = if history_budget == 0 {
            Vec::new()
        } else if let Some(before) = before {
            tracing::debug!(target: "mtc_identity_update", stage = "history_page_start",
                history_before = %before, "conversation identity progress");
            sqlx::query_scalar(IDENTITY_HISTORY_PAGE)
                .bind(before)
                .bind(history_budget)
                .fetch_all(&self.pool)
                .await?
        } else {
            sqlx::query_scalar(IDENTITY_LATEST_PAGE)
                .bind(history_budget)
                .fetch_all(&self.pool)
                .await?
        };
        let next_history = if history_budget == 0 {
            before.map(str::to_owned)
        } else {
            history.last().cloned()
        };
        tracing::debug!(target: "mtc_identity_update", stage = "history_page_done",
            count = history.len(), ?next_history, wrapped = history.is_empty(),
            elapsed_ms = started.elapsed().as_millis() as u64,
            "conversation identity progress");
        let mut ids = live;
        ids.extend(history);
        let mut seen = std::collections::HashSet::new();
        ids.retain(|id| seen.insert(id.clone()));
        if !self.update_conversation_identity_ids(ids).await {
            return Ok((
                live_after.map(str::to_owned),
                history_before.map(str::to_owned),
            ));
        }
        tracing::debug!(target: "mtc_identity_update", stage = "batch_done",
            ?next_live, ?next_history, elapsed_ms = started.elapsed().as_millis() as u64,
            "conversation identity progress");
        Ok((next_live, next_history))
    }

    #[cfg(test)]
    pub(crate) async fn update_declared_conversation_identities(
        &self,
        after: Option<&str>,
        limit: i64,
    ) -> Result<Option<String>, AppError> {
        let ids: Vec<String> = sqlx::query_scalar(IDENTITY_FORWARD_PAGE)
            .bind(after.unwrap_or(""))
            .bind(limit)
            .fetch_all(&self.pool)
            .await?;
        let next = ids.last().cloned();
        if !self.update_conversation_identity_ids(ids).await {
            return Ok(after.map(str::to_owned));
        }
        Ok(next)
    }

    async fn update_conversation_identity_ids(&self, ids: Vec<String>) -> bool {
        // This is a cheap point prefilter only. The shared writer rechecks
        // ownership and locks the matching settled fact before moving it.
        let ready = match self.backend {
            DatabaseBackend::PostgreSql => {
                "(t.projected_at IS NOT NULL OR
                (t.statistics_outcome='applied' AND t.account_projected_at IS NOT NULL
                 AND t.lease_owner IS NULL AND t.session_id='unlinked:' || c.key_id))"
            }
            DatabaseBackend::Sqlite => "t.projected_at IS NOT NULL",
        };
        let eligible = "c.projected_at IS NULL AND c.key_snapshot_json IS NOT NULL
            AND t.tenant_id = c.tenant_id AND t.key_id = c.key_id
            AND NOT EXISTS (SELECT 1 FROM conversation_observations o WHERE o.request_id = c.request_id)
            AND NOT EXISTS (SELECT 1 FROM observability_prune_boundaries b WHERE b.scope = 'global' AND b.before_day > t.created_at / 86400000)";
        let row_sql = format!(
            "SELECT c.tenant_id, c.key_id, c.principal_id, c.hints_json, c.key_snapshot_json, c.client_name, c.upstream_response_id, c.observed_at, t.projected_at AS terminal_projected_at FROM conversation_projection_outbox c JOIN terminal_projection_outbox t ON t.request_id = c.request_id WHERE c.request_id = $1 AND {ready} AND {eligible}"
        );
        for id in ids {
            let started = std::time::Instant::now();
            let result = async {
                let request_id = parse_uuid(id.clone())?;
                tracing::debug!(target: "mtc_identity_update", stage = "preflight_start",
                    %request_id, "conversation identity progress");
                // Read/parse metadata before taking the shared stats writer.
                // Invalid/unrelated historical rows must not queue on that lock.
                let Some(row) = sqlx::query(sqlx::AssertSqlSafe(row_sql.clone()))
                    .bind(&id)
                    .fetch_optional(&self.pool)
                    .await?
                else {
                    return Ok("eligibility_skipped");
                };
                let hints: crate::conversation::ConversationHints =
                    serde_json::from_str(&row.try_get::<String, _>("hints_json")?)
                        .map_err(|_| AppError::internal("conversation_identity_hints"))?;
                if hints
                    .session_id
                    .as_deref()
                    .is_none_or(|session| session.trim().is_empty())
                    || (row
                        .try_get::<Option<i64>, _>("terminal_projected_at")?
                        .is_none()
                        && !trusted_thread(&hints))
                {
                    return Ok("undeclared_identity");
                }
                let Some(paths) = self
                    .prepare_identity_candidate_paths(request_id, &row)
                    .await?
                else {
                    return Ok("undeclared_identity");
                };
                tracing::debug!(target: "mtc_identity_update", stage = "transaction_start",
                    %request_id, "conversation identity progress");
                match self
                    .publish_identity(request_id, None, &row_sql, &paths)
                    .await
                {
                    Ok(true) => Ok("identity_checked"),
                    Ok(false) | Err(ConversationContentError::WriterBusy(_)) => {
                        Ok("stats_writer_busy")
                    }
                    Err(error) => Err(error),
                }
            }
            .await;
            if matches!(result, Ok("stats_writer_busy")) {
                return false;
            }
            match result {
                Ok(outcome) => tracing::debug!(target: "mtc_identity_update",
                    stage = "request_done", request_id = %id, outcome,
                    elapsed_ms = started.elapsed().as_millis() as u64,
                    "conversation identity progress"),
                Err(error) => {
                    let retry_without_advancing = error.retry_after_confirmed_rollback();
                    let error = AppError::from(error);
                    tracing::debug!(target: "mtc_identity_update", stage = "request_done",
                        request_id = %id, outcome = "error",
                        elapsed_ms = started.elapsed().as_millis() as u64,
                        "conversation identity progress");
                    tracing::error!(%error, request_id = %id, "declared conversation identity remains pending");
                    if retry_without_advancing {
                        return false;
                    }
                }
            }
        }
        true
    }

    async fn update_conversation_identity_row_in_transaction(
        &self,
        transaction: &mut Transaction<'_, Any>,
        request_id: Uuid,
        row: sqlx::any::AnyRow,
        prepared_paths: &prefix_storage::PreparedCandidatePaths,
        independent: bool,
        facts_first: bool,
    ) -> Result<(), ConversationContentError> {
        let terminal = conversation_terminal_times(transaction, request_id).await?;
        if let Some((created_at, projected_at)) = terminal
            && (projected_at.is_none() != facts_first
                || super::super::terminal_stats_write::statistics_pruned_in_transaction(
                    transaction,
                    created_at,
                )
                .await?)
        {
            return Ok(());
        }
        let hints: crate::conversation::ConversationHints =
            serde_json::from_str(&row.try_get::<String, _>("hints_json")?)
                .map_err(|_| AppError::internal("conversation_identity_hints"))?;
        if hints.session_id.is_none() || (facts_first && (!independent || !trusted_thread(&hints)))
        {
            // Never turn key ownership or a missing identity into a chat.
            return Ok(());
        }
        let existing: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM conversation_observations WHERE request_id = $1",
        )
        .bind(request_id.to_string())
        .fetch_one(&mut **transaction)
        .await?;
        if existing != 0 {
            return Ok(());
        }
        let Some(snapshot) = row.try_get::<Option<String>, _>("key_snapshot_json")? else {
            // Older receipts retain their existing body archive path.
            return Ok(());
        };
        let snapshot: serde_json::Value = serde_json::from_str(&snapshot)
            .map_err(|_| AppError::internal("conversation_identity_key"))?;
        let key = AuthenticatedKey {
            key_id: parse_uuid(row.try_get("key_id")?)?,
            tenant_id: parse_uuid(row.try_get("tenant_id")?)?,
            principal_id: parse_uuid(row.try_get("principal_id")?)?,
            account_id: serde_json::from_value(snapshot["account_id"].clone())
                .map_err(|_| AppError::internal("conversation_identity_account"))?,
            alias: serde_json::from_value(snapshot["alias"].clone())
                .map_err(|_| AppError::internal("conversation_identity_alias"))?,
            currency: serde_json::from_value(snapshot["currency"].clone())
                .map_err(|_| AppError::internal("conversation_identity_currency"))?,
            credential_generation: serde_json::from_value(
                snapshot["credential_generation"].clone(),
            )
            .map_err(|_| AppError::internal("conversation_identity_generation"))?,
            policy: serde_json::from_value(snapshot["policy"].clone())
                .map_err(|_| AppError::internal("conversation_identity_policy"))?,
        };
        let client_name: Option<String> = row.try_get("client_name")?;
        let response_id: Option<String> = row.try_get("upstream_response_id")?;
        if independent {
            let (at, _) = terminal.ok_or(ConversationContentError::RequiresRebuild)?;
            let mode = if facts_first {
                independent_body::Membership::SettledIdentity(key.account_id)
            } else {
                independent_body::Membership::Identity
            };
            if !independent_body::try_lock_membership(transaction, request_id, mode, at).await? {
                return Err(ConversationContentError::RequiresRebuild);
            }
        }
        self.record_conversation_observation_with_prepared_paths_in_transaction(
            transaction,
            ConversationObservationInput {
                key: &key,
                request_id,
                request_json: &serde_json::json!({}),
                hints: &hints,
                client_name: client_name.as_deref(),
                upstream_response_id: response_id.as_deref(),
                observed_at: row.try_get("observed_at")?,
                attach_request_record: true,
                content_stored: true,
            },
            None,
            Some(prepared_paths),
            independent,
        )
        .await?;
        Ok(())
    }
}
