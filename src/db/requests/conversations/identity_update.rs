use super::*;

const IDENTITY_FORWARD_PAGE: &str = "SELECT request_id FROM conversation_projection_outbox WHERE request_id > $1 ORDER BY request_id ASC LIMIT $2";
const IDENTITY_HISTORY_PAGE: &str = "SELECT request_id FROM conversation_projection_outbox WHERE request_id < $1 ORDER BY request_id DESC LIMIT $2";
const IDENTITY_LATEST_PAGE: &str =
    "SELECT request_id FROM conversation_projection_outbox ORDER BY request_id DESC LIMIT $1";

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
        let mut transaction = self.begin_write_transaction().await?;
        let result: Result<(), ConversationContentError> = async {
            if !super::super::super::stats_lock::try_lock_request_stats_rebuild_in_transaction(
                &mut transaction,
            )
            .await?
            {
                return Err(ConversationContentError::WriterBusy("stats_exclusive_busy"));
            }
            let lock = if matches!(self.backend, DatabaseBackend::PostgreSql) {
                " FOR UPDATE"
            } else {
                ""
            };
            let row = sqlx::query(sqlx::AssertSqlSafe(format!("{sql}{lock}")))
                .bind(request_id.to_string())
                .bind(lease_owner.to_string())
                .bind(unix_millis())
                .fetch_optional(&mut *transaction)
                .await?;
            if let Some(row) = row {
                self.update_conversation_identity_row_in_transaction(
                    &mut transaction,
                    request_id,
                    row,
                    &paths,
                )
                .await?;
            }
            Ok(())
        }
        .await;
        match result {
            Ok(()) => {
                transaction.commit().await?;
                Ok(())
            }
            Err(error) => {
                let rolled_back = transaction.rollback().await.is_ok();
                if rolled_back && error.is_stats_writer_busy() {
                    self.defer_busy_session_body_archive(lease_owner, request_id)
                        .await?;
                } else if rolled_back && error.retry_after_confirmed_rollback() {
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
        let mut read = self.pool.begin().await?;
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
        let paths = prefix_storage::PreparedCandidatePaths::load(
            &mut read,
            tenant,
            &candidates,
            None,
            Default::default(),
        )
        .await?;
        read.commit().await?;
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
        let before = history_before
            .map(str::to_owned)
            .or_else(|| live.last().cloned());
        let history: Vec<String> = if let Some(before) = before {
            tracing::debug!(target: "mtc_identity_update", stage = "history_page_start",
                history_before = %before, "conversation identity progress");
            sqlx::query_scalar(IDENTITY_HISTORY_PAGE)
                .bind(before)
                .bind(budget / 2)
                .fetch_all(&self.pool)
                .await?
        } else {
            Vec::new()
        };
        let next_history = history.last().cloned().or_else(|| next_live.clone());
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
        let eligible = "c.projected_at IS NULL AND c.key_snapshot_json IS NOT NULL
            AND t.projected_at IS NOT NULL AND t.tenant_id = c.tenant_id AND t.key_id = c.key_id
            AND NOT EXISTS (SELECT 1 FROM conversation_observations o WHERE o.request_id = c.request_id)
            AND NOT EXISTS (SELECT 1 FROM observability_prune_boundaries b WHERE b.scope = 'global' AND b.before_day > t.created_at / 86400000)";
        let row_sql = format!(
            "SELECT c.tenant_id, c.key_id, c.principal_id, c.hints_json, c.key_snapshot_json, c.client_name, c.upstream_response_id, c.observed_at FROM conversation_projection_outbox c JOIN terminal_projection_outbox t ON t.request_id = c.request_id WHERE c.request_id = $1 AND {eligible}"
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
                let mut transaction = self.begin_write_transaction().await?;
                tracing::debug!(target: "mtc_identity_update", stage = "stats_lock_start",
                    %request_id, "conversation identity progress");
                if !super::super::super::stats_lock::try_lock_request_stats_rebuild_in_transaction(
                    &mut transaction,
                )
                .await?
                {
                    transaction.rollback().await?;
                    return Ok("stats_writer_busy");
                }
                tracing::debug!(target: "mtc_identity_update", stage = "row_lock_start",
                    %request_id, "conversation identity progress");
                let lock = match self.backend {
                    DatabaseBackend::PostgreSql => " FOR UPDATE OF c SKIP LOCKED",
                    DatabaseBackend::Sqlite => "",
                };
                // Preflight grants no authority: recheck eligibility under the
                // original stats/prune -> outbox locking order before publishing.
                let row = sqlx::query(sqlx::AssertSqlSafe(format!("{row_sql}{lock}")))
                    .bind(&id)
                    .fetch_optional(&mut *transaction)
                    .await?;
                let Some(row) = row else {
                    transaction.rollback().await?;
                    return Ok("stats_writer_busy");
                };
                let outcome = "identity_checked";
                {
                    tracing::debug!(target: "mtc_identity_update", stage = "archive_start",
                        %request_id, "conversation identity progress");
                    if let Err(error) = self
                        .update_conversation_identity_row_in_transaction(
                            &mut transaction,
                            request_id,
                            row,
                            &paths,
                        )
                        .await
                    {
                        transaction.rollback().await?;
                        return Err(error);
                    }
                    // The helper can legitimately skip after its final fences.
                    // Report a checked archive, not an unverified publication.
                }
                tracing::debug!(target: "mtc_identity_update", stage = "commit_start",
                    %request_id, "conversation identity progress");
                transaction.commit().await?;
                Ok::<&'static str, ConversationContentError>(outcome)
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
    ) -> Result<(), ConversationContentError> {
        if let Some(terminal) = sqlx::query(
            "SELECT created_at, projected_at FROM terminal_projection_outbox WHERE request_id = $1",
        )
        .bind(request_id.to_string())
        .fetch_optional(&mut **transaction)
        .await?
            && (terminal
                .try_get::<Option<i64>, _>("projected_at")?
                .is_none()
                || super::super::terminal_stats_write::statistics_pruned_in_transaction(
                    transaction,
                    terminal.try_get("created_at")?,
                )
                .await?)
        {
            return Ok(());
        }
        let hints: crate::conversation::ConversationHints =
            serde_json::from_str(&row.try_get::<String, _>("hints_json")?)
                .map_err(|_| AppError::internal("conversation_identity_hints"))?;
        if hints.session_id.is_none() {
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
            false,
        )
        .await?;
        Ok(())
    }
}
