use super::*;

/// Only fill the body of an already attached, isolated observation. All
/// operations that can create ancestry, change membership or rebuild totals
/// still take the exclusive gate, including the fallback from this check.
pub(super) async fn try_lock(
    tx: &mut Transaction<'_, Any>,
    request_id: Uuid,
    owner: Uuid,
) -> Result<bool, ConversationContentError> {
    if !crate::db::projection_lock::try_lock_request_stats_projection_writer_in_transaction(tx)
        .await?
    {
        return Err(ConversationContentError::ProjectionBusy);
    }
    let request = request_id.to_string();
    let row = sqlx::query(
        r#"SELECT p.tenant_id,p.principal_id,p.key_id,p.hints_json,p.observed_at,
                  p.upstream_response_id,o.explicit_session_id
           FROM conversation_projection_outbox p
           JOIN conversation_observations o ON o.request_id=p.request_id AND o.key_id=p.key_id
           JOIN conversation_clusters c ON c.id=o.cluster_id AND c.tenant_id=p.tenant_id
                AND c.principal_id=p.principal_id AND c.explicit_session_id=o.explicit_session_id
           JOIN conversation_key_clusters k ON k.cluster_id=c.id AND k.key_id=p.key_id
                AND k.explicit_session_id=o.explicit_session_id
           JOIN terminal_projection_outbox t ON t.request_id=p.request_id AND t.session_id=c.id
                AND t.tenant_id=p.tenant_id AND t.key_id=p.key_id AND t.projected_at IS NOT NULL
           JOIN request_records r ON r.id=p.request_id AND r.created_at=t.created_at
                AND r.tenant_id=p.tenant_id AND r.key_id=p.key_id AND r.conversation_cluster_id=c.id
           LEFT JOIN request_stats_facts f ON f.request_id=p.request_id
           WHERE p.request_id=$1 AND p.projected_at IS NULL AND p.statistics_outcome IS NULL
             AND COALESCE(p.terminal_lease_owner,p.lease_owner)=$2
             AND o.leaf_node_hash IS NULL AND o.turn_id IS NULL AND o.parent_turn_id IS NULL
             AND (f.request_id IS NULL OR f.session_id=c.id)
           FOR UPDATE OF p,o"#,
    )
    .bind(&request)
    .bind(owner.to_string())
    .fetch_optional(&mut **tx)
    .await?;
    let Some(row) = row else { return Ok(false) };
    let hints: ConversationHints = serde_json::from_str(&row.try_get::<String, _>("hints_json")?)
        .map_err(|_| AppError::internal("conversation_prepare_hints"))?;
    let session: String = row.try_get("explicit_session_id")?;
    if session.trim().is_empty()
        || hints.session_id.as_deref() != Some(&session)
        || hints.turn_id.is_some()
        || hints.parent_turn_id.is_some()
    {
        return Ok(false);
    }
    let tenant: String = row.try_get("tenant_id")?;
    let principal: String = row.try_get("principal_id")?;
    let key: String = row.try_get("key_id")?;
    if !sqlx::query_scalar::<_, bool>("SELECT pg_try_advisory_xact_lock(hashtextextended($1,$2))")
        .bind(format!("{key}:{session}"))
        .bind(EXPLICIT_SESSION_LOCK_SEED)
        .fetch_one(&mut **tx)
        .await?
    {
        return Err(ConversationContentError::ProjectionBusy);
    }
    if let Some(response) = row.try_get::<Option<String>, _>("upstream_response_id")? {
        let response = validated_response_id(&response)?;
        if sqlx::query("SELECT 1 FROM conversation_unresolved_explicit_parents WHERE tenant_id=$1 AND principal_id=$2 AND key_id=$3 AND parent_reference=$4 LIMIT 1")
            .bind(&tenant).bind(&principal).bind(&key).bind(response)
            .fetch_optional(&mut **tx).await?.is_some()
        {
            return Ok(false);
        }
    }
    // The ordinary matcher can infer edges to an unnamed candidate or one
    // sharing this session. Only conflicting explicit sessions are irrelevant.
    for candidate in fetch_conversation_candidates(
        tx,
        &tenant,
        &principal,
        &key,
        &hints,
        row.try_get("observed_at")?,
        &request,
    )
    .await?
    {
        if candidate
            .try_get::<Option<String>, _>("explicit_session_id")?
            .is_none_or(|id| id == session)
        {
            return Ok(false);
        }
    }
    Ok(true)
}
