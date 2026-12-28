use super::*;

/// Permit same-session enrichment or the first move out of `unlinked`.
/// Explicit sessions share the key scope; an unnamed archive owns it while
/// matching candidates. Merges and replacement aggregates still require a
/// fresh transaction under the exclusive gate.
pub(super) async fn try_lock(
    tx: &mut Transaction<'_, Any>,
    request_id: Uuid,
    owner: Uuid,
) -> Result<Option<i64>, ConversationContentError> {
    if !crate::db::stats_lock::try_lock_request_stats_writer_in_transaction(tx).await? {
        return Err(ConversationContentError::WriterBusy("stats_shared_busy"));
    }
    // Move the writer's terminal read before the join. Only return its time
    // once the same projected terminal is locked for the rest of this tx.
    let Some((created_at, Some(_))) = conversation_terminal_times(tx, request_id).await? else {
        return Ok(None);
    };
    Ok(try_lock_membership(tx, request_id, Some(owner), created_at)
        .await?
        .then_some(created_at))
}

// Plan-time pruning even with a generic plan. Only the UTC day is literal;
// every execution still fences the exact millisecond on both r and t.
fn membership_sql(created_at: i64) -> String {
    const DAY_MS: i64 = 86_400_000;
    let offset = created_at.rem_euclid(DAY_MS);
    let first = created_at.saturating_sub(offset);
    let last = created_at.saturating_add(DAY_MS - 1 - offset);
    format!(
        r#"SELECT p.tenant_id,p.principal_id,p.key_id,p.hints_json,
                  p.upstream_response_id,o.id AS observation_id,
                  o.explicit_session_id,o.turn_id,o.parent_turn_id,u.parent_reference,
                  t.session_id,t.created_at
           FROM conversation_projection_outbox p
           LEFT JOIN conversation_observations o ON o.request_id=p.request_id
           LEFT JOIN conversation_unresolved_explicit_parents u ON u.child_observation_id=o.id
           LEFT JOIN conversation_clusters c ON c.id=o.cluster_id AND c.tenant_id=p.tenant_id
                AND c.principal_id=p.principal_id AND c.explicit_session_id=o.explicit_session_id
           LEFT JOIN conversation_key_clusters k ON k.cluster_id=c.id AND k.key_id=p.key_id
                AND k.explicit_session_id=o.explicit_session_id
           JOIN terminal_projection_outbox t ON t.request_id=p.request_id
                AND t.tenant_id=p.tenant_id AND t.key_id=p.key_id AND t.projected_at IS NOT NULL
           JOIN request_records r ON r.id=p.request_id AND r.created_at=t.created_at
                AND r.created_at=$3 AND r.created_at BETWEEN {first} AND {last}
                AND r.tenant_id=p.tenant_id AND r.key_id=p.key_id
           WHERE p.request_id=$1 AND p.projected_at IS NULL AND p.statistics_outcome IS NULL
             AND ($2::text IS NULL OR COALESCE(p.terminal_lease_owner,p.lease_owner)=$2)
             AND (u.child_observation_id IS NULL OR
                  ($2 IS NOT NULL AND o.leaf_node_hash IS NULL AND o.upstream_response_id IS NULL
                   AND o.turn_id IS NULL AND o.explicit_session_id IS NOT NULL
                   AND u.tenant_id=p.tenant_id AND u.principal_id=p.principal_id
                   AND u.key_id=p.key_id AND u.parent_reference=o.parent_turn_id))
             AND ((o.id IS NULL AND r.conversation_cluster_id IS NULL
                   AND t.session_id='unlinked:' || p.key_id)
               OR (o.key_id=p.key_id AND k.cluster_id=t.session_id AND r.conversation_cluster_id=c.id))
           FOR UPDATE OF p,r,t"#
    )
}

/// Identity publication already holds the eligible outbox row under the
/// shared gate. It may move an unlinked fact, never acknowledge a body lease.
pub(super) async fn try_lock_membership(
    tx: &mut Transaction<'_, Any>,
    request_id: Uuid,
    body_owner: Option<Uuid>,
    created_at: i64,
) -> Result<bool, ConversationContentError> {
    let request = request_id.to_string();
    let row = sqlx::query(sqlx::AssertSqlSafe(membership_sql(created_at)))
        .bind(&request)
        .bind(body_owner.map(|owner| owner.to_string()))
        .bind(created_at)
        .fetch_optional(&mut **tx)
        .await?;
    let Some(row) = row else { return Ok(false) };
    let hints: ConversationHints = serde_json::from_str(&row.try_get::<String, _>("hints_json")?)
        .map_err(|_| AppError::internal("conversation_prepare_hints"))?;
    let session = hints.session_id.as_deref().filter(|s| !s.trim().is_empty());
    let attached = row.try_get::<Option<String>, _>("explicit_session_id")?;
    if let Some(attached) = attached.as_deref()
        && (Some(attached) != session
            || row.try_get::<Option<String>, _>("turn_id")? != hints.turn_id
            || row.try_get::<Option<String>, _>("parent_turn_id")? != hints.parent_turn_id)
    {
        return Ok(false);
    }
    let tenant: String = row.try_get("tenant_id")?;
    let principal: String = row.try_get("principal_id")?;
    let key: String = row.try_get("key_id")?;
    // Named writers share the key lock, while an unnamed writer needs it
    // exclusively so its candidate scan has one consistent ordering point.
    if !sqlx::query_scalar::<_, bool>(
        "SELECT CASE WHEN $2 THEN pg_try_advisory_xact_lock_shared(hashtextextended($1,$3)) ELSE pg_try_advisory_xact_lock(hashtextextended($1,$3)) END",
    )
    .bind(&key)
    .bind(session.is_some())
    .bind(CONVERSATION_KEY_LOCK_SEED)
    .fetch_one(&mut **tx)
    .await?
    {
        return Err(ConversationContentError::WriterBusy(
            "conversation_key_busy",
        ));
    }
    // Stabilize the exact amount before computing the membership delta.
    let fact_matches: Option<bool> = sqlx::query_scalar(
        "SELECT session_id=$2 AND tenant_id=$3 AND key_id=$4 AND created_at=$5
         FROM request_stats_facts WHERE request_id=$1 FOR UPDATE",
    )
    .bind(&request)
    .bind(row.try_get::<String, _>("session_id")?)
    .bind(&tenant)
    .bind(&key)
    .bind(row.try_get::<i64, _>("created_at")?)
    .fetch_optional(&mut **tx)
    .await?;
    let pending_parent = row.try_get::<Option<String>, _>("parent_reference")?;
    if fact_matches == Some(false)
        || (fact_matches.is_none() && session.is_some() && attached.is_none())
        || (pending_parent.is_some() && (session.is_none() || fact_matches != Some(true)))
    {
        return Ok(false);
    }
    if let Some(session) = session {
        if !sqlx::query_scalar::<_, bool>(
            "SELECT pg_try_advisory_xact_lock(hashtextextended($1,$2))",
        )
        .bind(format!("{key}:{session}"))
        .bind(EXPLICIT_SESSION_LOCK_SEED)
        .fetch_one(&mut **tx)
        .await?
        {
            return Err(ConversationContentError::WriterBusy(
                "explicit_session_busy",
            ));
        }
    } else {
        // Only a new isolated observation can enter the shared cohort. Any
        // named/referenced shape, or an existing body, needs the exclusive
        // replacement path. The key lock makes the subsequent candidate scan
        // equivalent to the single writer previously supplied by that gate.
        if hints.turn_id.is_some()
            || hints.parent_turn_id.is_some()
            || row
                .try_get::<Option<String>, _>("observation_id")?
                .is_some()
        {
            return Ok(false);
        }
    }
    // Identity publication inserts the turn but never attaches the response.
    // Only a body writer (including an unnamed one) can resolve its waiters.
    let response = row.try_get::<Option<String>, _>("upstream_response_id")?;
    let response = response
        .as_deref()
        .map(validated_response_id)
        .transpose()?
        .filter(|_| body_owner.is_some());
    // Use the same scoped, ordered reference locks as reconciliation, also
    // for body rewrites that skip candidate selection. Never queue behind a
    // different session while holding the shared statistics gate.
    for reference in ordered_references(&[
        hints.parent_turn_id.as_deref(),
        hints.turn_id.as_deref(),
        response,
    ]) {
        if !sqlx::query_scalar::<_, bool>(
            "SELECT pg_try_advisory_xact_lock(hashtextextended($1,$2))",
        )
        .bind(format!("{tenant}:{principal}:{key}:{reference}"))
        .bind(CONVERSATION_REFERENCE_LOCK_SEED)
        .fetch_one(&mut **tx)
        .await?
        {
            return Err(ConversationContentError::WriterBusy(
                "conversation_reference_busy",
            ));
        }
    }
    // Under the reference lock a waiting child forces an exclusive restart
    // before the referenced turn or response becomes visible.
    if (hints.turn_id.is_some() || response.is_some())
        && sqlx::query("SELECT 1 FROM conversation_unresolved_explicit_parents WHERE tenant_id=$1 AND principal_id=$2 AND key_id=$3 AND parent_reference IN ($4,$5) LIMIT 1")
            .bind(&tenant).bind(&principal).bind(&key).bind(hints.turn_id.as_deref()).bind(response)
            .fetch_optional(&mut **tx).await?.is_some()
    {
        return Ok(false);
    }
    Ok(true)
}

#[test]
fn membership_statement_is_shared_only_within_a_utc_day() {
    assert_eq!(membership_sql(0), membership_sql(86_399_999));
    assert_eq!(membership_sql(-86_400_000), membership_sql(-1));
    assert_ne!(membership_sql(-1), membership_sql(0));
    assert_ne!(membership_sql(86_399_999), membership_sql(86_400_000));
    assert!(membership_sql(i64::MIN).contains(&i64::MIN.to_string()));
    assert!(membership_sql(i64::MAX).contains(&i64::MAX.to_string()));
}
