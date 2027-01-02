use super::*;

#[derive(Clone, Copy)]
pub(super) enum Membership {
    Body(Uuid),
    BodyBeforeMerge(Uuid),
    Identity,
    SettledIdentity(Uuid),
}

/// Permit same-session enrichment or the first move out of `unlinked`.
/// Explicit sessions share the key scope; an unnamed archive owns it while
/// matching candidates. Merges and replacement aggregates still require a
/// fresh transaction under the exclusive gate.
pub(super) async fn try_lock(
    tx: &mut Transaction<'_, Any>,
    request_id: Uuid,
    owner: Uuid,
) -> Result<Option<i64>, ConversationContentError> {
    try_lock_body(tx, request_id, Membership::Body(owner)).await
}

pub(super) async fn try_lock_body(
    tx: &mut Transaction<'_, Any>,
    request_id: Uuid,
    mode: Membership,
) -> Result<Option<i64>, ConversationContentError> {
    if !crate::db::stats_lock::try_lock_request_stats_writer_in_transaction(tx).await? {
        return Err(ConversationContentError::WriterBusy("stats_shared_busy"));
    }
    // Move the writer's terminal read before the join. Only return its time
    // once the same projected terminal is locked for the rest of this tx.
    let Some((created_at, Some(_))) = conversation_terminal_times(tx, request_id).await? else {
        return Ok(None);
    };
    Ok(try_lock_membership(tx, request_id, mode, created_at)
        .await?
        .then_some(created_at))
}

// Plan-time pruning even with a generic plan. Only the UTC day is literal;
// every execution still fences the exact millisecond on both r and t.
fn membership_sql(created_at: i64, facts_first: bool) -> String {
    let partition = Database::native_day_guard(created_at);
    let (terminal, skip) = if facts_first {
        (
            "t.projected_at IS NULL AND t.statistics_outcome='applied'
             AND t.account_projected_at IS NOT NULL AND t.lease_owner IS NULL
             AND t.account_id=$4 AND r.reservation_id=t.reservation_id AND r.completed_at IS NOT NULL
             AND o.id IS NULL AND EXISTS (SELECT 1 FROM request_record_locators l
                 WHERE l.id=t.request_id AND l.created_at=t.created_at
                   AND l.tenant_id=t.tenant_id AND l.key_id=t.key_id)
             AND EXISTS (SELECT 1 FROM key_records owner
                 WHERE owner.id=p.key_id AND owner.tenant_id=p.tenant_id
                   AND owner.principal_id=p.principal_id AND owner.account_id=t.account_id)",
            " SKIP LOCKED",
        )
    } else {
        ("t.projected_at IS NOT NULL", "")
    };
    format!(
        r#"SELECT p.tenant_id,p.principal_id,p.key_id,p.hints_json,
                  p.upstream_response_id,p.statistics_outcome,o.id AS observation_id,
                  (o.leaf_node_hash IS NULL AND (o.upstream_response_id IS NULL OR
                    o.upstream_response_id IS NOT DISTINCT FROM p.upstream_response_id)) AS body_slot,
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
                AND t.tenant_id=p.tenant_id AND t.key_id=p.key_id
           JOIN request_records r ON r.id=p.request_id AND r.created_at=t.created_at
                AND r.created_at=$3{partition}
                AND r.tenant_id=p.tenant_id AND r.key_id=p.key_id
           WHERE p.request_id=$1 AND p.projected_at IS NULL
             AND (p.statistics_outcome IS NULL OR
                  ($2::text IS NOT NULL AND p.statistics_outcome='session_body'))
             AND {terminal}
             AND ($2::text IS NULL OR COALESCE(p.terminal_lease_owner,p.lease_owner)=$2)
             AND (u.child_observation_id IS NULL OR
                  ($2 IS NOT NULL AND o.leaf_node_hash IS NULL
                   AND (o.upstream_response_id IS NULL OR o.upstream_response_id=p.upstream_response_id)
                   AND o.turn_id IS NULL AND o.explicit_session_id IS NOT NULL
                   AND u.tenant_id=p.tenant_id AND u.principal_id=p.principal_id
                   AND u.key_id=p.key_id AND u.parent_reference=o.parent_turn_id))
             AND ((o.id IS NULL AND r.conversation_cluster_id IS NULL
                   AND t.session_id='unlinked:' || p.key_id)
               OR (o.key_id=p.key_id AND k.cluster_id=t.session_id AND r.conversation_cluster_id=c.id))
           FOR UPDATE OF p,r,t{skip}"#
    )
}

/// Identity publication already holds the eligible outbox row under the
/// shared gate. It may move an unlinked fact, never acknowledge a body lease.
pub(super) async fn try_lock_membership(
    tx: &mut Transaction<'_, Any>,
    request_id: Uuid,
    mode: Membership,
    created_at: i64,
) -> Result<bool, ConversationContentError> {
    let request = request_id.to_string();
    let body_owner = match mode {
        Membership::Body(owner) | Membership::BodyBeforeMerge(owner) => Some(owner),
        _ => None,
    };
    let facts_first = matches!(mode, Membership::SettledIdentity(_));
    let mut query = sqlx::query(sqlx::AssertSqlSafe(membership_sql(created_at, facts_first)))
        .bind(&request)
        .bind(body_owner.map(|owner| owner.to_string()))
        .bind(created_at);
    if let Membership::SettledIdentity(account) = mode {
        query = query.bind(account.to_string());
    }
    let row = query.fetch_optional(&mut **tx).await?;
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
    // The notification publisher must still be able to prove the exact
    // original usage after the move. Only the session attribution changes.
    let fact_sql = if facts_first {
        use super::super::terminal_recovery::{NO_UNKNOWN_SETTLEMENT, SUCCESS_FACT_MATCH};
        static SETTLED: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
            format!(
                "SELECT f.session_id=$2 AND f.tenant_id=$3 AND f.key_id=$4 AND f.created_at=$5
             FROM terminal_projection_outbox t JOIN request_stats_facts f ON {SUCCESS_FACT_MATCH}
             WHERE t.request_id=$1 AND {NO_UNKNOWN_SETTLEMENT}
               AND NOT EXISTS (SELECT 1 FROM pending_proxy_settlements p
                               WHERE p.request_id=t.request_id AND p.state='pending')
             FOR UPDATE OF f SKIP LOCKED"
            )
        });
        SETTLED.as_str()
    } else {
        "SELECT session_id=$2 AND tenant_id=$3 AND key_id=$4 AND created_at=$5
         FROM request_stats_facts WHERE request_id=$1 FOR UPDATE"
    };
    let fact_matches: Option<bool> = sqlx::query_scalar(sqlx::AssertSqlSafe(fact_sql))
        .bind(&request)
        .bind(row.try_get::<String, _>("session_id")?)
        .bind(&tenant)
        .bind(&key)
        .bind(row.try_get::<i64, _>("created_at")?)
        .fetch_optional(&mut **tx)
        .await?;
    let pending_parent = row.try_get::<Option<String>, _>("parent_reference")?;
    let body_only = matches!(mode, Membership::BodyBeforeMerge(_));
    // A reopened body must only enrich an existing, fact-backed identity.
    // Like publication before a merge it cannot create or move membership.
    // Waiting children still force reconciliation under the reference locks.
    let reopened = row
        .try_get::<Option<String>, _>("statistics_outcome")?
        .is_some();
    if (body_only || reopened)
        && (attached.is_none()
            || hints.turn_id.is_some()
            || (reopened && (body_only || hints.parent_turn_id.is_some()))
            || fact_matches != Some(true)
            || !row.try_get::<bool, _>("body_slot")?)
    {
        return Ok(false);
    }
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
    // Only a body writer may reconcile waiting children. Identity publication
    // separately checks whether the response is safe to expose without a merge.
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
        if !try_reference(tx, &tenant, &principal, &key, reference).await? {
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
        return Ok(body_only);
    }
    Ok(!body_only)
}

async fn try_reference(
    tx: &mut Transaction<'_, Any>,
    tenant: &str,
    principal: &str,
    key: &str,
    reference: &str,
) -> Result<bool, sqlx::Error> {
    sqlx::query_scalar("SELECT pg_try_advisory_xact_lock(hashtextextended($1,$2))")
        .bind(format!("{tenant}:{principal}:{key}:{reference}"))
        .bind(CONVERSATION_REFERENCE_LOCK_SEED)
        .fetch_one(&mut **tx)
        .await
}

/// A following turn can arrive while the first body is still in object
/// storage. Publish its parent reference with the identity, not a body ACK.
/// Never wait for another reference or resolve an existing child here.
pub(super) async fn early_response<'a>(
    tx: &mut Transaction<'_, Any>,
    tenant: &str,
    principal: &str,
    key: &str,
    raw: &'a str,
) -> Result<Option<&'a str>, sqlx::Error> {
    let Ok(response) = validated_response_id(raw) else {
        return Ok(None);
    };
    if response != raw || !try_reference(tx, tenant, principal, key, response).await? {
        return Ok(None);
    }
    // A separate statement observes any child that committed just before
    // the reference lock was acquired. New children must take the same lock.
    let waiting = sqlx::query("SELECT 1 FROM conversation_unresolved_explicit_parents WHERE tenant_id=$1 AND principal_id=$2 AND key_id=$3 AND parent_reference=$4 LIMIT 1")
        .bind(tenant).bind(principal).bind(key).bind(response)
        .fetch_optional(&mut **tx).await?;
    Ok(waiting.is_none().then_some(response))
}

#[test]
fn membership_statement_is_shared_only_within_a_utc_day() {
    for facts_first in [false, true] {
        let sql = |at| membership_sql(at, facts_first);
        assert_eq!(sql(0), sql(86_399_999));
        assert_eq!(sql(-86_400_000), sql(-1));
        assert_ne!(sql(-1), sql(0));
        assert_ne!(sql(86_399_999), sql(86_400_000));
        assert!(sql(i64::MIN).contains(&i64::MIN.to_string()));
        assert!(sql(i64::MAX).contains(&i64::MAX.to_string()));
    }
}
