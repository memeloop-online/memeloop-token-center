//! In-place activation: the old observation remains the authorization boundary.
use super::*;
use crate::archive::{SemanticProjectionState, SemanticPublication};

macro_rules! verified_rows {
    ($prefix:literal, $suffix:literal) => { concat!($prefix, " FROM existing_session_archive_anchors a
    JOIN conversation_observations o ON o.id=a.observation_id AND o.request_id=a.request_id AND o.cluster_id=a.cluster_id AND o.key_id=a.key_id AND o.created_at=a.observation_created_at AND o.leaf_node_hash=a.leaf_node_hash
    JOIN conversation_clusters c ON c.id=a.cluster_id AND c.tenant_id=a.tenant_id AND c.principal_id=a.principal_id
    JOIN key_records k ON k.id=a.key_id AND k.tenant_id=a.tenant_id AND k.principal_id=a.principal_id ", $suffix) };
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExistingSessionActivation {
    pub intent: Uuid,
    pub observation: Uuid,
    pub principal: Uuid,
    pub created_at: i64,
    pub(crate) scope: SessionContextScope,
    pub publication: SemanticPublication,
}

impl Database {
    /// Call after session_context_scope, never using tenant or key from a cursor.
    /// Rejoin the retained observation so a stale scope cannot reveal an anchor.
    pub(crate) async fn existing_session_publication(
        &self,
        scope: &SessionContextScope,
    ) -> Result<Option<SemanticPublication>, AppError> {
        if self
            .schema_track
            .get()
            .is_none_or(|track| track.linear_generation() < 169)
        {
            return Ok(None);
        }
        let sql = verified_rows!(
            "SELECT (SELECT a.publication_json",
            "WHERE a.request_id=enrolled.request_id AND a.cluster_id=$2 AND a.tenant_id=$3 AND a.key_id=$4 AND a.leaf_node_hash=$5) AS verified FROM existing_session_archive_anchors enrolled WHERE enrolled.request_id=$1"
        );
        let row = sqlx::query(sql)
            .bind(scope.request_id.to_string())
            .bind(scope.session_id.to_string())
            .bind(scope.tenant_id.to_string())
            .bind(scope.key_id.to_string())
            .bind(scope.leaf.as_deref())
            .fetch_optional(&self.pool)
            .await?;
        let Some(row) = row else {
            return Ok(None);
        };
        let wire = row
            .try_get::<Option<String>, _>("verified")?
            .ok_or(AppError::NotFound)?;
        let p: SemanticPublication = serde_json::from_str(&wire)
            .map_err(|_| AppError::storage("invalid_session_archive_anchor"))?;
        if p.request_id != scope.request_id || p.tenant_id != scope.tenant_id {
            return Err(AppError::storage("invalid_session_archive_anchor"));
        }
        Ok(Some(p))
    }

    pub async fn activate_existing_session_archive(
        &self,
        a: &ExistingSessionActivation,
    ) -> Result<(), AppError> {
        let scope = &a.scope;
        let mismatch = || AppError::Conflict("existing session archive identity changed".into());
        if self
            .schema_track
            .get()
            .is_none_or(|track| track.linear_generation() < 169)
        {
            return Err(mismatch());
        }
        let leaf = scope.leaf.as_deref().ok_or_else(mismatch)?;
        if scope.tenant_id != a.publication.tenant_id
            || scope.request_id != a.publication.request_id
        {
            return Err(mismatch());
        }
        // Verify immutable bytes before opening a database transaction.
        let archive = self.archive.as_ref().ok_or_else(mismatch)?;
        let m = archive
            .semantic_manifest_at_verified_reference(&a.publication)
            .await?;
        if !m
            .semantic_head
            .as_ref()
            .is_some_and(|h| h.node_hash == leaf)
            || m.coverage.projection_state != SemanticProjectionState::Complete
            || !m.coverage.observed_terminal
            || !m.coverage.gaps.is_empty()
            || !m.coverage.omissions.is_empty()
        {
            return Err(mismatch());
        }
        let wire = serde_json::to_string(&a.publication).map_err(|_| mismatch())?;
        let mut tx = self.pool.begin().await?;
        // SQLite executes this INSERT/SELECT as one write statement. PostgreSQL
        // locks the exact old facts until commit; no unrelated request is locked.
        macro_rules! insert_anchor {
            ($lock:literal) => { concat!("INSERT INTO existing_session_archive_anchors(request_id,intent_id,observation_id,cluster_id,tenant_id,principal_id,key_id,observation_created_at,leaf_node_hash,publication_json)
            SELECT o.request_id,$1,o.id,o.cluster_id,c.tenant_id,c.principal_id,o.key_id,o.created_at,o.leaf_node_hash,$2
            FROM conversation_observations o JOIN conversation_clusters c ON c.id=o.cluster_id
            JOIN key_records k ON k.id=o.key_id AND k.tenant_id=c.tenant_id AND k.principal_id=c.principal_id
            WHERE o.request_id=$3 AND o.id=$4 AND c.id=$5 AND c.tenant_id=$6 AND c.principal_id=$7 AND o.key_id=$8 AND o.created_at=$9 AND o.leaf_node_hash=$10", $lock, " ON CONFLICT(request_id) DO NOTHING") };
        }
        let sql = if tx.as_mut().backend_name() == "PostgreSQL" {
            insert_anchor!(" FOR SHARE OF o,c,k")
        } else {
            insert_anchor!("")
        };
        sqlx::query(sql)
            .bind(a.intent.to_string())
            .bind(&wire)
            .bind(scope.request_id.to_string())
            .bind(a.observation.to_string())
            .bind(scope.session_id.to_string())
            .bind(scope.tenant_id.to_string())
            .bind(a.principal.to_string())
            .bind(scope.key_id.to_string())
            .bind(a.created_at)
            .bind(leaf)
            .execute(&mut *tx)
            .await?;
        // Match both the immutable receipt and the existing live authorization on
        // replay. Absent facts and a different intent are never acknowledged.
        let check = verified_rows!(
            "SELECT CAST(1 AS BIGINT)",
            "WHERE a.request_id=$1 AND a.intent_id=$2 AND a.publication_json=$3 AND a.observation_id=$4 AND a.cluster_id=$5 AND a.tenant_id=$6 AND a.principal_id=$7 AND a.key_id=$8 AND a.observation_created_at=$9 AND a.leaf_node_hash=$10"
        );
        let matched: Option<i64> = sqlx::query_scalar(check)
            .bind(scope.request_id.to_string())
            .bind(a.intent.to_string())
            .bind(wire)
            .bind(a.observation.to_string())
            .bind(scope.session_id.to_string())
            .bind(scope.tenant_id.to_string())
            .bind(a.principal.to_string())
            .bind(scope.key_id.to_string())
            .bind(a.created_at)
            .bind(leaf)
            .fetch_optional(&mut *tx)
            .await?;
        if matched.is_none() {
            tx.rollback().await?;
            return Err(mismatch());
        }
        tx.commit().await?;
        Ok(())
    }
}
