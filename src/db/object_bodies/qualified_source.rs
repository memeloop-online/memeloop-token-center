//! A gateway source has a bound spool, not a bound staging attempt. Never
//! synthesize an attempt or interpret a qualified locator as a bare request.
use super::*;
use crate::gateway_body::request_spool::request_body_staging_key;

#[derive(PartialEq)]
struct Receipt {
    key: String,
    reservation: String,
    created_at: i64,
    stage_updated: i64,
    spool_updated: i64,
}

pub(super) struct Proof {
    tenant: Uuid,
    digest: String,
    length: i64,
    receipt: Receipt,
}

// Replay the same proof under row locks after remote verification. Use the
// request -> stage -> spool order of the gateway and yield on contention.
async fn receipt<'e>(
    executor: impl sqlx::Executor<'e, Database = Any>,
    request: Uuid,
    tenant: Uuid,
    hold: &HistoricalStagingHold,
    digest: &str,
    length: i64,
    lock: bool,
) -> Result<Option<Receipt>, AppError> {
    let Some(key) = request_body_staging_key(&hold.old_locator) else {
        return Ok(None);
    };
    if hold.bare
        || hold.purpose != "request"
        || key.owner.id() != request
        || hold.attempt_id != request.to_string()
        || hold.backend_identity.is_none()
        || hold.backend_identity != key.backend_identity_text()
    {
        return Ok(None);
    }
    let suffix = if lock {
        " FOR UPDATE OF r,a,s SKIP LOCKED"
    } else {
        ""
    };
    let sql = format!(
        "SELECT r.key_id, r.reservation_id, r.created_at, a.updated_at AS stage_updated,
                s.updated_at AS spool_updated
         FROM request_record_locators l
         JOIN request_records r ON r.id=l.id AND r.tenant_id=l.tenant_id
              AND r.key_id=l.key_id AND r.created_at=l.created_at
         JOIN archive_staging_attempts a ON a.attempt_id=r.id AND a.owner_id=r.id
         JOIN request_archive_spools s ON s.request_id=r.id AND s.tenant_id=r.tenant_id
              AND s.reservation_id=r.reservation_id
         WHERE l.id=$1 AND l.tenant_id=$2 AND r.request_object=$3
           AND a.owner_kind='proxy_request' AND a.purpose='request'
           AND a.writer_owner='gateway-source' AND a.writer_token=$1
           AND a.backend_identity=$4 AND a.intent_digest=$5
           AND a.state='cleanup_pending' AND a.bound_locator IS NULL
           AND a.historical_retirement IS NULL AND a.empty_observed_at IS NULL
           AND a.lease_owner IS NULL AND a.lease_token IS NULL AND a.lease_expires_at IS NULL
           AND s.state='bound' AND s.bound_locator=$3 AND s.body_blake3=$5
           AND s.body_byte_count=$6 AND s.cipher_bytes=0 AND s.chunk_count=0
           AND s.lease_owner IS NULL AND s.lease_token IS NULL AND s.lease_expires_at IS NULL{suffix}"
    );
    sqlx::query(sqlx::AssertSqlSafe(sql))
        .persistent(false)
        .bind(&hold.attempt_id)
        .bind(tenant.to_string())
        .bind(&hold.old_locator)
        .bind(&hold.backend_identity)
        .bind(digest)
        .bind(length)
        .fetch_optional(executor)
        .await?
        .map(|row| {
            Ok(Receipt {
                key: row.try_get("key_id")?,
                reservation: row.try_get("reservation_id")?,
                created_at: row.try_get("created_at")?,
                stage_updated: row.try_get("stage_updated")?,
                spool_updated: row.try_get("spool_updated")?,
            })
        })
        .transpose()
}

pub(super) async fn inspect(
    db: &Database,
    request: Uuid,
    tenant: Uuid,
    old: &str,
    object: &crate::archive::CasArchiveObject,
) -> Result<Option<VerifiedLegacyStaging>, AppError> {
    let Some(key) = request_body_staging_key(old) else {
        return Ok(None);
    };
    let Some(backend) = key.backend_identity_text() else {
        return Ok(None);
    };
    let hold = HistoricalStagingHold {
        old_locator: old.to_owned(),
        attempt_id: request.to_string(),
        backend_identity: Some(backend),
        purpose: "request".into(),
        bare: false,
        request_copy_v1: None,
        session_v1: None,
    };
    let length = i64::try_from(object.size_bytes)
        .map_err(|_| AppError::storage("request_source_recovery_length"))?;
    let digest = &object.blake3_digest;
    let Some(receipt) = receipt(&db.pool, request, tenant, &hold, digest, length, false).await?
    else {
        return Ok(None);
    };
    db.body_archive()?.validate_staging_read_key(key)?;
    Ok(Some(VerifiedLegacyStaging {
        hold,
        origin: StagingOrigin::QualifiedSource(Proof {
            tenant,
            digest: digest.clone(),
            length,
            receipt,
        }),
    }))
}

impl Proof {
    pub(super) async fn hold(
        &self,
        tx: &mut Transaction<'_, Any>,
        request: Uuid,
        hold: &HistoricalStagingHold,
        marker: &str,
    ) -> Result<bool, AppError> {
        let lock = tx.as_mut().backend_name() == "PostgreSQL";
        let current = receipt(
            &mut **tx,
            request,
            self.tenant,
            hold,
            &self.digest,
            self.length,
            lock,
        )
        .await?;
        if current.as_ref() != Some(&self.receipt) {
            return Ok(false);
        }
        // The normal non-bare release compares this exact bound locator.
        // This, the marker and the request pointer commit or roll back together.
        let now = unix_millis().max(self.receipt.stage_updated);
        Ok(sqlx::query(
            "UPDATE archive_staging_attempts SET state='bound', bound_locator=$1,
             bound_at=COALESCE(bound_at,$2), updated_at=$2, historical_retirement=$3,
             next_cleanup_at=NULL, last_error_code=NULL, cleanup_failures=0
             WHERE attempt_id=$4 AND owner_id=$4 AND owner_kind='proxy_request'
               AND purpose='request' AND backend_identity=$5 AND updated_at=$6
               AND state='cleanup_pending' AND bound_locator IS NULL
               AND historical_retirement IS NULL AND empty_observed_at IS NULL
               AND lease_owner IS NULL AND lease_token IS NULL AND lease_expires_at IS NULL",
        )
        .bind(&hold.old_locator)
        .bind(now)
        .bind(marker)
        .bind(&hold.attempt_id)
        .bind(&hold.backend_identity)
        .bind(self.receipt.stage_updated)
        .execute(&mut **tx)
        .await?
        .rows_affected()
            == 1)
    }
}
