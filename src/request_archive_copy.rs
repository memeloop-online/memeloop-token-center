use std::{
    collections::HashSet,
    fs::File,
    io::{Read, Write},
    path::Path,
};

use memeloop_token_center::{
    archive::ArchiveStore,
    archive_reaper::{ArchiveReaper, ReviewedStagingCleanup},
    archive_staging::ArchiveStagingLeaseOwner,
    config::Config,
    db::{Database, ExactRequestArchiveCopy},
    worker,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use uuid::Uuid;

const MAX_ITEMS: usize = 64;
const MAX_BYTES: usize = 1024 * 1024;

#[derive(Debug, Copy, Clone, PartialEq, Eq, clap::ValueEnum, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub(super) enum Stage {
    ProjectSession,
    DeliverHistory,
    RetireStagingAttempt,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Batch {
    stage: Stage,
    items: Vec<Entry>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Entry {
    // Original UTF-8 bytes (including any trailing newline), not reserialized JSON.
    manifest: String,
    manifest_sha256: String,
    retire_staging_attempt: Option<Uuid>,
}

struct Reviewed {
    exact: ExactRequestArchiveCopy,
    digest: String,
    attempt: Option<Uuid>,
}

pub(super) fn decode(bytes: &[u8], digest: &str) -> Result<ExactRequestArchiveCopy, &'static str> {
    if format!("{:x}", Sha256::digest(bytes)) != digest {
        return Err("session_body_manifest_digest_mismatch");
    }
    serde_json::from_slice(bytes).map_err(|_| "session_body_manifest_invalid")
}

fn lower_hex(s: &str) -> bool {
    s.len() == 64
        && s.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

// Only check static identity here. The original operations still establish
// live ownership, readable bytes, history authority and cleanup eligibility.
fn validate_identity(copy: &ExactRequestArchiveCopy, stage: Stage, attempt: Option<Uuid>) -> bool {
    let id = copy.request_id;
    let hash = &copy.request.blake3_digest;
    let mut key = copy.request.object_locator.as_str();
    if let Some(rest) = key.strip_prefix("stores/training/") {
        let Some((backend, path)) = rest.split_once('/') else {
            return false;
        };
        if !lower_hex(backend) {
            return false;
        }
        key = path;
    }
    if !lower_hex(hash)
        || key.strip_suffix(".mtcz1").unwrap_or(key)
            != format!(
                "tenants/{}/cas/v1/blake3/{}/{hash}",
                copy.tenant_id,
                &hash[..2]
            )
        || copy.old_locator != format!("staging/proxy/{id}/request/{id}/body.json")
        || copy
            .response_gap
            .as_ref()
            .is_some_and(|gap| gap != &format!("gap://{id}/response"))
        || copy
            .semantic_snapshot_sha256
            .as_deref()
            .is_some_and(|s| !lower_hex(s))
    {
        return false;
    }
    match stage {
        Stage::ProjectSession => {
            attempt.is_none()
                && copy.lease_owner.is_none()
                && copy.semantic_snapshot_sha256.is_some()
                && copy.response_gap.is_some()
        }
        Stage::DeliverHistory => attempt.is_none(),
        // The target is deliberately private to the library. Check presence
        // without reconstructing it or substituting a target from the environment.
        Stage::RetireStagingAttempt => {
            attempt == Some(id)
                && copy.lease_owner.is_none()
                && serde_json::to_value(copy)
                    .is_ok_and(|v| v["expected_history_target"].is_object())
        }
    }
}

fn review(bytes: &[u8], digest: &str, stage: Stage) -> Result<Vec<Reviewed>, &'static str> {
    if bytes.len() > MAX_BYTES || format!("{:x}", Sha256::digest(bytes)) != digest {
        return Err("request_copy_batch_size_or_digest_invalid");
    }
    let batch: Batch = serde_json::from_slice(bytes).map_err(|_| "request_copy_batch_invalid")?;
    if batch.stage != stage || !(1..=MAX_ITEMS).contains(&batch.items.len()) {
        return Err("request_copy_batch_stage_or_count_invalid");
    }
    let mut seen = HashSet::new();
    let mut reviewed = Vec::with_capacity(batch.items.len());
    for item in batch.items {
        let exact = decode(item.manifest.as_bytes(), &item.manifest_sha256)?;
        if !seen.insert(exact.request_id) {
            return Err("request_copy_batch_duplicate_request");
        }
        if !validate_identity(&exact, stage, item.retire_staging_attempt) {
            return Err("request_copy_batch_identity_invalid");
        }
        reviewed.push(Reviewed {
            exact,
            digest: item.manifest_sha256,
            attempt: item.retire_staging_attempt,
        });
    }
    Ok(reviewed)
}

// Keep single-item output and error codes unchanged. The second value tells
// the batch whether it may proceed to the next independently reviewed item.
pub(super) async fn execute(
    db: &Database,
    archive: &ArchiveStore,
    exact: &ExactRequestArchiveCopy,
    stage: Stage,
    attempt: Option<Uuid>,
) -> Result<(Value, bool), &'static str> {
    match stage {
        Stage::ProjectSession => {
            let projected = db
                .project_exact_request_copy(exact)
                .await
                .map_err(|_| "exact_request_archive_session_failed")?;
            Ok((json!({"request_session_readable": projected}), projected))
        }
        Stage::DeliverHistory => {
            let acknowledged = worker::deliver_exact_request_archive_copy(db, exact)
                .await
                .map_err(|_| "exact_request_archive_history_delivery_failed")?;
            Ok((json!({"history_acknowledged": acknowledged}), acknowledged))
        }
        Stage::RetireStagingAttempt => {
            let attempt = attempt.ok_or("request_copy_attempt_missing")?;
            let owner = ArchiveStagingLeaseOwner::new("reviewed-request-copy")
                .map_err(|_| "invalid_cleanup_owner")?;
            let cleanup = ArchiveReaper::new(db.clone(), archive.clone(), owner)
                .reap_reviewed_request_copy(exact, attempt)
                .await
                .map_err(|_| "exact_request_archive_retirement_failed")?;
            let progress = matches!(
                cleanup,
                ReviewedStagingCleanup::FirstEmpty | ReviewedStagingCleanup::Cleaned
            );
            Ok((json!({"cleanup": cleanup}), progress))
        }
    }
}

pub(super) async fn batch(
    config: &Config,
    path: &Path,
    digest: &str,
    stage: Stage,
) -> Result<(), &'static str> {
    let mut bytes = Vec::new();
    File::open(path)
        .and_then(|f| f.take(MAX_BYTES as u64 + 1).read_to_end(&mut bytes))
        .map_err(|_| "request_copy_batch_unreadable")?;
    let items = review(&bytes, digest, stage)?;
    let (db, archive) = worker::connect_reviewed_session_archive(config)
        .await
        .map_err(|_| "session_body_recovery_initialization_failed")?;
    for (index, item) in items.iter().enumerate() {
        let result = execute(&db, &archive, &item.exact, stage, item.attempt).await;
        let (output, proceed) = match result {
            Ok(outcome) => outcome,
            Err(code) => (json!({"error_code": code}), false),
        };
        let receipt = json!({
            "batch_sha256": digest, "stage": stage, "ordinal": index + 1,
            "manifest_sha256": item.digest, "result": output
        });
        let mut out = std::io::stdout().lock();
        writeln!(out, "{receipt}")
            .and_then(|_| out.flush())
            .map_err(|_| "request_copy_receipt_failed")?;
        if !proceed {
            return Err("request_copy_batch_stopped");
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Cli;
    use clap::Parser;

    fn entry(id: Uuid) -> Value {
        let tenant = Uuid::from_u128(101);
        let hash = "a".repeat(64);
        let mut manifest = json!({
            "tenant_id": tenant, "key_id": Uuid::from_u128(102), "request_id": id,
            "created_at": 123, "semantic_snapshot_sha256": hash,
            "old_locator": format!("staging/proxy/{id}/request/{id}/body.json"),
            "response_gap": format!("gap://{id}/response"),
            "expected_history_target": {
                "database": "db", "table": "request_history_v1",
                "authority": format!("table:{tenant}"), "schema_hash":hash
            },
            "request": {
                "object_locator":format!("tenants/{tenant}/cas/v1/blake3/aa/{hash}"),
                "blake3_digest": hash, "size_bytes": 10
            }
        })
        .to_string();
        manifest.push('\n');
        json!({"manifest":manifest, "manifest_sha256":format!("{:x}", Sha256::digest(manifest.as_bytes()))})
    }

    fn check(items: Vec<Value>, stage: Stage) -> Result<Vec<Reviewed>, &'static str> {
        let bytes = serde_json::to_vec(&json!({"stage":stage,"items":items})).unwrap();
        review(&bytes, &format!("{:x}", Sha256::digest(&bytes)), stage)
    }

    #[test]
    fn batch_requires_explicit_stage_and_preserves_single_item_flags() {
        let args = ["--manifest", "input.json", "--manifest-sha256", "digest"];
        let batch = ["mtc", "recover-request-archive-copy-batch"]
            .into_iter()
            .chain(args);
        assert!(Cli::try_parse_from(batch.clone()).is_err());
        assert!(Cli::try_parse_from(batch.clone().chain(["--stage", "project-session"])).is_ok());
        assert!(Cli::try_parse_from(batch.clone().chain(["--stage", "bind"])).is_err());
        assert!(
            Cli::try_parse_from(batch.chain(["--stage", "deliver-history", "--project-session"]))
                .is_err()
        );
        let single = ["mtc", "recover-request-archive-copy"]
            .into_iter()
            .chain(args);
        assert!(Cli::try_parse_from(single.clone()).is_ok());
        assert!(Cli::try_parse_from(single.chain(["--deliver-history"])).is_ok());
    }

    #[test]
    fn review_checks_both_digests_all_rows_and_order_before_connecting() {
        let first = entry(Uuid::from_u128(2));
        let mut last = entry(Uuid::from_u128(1));
        let stage = Stage::ProjectSession;
        let rows = check(vec![first.clone(), last.clone()], stage).unwrap();
        assert_eq!(rows[0].exact.request_id, Uuid::from_u128(2));
        assert_eq!(rows[1].exact.request_id, Uuid::from_u128(1));
        let bytes = serde_json::to_vec(&json!({"stage":stage,"items":[first]})).unwrap();
        let digest = format!("{:x}", Sha256::digest(&bytes));
        assert!(review(&bytes, "wrong", stage).is_err());
        assert!(review(&bytes, &digest, Stage::DeliverHistory).is_err());
        assert!(check(vec![first.clone(), first.clone()], stage).is_err());
        last["manifest"] = json!(last["manifest"].as_str().unwrap().trim_end());
        assert_eq!(
            check(vec![first.clone(), last], stage).err(),
            Some("session_body_manifest_digest_mismatch")
        );
        assert!(check(vec![], stage).is_err());
        assert_eq!(
            check(vec![first; MAX_ITEMS + 1], stage).err(),
            Some("request_copy_batch_stage_or_count_invalid")
        );
    }

    #[test]
    fn a_valid_digest_cannot_substitute_another_requests_staging_identity() {
        let first = entry(Uuid::from_u128(1));
        let mut last = entry(Uuid::from_u128(2));
        let mut exact: Value = serde_json::from_str(last["manifest"].as_str().unwrap()).unwrap();
        exact["old_locator"] = json!("staging/proxy/other/request/other/body.json");
        let bytes = exact.to_string();
        last["manifest_sha256"] = json!(format!("{:x}", Sha256::digest(bytes.as_bytes())));
        last["manifest"] = json!(bytes);
        assert_eq!(
            check(vec![first, last], Stage::ProjectSession).err(),
            Some("request_copy_batch_identity_invalid")
        );
    }

    #[test]
    fn stage_and_retirement_authority_cannot_be_inferred_or_mixed() {
        let id = Uuid::from_u128(1);
        let mut row = entry(id);
        let retire = Stage::RetireStagingAttempt;
        assert!(check(vec![row.clone()], Stage::DeliverHistory).is_ok());
        assert!(check(vec![row.clone()], retire).is_err());
        row["retire_staging_attempt"] = json!(Uuid::from_u128(2));
        assert!(check(vec![row.clone()], retire).is_err());
        row["retire_staging_attempt"] = json!(id);
        assert!(check(vec![row.clone()], retire).is_ok());
        assert!(check(vec![row.clone()], Stage::DeliverHistory).is_err());
        row["stage"] = json!("project-session");
        assert!(check(vec![row], retire).is_err());
    }
}
