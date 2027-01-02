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
    db::{Database, ExactRequestArchiveCopy, ExactSecondaryBodyClaim},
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
    RecoverSessionBody,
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

struct Reviewed<T = ExactRequestArchiveCopy> {
    exact: T,
    digest: String,
    attempt: Option<Uuid>,
}

pub(super) fn decode<T: serde::de::DeserializeOwned>(
    bytes: &[u8],
    digest: &str,
) -> Result<T, &'static str> {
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
    if !copy.has_valid_archive_identity()
        || copy
            .semantic_snapshot_sha256
            .as_deref()
            .is_some_and(|s| !lower_hex(s))
    {
        return false;
    }
    match stage {
        Stage::RecoverSessionBody => false,
        Stage::ProjectSession => {
            attempt.is_none()
                && copy.lease_owner.is_none()
                && copy.semantic_snapshot_sha256.is_some()
                && copy.response_gap.is_some()
        }
        Stage::DeliverHistory => attempt.is_none() && copy.has_expected_history_target(),
        Stage::RetireStagingAttempt => {
            attempt == Some(copy.request_id)
                && copy.lease_owner.is_none()
                && copy.has_expected_history_target()
        }
    }
}

fn review(bytes: &[u8], digest: &str, stage: Stage) -> Result<Vec<Reviewed>, &'static str> {
    review_items(bytes, digest, stage, |copy, attempt| {
        validate_identity(copy, stage, attempt).then_some(copy.request_id)
    })
}

fn review_bodies(
    bytes: &[u8],
    digest: &str,
) -> Result<Vec<Reviewed<ExactSecondaryBodyClaim>>, &'static str> {
    review_items(
        bytes,
        digest,
        Stage::RecoverSessionBody,
        |body: &ExactSecondaryBodyClaim, attempt| {
            (attempt.is_none()
                && lower_hex(&body.semantic_snapshot_sha256)
                && body.expected_terminal_lease_owner.is_some()
                    == body.expected_terminal_lease_expires_at.is_some()
                && lower_hex(&body.request.blake3_digest)
                && body.has_valid_batch_sources())
            .then_some(body.request_id)
        },
    )
}

fn review_items<T: serde::de::DeserializeOwned>(
    bytes: &[u8],
    digest: &str,
    stage: Stage,
    identity: impl Fn(&T, Option<Uuid>) -> Option<Uuid>,
) -> Result<Vec<Reviewed<T>>, &'static str> {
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
        let id = identity(&exact, item.retire_staging_attempt)
            .ok_or("request_copy_batch_identity_invalid")?;
        if !seen.insert(id) {
            return Err("request_copy_batch_duplicate_request");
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
    expected_revision: Option<i64>,
) -> Result<(Value, bool), &'static str> {
    match stage {
        Stage::RecoverSessionBody => Err("request_copy_batch_identity_invalid"),
        Stage::ProjectSession => {
            let projected = db
                .project_exact_request_copy(exact)
                .await
                .map_err(|_| "exact_request_archive_session_failed")?;
            Ok((json!({"request_session_readable": projected}), projected))
        }
        Stage::DeliverHistory => {
            let acknowledged = worker::deliver_exact_request_archive_copy_at_revision(
                db,
                exact,
                expected_revision,
            )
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
    let connect = async {
        worker::connect_reviewed_session_archive(config)
            .await
            .map_err(|_| "session_body_recovery_initialization_failed")
    };
    if stage == Stage::RecoverSessionBody {
        let items = review_bodies(&bytes, digest)?;
        let (db, archive) = connect.await?;
        return run_reviewed(
            &items,
            digest,
            stage,
            async |item| {
                let (claimed, projected) =
                    worker::recover_exact_secondary_session_body(&db, &archive, &item.exact)
                        .await
                        .map_err(|_| "session_body_recovery_failed")?;
                Ok((
                    json!({"claimed":claimed,"projected":projected}),
                    claimed && projected,
                ))
            },
            || std::io::stdout().lock(),
        )
        .await;
    }
    let items = review(&bytes, digest, stage)?;
    let (db, archive) = connect.await?;
    run_reviewed(
        &items,
        digest,
        stage,
        async |item| execute(&db, &archive, &item.exact, stage, item.attempt, None).await,
        || std::io::stdout().lock(),
    )
    .await
}

async fn run_reviewed<T, W: Write>(
    items: &[Reviewed<T>],
    digest: &str,
    stage: Stage,
    mut run: impl AsyncFnMut(&Reviewed<T>) -> Result<(Value, bool), &'static str>,
    mut writer: impl FnMut() -> W,
) -> Result<(), &'static str> {
    for (index, item) in items.iter().enumerate() {
        let result = run(item).await;
        let (output, proceed) = match result {
            Ok(outcome) => outcome,
            Err(code) => (json!({"error_code": code}), false),
        };
        let receipt = json!({
            "batch_sha256": digest, "stage": stage, "ordinal": index + 1,
            "manifest_sha256": item.digest, "result": output
        });
        let mut out = writer();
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
        reviewed_entry(manifest)
    }

    fn reviewed_entry(manifest: String) -> Value {
        json!({"manifest":manifest, "manifest_sha256":format!("{:x}", Sha256::digest(manifest.as_bytes()))})
    }

    fn check(items: Vec<Value>, stage: Stage) -> Result<Vec<Reviewed>, &'static str> {
        let bytes = serde_json::to_vec(&json!({"stage":stage,"items":items})).unwrap();
        review(&bytes, &format!("{:x}", Sha256::digest(&bytes)), stage)
    }

    #[test]
    fn body_recovery_reviews_all_sources_before_claiming_any() {
        let body = |id| {
            let mut manifest: Value =
                serde_json::from_str(entry(id)["manifest"].as_str().unwrap()).unwrap();
            let object = manifest.as_object_mut().unwrap();
            object.remove("response_gap");
            let source = object.remove("old_locator").unwrap();
            manifest["response"] = manifest["request"].clone();
            manifest["request"]["object_locator"] = source;
            manifest
        };
        let first = reviewed_entry(body(Uuid::from_u128(1)).to_string());
        let check_pair = |last: Value| {
            let bytes =
                serde_json::to_vec(&json!({"stage":"recover-session-body","items":[first,last]}))
                    .unwrap();
            review_bodies(&bytes, &format!("{:x}", Sha256::digest(&bytes)))
        };
        let mut second = body(Uuid::from_u128(2));
        let mut last = reviewed_entry(second.to_string());
        assert_eq!(check_pair(last.clone()).unwrap().len(), 2);
        assert!(check_pair(first.clone()).is_err());
        last["retire_staging_attempt"] = second["request_id"].clone();
        assert!(check_pair(last).is_err());
        second["tenant_id"] = json!(Uuid::from_u128(103));
        assert!(check_pair(reviewed_entry(second.to_string())).is_err());
    }

    #[tokio::test]
    async fn stopped_batch_records_the_failure_and_only_runs_a_new_reviewed_suffix() {
        let stage = Stage::ProjectSession;
        let [a, b, c] = [1, 2, 3].map(Uuid::from_u128);
        let entries = [a, b, c].map(entry);
        let plan = |items: &[Value]| {
            let bytes = serde_json::to_vec(&json!({"stage":stage,"items":items})).unwrap();
            let digest = format!("{:x}", Sha256::digest(&bytes));
            (review(&bytes, &digest, stage).unwrap(), digest)
        };
        let (items, digest) = plan(&entries);
        // Quarantine B. Only unattempted C is on the newly reviewed manifest.
        let (suffix, next) = plan(&entries[2..]);
        assert_ne!(next, digest);
        let log = tempfile::NamedTempFile::new().unwrap();
        let read_only = File::open(log.path()).unwrap();
        let ok = json!({"request_session_readable":true});
        let error = "exact_request_archive_session_failed";
        let stopped = Err("request_copy_batch_stopped");
        let failed = Err("request_copy_receipt_failed");
        for (rows, pin, sink, expected, ids) in [
            (&items, &digest, log.as_file(), stopped, vec![a, b]),
            (&suffix, &next, log.as_file(), Ok(()), vec![c]),
            (&items, &digest, &read_only, failed, vec![a]),
        ] {
            let mut calls = Vec::new();
            let result = run_reviewed(
                rows,
                pin,
                stage,
                async |item| {
                    calls.push(item.exact.request_id);
                    if item.exact.request_id == b {
                        return Err(error);
                    }
                    Ok((ok.clone(), true))
                },
                || sink,
            )
            .await;
            assert_eq!(result, expected);
            assert_eq!(calls, ids);
        }
        let receipt = |batch: &str, ordinal: usize, index: usize, result: Value| {
            json!({"batch_sha256":batch,"stage":"project-session","ordinal":ordinal,
                "manifest_sha256":entries[index]["manifest_sha256"],"result":result})
        };
        assert_eq!(
            std::fs::read_to_string(log.path()).unwrap(),
            format!(
                "{}\n{}\n{}\n",
                receipt(&digest, 1, 0, ok.clone()),
                receipt(&digest, 2, 1, json!({"error_code":error})),
                receipt(&next, 1, 2, ok)
            )
        );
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
        assert!(Cli::try_parse_from(single.clone().chain(["--expected-revision", "42"])).is_err());
        let delivery = single.chain(["--deliver-history"]);
        assert!(Cli::try_parse_from(delivery.clone()).is_ok());
        assert!(Cli::try_parse_from(delivery.clone().chain(["--expected-revision", "0"])).is_err());
        assert!(matches!(
            Cli::try_parse_from(delivery.chain(["--expected-revision", "42"]))
                .unwrap()
                .command,
            crate::Command::RecoverRequestArchiveCopy {
                expected_revision: Some(42),
                ..
            }
        ));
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
    fn a_valid_digest_cannot_substitute_staging_gap_or_cas_identity() {
        let first = entry(Uuid::from_u128(1));
        let last = entry(Uuid::from_u128(2));
        for (path, value) in [
            (
                "/old_locator",
                json!("staging/proxy/other/request/other/body.json"),
            ),
            ("/response_gap", json!("gap://other/response")),
            ("/request/blake3_digest", json!("b".repeat(64))),
            ("/tenant_id", json!(Uuid::from_u128(103))),
        ] {
            let mut exact: Value =
                serde_json::from_str(last["manifest"].as_str().unwrap()).unwrap();
            *exact.pointer_mut(path).unwrap() = value;
            assert_eq!(
                check(
                    vec![first.clone(), reviewed_entry(exact.to_string())],
                    Stage::ProjectSession
                )
                .err(),
                Some("request_copy_batch_identity_invalid"),
                "{path}"
            );
        }
    }

    #[test]
    fn history_and_retirement_require_a_target_but_projection_and_single_decode_do_not() {
        let id = Uuid::from_u128(2);
        let row = entry(id);
        let mut exact: Value = serde_json::from_str(row["manifest"].as_str().unwrap()).unwrap();
        exact
            .as_object_mut()
            .unwrap()
            .remove("expected_history_target");
        for target in [None, Some(Value::Null)] {
            if let Some(value) = target {
                exact["expected_history_target"] = value;
            }
            let mut last = reviewed_entry(exact.to_string());
            assert!(check(vec![last.clone()], Stage::ProjectSession).is_ok());
            assert_eq!(
                check(
                    vec![entry(Uuid::from_u128(1)), last.clone()],
                    Stage::DeliverHistory
                )
                .err(),
                Some("request_copy_batch_identity_invalid")
            );
            last["retire_staging_attempt"] = json!(id);
            assert_eq!(
                check(vec![last], Stage::RetireStagingAttempt).err(),
                Some("request_copy_batch_identity_invalid")
            );
        }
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
