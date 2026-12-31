use super::*;
use crate::request_history::HistoryIdentity;
use std::collections::HashMap;

// Session-local counters, not query text or EXPLAIN output. The probe itself
// must not evict the point query even when the cache has just one slot.
async fn plans(tx: &mut Transaction<'_, Any>) -> HashMap<String, i64> {
    sqlx::query_as::<_, (String, i64)>("SELECT name, generic_plans FROM pg_prepared_statements")
        .persistent(false)
        .fetch_all(&mut **tx)
        .await
        .unwrap()
        .into_iter()
        .collect()
}

pub(super) async fn assert_same_day_reads(
    db: &Database,
    key: &AuthenticatedKey,
    other: &AuthenticatedKey,
) {
    let mut tx = db.pool.begin().await.unwrap();
    let mode: String = sqlx::query_scalar("SHOW plan_cache_mode")
        .fetch_one(&mut *tx)
        .await
        .unwrap();
    assert_eq!(mode, "force_generic_plan");
    let cached = db
        .pool
        .connect_options()
        .database_url
        .query_pairs()
        .filter(|(name, _)| name == "statement-cache-capacity")
        .last()
        .is_none_or(|(_, capacity)| capacity.parse::<usize>().unwrap() != 0);

    // Seed only the existing leaf, so setup cannot lock other request days.
    // Both ends are fixed even when the two admissions straddle UTC midnight.
    let point = |key: &AuthenticatedKey, created_at| HistoryIdentity {
        source: "native".into(),
        request_id: Uuid::now_v7(),
        tenant_id: key.tenant_id,
        key_id: key.key_id,
        created_at,
    };
    let first = point(key, 86_400_000);
    let last = point(other, 172_799_999);
    for id in [&first, &last] {
        sqlx::query(
            "INSERT INTO request_records_old_a
             (id,tenant_id,key_id,created_at,protocol,model,input_tokens,output_tokens,cost_micros,request_object,reservation_id)
             VALUES ($1,$2,$3,$4,'openai','point',0,0,0,$5,$6)",
        )
        .bind(id.request_id.to_string())
        .bind(id.tenant_id.to_string())
        .bind(id.key_id.to_string())
        .bind(id.created_at)
        .bind(format!("gap://{}", id.request_id))
        .bind(Uuid::now_v7().to_string())
        .execute(&mut *tx)
        .await
        .unwrap();
    }
    let wrong_request = HistoryIdentity {
        request_id: last.request_id,
        ..first.clone()
    };
    let wrong_key = HistoryIdentity {
        key_id: last.key_id,
        ..first.clone()
    };
    let wrong_tenant = HistoryIdentity {
        tenant_id: last.tenant_id,
        ..first.clone()
    };
    let wrong_time = HistoryIdentity {
        created_at: last.created_at,
        ..first.clone()
    };
    let cases = [
        (&first, true),
        (&last, true),
        (&wrong_request, false),
        (&wrong_key, false),
        (&wrong_tenant, false),
        (&wrong_time, false),
    ];
    for path in ["view", "archive", "capture"] {
        let before = if cached {
            Some(plans(&mut tx).await)
        } else {
            None
        };
        for (id, found) in cases {
            let view = if path == "capture" {
                match Database::history_native_views_in_transaction(&mut tx, id, &[]).await {
                    Ok((view, refs, failed_unknown)) => {
                        assert!(found);
                        assert!(!failed_unknown);
                        assert_eq!(refs.request_object, format!("gap://{}", id.request_id));
                        assert!(
                            refs.view.credential_identity.is_none() && refs.view.egress.is_none()
                        );
                        view
                    }
                    Err(AppError::NotFound) => None,
                    Err(error) => panic!("native capture point read failed: {error:?}"),
                }
            } else if path == "archive" {
                match Database::history_native_archive_in_transaction(&mut tx, id).await {
                    Ok((refs, failed_unknown)) => {
                        assert!(!failed_unknown);
                        assert_eq!(refs.request_object, format!("gap://{}", id.request_id));
                        Some(refs.view)
                    }
                    Err(AppError::NotFound) => None,
                    Err(error) => panic!("native archive point read failed: {error:?}"),
                }
            } else {
                // The separate view remains the reference for the merged read.
                Database::history_view_with_attempts(&mut tx, id, Some(&[]))
                    .await
                    .unwrap()
            };
            assert_eq!(view.is_some(), found, "path={path}, identity={id:?}");
            if let Some(view) = view {
                assert_eq!(
                    (view.request_id, view.created_at),
                    (id.request_id, id.created_at)
                );
                if path != "archive" {
                    assert_eq!(view.credential_identity.unwrap().key_id, id.key_id);
                }
            }
        }
        if let Some(before) = before {
            let deltas: Vec<_> = plans(&mut tx)
                .await
                .into_iter()
                .map(|(name, count)| count - before.get(&name).copied().unwrap_or(0))
                .filter(|delta| *delta != 0)
                .collect();
            assert_eq!(deltas, [cases.len() as i64], "path={path}");
        }
    }
    let unrelated: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM pg_locks l JOIN pg_inherits i ON i.inhrelid=l.relation
         WHERE l.pid=pg_backend_pid() AND l.granted AND i.inhparent='request_records'::regclass
           AND i.inhrelid <> 'request_records_old_a'::regclass",
    )
    .fetch_one(&mut *tx)
    .await
    .unwrap();
    assert_eq!(
        unrelated, 0,
        "native point reads locked another request leaf"
    );
    tx.rollback().await.unwrap();
}
