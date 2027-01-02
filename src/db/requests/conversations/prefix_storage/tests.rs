use super::*;
use serde_json::json;
use std::io::Write as _;

const PREFIX: usize = 4096;
// One full candidate page, alternating continuations and sibling branches.
const OBSERVATIONS: usize = 50;
const PEPPER: &[u8] = b"conversation prefix storage contract pepper";

#[test]
fn shared_tail_requires_a_complete_verified_batch() {
    let mut paths = PrefixPaths::default();
    let tail = crate::conversation::digest_parts(None, "base");
    let mut roots = BTreeMap::new();
    for atom in ["left", "right"] {
        let head = crate::conversation::digest_parts(Some(&tail), atom);
        roots.insert(head.clone(), 2);
        paths.nodes.insert(
            head,
            StoredNode {
                parent: Some(tail.clone()),
                atom: atom.into(),
                depth: 2,
            },
        );
    }
    assert!(paths.verify_batch(&roots).is_err());
    paths.nodes.insert(
        tail.clone(),
        StoredNode {
            parent: None,
            atom: "base".into(),
            depth: 2,
        },
    );
    assert!(paths.verify_batch(&roots).is_err());
    paths.nodes.get_mut(&tail).unwrap().depth = 1;
    paths.verify_batch(&roots).unwrap();
    for head in roots.keys() {
        assert_eq!(paths.hashes(Some(head), Some(2)).unwrap()[0], "base");
        assert!(paths.hashes(Some(head), Some(1)).is_err());
        assert!(paths.ancestors(Some(head)).unwrap().contains(&tail));
    }
    paths.extend_rows(Vec::new()).unwrap();
    paths.nodes.get_mut(&tail).unwrap().atom = "corrupt".into();
    assert!(paths.verify_batch(&roots).is_err());
    assert!(paths.hashes(Some(&tail), None).is_err());
}

#[test]
fn reference_encoding_is_explicit_and_malformed_paths_are_rejected() {
    let empty = serde_json::to_string(&Fingerprint::from_hashes(&[])).unwrap();
    assert_eq!(empty, r#"{"context_prefix_v1":null,"atom_count":0}"#);
    assert!(decode(&empty).is_ok());
    for encoded in [
        r#"{"context_prefix_v1":null,"atom_count":1}"#,
        r#"{"context_prefix_v1":"missing","atom_count":0}"#,
        r#"{"context_prefix_v1":"missing","atom_count":1025}"#,
        r#"{"context_prefix_v2":null,"atom_count":0}"#,
        r#"{"atom_count":0}"#,
        "[]",
    ] {
        assert!(decode(encoded).is_err());
    }
    assert!(
        PrefixPaths::default()
            .hashes(Some("missing"), Some(1))
            .is_err()
    );
}

pub(crate) async fn key(database: &Database, tenant: &str) -> AuthenticatedKey {
    let issued = database
        .create_key(
            CreateKeyInput {
                tenant_external_id: tenant.into(),
                principal_external_id: "prefix-member".into(),
                alias: "prefix contract".into(),
                currency: "USD".into(),
                policy: KeyPolicy::default(),
                initial_balance: Decimal::TEN,
                idempotency_key: None,
            },
            PEPPER,
        )
        .await
        .unwrap();
    database
        .authenticate_key(&issued.key, PEPPER)
        .await
        .unwrap()
}

pub(in super::super) fn assert_committed(
    cache: &CommittedPrefixes,
    tenant: Uuid,
    nodes: &[PrefixNode],
) {
    let mut entry = cache.0.lock().unwrap();
    let tenant = tenant.to_string();
    assert!(!nodes.is_empty());
    for node in nodes {
        assert!(
            entry
                .atoms
                .get(&probe_key(&tenant, &node.atom_hash).unwrap())
                .is_some()
        );
        assert_eq!(
            entry
                .nodes
                .get(&probe_key(&tenant, &node.node_hash).unwrap())
                .unwrap()
                .expand()
                .atom,
            node.atom_hash
        );
    }
}

#[test]
fn full_cache_retains_hot_prefix_for_its_tenant_only() {
    let cache = CommittedPrefixes(std::sync::Mutex::new(Probe {
        atoms: hashlink::LruCache::new(2),
        nodes: hashlink::LruCache::new(2),
    }));
    let tenant = Uuid::now_v7().to_string();
    let other = Uuid::now_v7().to_string();
    let hot = "a".repeat(64);
    let cold = "b".repeat(64);
    let remember = |scope: &str, hash: &String| {
        let node = StoredNode {
            atom: hash.clone(),
            parent: None,
            depth: 1,
        };
        cache.remember(scope, [hash].into_iter(), [(hash, &node)].into_iter());
    };
    let present = |scope: &str, hash: &str| {
        let key = probe_key(scope, hash).unwrap();
        let mut entry = cache.0.lock().unwrap();
        let atom = entry.atoms.get(&key).is_some();
        assert_eq!(atom, entry.nodes.get(&key).is_some());
        atom
    };
    remember(&tenant, &hot);
    assert!(probe_key(&tenant, &hot.to_uppercase()).is_none());
    assert!(probe_key(&tenant, &"g".repeat(64)).is_none());
    let root = cache.recall_leaf(&tenant, &hot).unwrap();
    assert_eq!(root.nodes[&hot].atom, hot);
    assert!(root.nodes[&hot].parent.is_none());
    remember(&tenant, &cold);
    assert!(!present(&other, &hot));
    assert!(present(&tenant, &hot));
    remember(&other, &hot);
    assert!(!present(&tenant, &cold));
    assert!(present(&tenant, &hot));
    assert!(present(&other, &hot));
}

pub(crate) async fn observe(
    database: &Database,
    key: &AuthenticatedKey,
    body: &serde_json::Value,
    hints: &ConversationHints,
    request_id: Uuid,
    observed_at: i64,
    commit: bool,
) -> Uuid {
    // This is also the archive-only import path: no native request record.
    let mut transaction = database.begin_write_transaction().await.unwrap();
    let cluster = database
        .record_conversation_observation_in_transaction(
            &mut transaction,
            ConversationObservationInput {
                key,
                request_id,
                request_json: body,
                hints,
                client_name: Some("Codex"),
                upstream_response_id: None,
                observed_at,
                attach_request_record: false,
                content_stored: false,
            },
        )
        .await
        .unwrap();
    if commit {
        transaction.commit().await.unwrap();
    } else {
        transaction.rollback().await.unwrap();
    }
    cluster
}

pub(crate) async fn load(
    database: &Database,
    tenant: Uuid,
    request: Uuid,
) -> (String, Vec<String>, Vec<String>) {
    let row = sqlx::query("SELECT atom_hashes_json, leaf_node_hash FROM conversation_observations WHERE request_id = $1")
        .bind(request.to_string()).fetch_one(&database.pool).await.unwrap();
    let encoded: String = row.get("atom_hashes_json");
    let leaf: Option<String> = row.get("leaf_node_hash");
    let mut transaction = database.begin_write_transaction().await.unwrap();
    let paths = load_candidate_paths(
        &mut transaction,
        &tenant.to_string(),
        std::slice::from_ref(&row),
        leaf.as_deref(),
    )
    .await
    .unwrap();
    let fingerprint = candidate_hashes(&row, &paths).unwrap();
    let full = paths.hashes(leaf.as_deref(), None).unwrap();
    transaction.rollback().await.unwrap();
    (encoded, fingerprint, full)
}

async fn fallback_branch_reads(database: &Database) {
    let actor = key(database, "fallback-branches").await;
    let now = unix_millis();
    // The oldest anonymous observation must not re-enter the last 50
    // when the 49 conflicting sessions are discarded.
    for i in 0..=50 {
        let hints = ConversationHints {
            session_id: (i != 0 && i != 50).then(|| "other-session".to_owned()),
            turn_id: Some(format!("branch-turn-{i}")),
            ..Default::default()
        };
        observe(
            database,
            &actor,
            &json!({"messages":[{"role":"user","content":format!("branch {i}")}]}),
            &hints,
            Uuid::now_v7(),
            now + i,
            true,
        )
        .await;
    }
    let tenant = actor.tenant_id.to_string();
    let mut read = database.pool.begin().await.unwrap();
    for (session, turn, has_leaf, expected, expected_turn) in [
        (None, "new", true, 50, None),
        (Some("new"), "new", true, 1, Some("branch-turn-50")),
        (Some("new"), "new", false, 0, None),
        (
            Some("new"),
            "branch-turn-2",
            false,
            1,
            Some("branch-turn-2"),
        ),
        (
            Some("other-session"),
            "new",
            false,
            1,
            Some("branch-turn-49"),
        ),
    ] {
        let hints = ConversationHints {
            session_id: session.map(str::to_owned),
            turn_id: Some(turn.to_owned()),
            ..Default::default()
        };
        let candidates = fetch_conversation_candidates(
            &mut read,
            &tenant,
            &actor.principal_id.to_string(),
            &actor.key_id.to_string(),
            &hints,
            has_leaf,
            now + 51,
            &Uuid::now_v7().to_string(),
        )
        .await
        .unwrap();
        assert_eq!(candidates.len(), expected);
        if let Some(turn) = expected_turn {
            assert_eq!(candidates[0].get::<String, _>("turn_id"), turn);
        }
        // Isolate the candidate contribution from the body's own path.
        let paths = PreparedCandidatePaths::load(
            &mut read,
            tenant.clone(),
            &candidates,
            None,
            PrefixPaths::default(),
        )
        .await
        .unwrap();
        assert_eq!(paths.roots.len(), expected);
        assert_eq!(paths.paths.page_sizes.iter().sum::<usize>(), expected);
        let sync = load_candidate_paths(&mut read, &tenant, &candidates, None)
            .await
            .unwrap();
        assert_eq!(sync.page_sizes.iter().sum::<usize>(), expected);
    }
    read.rollback().await.unwrap();
}

async fn contract(url: &str) {
    let database = Database::connect_with_max(url, 8).await.unwrap();
    database.migrate().await.unwrap();
    fallback_branch_reads(&database).await;
    let first = key(&database, "prefix-tenant-a").await;
    let other_key = key(&database, "prefix-tenant-a").await;
    let other_tenant = key(&database, "prefix-tenant-b").await;
    let now = unix_millis();
    let base: Vec<_> = (0..PREFIX)
        .map(|index| json!({"role":"user", "content":format!("unique prefix atom {index}")}))
        .collect();
    let base_body = json!({"input": base});
    let default_hints = ConversationHints::default();
    let base_id = Uuid::now_v7();
    let cluster = observe(
        &database,
        &first,
        &base_body,
        &default_hints,
        base_id,
        now,
        true,
    )
    .await;
    let base_reference: String = sqlx::query_scalar(
        "SELECT atom_hashes_json FROM conversation_observations WHERE request_id = $1",
    )
    .bind(base_id.to_string())
    .fetch_one(&database.pool)
    .await
    .unwrap();
    assert!(
        decode(&base_reference).is_ok(),
        "latest writers are always enabled"
    );
    let all_hashes: Vec<_> = extract_atoms(&base_body)
        .into_iter()
        .map(|atom| atom.content_hash)
        .collect();
    let repeated_array =
        serde_json::to_string(&all_hashes[..MAX_CONVERSATION_FINGERPRINT_ATOMS]).unwrap();
    let mut expected = all_hashes.clone();
    let nodes_before: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM context_nodes WHERE tenant_id = $1")
            .bind(first.tenant_id.to_string())
            .fetch_one(&database.pool)
            .await
            .unwrap();
    assert_eq!(nodes_before, PREFIX as i64);
    let expected_nodes = PREFIX + OBSERVATIONS;
    let mut body = base_body.clone();
    for index in 0..OBSERVATIONS {
        // Half are growing continuations, half are siblings with the same long prefix.
        let entry = if index % 2 == 0 {
            json!({"role":"assistant", "content":format!("tail {}", index / 2)})
        } else {
            json!({"role":"user", "content":format!("branch {index}")})
        };
        body["input"].as_array_mut().unwrap().push(entry);
        let request = Uuid::now_v7();
        assert_eq!(
            observe(
                &database,
                &first,
                &body,
                &default_hints,
                request,
                now + index as i64 + 1,
                true
            )
            .await,
            cluster
        );
        let (encoded, fingerprint, full) = load(&database, first.tenant_id, request).await;
        // Only the last entry is new. Keep continuations in the oracle, but
        // discard each sibling after comparing the entire persisted path.
        let entry = body["input"].as_array().unwrap().last().unwrap();
        let mut tail = extract_atoms(&json!({"input": [entry]}));
        assert_eq!(tail.len(), 1);
        expected.push(tail.pop().unwrap().content_hash);
        assert_eq!(
            full, expected,
            "lossless readback for long observation {index}"
        );
        assert_eq!(fingerprint, expected[..MAX_CONVERSATION_FINGERPRINT_ATOMS]);
        if index % 2 == 1 {
            expected.pop().unwrap();
        }
        assert!(
            encoded.len() < 128,
            "reference storage must stay independent of prefix length"
        );
        if index % 2 == 1 {
            body["input"].as_array_mut().unwrap().pop().unwrap();
        }
    }
    let nodes_after: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM context_nodes WHERE tenant_id = $1")
            .bind(first.tenant_id.to_string())
            .fetch_one(&database.pool)
            .await
            .unwrap();
    assert_eq!(
        nodes_after, expected_nodes as i64,
        "no duplicate prefix tree"
    );
    let reference_bytes: i64 = sqlx::query_scalar("SELECT SUM(LENGTH(atom_hashes_json)) FROM conversation_observations WHERE key_id = $1 AND request_id <> $2")
        .bind(first.key_id.to_string()).bind(base_id.to_string()).fetch_one(&database.pool).await.unwrap();
    let repeated_array_bytes = repeated_array.len() * OBSERVATIONS;
    assert!(reference_bytes * 100 < repeated_array_bytes as i64);
    // Fifty observations share one actual prefix path, not fifty SQL lookups
    // or fifty copies of the common ancestors in the recursive result.
    let candidates = sqlx::query("SELECT atom_hashes_json, leaf_node_hash FROM conversation_observations WHERE key_id = $1 AND request_id <> $2 ORDER BY created_at DESC LIMIT $3")
        .bind(first.key_id.to_string()).bind(base_id.to_string()).bind(OBSERVATIONS as i64).fetch_all(&database.pool).await.unwrap();
    assert_eq!(candidates.len(), OBSERVATIONS);
    let mut transaction = database.begin_write_transaction().await.unwrap();
    let shared = load_candidate_paths(
        &mut transaction,
        &first.tenant_id.to_string(),
        &candidates,
        None,
    )
    .await
    .unwrap();
    assert_eq!(shared.nodes.len(), MAX_CONVERSATION_FINGERPRINT_ATOMS);
    if matches!(database.backend, DatabaseBackend::PostgreSql) {
        let preloaded = PreparedCandidatePaths::load(
            &mut transaction,
            first.tenant_id.to_string(),
            &candidates,
            None,
            PrefixPaths::default(),
        )
        .await
        .unwrap();
        let budget = CONVERSATION_INSERT_BATCH_BIND_LIMIT / CONTEXT_NODE_INSERT_BIND_COUNT;
        assert!(
            preloaded
                .paths
                .page_sizes
                .iter()
                .all(|count| *count <= budget)
        );
        assert_eq!(
            preloaded.paths.page_sizes.iter().sum::<usize>(),
            shared.nodes.len()
        );
    }
    transaction.rollback().await.unwrap();
    // Write directly so the existing all-targets GHA logs retain the measured
    // evidence even when libtest captures println! output from passing tests.
    writeln!(std::io::stdout(),
        "PREFIX_STORAGE prefix_atoms={PREFIX} observations={OBSERVATIONS} legacy_array_bytes={repeated_array_bytes} reference_bytes={reference_bytes} new_nodes={} shared_candidate_nodes={}",
        nodes_after - nodes_before, shared.nodes.len()
    ).unwrap();
    if matches!(database.backend, DatabaseBackend::PostgreSql) {
        let physical: i64 = sqlx::query_scalar(
            "SELECT pg_total_relation_size('conversation_observations')::BIGINT",
        )
        .fetch_one(&database.pool)
        .await
        .unwrap();
        println!(
            "PREFIX_STORAGE postgres_observation_relation_bytes={physical} (includes heap/index/TOAST allocation; not a production reclaim estimate)"
        );
    }

    // A retry and a shorter partial prefix introduce no new nodes, and stay in the same cluster.
    let retry = Uuid::now_v7();
    assert_eq!(
        observe(
            &database,
            &first,
            &base_body,
            &default_hints,
            retry,
            now + 200,
            true
        )
        .await,
        cluster
    );
    let partial = json!({"input": base[..PREFIX / 2].to_vec()});
    let branch_parent = ConversationHints {
        turn_id: Some("long-parent".into()),
        branch_id: Some("main".into()),
        ..ConversationHints::default()
    };
    observe(
        &database,
        &first,
        &base_body,
        &branch_parent,
        Uuid::now_v7(),
        now + 300,
        true,
    )
    .await;
    let branch_child = ConversationHints {
        parent_turn_id: Some("long-parent".into()),
        branch_id: Some("alternate".into()),
        ..ConversationHints::default()
    };
    let branch_request = Uuid::now_v7();
    observe(
        &database,
        &first,
        &partial,
        &branch_child,
        branch_request,
        now + 301,
        true,
    )
    .await;
    let relation: String = sqlx::query_scalar("SELECT edge.relation_kind FROM conversation_edges edge JOIN conversation_observations observation ON observation.id = edge.to_observation_id WHERE observation.request_id = $1")
        .bind(branch_request.to_string()).fetch_one(&database.pool).await.unwrap();
    assert_eq!(relation, "branch");
    let partial_id = Uuid::now_v7();
    assert_eq!(
        observe(
            &database,
            &first,
            &partial,
            &default_hints,
            partial_id,
            now + 201,
            true
        )
        .await,
        cluster
    );
    assert_eq!(
        load(&database, first.tenant_id, partial_id).await.2.len(),
        PREFIX / 2
    );
    for scoped in [&other_key, &other_tenant] {
        assert_ne!(
            observe(
                &database,
                scoped,
                &base_body,
                &default_hints,
                Uuid::now_v7(),
                now + 202,
                true
            )
            .await,
            cluster
        );
    }
    // Identical hashes have separate ownership; an absent tenant cannot resolve a reference.
    let row = sqlx::query("SELECT atom_hashes_json, leaf_node_hash FROM conversation_observations WHERE request_id = $1")
        .bind(retry.to_string()).fetch_one(&database.pool).await.unwrap();
    let mut transaction = database.begin_write_transaction().await.unwrap();
    assert!(
        load_candidate_paths(&mut transaction, &Uuid::now_v7().to_string(), &[row], None)
            .await
            .is_err()
    );
    transaction.rollback().await.unwrap();

    let compacted = json!({"input":[{"role":"user","content":"summary"}, base[100].clone()]});
    let compaction = ConversationHints {
        compaction: true,
        ..ConversationHints::default()
    };
    assert_eq!(
        observe(
            &database,
            &first,
            &compacted,
            &compaction,
            Uuid::now_v7(),
            now + 203,
            true
        )
        .await,
        cluster
    );
    // A crash before commit leaves no observation; replaying the archive-only input is lossless.
    let rolled_back = Uuid::now_v7();
    observe(
        &database,
        &first,
        &base_body,
        &default_hints,
        rolled_back,
        now + 204,
        false,
    )
    .await;
    let count: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM conversation_observations WHERE request_id = $1")
            .bind(rolled_back.to_string())
            .fetch_one(&database.pool)
            .await
            .unwrap();
    assert_eq!(count, 0);
    observe(
        &database,
        &first,
        &base_body,
        &default_hints,
        rolled_back,
        now + 204,
        true,
    )
    .await;
    assert_eq!(
        load(&database, first.tenant_id, rolled_back).await.2,
        all_hashes
    );

    // Archive crash recovery uses the unchanged durable snapshot/payload envelope.
    let projected = Uuid::now_v7();
    database
        .record_request_started(NewRequest {
            request_id: projected,
            key_id: first.key_id,
            tenant_id: first.tenant_id,
            protocol: "openai-responses".into(),
            model: "prefix-model".into(),
            request_object: "memory://prefix".into(),
            reservation_id: Uuid::now_v7(),
            upstream_account_id: None,
            model_route_id: None,
        })
        .await
        .unwrap();
    database
        .record_request_finished(FinishRequest {
            request_id: projected,
            first_output_ms: None,
            generation_duration_ms: None,
            status_code: 200,
            duration_ms: 1,
            input_tokens: 0,
            cached_input_tokens: 0,
            cache_write_tokens: 0,
            output_tokens: 0,
            service_tier: None,
            cost_micros: 0,
            error_code: None,
            response_object: "memory://prefix-response".into(),
        })
        .await
        .unwrap();
    let mut transaction = database.begin_write_transaction().await.unwrap();
    let input = ConversationArchiveEnqueueInput {
        request_id: projected,
        key: &first,
        hints: &default_hints,
        client_name: Some("Codex"),
        upstream_response_id: None,
        observed_at: now + 205,
    };
    enqueue_conversation_archive_in_transaction(&mut transaction, input)
        .await
        .unwrap();
    transaction.commit().await.unwrap();
    let crashed = Uuid::now_v7();
    assert_eq!(
        database
            .claim_conversation_archive_tasks(crashed, 1)
            .await
            .unwrap()[0]
            .request_id,
        projected
    );
    sqlx::query("UPDATE conversation_projection_outbox SET terminal_lease_expires_at = 0 WHERE request_id = $1")
        .bind(projected.to_string()).execute(&database.pool).await.unwrap();
    let owner = Uuid::now_v7();
    assert_eq!(
        database
            .claim_conversation_archive_tasks(owner, 1)
            .await
            .unwrap()[0]
            .request_id,
        projected
    );
    assert!(
        !database
            .archive_claimed_conversation_task(crashed, projected)
            .await
            .unwrap()
    );
    let atoms = extract_atoms(&base_body);
    let nodes = build_prefix(&atoms);
    if matches!(database.backend, DatabaseBackend::PostgreSql) {
        // The lookup supplies the actual durable path without a reread.
        let archived = database
            .archive_atom_bodies(first.tenant_id, atoms)
            .await
            .unwrap();
        let mut prefix = database
            .prepare_archived_body(
                owner,
                projected,
                archived,
                &nodes,
                &[],
                Some(first.tenant_id),
                None,
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(prefix.paths.node_count(), PREFIX);
        assert!(prefix.paths.deferred_keys.as_ref().unwrap().is_empty());
        let expected: Vec<_> = nodes
            .chunks(COLD_PROBE_KEYS)
            .map(|batch| batch.len())
            .collect();
        assert_eq!(prefix.paths.atom_probe_sizes, expected);
        assert_eq!(prefix.paths.node_probe_sizes, expected);
        let mut read = database.pool.acquire().await.unwrap();
        // Replaying the committed prefix needs no additional database keys.
        let cache = &database.archive_writers.prefixes;
        let atoms = extract_atoms(&base_body);
        let mut warm = PrefixPaths::for_worker();
        warm.probe_committed(&mut read, &prefix.tenant_id, &atoms, &nodes, cache)
            .await
            .unwrap();
        assert!(warm.atom_probe_sizes.is_empty() && warm.node_probe_sizes.is_empty());
        assert_eq!(warm.node_count(), PREFIX);
        // A reviewed import that stops after reading a page, without a write,
        // still saves that page for a worker retry. Only DB hits are reusable.
        let cold = CommittedPrefixes::default();
        let mut partial = PrefixPaths::default();
        partial
            .probe_committed(
                &mut read,
                &prefix.tenant_id,
                &atoms[..COLD_PROBE_KEYS],
                &nodes[..COLD_PROBE_KEYS],
                &cold,
            )
            .await
            .unwrap();
        assert_eq!(partial.node_probe_sizes, [COLD_PROBE_KEYS]);
        let mut retry = PrefixPaths::for_worker();
        retry
            .probe_committed(
                &mut read,
                &prefix.tenant_id,
                &atoms[..=COLD_PROBE_KEYS],
                &nodes[..=COLD_PROBE_KEYS],
                &cold,
            )
            .await
            .unwrap();
        assert_eq!(retry.atom_probe_sizes, [1]);
        assert_eq!(retry.node_probe_sizes, [1]);
        assert_eq!(retry.node_count(), COLD_PROBE_KEYS + 1);
        // Existing hashes in another tenant must not satisfy a conflict read.
        let mut foreign = PrefixPaths::for_worker();
        let keys: Vec<_> = nodes
            .iter()
            .take(PREFIX_READ_KEYS)
            .map(|node| node.node_hash.as_str())
            .collect();
        let other_tenant = Uuid::now_v7().to_string();
        foreign
            .probe_committed(&mut read, &other_tenant, &atoms[..1], &nodes[..1], cache)
            .await
            .unwrap();
        assert_eq!(foreign.atom_probe_sizes, [1]);
        assert_eq!(foreign.node_probe_sizes, [1]);
        assert!(foreign.take_known_atoms().unwrap().is_empty());
        assert!(matches!(
            foreign.read_keys(&mut read, &other_tenant, &keys).await,
            Err(ConversationContentError::Application(error)) if matches!(*error, AppError::Conflict(_))
        ));
        assert_eq!(foreign.node_count(), 0);
        let prepared = PreparedCandidatePaths::load(
            &mut read,
            prefix.tenant_id.clone(),
            &candidates,
            prefix.snapshot.leaf.as_deref(),
            prefix.paths,
        )
        .await
        .unwrap();
        read.finish();
        assert!(prepared.paths.page_sizes.is_empty());
        let leaf = prefix.snapshot.leaf.as_deref().unwrap();
        let retry_cache = CommittedPrefixes::default();
        retry_cache.remember_read(&prepared);
        assert!(retry_cache.recall_leaf(&other_tenant, leaf).is_none());
        let recalled = retry_cache.recall_leaf(&prefix.tenant_id, leaf).unwrap();
        assert_eq!(
            recalled.hashes(Some(leaf), None).unwrap(),
            prepared.paths.hashes(Some(leaf), None).unwrap()
        );
        // The leaf alone is not proof that the complete chain is cached.
        retry_cache
            .0
            .lock()
            .unwrap()
            .nodes
            .remove(&probe_key(&prefix.tenant_id, &nodes[0].node_hash).unwrap());
        assert!(retry_cache.recall_leaf(&prefix.tenant_id, leaf).is_none());
        assert_eq!(prepared.paths.node_probe_sizes, expected);
        assert_eq!(
            prepared
                .paths
                .hashes(prefix.snapshot.leaf.as_deref(), None)
                .unwrap(),
            all_hashes
        );
        prefix.paths = prepared.paths;
        assert!(
            database
                .archive_prepared_conversation(owner, projected, prefix)
                .await
                .unwrap()
        );
    } else {
        assert!(
            database
                .prepare_session_body_archive(owner, projected, atoms, &nodes, &[])
                .await
                .unwrap()
        );
        assert!(
            database
                .archive_claimed_conversation_task(owner, projected)
                .await
                .unwrap()
        );
    }
    assert!(
        !database
            .archive_claimed_conversation_task(owner, projected)
            .await
            .unwrap()
    );
    assert_eq!(
        load(&database, first.tenant_id, projected).await.2,
        all_hashes
    );
    let empty_request = Uuid::now_v7();
    observe(
        &database,
        &other_key,
        &json!({}),
        &default_hints,
        empty_request,
        now + 207,
        true,
    )
    .await;
    let (empty_encoding, empty_fingerprint, empty_full) =
        load(&database, other_key.tenant_id, empty_request).await;
    assert_eq!(
        empty_encoding,
        r#"{"context_prefix_v1":null,"atom_count":0}"#
    );
    assert!(empty_fingerprint.is_empty() && empty_full.is_empty());
    // The second turn can finish first. The edge proof must go beyond the
    // common 1024-atom fingerprint, without reversing admission order.
    let hints = ConversationHints {
        session_id: Some("reverse-long-prefix".into()),
        ..Default::default()
    };
    let earlier = Uuid::now_v7();
    let later = Uuid::now_v7();
    let reverse_key = key(&database, "reverse-long").await;
    let mut earlier_body = base_body.clone();
    earlier_body["input"].as_array_mut().unwrap().truncate(1220);
    let mut later_body = earlier_body.clone();
    later_body["input"]
        .as_array_mut()
        .unwrap()
        .push(json!({"role":"user","content":"later turn"}));
    let session = observe(
        &database,
        &reverse_key,
        &later_body,
        &hints,
        later,
        now + 402,
        true,
    )
    .await;
    // The later observation has an earlier native admission. The incoming
    // archive-only import must still use observation order for both steps.
    sqlx::query(
        "INSERT INTO request_record_locators(id,tenant_id,key_id,created_at) VALUES($1,$2,$3,$4)",
    )
    .bind(later.to_string())
    .bind(reverse_key.tenant_id.to_string())
    .bind(reverse_key.key_id.to_string())
    .bind(now + 400)
    .execute(&database.pool)
    .await
    .unwrap();
    assert_eq!(
        observe(
            &database,
            &reverse_key,
            &earlier_body,
            &hints,
            earlier,
            now + 401,
            true
        )
        .await,
        session
    );
    let edge: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM conversation_edges e
         JOIN conversation_observations a ON a.id=e.from_observation_id
         JOIN conversation_observations b ON b.id=e.to_observation_id
         WHERE a.request_id=$1 AND b.request_id=$2 AND e.relation_kind='continues'",
    )
    .bind(earlier.to_string())
    .bind(later.to_string())
    .fetch_one(&database.pool)
    .await
    .unwrap();
    assert_eq!(edge, 1);
    // A false content_stored assertion cannot publish a dangling path.
    let missing_body = json!({"input":"this sequence was never stored"});
    let mut transaction = database.begin_write_transaction().await.unwrap();
    assert!(
        database
            .record_conversation_observation_in_transaction(
                &mut transaction,
                ConversationObservationInput {
                    key: &other_key,
                    request_id: Uuid::now_v7(),
                    request_json: &missing_body,
                    hints: &default_hints,
                    client_name: Some("Codex"),
                    upstream_response_id: None,
                    observed_at: now + 208,
                    attach_request_record: false,
                    content_stored: true,
                }
            )
            .await
            .is_err()
    );
    transaction.rollback().await.unwrap();
    // Same hash with inconsistent node data is rejected before a reference becomes visible.
    let leaf = build_prefix(&extract_atoms(&base_body))
        .pop()
        .unwrap()
        .node_hash;
    sqlx::query("UPDATE context_nodes SET atom_hash = 'inconsistent' WHERE tenant_id = $1 AND node_hash = $2")
        .bind(first.tenant_id.to_string()).bind(leaf).execute(&database.pool).await.unwrap();
    let mut transaction = database.begin_write_transaction().await.unwrap();
    assert!(
        database
            .record_conversation_observation_in_transaction(
                &mut transaction,
                ConversationObservationInput {
                    key: &first,
                    request_id: Uuid::now_v7(),
                    request_json: &base_body,
                    hints: &default_hints,
                    client_name: Some("Codex"),
                    upstream_response_id: None,
                    observed_at: now + 206,
                    attach_request_record: false,
                    content_stored: true,
                }
            )
            .await
            .is_err()
    );
    transaction.rollback().await.unwrap();
    database.pool.close().await;
}

#[tokio::test]
async fn sqlite_long_prefix_storage_and_lossless_replay() {
    let (_directory, url) = crate::db::test_support::sqlite_database().await;
    contract(&url).await;
}

#[tokio::test]
async fn postgres_long_prefix_storage_and_lossless_replay() {
    // Existing all-targets GHA supplies this service; no new pipeline or ignored test.
    let Ok(url) = std::env::var("MTC_TEST_POSTGRES_URL") else {
        return;
    };
    // The archive writer's advisory lock is database-wide, not schema-local.
    let fixture = crate::db::test_support::PostgresTestDatabase::create(&url).await;
    contract(fixture.url()).await;
    fixture.cleanup().await;
}

async fn prepared_paths_contract(url: &str) {
    let database = Database::connect_with_max(url, 8).await.unwrap();
    database.migrate().await.unwrap();
    let actor = key(&database, "prepared-prefix").await;
    let body = json!({"messages":[{"role":"user","content":"prepared prefix"}]});
    let now = unix_millis();
    let hints = ConversationHints {
        session_id: Some("prepared-session".into()),
        ..Default::default()
    };
    let original = Uuid::now_v7();
    observe(&database, &actor, &body, &hints, original, now, true).await;
    let (encoded, hashes, full) = load(&database, actor.tenant_id, original).await;
    let leaf: String = sqlx::query_scalar(
        "SELECT leaf_node_hash FROM conversation_observations WHERE request_id=$1",
    )
    .bind(original.to_string())
    .fetch_one(&database.pool)
    .await
    .unwrap();
    let mut read = database.pool.begin().await.unwrap();
    let candidates = fetch_conversation_candidates(
        &mut read,
        &actor.tenant_id.to_string(),
        &actor.principal_id.to_string(),
        &actor.key_id.to_string(),
        &hints,
        true,
        now + 1,
        &Uuid::now_v7().to_string(),
    )
    .await
    .unwrap();
    let prepared = PreparedCandidatePaths::load(
        &mut read,
        actor.tenant_id.to_string(),
        &candidates,
        Some(&leaf),
        PrefixPaths::default(),
    )
    .await
    .unwrap();
    read.commit().await.unwrap();
    assert_eq!(
        prepared
            .for_fresh_candidates(&actor.tenant_id.to_string(), &candidates, Some(&leaf))
            .unwrap()
            .hashes(Some(&leaf), None)
            .unwrap(),
        full
    );
    let foreign = prepared
        .for_fresh_candidates(&Uuid::now_v7().to_string(), &candidates, Some(&leaf))
        .err()
        .expect("foreign tenant must reject prepared content");
    assert!(
        !foreign.retry_after_confirmed_rollback(),
        "tenant mismatch is not candidate churn"
    );
    assert!(
        prepared
            .for_fresh_candidates(
                &actor.tenant_id.to_string(),
                &candidates,
                Some("new-unprepared-root")
            )
            .is_err()
    );
    assert_eq!(
        candidate_hashes(&candidates[0], &prepared.paths).unwrap(),
        hashes
    );
    assert_eq!(
        serde_json::to_string(&Fingerprint::from_hashes(&hashes)).unwrap(),
        encoded
    );
    database.pool.close().await;
}

#[tokio::test]
async fn sqlite_prepared_prefix_reuses_only_verified_tenant_roots() {
    let (_directory, url) = crate::db::test_support::sqlite_database().await;
    prepared_paths_contract(&url).await;
}

#[tokio::test]
#[ignore = "requires CI PostgreSQL"]
async fn postgres_prefix_preload_releases_picker_scope_before_graph_receive() {
    prefix_preload_contract(false, false, false).await;
    prefix_preload_contract(true, false, false).await;
    prefix_preload_contract(false, true, false).await;
    prefix_preload_contract(false, false, true).await;
}

async fn prefix_preload_contract(change_roots: bool, identity_only: bool, pruned_reopened: bool) {
    let postgres = std::env::var("MTC_TEST_POSTGRES_URL").unwrap();
    let fixture = crate::db::test_support::PostgresTestDatabase::create(&postgres).await;
    let database = Database::connect_with_max(fixture.url(), 8).await.unwrap();
    database.migrate().await.unwrap();
    let actor = key(&database, "preload-lock").await;
    let body = json!({"messages":[{"role":"user","content":"preload graph"}]});
    let now = unix_millis();
    let hints = ConversationHints {
        session_id: Some("preload-lock-session".into()),
        ..Default::default()
    };
    let candidate = Uuid::now_v7();
    let expected_cluster = observe(&database, &actor, &body, &hints, candidate, now, true).await;
    let changed_candidate = Uuid::now_v7();
    let changed_cluster = if change_roots {
        Some(
            observe(
                &database,
                &actor,
                &json!({"messages":[{"role":"user","content":"a newly committed candidate root"}]}),
                &ConversationHints {
                    session_id: Some("not-selected-yet".into()),
                    ..Default::default()
                },
                changed_candidate,
                now + 2,
                true,
            )
            .await,
        )
    } else {
        None
    };
    let (_, hashes, _) = load(&database, actor.tenant_id, candidate).await;
    let leaf: String = sqlx::query_scalar(
        "SELECT leaf_node_hash FROM conversation_observations WHERE request_id=$1",
    )
    .bind(candidate.to_string())
    .fetch_one(&database.pool)
    .await
    .unwrap();
    let request = Uuid::now_v7();
    let owner = Uuid::now_v7();
    sqlx::query("INSERT INTO request_records(id,tenant_id,key_id,created_at,completed_at,protocol,model,status_code,input_tokens,output_tokens,cost_micros,request_object,reservation_id) VALUES($1,$2,$3,$4,$4,'openai','preload',200,0,0,0,'gap://preload/request',$5)")
        .bind(request.to_string()).bind(actor.tenant_id.to_string()).bind(actor.key_id.to_string()).bind(now+1).bind(Uuid::now_v7().to_string()).execute(&database.pool).await.unwrap();
    sqlx::query(
        "INSERT INTO request_record_locators(id,created_at,tenant_id,key_id) VALUES($1,$2,$3,$4)",
    )
    .bind(request.to_string())
    .bind(now + 1)
    .bind(actor.tenant_id.to_string())
    .bind(actor.key_id.to_string())
    .execute(&database.pool)
    .await
    .unwrap();
    let snapshot = serde_json::to_string(&ConversationSemanticSnapshot {
        leaf: Some(leaf),
        atom_hashes: hashes,
        payload_digest: None,
    })
    .unwrap();
    sqlx::query("INSERT INTO conversation_projection_outbox(request_id,tenant_id,key_id,principal_id,request_json,hints_json,observed_at,semantic_snapshot_json,lease_owner,lease_expires_at) VALUES($1,$2,$3,$4,'{}',$5,$6,$7,$8,$9)")
        .bind(request.to_string()).bind(actor.tenant_id.to_string()).bind(actor.key_id.to_string()).bind(actor.principal_id.to_string()).bind(serde_json::to_string(&hints).unwrap()).bind(now+1).bind(&snapshot).bind(owner.to_string()).bind(now+60000).execute(&database.pool).await.unwrap();
    if identity_only {
        let key_snapshot = json!({"account_id":actor.account_id,"alias":actor.alias,
            "currency":actor.currency,"credential_generation":actor.credential_generation,
            "policy":actor.policy})
        .to_string();
        sqlx::query(
            "UPDATE conversation_projection_outbox SET key_snapshot_json=$2 WHERE request_id=$1",
        )
        .bind(request.to_string())
        .bind(key_snapshot)
        .execute(&database.pool)
        .await
        .unwrap();
    }
    if change_roots {
        sqlx::query("UPDATE conversation_projection_outbox SET lease_owner='terminal-v118', lease_expires_at=9223372036854775807, terminal_lease_owner=NULL, terminal_lease_expires_at=NULL WHERE request_id=$1")
            .bind(request.to_string()).execute(&database.pool).await.unwrap();
        // Prior raw-capture passes use the real claim path. Their cumulative
        // attempts must not turn one changed candidate graph into a long delay.
        for _ in 0..7 {
            sqlx::query("UPDATE conversation_projection_outbox SET terminal_lease_expires_at=$2 WHERE request_id=$1")
                .bind(request.to_string()).bind(unix_millis()-1)
                .execute(&database.pool).await.unwrap();
            let claimed = database
                .claim_conversation_archive_tasks(owner, 1)
                .await
                .unwrap();
            assert_eq!(claimed.len(), 1);
            assert_eq!(claimed[0].request_id, request);
        }
        let attempts: i64 = sqlx::query_scalar(
            "SELECT attempts FROM conversation_projection_outbox WHERE request_id=$1",
        )
        .bind(request.to_string())
        .fetch_one(&database.pool)
        .await
        .unwrap();
        assert_eq!(attempts, 7);
    }
    if pruned_reopened {
        // Preserve a real non-empty historical observation and exercise the
        // pruned terminal branch, not the ordinary observation insertion.
        sqlx::query("UPDATE conversation_observations SET request_id=$1 WHERE request_id=$2")
            .bind(request.to_string())
            .bind(candidate.to_string())
            .execute(&database.pool)
            .await
            .unwrap();
        sqlx::query("UPDATE conversation_projection_outbox SET statistics_outcome='session_body' WHERE request_id=$1")
            .bind(request.to_string()).execute(&database.pool).await.unwrap();
        sqlx::query("INSERT INTO terminal_projection_outbox(request_id,reservation_id,tenant_id,key_id,account_id,created_at,completed_at,model,protocol,status_code,error_code,upstream_account_id,model_route_id,duration_ms,input_tokens,output_tokens,cached_input_tokens,cache_write_tokens,generation_units,billing_unit,service_tier,currency,cost_micros,usage_basis,session_id,response_object,projected_at) VALUES($1,$2,$3,$4,$5,$6,$6,'pruned-preload','openai',200,'','','',0,0,0,0,0,0,'token','default','USD',0,'unknown','','',1)")
            .bind(request.to_string()).bind(Uuid::now_v7().to_string()).bind(actor.tenant_id.to_string())
            .bind(actor.key_id.to_string()).bind(actor.account_id.to_string()).bind(now+1)
            .execute(&database.pool).await.unwrap();
        sqlx::query("INSERT INTO observability_prune_boundaries(scope,before_day,recorded_at) VALUES('global',$1,$2)")
            .bind(now/86400000+1).bind(now).execute(&database.pool).await.unwrap();
    }
    // A real recursive SELECT is suspended before its result is received.
    sqlx::raw_sql("CREATE FUNCTION prefix_receive_gate() RETURNS BOOLEAN LANGUAGE plpgsql VOLATILE AS $$ BEGIN IF EXISTS (SELECT 1 FROM pg_locks WHERE pid=pg_backend_pid() AND granted AND ((relation='request_records'::regclass AND mode IN ('RowShareLock','RowExclusiveLock')) OR (locktype='advisory' AND mode='ExclusiveLock' AND NOT (classid=91844 AND objid=1)))) THEN RAISE EXCEPTION 'recursive prefix received under archive or request scope lock'; END IF; PERFORM pg_advisory_xact_lock(91844,1); RETURN TRUE; END $$; ALTER TABLE context_nodes RENAME TO prefix_nodes; CREATE VIEW context_nodes AS SELECT * FROM prefix_nodes WHERE prefix_receive_gate()")
        .execute(&database.pool).await.unwrap();
    let mut blocker = database.pool.begin().await.unwrap();
    sqlx::query("SELECT pg_advisory_xact_lock(91844,1)")
        .execute(&mut *blocker)
        .await
        .unwrap();
    if identity_only {
        // Neither a stale nor a current identity writer should ever need
        // the candidate's graph. The body writer still verifies it below.
        let membership = || async {
            sqlx::query_as::<_, (String, Option<String>)>(
                "SELECT cluster_id,leaf_node_hash FROM conversation_observations WHERE request_id=$1",
            )
            .bind(request.to_string())
            .fetch_optional(&database.pool)
            .await
            .unwrap()
        };
        database
            .update_claimed_conversation_identity(Uuid::now_v7(), request)
            .await
            .unwrap();
        assert_eq!(membership().await, None);
        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            database.update_claimed_conversation_identity(owner, request),
        )
        .await
        .expect("identity blocked on prefix storage")
        .unwrap();
        assert_eq!(
            membership().await,
            Some((expected_cluster.to_string(), None))
        );
        blocker.rollback().await.unwrap();
        assert!(
            database
                .archive_claimed_conversation_task(owner, request)
                .await
                .unwrap()
        );
        let (cluster, leaf) = membership().await.unwrap();
        assert_eq!(cluster, expected_cluster.to_string());
        assert!(leaf.is_some());
        database.pool.close().await;
        fixture.cleanup().await;
        return;
    }
    let worker = database.clone();
    let task = tokio::spawn(async move {
        worker
            .archive_claimed_conversation_task(owner, request)
            .await
    });
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            let waiting:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM pg_locks WHERE locktype='advisory' AND classid=91844 AND objid=1 AND NOT granted)").fetch_one(&database.pool).await.unwrap();
            if waiting {break;}
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    }).await.unwrap();
    let mut probe = database.pool.begin().await.unwrap();
    sqlx::query("SET LOCAL statement_timeout='1s'")
        .execute(&mut *probe)
        .await
        .unwrap();
    lock_request_stats_rebuild_in_transaction(&mut probe)
        .await
        .unwrap();
    sqlx::query("SELECT id FROM request_records WHERE id=$1 AND created_at=$2 FOR UPDATE NOWAIT")
        .bind(request.to_string())
        .bind(now + 1)
        .fetch_one(&mut *probe)
        .await
        .unwrap();
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1,$2))")
        .bind(format!(
            "{}:{}",
            actor.key_id,
            hints.session_id.as_deref().unwrap()
        ))
        .bind(EXPLICIT_SESSION_LOCK_SEED)
        .execute(&mut *probe)
        .await
        .unwrap();
    let replacement = Uuid::now_v7();
    if change_roots {
        // B commits a different root into A's candidate scope after A selected
        // its roots, while A is still receiving its immutable prefix graph.
        sqlx::query("UPDATE conversation_observations SET explicit_session_id=$2, created_at=$3 WHERE request_id=$1")
            .bind(changed_candidate.to_string()).bind(hints.session_id.as_deref().unwrap())
            .bind(now+1).execute(&mut *probe).await.unwrap();
    } else if !pruned_reopened {
        sqlx::query("UPDATE conversation_projection_outbox SET lease_owner=$2 WHERE request_id=$1")
            .bind(request.to_string())
            .bind(replacement.to_string())
            .execute(&mut *probe)
            .await
            .unwrap();
    }
    probe.commit().await.unwrap();
    let rollback_ready_at = unix_millis();
    blocker.rollback().await.unwrap();
    let result = task.await.unwrap();
    if pruned_reopened {
        assert!(
            result.unwrap(),
            "pruned reopened task must use the preloaded nonempty graph"
        );
        let row = sqlx::query("SELECT projected_at,statistics_outcome FROM conversation_projection_outbox WHERE request_id=$1")
            .bind(request.to_string()).fetch_one(&database.pool).await.unwrap();
        assert!(row.get::<Option<i64>, _>("projected_at").is_some());
        assert_eq!(row.get::<String, _>("statistics_outcome"), "session_body");
        let actual_leaf: String = sqlx::query_scalar(
            "SELECT leaf_node_hash FROM conversation_observations WHERE request_id=$1",
        )
        .bind(request.to_string())
        .fetch_one(&database.pool)
        .await
        .unwrap();
        let expected: ConversationSemanticSnapshot = serde_json::from_str(&snapshot).unwrap();
        assert_eq!(Some(actual_leaf), expected.leaf);
        let terminal: (i64,i64,i64)=sqlx::query_as("SELECT projected_at,cost_micros,attempts FROM terminal_projection_outbox WHERE request_id=$1")
            .bind(request.to_string()).fetch_one(&database.pool).await.unwrap();
        assert_eq!(
            terminal,
            (1, 0, 0),
            "canonical rebuild does not replay financial archive"
        );
        sqlx::raw_sql("DROP VIEW context_nodes; ALTER TABLE prefix_nodes RENAME TO context_nodes; DROP FUNCTION prefix_receive_gate()")
            .execute(&database.pool).await.unwrap();
        database.pool.close().await;
        fixture.cleanup().await;
        return;
    }
    if change_roots {
        assert!(matches!(result, Err(AppError::Conflict(_))));
        let row = sqlx::query("SELECT terminal_lease_owner, terminal_lease_expires_at, projected_at, attempts FROM conversation_projection_outbox WHERE request_id=$1")
            .bind(request.to_string()).fetch_one(&database.pool).await.unwrap();
        assert_eq!(
            row.get::<Option<String>, _>("terminal_lease_owner"),
            Some(owner.to_string())
        );
        assert!(row.get::<Option<i64>, _>("projected_at").is_none());
        assert_eq!(
            row.get::<i64, _>("attempts"),
            7,
            "retry scheduling must preserve claim history"
        );
        let expiry = row.get::<i64, _>("terminal_lease_expires_at");
        assert!(
            expiry >= rollback_ready_at + 1000 && expiry <= unix_millis() + 1000,
            "changed roots reuse the first retry tier despite prior capture claims"
        );
        // Advance only this fixture's retry clock, then use the real claim
        // path to re-read fresh candidates under a new owner.
        sqlx::query("UPDATE conversation_projection_outbox SET terminal_lease_expires_at=$2 WHERE request_id=$1")
            .bind(request.to_string()).bind(unix_millis()-1).execute(&database.pool).await.unwrap();
        let claims = database
            .claim_conversation_archive_tasks(replacement, 1)
            .await
            .unwrap();
        assert_eq!(claims.len(), 1);
        assert_eq!(claims[0].request_id, request);
        let held: Option<i64> = sqlx::query_scalar("SELECT terminal_lease_expires_at FROM conversation_projection_outbox WHERE request_id=$1")
            .bind(request.to_string()).fetch_one(&database.pool).await.unwrap();
        assert!(
            !database
                .schedule_rolled_back_conversation_retry_for_cause(
                    request,
                    owner,
                    Some(&ConversationContentError::CandidatesChanged),
                )
                .await
                .unwrap()
        );
        let unchanged: Option<i64> = sqlx::query_scalar("SELECT terminal_lease_expires_at FROM conversation_projection_outbox WHERE request_id=$1")
            .bind(request.to_string()).fetch_one(&database.pool).await.unwrap();
        assert_eq!(held, unchanged, "old owner cannot shorten the new lease");
    } else {
        assert!(
            !result.unwrap(),
            "a replaced lease cannot publish the prepared graph"
        );
    }
    let count: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM conversation_observations WHERE request_id=$1")
            .bind(request.to_string())
            .fetch_one(&database.pool)
            .await
            .unwrap();
    assert_eq!(count, 0);
    assert!(
        database
            .archive_claimed_conversation_task(replacement, request)
            .await
            .unwrap()
    );
    assert!(
        !database
            .archive_claimed_conversation_task(replacement, request)
            .await
            .unwrap()
    );
    if change_roots {
        let committed: (i64, i64) = sqlx::query_as("SELECT (SELECT COUNT(*) FROM conversation_observations WHERE request_id=$1), (SELECT COUNT(*) FROM request_events WHERE request_id=$1 AND event_kind='projected')")
            .bind(request.to_string()).fetch_one(&database.pool).await.unwrap();
        assert_eq!(
            committed,
            (1, 1),
            "fresh retry and replay publish one observation and semantic ACK"
        );
    }
    let cluster: String =
        sqlx::query_scalar("SELECT cluster_id FROM conversation_observations WHERE request_id=$1")
            .bind(request.to_string())
            .fetch_one(&database.pool)
            .await
            .unwrap();
    assert_eq!(
        cluster,
        changed_cluster.unwrap_or(expected_cluster).to_string()
    );
    sqlx::raw_sql("DROP VIEW context_nodes; ALTER TABLE prefix_nodes RENAME TO context_nodes; DROP FUNCTION prefix_receive_gate()")
        .execute(&database.pool).await.unwrap();
    database.pool.close().await;
    fixture.cleanup().await;
}
