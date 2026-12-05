// Diagnostic overlay for the fixed parent test driver. The seed below is the reviewed #1175 HTTP fixture (1ba65c048e623ce572c0ff86514004adfd01d497).

async fn remaining_quota_fixture() -> (
    ResilientRouteFixture,
    sqlx::AnyPool,
    Uuid,
    MockServer,
    MockServer,
) {
    let high = MockServer::start().await;
    let low = MockServer::start().await;
    for (name, upstream) in [("high", &high), ("low", &low)] {
        Mock::given(method("POST"))
            .and(path("/v1/chat/completions"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({"id":name,"choices":[{"message":{"role":"assistant","content":"ok"}}],"usage":{"prompt_tokens":2,"completion_tokens":1,"total_tokens":3}})))
            .mount(upstream)
            .await;
    }
    let label = "remaining-quota-same-session";
    let fixture = resilient_route_fixture(label, &[(high.uri(), 0), (low.uri(), 0)]).await;
    let tenant_external_id = format!("resilient-{label}");
    let group = fixture
        .state
        .db
        .create_group(
            GroupKind::Provider,
            CreateGroupInput {
                tenant_external_id: tenant_external_id.clone(),
                name: "Quota allocation".into(),
            },
        )
        .await
        .unwrap();
    let group = fixture
        .state
        .db
        .replace_group_members(
            GroupKind::Provider,
            group.id,
            ReplaceGroupMembersInput {
                tenant_external_id: tenant_external_id.clone(),
                member_ids: fixture.accounts.clone(),
                expected_updated_at: group.updated_at,
            },
        )
        .await
        .unwrap();
    fixture.state.db.update_group_routing_strategy(GroupKind::Provider, group.id, UpdateGroupRoutingStrategyInput {
        tenant_external_id, expected_updated_at: group.updated_at, expected_strategy_version: group.strategy_version,
        routing_strategy: Some(GroupRoutingStrategy { plugin_id: "mtc-soonest-reset".into(), config: json!({"target_provider":"http-json","target_window_id":"summary","mode":"remaining_balance"}) }), routing_priority: 0,
    }).await.unwrap();
    let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
    let rows = sqlx::query("SELECT route.id, route.upstream_account_id, account.credential_generation, account.updated_at FROM model_routes route JOIN upstream_accounts account ON account.id=route.upstream_account_id WHERE route.tenant_id=$1")
        .bind(group.tenant_id.to_string()).fetch_all(&pool).await.unwrap();
    for row in rows {
        let route: String = row.get("id");
        let account: String = row.get("upstream_account_id");
        let generation: i64 = row.get("credential_generation");
        let revision: i64 = row.get("updated_at");
        sqlx::query("INSERT INTO model_route_included_provider_groups (tenant_id,model_route_id,provider_group_id,created_at) VALUES ($1,$2,$3,1)")
            .bind(group.tenant_id.to_string()).bind(route).bind(group.id.to_string()).execute(&pool).await.unwrap();
        let now = unix_millis();
        let remaining = if account == fixture.accounts[0].to_string() {
            0.8
        } else {
            0.4
        };
        let observation = json!({"account_id":account,"generation":generation,"config_revision":revision,"provider":"http-json","observed_at":now,"valid_until":now+300_000,
            "windows":[{"id":"summary","period_seconds":604800,"reset_at":null,"reset_is_estimated":false,"remaining_fraction":remaining,"exhausted":false}]});
        sqlx::query("INSERT INTO upstream_quota_observations (upstream_account_id,tenant_id,credential_generation,config_revision,observation_json,valid_until) VALUES ($1,$2,$3,$4,$5,$6)")
            .bind(account).bind(group.tenant_id.to_string()).bind(generation).bind(revision).bind(observation.to_string()).bind(now+300_000).execute(&pool).await.unwrap();
    }
    (fixture, pool, group.tenant_id, high, low)
}

async fn paired_host_inventory(fixture: &ResilientRouteFixture) -> std::path::PathBuf {
    use crate::plugin::{
        PluginCapability,
        application::{ApplicationPlugins, PreinstalledInventory, PublishApplicationPlugin},
        lifecycle::{PluginGrant, manifest_digest},
    };
    use std::{collections::BTreeMap, os::unix::fs::PermissionsExt, path::PathBuf};

    let package = PathBuf::from(std::env::var_os("MTC_SOONEST_RESET_PACKAGE").unwrap());
    let root = package.canonicalize().unwrap().parent().unwrap().to_owned();
    let (manifest, identity) = tokio::task::spawn_blocking({
        let root = root.clone();
        let db = fixture.state.db.clone();
        move || {
            let runtime = PluginRuntime::load(root.to_str(), db).unwrap();
            let manifests = runtime.manifests();
            assert_eq!(manifests.len(), 1);
            assert_eq!(manifests[0].id, "mtc-soonest-reset");
            let identity = runtime.package_identities()["mtc-soonest-reset"].clone();
            (manifests.into_iter().next().unwrap(), identity)
        }
    })
    .await
    .unwrap();
    let approved_capabilities = vec![
        PluginCapability::GroupRoutingQuota,
        PluginCapability::QuotaResetCredit,
    ];
    assert_eq!(manifest.version, "1.2.0");
    assert_eq!(manifest.capabilities, approved_capabilities);
    let provenance = identity
        .provenance
        .as_ref()
        .expect("official install receipt");
    assert_eq!(provenance.format_version, 1);
    assert_eq!(
        provenance.source,
        "ghcr.io/memeloop-online/mtc-soonest-reset"
    );
    assert_eq!(
        provenance.digest,
        "sha256:2263b92e28f1677441c8a8b1d19e2611bc66f0d073b3d5785e7d395f6749b06d",
    );
    assert_eq!(provenance.signature_policy, "cosign-keyless");
    assert_eq!(
        identity.component_sha256.as_deref(),
        Some("sha256:69fd061eb91cd089f98320ce4710f228789f1dd7134785ae7711114135bc8ede"),
    );
    let inventory_id = "signed-soonest-reset";
    let inventory = BTreeMap::from([(
        inventory_id,
        PreinstalledInventory {
            root,
            grants: BTreeMap::from([(
                manifest.id.clone(),
                vec![PluginGrant {
                    version: manifest.version.clone(),
                    capabilities: approved_capabilities,
                    manifest_digest: manifest_digest(&manifest).unwrap(),
                    identity,
                }],
            )]),
        },
    )]);
    let inventory_file = fixture._directory.path().join("host-inventory.json");
    fs::write(&inventory_file, serde_json::to_vec(&inventory).unwrap()).unwrap();
    fs::set_permissions(&inventory_file, fs::Permissions::from_mode(0o444)).unwrap();
    let authority = ApplicationPlugins::from_inventory_file(
        fixture.state.db.clone(),
        inventory_file.clone(),
        &fixture.state.plugins,
    )
    .await
    .unwrap();
    let publication = authority
        .publish(
            PublishApplicationPlugin {
                inventory_id: inventory_id.to_owned(),
                expected_revision: 0,
            },
            "signed-soonest-reset-host-pair",
        )
        .await
        .unwrap();
    assert_eq!(publication.revision, 1);
    assert_eq!(publication.inventory_id, inventory_id);
    eprintln!(
        "host_pair inventory_revision=1 plugin=mtc-soonest-reset version=1.2.0 capabilities=group_routing_quota,quota_reset_credit"
    );
    inventory_file
}

async fn paired_host_settlement(
    fixture: &ResilientRouteFixture,
    pool: &sqlx::AnyPool,
    counts: [usize; 2],
) {
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let rows = sqlx::query(
                "SELECT q.status_code, q.upstream_account_id, q.input_tokens, q.output_tokens, q.cost_micros,
                   (SELECT COUNT(*) FROM ledger_entries l WHERE l.source=q.reservation_id AND l.key_id=q.key_id AND l.kind='usage') AS ledgers,
                   (SELECT COALESCE(-SUM(l.amount_micros),0) FROM ledger_entries l WHERE l.source=q.reservation_id AND l.key_id=q.key_id AND l.kind='usage') AS debited
                 FROM request_records q WHERE q.key_id=$1 AND q.completed_at IS NOT NULL",
            )
            .bind(fixture.key_id.to_string())
            .fetch_all(pool)
            .await
            .unwrap();
            assert!(rows.len() <= counts.iter().sum::<usize>());
            if rows.len() == counts.iter().sum::<usize>() {
                let mut accounted = [0, 0];
                let account_ids = fixture.accounts.iter().map(Uuid::to_string).collect::<Vec<_>>();
                for row in rows {
                    assert_eq!(row.get::<i64, _>("status_code"), 200);
                    assert_eq!(row.get::<i64, _>("input_tokens"), 2);
                    assert_eq!(row.get::<i64, _>("output_tokens"), 1);
                    assert_eq!(row.get::<i64, _>("ledgers"), 1);
                    let cost = row.get::<i64, _>("cost_micros");
                    assert!(cost > 0);
                    assert_eq!(row.get::<i64, _>("debited"), cost);
                    let account = row.get::<String, _>("upstream_account_id");
                    let index = account_ids.iter().position(|id| *id == account).unwrap();
                    accounted[index] += 1;
                }
                assert_eq!(accounted, counts);
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("real HTTP requests must finish with exactly one matching usage debit each");
}

#[tokio::test]
#[ignore = "requires the pinned signed fixture and two independently built release gateways"]
async fn wasmtime_signed_release_host_pair() {
    use std::path::{Path, PathBuf};

    let (fixture, pool, tenant_id, high, low) = remaining_quota_fixture().await;
    let inventory = paired_host_inventory(&fixture).await;
    let inventory_bytes = fs::read(&inventory).unwrap();
    let parent = PathBuf::from(std::env::var_os("MTC_PARENT_GATEWAY_BINARY").unwrap());
    let candidate = PathBuf::from(std::env::var_os("MTC_CANDIDATE_GATEWAY_BINARY").unwrap());
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(15))
        .build()
        .unwrap();
    let upstream_catalog = format!("{}/catalog", high.uri());
    let phases: [(&str, &Path, &[(&str, &str)], i64); 3] = [
        ("parent", &parent, &[("parent-session", "high"); 4], 1),
        (
            "candidate",
            &candidate,
            &[("parent-session", "high"), ("candidate-session", "low")],
            2,
        ),
        (
            "rollback-parent",
            &parent,
            &[
                ("parent-session", "high"),
                ("candidate-session", "low"),
                ("rollback-session", "low"),
            ],
            3,
        ),
    ];
    let mut counts = [0, 0];
    for (phase, binary, probes, expected_bindings) in phases {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        drop(listener);
        let mut gateway = tokio::process::Command::new(binary)
            .env_clear()
            .current_dir(fixture._directory.path())
            .args(["serve", "--role", "gateway"])
            .env("MTC_LISTEN", address.to_string())
            .env("MTC_DATABASE_URL", &fixture.database_url)
            .env("MTC_DATABASE_MAX_CONNECTIONS", "8")
            .env("MTC_KEY_PEPPER", &fixture.state.config.key_pepper)
            .env(
                "MTC_SERVICE_TOKEN",
                "diagnostic-paired-host-token-not-a-credential",
            )
            .env("MTC_ARCHIVE_BACKEND", "filesystem")
            .env(
                "MTC_ARCHIVE_PATH",
                fixture._directory.path().join("archive"),
            )
            .env(
                "MTC_RESPONSES_REQUEST_SPOOL_PATH",
                fixture._directory.path().join("request-spool"),
            )
            .env("MTC_PLUGIN_INVENTORY_FILE", &inventory)
            .env("MTC_ALLOW_OAUTH_LOOPBACK", "true")
            .env("MTC_PRICING_MODELS_DEV_URL", &upstream_catalog)
            .env("MTC_PRICING_LITELLM_URL", &upstream_catalog)
            .env("MTC_PRICING_OPENROUTER_URL", &upstream_catalog)
            .kill_on_drop(true)
            .spawn()
            .expect("start isolated release gateway");
        let pid = gateway.id().unwrap();
        let readiness = format!("http://{address}/readyz");
        let chat = format!("http://{address}/v1/chat/completions");
        tokio::time::timeout(Duration::from_secs(60), async {
            loop {
                assert!(
                    gateway.try_wait().unwrap().is_none(),
                    "{phase} exited at startup"
                );
                if let Ok(reply) = client.get(readiness.as_str()).send().await
                    && reply.status().is_success()
                    && let Ok(body) = reply.json::<Value>().await
                    && body["application_plugins"]["ready"] == true
                    && body["application_plugins"]["error"].is_null()
                    && body["application_plugins"]["revision"]["revision"] == 1
                    && body["application_plugins"]["revision"]["inventory_id"]
                        == "signed-soonest-reset"
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("release gateway must load the published signed inventory before traffic");
        for &(session, expected) in probes {
            let response = client
                .post(chat.as_str())
                .bearer_auth(&fixture.key)
                .header("x-mtc-conversation-id", session)
                .json(&json!({"model":fixture.model,
                    "messages":[{"role":"user","content":"probe"}],"stream":false}))
                .send()
                .await
                .unwrap();
            let status = response.status();
            let payload: Value = response.json().await.unwrap();
            assert_eq!(status, StatusCode::OK, "{phase} {session}: {payload}");
            assert_eq!(payload["id"], expected, "{phase} {session}");
            counts[if expected == "low" { 1 } else { 0 }] += 1;
        }
        for (index, upstream) in [&high, &low].into_iter().enumerate() {
            let arrivals = upstream.received_requests().await.unwrap();
            assert_eq!(
                arrivals
                    .iter()
                    .filter(|request| request.method.as_str() == "POST")
                    .count(),
                counts[index],
            );
        }
        paired_host_settlement(&fixture, &pool, counts).await;
        let bindings: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM group_allocation_sessions WHERE tenant_id=$1")
                .bind(tenant_id.to_string())
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(
            bindings, expected_bindings,
            "{phase} must apply the published plugin"
        );
        assert_eq!(fs::read(&inventory).unwrap(), inventory_bytes);
        assert!(
            gateway.try_wait().unwrap().is_none(),
            "{phase} exited after requests"
        );
        assert!(
            tokio::process::Command::new("/bin/kill")
                .args(["-TERM", &pid.to_string()])
                .status()
                .await
                .unwrap()
                .success()
        );
        assert!(
            tokio::time::timeout(Duration::from_secs(30), gateway.wait())
                .await
                .expect("release gateway must drain on SIGTERM")
                .unwrap()
                .success()
        );
        eprintln!(
            "host_pair phase={phase} pid={pid} requests={} high={} low={} settlements={} persisted_bindings={bindings}",
            counts.iter().sum::<usize>(),
            counts[0],
            counts[1],
            counts.iter().sum::<usize>(),
        );
        if phase == "parent" {
            let hour = unix_millis() / 3_600_000;
            for (account, requests) in
                [(fixture.accounts[0], 90_i64), (fixture.accounts[1], 10_i64)]
            {
                sqlx::query("INSERT INTO group_allocation_usage(tenant_id,account_id,hour_bucket,requests,tokens) VALUES($1,$2,$3,$4,$5) ON CONFLICT(tenant_id,account_id,hour_bucket) DO UPDATE SET requests=excluded.requests,tokens=excluded.tokens")
                    .bind(tenant_id.to_string()).bind(account.to_string()).bind(hour).bind(requests).bind(requests*1000).execute(&pool).await.unwrap();
            }
        }
    }
}
