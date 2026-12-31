use super::*;

const KEY: &[u8] = b"managed-proxy-fixture-key-32-bytes";
const PRIMARY: &str = "socks5h://10.20.30.40:1080";
const BACKUP: &str = "socks5h://10.20.30.41:1080";

fn input(label: &str, proxy: &str) -> MemberInput {
    MemberInput {
        id: None,
        label: label.into(),
        proxy_url: Some(proxy.into()),
    }
}

#[test]
fn member_identity_validation_and_service_dns_contract() {
    assert!(members(Vec::new(), &[]).is_err());
    let original = members(vec![input("primary", PRIMARY)], &[]).unwrap();
    assert!(
        members(
            vec![MemberInput {
                id: Some(Uuid::now_v7()),
                label: "unknown".into(),
                proxy_url: None
            }],
            &original
        )
        .is_err()
    );
    assert!(members(vec![input("first", PRIMARY), input("second", PRIMARY)], &[]).is_err());
    assert!(serde_json::from_value::<CreateGroup>(serde_json::json!({"tenant_external_id":"tenant","name":"group","members":[],"unexpected":true})).is_err());
    for address in [
        "socks5h://mihomo.egress.svc:1080",
        "socks5h://mihomo.egress.svc.cluster.local:1080",
    ] {
        crate::provider::validate_codex_proxy_url(address).unwrap();
    }
    for address in [
        "socks5h://public.example:1080",
        "socks5h://169.254.169.254:1080",
        "socks5h://127.0.0.1:1080",
        "socks5://mihomo.egress.svc:1080",
        "socks5h://fake.svc.cluster.local.attacker.example:1080",
    ] {
        assert!(crate::provider::validate_codex_proxy_url(address).is_err());
    }
}

#[test]
fn member_schema_requires_nonempty_without_a_count_cap() {
    let document: Value =
        serde_json::from_str(include_str!("../../../openapi/openapi.json")).unwrap();
    for schema in ["CreateTransportProxyGroup", "UpdateTransportProxyGroup"] {
        let members = &document["components"]["schemas"][schema]["properties"]["members"];
        assert_eq!(members["minItems"], 1);
        assert!(members.get("maxItems").is_none());
    }
}

async fn contract(database: &Database) {
    let tenant = format!("managed-proxy-{}", Uuid::now_v7());
    let account = database
        .create_upstream_account(
            CreateUpstreamAccountInput {
                tenant_external_id: tenant.clone(),
                name: "managed-proxy".into(),
                driver: "openai-codex".into(),
                config: serde_json::json!({"base_url":"https://chatgpt.com/backend-api/codex"}),
                credential: UpstreamCredential::OAuth {
                    access_token: "fixture-access".into(),
                    refresh_token: Some("fixture-refresh".into()),
                    expires_at: Some(i64::MAX),
                    header: "authorization".into(),
                    prefix: "Bearer ".into(),
                    adapter_state: None,
                    proxy_url: Some(PRIMARY.into()),
                    proxy_network_scope: Some(crate::network::OutboundScope::Private),
                },
                oauth_session_id: None,
                oauth_driver: None,
                oauth_refresh_url: None,
            },
            KEY,
        )
        .await
        .unwrap();
    let group = database
        .create_transport_group(
            CreateGroup {
                tenant_external_id: tenant.clone(),
                name: "egress".into(),
                members: vec![input("first", PRIMARY), input("second", BACKUP)],
                probe_url: None,
                probe_attempts: None,
            },
            None,
            KEY,
        )
        .await
        .unwrap();
    assert_eq!(group["members"][0]["host"], "10.20.30.40");
    assert_eq!(group["members"][0]["port"], 1080);
    assert!(group["probe_url"].is_null());
    assert_eq!(group["probe_attempts"], 2);
    assert_eq!(group["members"][0]["proxy_url"], PRIMARY);
    let unrelated = database
        .create_transport_group(
            CreateGroup {
                tenant_external_id: tenant.clone(),
                name: "revision-gap".into(),
                members: vec![input("primary", PRIMARY)],
                probe_url: None,
                probe_attempts: None,
            },
            None,
            KEY,
        )
        .await
        .unwrap();
    database
        .delete_transport_group(
            Uuid::parse_str(unrelated["id"].as_str().unwrap()).unwrap(),
            DeleteGroup {
                tenant_external_id: tenant.clone(),
                expected_version: 1,
            },
            None,
        )
        .await
        .unwrap();
    let id = Uuid::parse_str(group["id"].as_str().unwrap()).unwrap();
    let primary = Uuid::parse_str(group["members"][0]["id"].as_str().unwrap()).unwrap();
    let backup = Uuid::parse_str(group["members"][1]["id"].as_str().unwrap()).unwrap();
    assert!(matches!(
        database.get_transport_group(id, "other-tenant", KEY).await,
        Err(AppError::NotFound)
    ));
    let binding = database
        .bind_transport_group(
            account.id,
            BindGroup {
                tenant_external_id: tenant.clone(),
                group_id: id,
                expected_group_version: 1,
                initial_member_id: primary,
                expected_binding_version: 0,
                expected_credential_generation: account.credential_generation,
                expected_updated_at: account.updated_at,
            },
            None,
            KEY,
        )
        .await
        .unwrap();
    assert_eq!(binding["binding_version"], 1);
    let runtime = TransportProxyGroups::parse("[]", KEY).unwrap();
    let (bound_account, bound_credential) = database
        .upstream_account_with_credential(account.id, KEY)
        .await
        .unwrap();
    assert_ne!(
        bound_account.config[CONFIG_KEY]["selection_version"],
        bound_account.credential_generation
    );
    assert!(
        runtime
            .select_config(
                account.id,
                bound_account.credential_generation,
                &bound_credential,
                &bound_account.config
            )
            .is_err()
    );
    runtime
        .synchronize_managed_for_test(&database.pool)
        .await
        .unwrap();
    let first = runtime
        .select_config(
            account.id,
            bound_account.credential_generation,
            &bound_credential,
            &bound_account.config,
        )
        .unwrap();
    assert_eq!(first.credential.proxy().unwrap().0, PRIMARY);
    let first_egress = first.egress_snapshot().unwrap();
    assert_eq!(first_egress.group_name.as_deref(), Some("egress"));
    assert_eq!(first_egress.member_name.as_deref(), Some("first"));
    assert_eq!(
        serde_json::to_value(&first_egress).unwrap()["host"],
        "10.20.30.40"
    );
    assert!(first.advance_after_connect_failure(&[0]).unwrap());
    runtime
        .synchronize_managed_for_test(&database.pool)
        .await
        .unwrap();
    let fingerprint: String = sqlx::query_scalar(
        "SELECT group_fingerprint FROM upstream_transport_proxy_selections WHERE account_id = $1",
    )
    .bind(account.id.to_string())
    .fetch_one(&database.pool)
    .await
    .unwrap();
    let refreshed_account = database
        .rotate_upstream_credential(
            account.id,
            bound_credential.clone(),
            &format!("fixture-{}", Uuid::now_v7()),
            KEY,
        )
        .await
        .unwrap();
    runtime
        .synchronize_managed_for_test(&database.pool)
        .await
        .unwrap();
    let refreshed_fingerprint: String = sqlx::query_scalar(
        "SELECT group_fingerprint FROM upstream_transport_proxy_selections WHERE account_id = $1",
    )
    .bind(account.id.to_string())
    .fetch_one(&database.pool)
    .await
    .unwrap();
    assert_eq!(fingerprint, refreshed_fingerprint);
    assert_eq!(first.egress_snapshot().unwrap(), first_egress);
    let later = runtime
        .select_config(
            account.id,
            refreshed_account.credential_generation,
            &bound_credential,
            &bound_account.config,
        )
        .unwrap();
    assert_eq!(
        later.egress_snapshot().unwrap().member_name.as_deref(),
        Some("second")
    );
    assert_eq!(
        refreshed_account.config[CONFIG_KEY],
        bound_account.config[CONFIG_KEY]
    );
    let cold_pod = TransportProxyGroups::parse("[]", KEY).unwrap();
    cold_pod.refresh_managed(&database.pool).await.unwrap();
    assert_eq!(
        cold_pod
            .select_config(
                account.id,
                refreshed_account.credential_generation,
                &bound_credential,
                &bound_account.config
            )
            .unwrap()
            .credential
            .proxy()
            .unwrap()
            .0,
        BACKUP
    );
    assert_eq!(
        binding["credential_generation"],
        account.credential_generation + 1
    );
    assert!(matches!(
        database
            .rotate_codex_transport_proxy(
                account.id,
                &tenant,
                BACKUP.into(),
                binding["updated_at"].as_i64().unwrap(),
                binding["credential_generation"].as_i64().unwrap(),
                "bypass",
                None,
                KEY
            )
            .await,
        Err(AppError::ProxyGroupConflict("proxy_group_in_use"))
    ));
    let unchanged = |replacement| UpdateGroup {
        tenant_external_id: tenant.clone(),
        expected_version: 1,
        name: "egress".into(),
        members: vec![MemberInput {
            id: Some(backup),
            label: "second".into(),
            proxy_url: None,
        }],
        replacement_member_id: replacement,
        probe_url: Some("https://example.com/probe".into()),
        probe_attempts: Some(3),
    };
    assert!(
        database
            .update_transport_group(id, unchanged(Some(Uuid::now_v7())), None, KEY)
            .await
            .is_err()
    );
    assert_eq!(
        database
            .get_transport_group(id, &tenant, KEY)
            .await
            .unwrap()["version"],
        1
    );
    database
        .update_transport_group(id, unchanged(None), None, KEY)
        .await
        .unwrap();
    let probed = database
        .get_transport_group(id, &tenant, KEY)
        .await
        .unwrap();
    assert_eq!(probed["probe_url"], "https://example.com/probe");
    assert_eq!(probed["probe_attempts"], 3);
    assert!(matches!(
        database
            .update_transport_group(id, unchanged(Some(backup)), None, KEY)
            .await,
        Err(AppError::ProxyGroupConflict("proxy_group_version_conflict"))
    ));
    let binding = database
        .get_transport_binding(account.id, &tenant)
        .await
        .unwrap();
    assert_eq!(binding["initial_member_id"], backup.to_string());
    assert_eq!(binding["group_version"], 2);
    let (edited_account, edited_credential) = database
        .upstream_account_with_credential(account.id, KEY)
        .await
        .unwrap();
    assert!(
        runtime
            .select_config(
                account.id,
                edited_account.credential_generation,
                &edited_credential,
                &edited_account.config
            )
            .is_err()
    );
    runtime
        .synchronize_managed_for_test(&database.pool)
        .await
        .unwrap();
    assert!(
        runtime
            .select_config(
                account.id,
                bound_account.credential_generation,
                &bound_credential,
                &bound_account.config
            )
            .is_err()
    );
    assert_eq!(
        runtime
            .select_config(
                account.id,
                edited_account.credential_generation,
                &edited_credential,
                &edited_account.config
            )
            .unwrap()
            .credential
            .proxy()
            .unwrap()
            .0,
        BACKUP
    );
    assert_eq!(first.credential.proxy().unwrap().0, PRIMARY);
    assert!(!first.advance_after_connect_failure(&[0]).unwrap());
    let cold_after_edit = TransportProxyGroups::parse("[]", KEY).unwrap();
    cold_after_edit
        .refresh_managed(&database.pool)
        .await
        .unwrap();
    assert_eq!(
        cold_after_edit
            .select_config(
                account.id,
                edited_account.credential_generation,
                &edited_credential,
                &edited_account.config
            )
            .unwrap()
            .credential
            .proxy()
            .unwrap()
            .0,
        BACKUP
    );
    let (binding, backup) =
        final_members_contract(database, &runtime, account.id, id, &tenant).await;
    let group_version = binding["group_version"].as_i64().unwrap();
    let unbound = database
        .unbind_transport_group(
            account.id,
            UnbindGroup {
                tenant_external_id: tenant.clone(),
                expected_group_version: group_version,
                expected_binding_version: 1,
                expected_credential_generation: binding["credential_generation"].as_i64().unwrap(),
                expected_updated_at: binding["updated_at"].as_i64().unwrap(),
                single_proxy_member_id: backup,
            },
            None,
            KEY,
        )
        .await
        .unwrap();
    assert_eq!(unbound["binding_version"], 2);
    assert!(unbound["group_id"].is_null());
    let (snapshot, credential) = database
        .upstream_account_with_credential(account.id, KEY)
        .await
        .unwrap();
    assert_eq!(credential.proxy().unwrap().0, BACKUP);
    assert_eq!(snapshot.config[CONFIG_KEY]["binding_version"], 2);
    let legacy = TransportProxyGroups::parse(
        &serde_json::json!([{"account_id":account.id,"version":999,"proxies":[PRIMARY,BACKUP]}])
            .to_string(),
        KEY,
    )
    .unwrap();
    // Unbind now retains the selected exit as an authoritative manual policy.
    // A cold legacy-only reader must not bypass that policy via its credential.
    assert!(
        legacy
            .select_config(
                account.id,
                snapshot.credential_generation,
                &credential,
                &snapshot.config,
            )
            .is_err()
    );
    legacy
        .synchronize_managed_for_test(&database.pool)
        .await
        .unwrap();
    let selection = legacy
        .select_config(
            account.id,
            snapshot.credential_generation,
            &credential,
            &snapshot.config,
        )
        .unwrap();
    assert_eq!(selection.credential.proxy().unwrap().0, BACKUP);
    assert_eq!(selection.egress_snapshot().unwrap().member_id, Some(backup));
    database
        .delete_transport_group(
            id,
            DeleteGroup {
                tenant_external_id: tenant,
                expected_version: group_version,
            },
            None,
        )
        .await
        .unwrap();
    let audits: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM transport_proxy_management_audit WHERE resource_id = $1",
    )
    .bind(account.id.to_string())
    .fetch_one(&database.pool)
    .await
    .unwrap();
    assert_eq!(audits, 2);
}

async fn final_members_contract(
    database: &Database,
    runtime: &TransportProxyGroups,
    account_id: Uuid,
    group_id: Uuid,
    tenant: &str,
) -> (Value, Uuid) {
    let mut group = database
        .get_transport_group(group_id, tenant, KEY)
        .await
        .unwrap();
    let mut binding = database
        .get_transport_binding(account_id, tenant)
        .await
        .unwrap();
    for stage in 0..4 {
        let (account, credential) = database
            .upstream_account_with_credential(account_id, KEY)
            .await
            .unwrap();
        let before = runtime
            .select_config(
                account_id,
                account.credential_generation,
                &credential,
                &account.config,
            )
            .unwrap();
        let before_proxy = before.credential.proxy().unwrap().0.to_owned();
        if stage == 1 {
            assert!(before.advance_after_connect_failure(&[1]).unwrap());
            runtime
                .synchronize_managed_for_test(&database.pool)
                .await
                .unwrap();
        }
        let final_members = match stage {
            0 => serde_json::json!([
                {"label": "new first", "proxy_url": PRIMARY},
                {"id": group["members"][0]["id"], "label": "retained selected"}
            ]),
            1 => serde_json::json!([
                {"label": "new initial", "proxy_url": "socks5h://10.20.30.42:1080"},
                {"id": group["members"][0]["id"], "label": "retained selected"}
            ]),
            2 => serde_json::json!([
                {"id": group["members"][0]["id"], "label": "retained initial"},
                {"id": group["members"][1]["id"], "label": "changed selected",
                 "proxy_url": "socks5h://10.20.30.43:1080"}
            ]),
            _ => serde_json::json!([
                {"label": "all new first", "proxy_url": BACKUP},
                {"label": "all new second", "proxy_url": PRIMARY}
            ]),
        };
        let update = serde_json::json!({
            "tenant_external_id": tenant,
            "expected_version": group["version"],
            "name": "final members",
            "members": final_members
        });
        let saved = database
            .update_transport_group(
                group_id,
                serde_json::from_value(update.clone()).unwrap(),
                None,
                KEY,
            )
            .await
            .unwrap();
        assert_eq!(
            saved["version"].as_i64().unwrap(),
            group["version"].as_i64().unwrap() + 1
        );
        assert!(matches!(
            database
                .update_transport_group(
                    group_id,
                    serde_json::from_value(update).unwrap(),
                    None,
                    KEY
                )
                .await,
            Err(AppError::ProxyGroupConflict("proxy_group_version_conflict"))
        ));
        let current = database
            .get_transport_binding(account_id, tenant)
            .await
            .unwrap();
        assert_eq!(current["binding_version"], binding["binding_version"]);
        assert_eq!(
            current["credential_generation"].as_i64().unwrap(),
            binding["credential_generation"].as_i64().unwrap() + 1
        );
        assert_eq!(current["group_version"], saved["version"]);
        let initial_index = usize::from(stage == 0);
        let selected_index = usize::from(stage < 2);
        assert_eq!(
            current["initial_member_id"],
            saved["members"][initial_index]["id"]
        );
        if stage < 2 {
            assert_eq!(saved["members"][1]["id"], group["members"][0]["id"]);
        } else if stage == 3 {
            for member in saved["members"].as_array().unwrap() {
                assert!(
                    group["members"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .all(|old| old["id"] != member["id"])
                );
            }
        }
        let (updated_account, updated_credential) = database
            .upstream_account_with_credential(account_id, KEY)
            .await
            .unwrap();
        runtime
            .synchronize_managed_for_test(&database.pool)
            .await
            .unwrap();
        let cold = TransportProxyGroups::parse("[]", KEY).unwrap();
        cold.refresh_managed(&database.pool).await.unwrap();
        for reader in [runtime, &cold] {
            let selected = reader
                .select_config(
                    account_id,
                    updated_account.credential_generation,
                    &updated_credential,
                    &updated_account.config,
                )
                .unwrap()
                .egress_snapshot()
                .unwrap();
            assert_eq!(
                selected.member_id.unwrap().to_string(),
                saved["members"][selected_index]["id"].as_str().unwrap()
            );
        }
        assert_eq!(before.credential.proxy().unwrap().0, before_proxy);
        group = saved;
        binding = current;
    }
    assert!(
        database
            .update_transport_group(
                group_id,
                serde_json::from_value(serde_json::json!({
                    "tenant_external_id": tenant,
                    "expected_version": group["version"],
                    "name": "empty",
                    "members": []
                }))
                .unwrap(),
                None,
                KEY
            )
            .await
            .is_err()
    );
    assert_eq!(
        database
            .get_transport_group(group_id, tenant, KEY)
            .await
            .unwrap(),
        group
    );
    let selected = Uuid::parse_str(group["members"][0]["id"].as_str().unwrap()).unwrap();
    (binding, selected)
}

#[tokio::test]
async fn sqlite_management_transaction_and_tombstone_contract() {
    let directory = tempfile::tempdir().unwrap();
    let database = Database::connect(&format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("management.db").display()
    ))
    .await
    .unwrap();
    database.migrate().await.unwrap();
    contract(&database).await;
    large_group_contract(&database).await;
    generic_oauth_group_contract(&database).await;
    database.migrate().await.unwrap();
}

#[tokio::test]
async fn postgres_management_transaction_and_tombstone_contract() {
    let Ok(url) = std::env::var("MTC_TEST_POSTGRES_URL") else {
        return;
    };
    let database = Database::connect(&url).await.unwrap();
    database.migrate().await.unwrap();
    contract(&database).await;
    large_group_contract(&database).await;
    generic_oauth_group_contract(&database).await;
}

async fn large_group_contract(database: &Database) {
    let external = format!("large-proxy-{}", Uuid::now_v7());
    let account = database
        .create_upstream_account(
            CreateUpstreamAccountInput {
                tenant_external_id: external.clone(),
                name: "large-group".into(),
                driver: "openai-codex".into(),
                config: serde_json::json!({"base_url":"https://chatgpt.com/backend-api/codex"}),
                credential: UpstreamCredential::OAuth {
                    access_token: "fixture".into(),
                    refresh_token: None,
                    expires_at: None,
                    header: "authorization".into(),
                    prefix: "Bearer ".into(),
                    adapter_state: None,
                    proxy_url: Some(PRIMARY.into()),
                    proxy_network_scope: Some(crate::network::OutboundScope::Private),
                },
                oauth_session_id: None,
                oauth_driver: None,
                oauth_refresh_url: None,
            },
            KEY,
        )
        .await
        .unwrap();
    let group = database
        .create_transport_group(
            CreateGroup {
                tenant_external_id: external.clone(),
                name: "large-group".into(),
                members: (0..6)
                    .map(|index| {
                        input(
                            &format!("exit-{index}"),
                            &format!("socks5h://10.20.31.{}:1080", index + 1),
                        )
                    })
                    .collect(),
                probe_url: None,
                probe_attempts: None,
            },
            None,
            KEY,
        )
        .await
        .unwrap();
    let group_id = Uuid::parse_str(group["id"].as_str().unwrap()).unwrap();
    let initial = Uuid::parse_str(group["members"][5]["id"].as_str().unwrap()).unwrap();
    assert_eq!(group["members"].as_array().unwrap().len(), 6);
    assert_eq!(
        database
            .get_transport_group(group_id, &external, KEY)
            .await
            .unwrap(),
        group
    );
    assert!(matches!(
        database
            .get_transport_group(group_id, "other-tenant", KEY)
            .await,
        Err(AppError::NotFound)
    ));
    database
        .bind_transport_group(
            account.id,
            BindGroup {
                tenant_external_id: external.clone(),
                group_id,
                expected_group_version: 1,
                initial_member_id: initial,
                expected_binding_version: 0,
                expected_credential_generation: account.credential_generation,
                expected_updated_at: account.updated_at,
            },
            None,
            KEY,
        )
        .await
        .unwrap();
    let runtime = TransportProxyGroups::parse("[]", KEY).unwrap();
    runtime
        .synchronize_managed_for_test(&database.pool)
        .await
        .unwrap();
    let (bound, credential) = database
        .upstream_account_with_credential(account.id, KEY)
        .await
        .unwrap();
    let selected = runtime
        .select_config(
            account.id,
            bound.credential_generation,
            &credential,
            &bound.config,
        )
        .unwrap();
    assert_eq!(selected.member_index(), Some(5));
    assert_eq!(
        selected.credential.proxy().unwrap().0,
        "socks5h://10.20.31.6:1080"
    );
    runtime
        .synchronize_managed_for_test(&database.pool)
        .await
        .unwrap();
    let mut retained = group["members"]
        .as_array()
        .unwrap()
        .iter()
        .map(|member| serde_json::json!({"id":member["id"],"label":member["label"]}))
        .collect::<Vec<_>>();
    retained.reverse();
    retained.push(serde_json::json!({"label":"seventh","proxy_url":"socks5h://10.20.31.7:1080"}));
    let update = serde_json::json!({"tenant_external_id":external,
        "expected_version":1,"name":"large-group","members":retained});
    let updated = database
        .update_transport_group(
            group_id,
            serde_json::from_value(update.clone()).unwrap(),
            None,
            KEY,
        )
        .await
        .unwrap();
    assert_eq!(updated["members"].as_array().unwrap().len(), 7);
    assert!(matches!(
        database
            .update_transport_group(group_id, serde_json::from_value(update).unwrap(), None, KEY)
            .await,
        Err(AppError::ProxyGroupConflict("proxy_group_version_conflict"))
    ));
    runtime
        .synchronize_managed_for_test(&database.pool)
        .await
        .unwrap();
    let (bound, credential) = database
        .upstream_account_with_credential(account.id, KEY)
        .await
        .unwrap();
    let selected = runtime
        .select_config(
            account.id,
            bound.credential_generation,
            &credential,
            &bound.config,
        )
        .unwrap();
    assert_eq!(selected.egress_snapshot().unwrap().member_id, Some(initial));
    for _ in 0..5 {
        assert!(runtime.advance_sticky_after_probe(account.id));
    }
    runtime
        .synchronize_managed_for_test(&database.pool)
        .await
        .unwrap();
    let cold = TransportProxyGroups::parse("[]", KEY).unwrap();
    cold.synchronize_managed_for_test(&database.pool)
        .await
        .unwrap();
    for reader in [&runtime, &cold] {
        let selected = reader
            .select_config(
                account.id,
                bound.credential_generation,
                &credential,
                &bound.config,
            )
            .unwrap();
        assert_eq!(selected.member_index(), Some(5));
        assert_eq!(
            selected.credential.proxy().unwrap().0,
            "socks5h://10.20.31.1:1080"
        );
    }
    let selection = database
        .get_transport_binding(account.id, &external)
        .await
        .unwrap();
    database
        .unbind_transport_group(
            account.id,
            UnbindGroup {
                tenant_external_id: external.clone(),
                expected_group_version: 2,
                expected_binding_version: selection["binding_version"].as_i64().unwrap(),
                expected_credential_generation: bound.credential_generation,
                expected_updated_at: bound.updated_at,
                single_proxy_member_id: initial,
            },
            None,
            KEY,
        )
        .await
        .unwrap();
    database
        .delete_transport_group(
            group_id,
            DeleteGroup {
                tenant_external_id: external.clone(),
                expected_version: 2,
            },
            None,
        )
        .await
        .unwrap();
    assert!(matches!(
        database.get_transport_group(group_id, &external, KEY).await,
        Err(AppError::NotFound)
    ));
}

async fn generic_oauth_group_contract(database: &Database) {
    let external = format!("generic-proxy-{}", Uuid::now_v7());
    let account_input = |name: &str| CreateUpstreamAccountInput {
        tenant_external_id: external.clone(),
        name: name.into(),
        driver: "fixture-generic-oauth".into(),
        config: serde_json::json!({"base_url":"https://api.example.com"}),
        credential: UpstreamCredential::OAuth {
            access_token: "fixture-access".into(),
            refresh_token: Some("fixture-refresh".into()),
            expires_at: Some(i64::MAX),
            header: "authorization".into(),
            prefix: "Bearer ".into(),
            adapter_state: Some(serde_json::json!({"authorization_code": {
                "adapter":{"api_version":"oauth-adapter-v1","flow_kind":"authorization_code_pkce","login_url":"https://api.example.com/authorize","poll_url":"https://api.example.com/token","refresh_url":"https://api.example.com/token"},
                "client_id":"fixture-client", "client_secret":null,
                "refresh_url":"https://api.example.com/token", "network_scope":"public"
            }})),
            proxy_url: Some(PRIMARY.into()),
            proxy_network_scope: Some(crate::network::OutboundScope::Private),
        },
        oauth_session_id: None,
        oauth_driver: Some(crate::oauth::authorization_code::FLOW.into()),
        oauth_refresh_url: Some("https://api.example.com/token".into()),
    };
    let source = database
        .create_upstream_account(account_input("source"), KEY)
        .await
        .unwrap();
    let group = database
        .create_transport_group(
            CreateGroup {
                tenant_external_id: external.clone(),
                name: "generic-egress".into(),
                members: vec![input("primary", PRIMARY), input("backup", BACKUP)],
                probe_url: None,
                probe_attempts: None,
            },
            None,
            KEY,
        )
        .await
        .unwrap();
    let group_id: Uuid = serde_json::from_value(group["id"].clone()).unwrap();
    let primary: Uuid = serde_json::from_value(group["members"][0]["id"].clone()).unwrap();
    let backup: Uuid = serde_json::from_value(group["members"][1]["id"].clone()).unwrap();
    let reference = OAuthGroupReference {
        group_id,
        expected_group_version: 1,
        initial_member_id: primary,
    };
    assert!(
        database
            .snapshot_oauth_transport_group(reference.clone(), "other-tenant", None, KEY)
            .await
            .is_err()
    );
    assert!(
        database
            .snapshot_oauth_transport_group(
                OAuthGroupReference {
                    expected_group_version: 2,
                    ..reference.clone()
                },
                &external,
                None,
                KEY
            )
            .await
            .is_err()
    );
    assert!(
        database
            .snapshot_oauth_transport_group(
                OAuthGroupReference {
                    initial_member_id: Uuid::now_v7(),
                    ..reference.clone()
                },
                &external,
                None,
                KEY
            )
            .await
            .is_err()
    );
    let snapshot = database
        .snapshot_oauth_transport_group(reference.clone(), &external, None, KEY)
        .await
        .unwrap();
    let mut wrong_proxy = account_input("wrong-proxy");
    wrong_proxy.credential = wrong_proxy
        .credential
        .with_transport_proxy(BACKUP.into())
        .unwrap();
    assert!(
        database
            .create_upstream_account_with_transport(wrong_proxy, Some(&snapshot), KEY)
            .await
            .is_err()
    );
    let created = database
        .create_upstream_account_with_transport(account_input("login"), Some(&snapshot), KEY)
        .await
        .unwrap();
    let binding = database
        .get_transport_binding(created.id, &external)
        .await
        .unwrap();
    assert_eq!(binding["group_id"], group["id"]);
    assert_eq!(binding["binding_version"], 1);
    assert_eq!(created.credential_generation, 1);
    let groups = TransportProxyGroups::parse("[]", KEY).unwrap();
    groups
        .synchronize_managed_for_test(&database.pool)
        .await
        .unwrap();
    let (account, credential) = database
        .upstream_account_with_credential(created.id, KEY)
        .await
        .unwrap();
    let selected = groups
        .select_config(
            account.id,
            account.credential_generation,
            &credential,
            &account.config,
        )
        .unwrap();
    selected.advance_after_connect_failure(&[0]).unwrap();
    let selected = groups
        .select_config(
            account.id,
            account.credential_generation,
            &credential,
            &account.config,
        )
        .unwrap();
    assert_eq!(selected.credential.proxy().unwrap().0, BACKUP);
    assert_eq!(credential.proxy().unwrap().0, PRIMARY);
    let stamp: BindingStamp = serde_json::from_value(account.config[CONFIG_KEY].clone()).unwrap();
    let reauth = database
        .snapshot_oauth_transport_group_selected(
            reference.clone(),
            &external,
            Some((created.id, stamp)),
            selected.credential.proxy().map(|(proxy, _)| proxy),
            KEY,
        )
        .await
        .unwrap();
    assert_eq!(reauth.reference.initial_member_id, primary);
    assert_eq!(reauth.proxy_url, PRIMARY);
    assert_eq!(reauth.selected_member_id, backup);
    assert_eq!(reauth.selected_proxy_url, BACKUP);
    reauth.validate_proxy(selected.credential.proxy()).unwrap();
    assert!(reauth.validate_proxy(credential.proxy()).is_err());
    let mut mismatched_member = reauth.clone();
    mismatched_member.selected_member_id = primary;
    assert!(
        database
            .validate_oauth_transport_group(&mismatched_member, KEY)
            .await
            .is_err()
    );
    assert_oauth_snapshot_cannot_arm(database, &mismatched_member).await;
    let mut removed_member = reauth.clone();
    removed_member.selected_member_id = Uuid::now_v7();
    assert!(
        database
            .validate_oauth_transport_group(&removed_member, KEY)
            .await
            .is_err()
    );
    assert_oauth_snapshot_cannot_arm(database, &removed_member).await;
    assert_eq!(
        groups
            .select_config(
                account.id,
                account.credential_generation,
                &credential,
                &account.config
            )
            .unwrap()
            .credential
            .proxy()
            .unwrap()
            .0,
        BACKUP
    );
    database
        .bind_transport_group(
            source.id,
            BindGroup {
                tenant_external_id: external.clone(),
                group_id,
                expected_group_version: 1,
                initial_member_id: primary,
                expected_binding_version: 0,
                expected_credential_generation: source.credential_generation,
                expected_updated_at: source.updated_at,
            },
            None,
            KEY,
        )
        .await
        .unwrap();
    database
        .validate_oauth_transport_group(&reauth, KEY)
        .await
        .unwrap();
    database
        .unbind_transport_group(
            account.id,
            UnbindGroup {
                tenant_external_id: external.clone(),
                expected_group_version: 1,
                expected_binding_version: 1,
                expected_credential_generation: account.credential_generation,
                expected_updated_at: account.updated_at,
                single_proxy_member_id: backup,
            },
            None,
            KEY,
        )
        .await
        .unwrap();
    assert!(
        database
            .validate_oauth_transport_group(&reauth, KEY)
            .await
            .is_err()
    );
    database
        .update_transport_group(
            group_id,
            UpdateGroup {
                tenant_external_id: external.clone(),
                expected_version: 1,
                name: "generic-egress".into(),
                members: vec![
                    MemberInput {
                        id: Some(primary),
                        label: "primary".into(),
                        proxy_url: None,
                    },
                    MemberInput {
                        id: Some(backup),
                        label: "backup".into(),
                        proxy_url: None,
                    },
                ],
                replacement_member_id: None,
                probe_url: None,
                probe_attempts: None,
            },
            None,
            KEY,
        )
        .await
        .unwrap();
    assert!(
        database
            .validate_oauth_transport_group(&snapshot, KEY)
            .await
            .is_err()
    );
    assert_oauth_snapshot_cannot_arm(database, &snapshot).await;
    assert!(
        database
            .create_upstream_account_with_transport(
                account_input("stale-login"),
                Some(&snapshot),
                KEY
            )
            .await
            .is_err()
    );
    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM upstream_accounts a JOIN tenants t ON t.id = a.tenant_id WHERE t.external_id = $1 AND a.name IN ('wrong-proxy', 'stale-login')")
        .bind(external).fetch_one(&database.pool).await.unwrap();
    assert_eq!(count, 0);
}

async fn assert_oauth_snapshot_cannot_arm(database: &Database, snapshot: &OAuthGroupSnapshot) {
    let reference = OAuthLoginSessionReference {
        session_id: Uuid::now_v7(),
        flow_kind: crate::oauth::authorization_code::FLOW.into(),
        tenant_external_id: snapshot.tenant_external_id.clone(),
        operator_service_id: None,
        expires_at: unix_millis() + 60_000,
    };
    let now = unix_millis();
    database
        .begin_oauth_login_session(BeginOAuthLoginSession {
            session_id: reference.session_id,
            flow_kind: reference.flow_kind.clone(),
            tenant_external_id: reference.tenant_external_id.clone(),
            operator_service_id: None,
            state_ciphertext: "fixture-unarmed".into(),
            next_poll_at: now,
            expires_at: reference.expires_at,
        })
        .await
        .unwrap();
    let OAuthLoginClaim::Claimed { lease_owner, .. } = database
        .claim_oauth_login_poll(&reference, now, 1)
        .await
        .unwrap()
    else {
        panic!("initial lease")
    };
    for _ in 0..2 {
        assert!(
            database
                .replace_oauth_login_poll_state_with_transport(
                    reference.session_id,
                    lease_owner,
                    "fixture-armed".into(),
                    Some(snapshot),
                    KEY
                )
                .await
                .is_err()
        );
    }
    let ciphertext: String =
        sqlx::query_scalar("SELECT state_ciphertext FROM oauth_login_sessions WHERE id = $1")
            .bind(reference.session_id.to_string())
            .fetch_one(&database.pool)
            .await
            .unwrap();
    assert_eq!(ciphertext, "fixture-unarmed");
}
