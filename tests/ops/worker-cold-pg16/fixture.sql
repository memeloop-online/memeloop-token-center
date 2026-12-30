CREATE TEMP TABLE sample ON COMMIT DROP AS
SELECT n, md5('tenant:' || n)::uuid::text AS tid, md5('key:' || n)::uuid::text AS kid,
       1690000000000::bigint + n AS at_ms
FROM generate_series(1, :population) n;

INSERT INTO tenants(id, external_id, created_at, updated_at)
SELECT tid, 'synthetic:' || n, at_ms, at_ms FROM sample;
INSERT INTO key_records(id, tenant_id, principal_id, account_id, alias, currency, policy_json,
                        status, credential_generation, created_at, updated_at, issued_key_ciphertext)
SELECT kid, tid, tid, tid, 'lab', 'USD', '{}', 'active', 1, at_ms, at_ms,
       CASE WHEN n <= 4 THEN 'synthetic' END FROM sample;
INSERT INTO credential_rotation_replays
SELECT kid, 'key', kid, 'lab', CASE WHEN n <= 4 THEN 'synthetic' END, at_ms+86400000, at_ms FROM sample;
INSERT INTO usage_reservations(id,account_id,key_id,price_id,reserved_micros,reserved_tokens,
                               rate_window_start,status,created_at,enforcement_mode)
SELECT kid,tid,kid,tid,0,0,at_ms,'settled',at_ms,'metered_unlimited' FROM sample;
INSERT INTO metered_usage_projection_outbox(reservation_id,account_id,key_id,actual_micros,created_at,projected_at)
SELECT kid,tid,kid,1,at_ms,CASE WHEN n>4 THEN at_ms+1 END FROM sample;

-- ADD_UPSTREAMS
CREATE TEMP TABLE suppliers ON COMMIT DROP AS
SELECT n, tid, at_ms, slot, md5('account:' || n || ':' || slot)::uuid::text AS aid,
       (n%5=4 AND slot=1) AS oauth
FROM sample CROSS JOIN LATERAL generate_series(1, CASE WHEN n%5<2 THEN 0 WHEN n%5=4 THEN 3 ELSE 1 END) slot;
INSERT INTO upstream_accounts(id,tenant_id,name,driver,auth_kind,config_json,status,credential_generation,
                              oauth_session_id,created_at,updated_at,oauth_driver,oauth_refresh_url)
SELECT aid,tid,'s-'||slot,CASE WHEN oauth THEN 'openai-codex' ELSE 'openai-compatible' END,
       CASE WHEN oauth THEN 'oauth' ELSE 'api_key' END,'{}','active',1,
       CASE WHEN oauth THEN aid END,at_ms,at_ms,CASE WHEN oauth THEN 'openai-codex' END,
       CASE WHEN oauth THEN 'https://example.invalid/lab' END FROM suppliers;
INSERT INTO upstream_credentials(id,upstream_account_id,generation,credential_ciphertext,expires_at,created_at)
SELECT aid,aid,1,'synthetic',CASE WHEN oauth THEN
         CASE WHEN n%10000=4 THEN 1699999999000 ELSE 1700003600000 END END,1699999990000 FROM suppliers;
INSERT INTO model_routes(id,tenant_id,public_model,upstream_account_id,upstream_model,protocol,
                         priority,enabled,created_at,updated_at)
SELECT aid,tid,'lab',aid,'lab','openai-chat',slot,1,at_ms,at_ms FROM suppliers WHERE n NOT IN (4,9,14);
INSERT INTO model_route_upstream_accounts(tenant_id,model_route_id,upstream_account_id,upstream_model,
                                          created_at,catalog_policy)
SELECT tenant_id,id,upstream_account_id,upstream_model,created_at,'explicit_custom' FROM model_routes;
INSERT INTO route_groups(id,tenant_id,name,normalized_name,created_at,updated_at,routing_strategy)
SELECT aid,tid,'lab','lab',at_ms,at_ms,'{"plugin_id":"lab"}' FROM suppliers WHERE oauth AND n%1000=19;
INSERT INTO model_route_group_memberships(tenant_id,route_group_id,model_route_id,created_at)
SELECT tenant_id,id,id,created_at FROM route_groups;
INSERT INTO upstream_model_catalog_state(upstream_account_id,tenant_id,credential_generation,status,
                                          last_attempt_at,last_success_at,expires_at)
SELECT aid,tid,1,'ready',1699999999000,1699999999000,1700003600000 FROM suppliers WHERE oauth AND n%10000<>4;
INSERT INTO upstream_account_health(upstream_account_id,last_failure_kind,updated_at,credential_generation,transport_revision)
SELECT aid,'quota_exhausted',1699999999000,1,at_ms FROM suppliers WHERE oauth AND n IN (4,14);
INSERT INTO upstream_supplier_availability(upstream_account_id,upstream_model,credential_generation,transport_revision,
                                           failure_kind,reset_source,observed_at,request_id)
SELECT aid,'',1,at_ms,'quota_exhausted','synthetic',1699999999100,aid FROM suppliers WHERE oauth AND n IN (9,14);
INSERT INTO upstream_quota_observations(upstream_account_id,tenant_id,credential_generation,config_revision,
                                       next_refresh_at,last_attempt_at,lease_until)
SELECT aid,tid,1,at_ms,1700003600000,1699999998000,CASE WHEN n=14 THEN 1700000100000 ELSE 0 END
FROM suppliers WHERE oauth AND (n IN (4,9,14) OR n%1000=19);
INSERT INTO plugin_kv(plugin_id,key,value,updated_at)
SELECT 'upstream-health-probe',aid,convert_to('{}','UTF8'),at_ms FROM suppliers WHERE oauth AND n%1000=19;
INSERT INTO plugin_configurations(plugin_id,scope_key,scope_kind,tenant_id,value_json,schema_digest,version,updated_at)
SELECT 'lab','tenant:'||tid,'tenant',tid,'{}','lab',1,at_ms FROM sample WHERE n%1000=19;

-- DENSE_CONFIG
INSERT INTO plugin_kv(plugin_id,key,value,updated_at)
SELECT 'upstream-health-probe',aid,convert_to('{}','UTF8'),at_ms FROM suppliers WHERE oauth AND n%1000<>19;
INSERT INTO plugin_configurations(plugin_id,scope_key,scope_kind,tenant_id,value_json,schema_digest,version,updated_at)
SELECT 'lab','tenant:'||tid,'tenant',tid,'{}','lab',1,at_ms FROM sample WHERE n%1000<>19;

-- WEEKLY_ONLY
INSERT INTO credit_accounts(id,tenant_id,principal_id,currency,available_micros,reserved_micros,created_at,updated_at)
SELECT tid,tid,tid,'USD',1,CASE WHEN n%10000=1 THEN 1 ELSE 0 END,at_ms,at_ms FROM sample;
INSERT INTO subscription_entitlements(id,tenant_id,account_id,provider,external_subscription_id,status,
                                       version,current_cycle_id,created_at,updated_at)
SELECT kid,tid,tid,'weekly-budget',kid,'active',1,kid,at_ms,at_ms FROM sample;
INSERT INTO entitlement_cycles(id,entitlement_id,external_cycle_id,period_start,period_end,currency,
                                desired_micros,funded_micros,consumed_micros,status,created_at,updated_at)
SELECT kid,kid,(ends-604800000)::text,ends-604800000,ends,'USD',1,1,0,'active',at_ms,at_ms
FROM (SELECT *,CASE WHEN n%1000=1 THEN 1699999999000 ELSE 1700000100000 END AS ends FROM sample) s;
