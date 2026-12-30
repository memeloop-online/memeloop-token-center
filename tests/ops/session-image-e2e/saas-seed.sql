-- Run only inside the job's disposable PG16. Only directory relationships:
-- no usable credential, no reachable upstream, no active history or fake usage.
BEGIN;
SET LOCAL statement_timeout='90s';
SET LOCAL lock_timeout='5s';
CREATE TEMP TABLE cold ON COMMIT DROP AS
  SELECT n,gen_random_uuid()::text AS t,gen_random_uuid()::text AS p,
    gen_random_uuid()::text AS a,gen_random_uuid()::text AS k
  FROM generate_series(:first,:last) AS series(n);
INSERT INTO tenants(id,external_id,created_at,updated_at)
  SELECT t,'cold-'||n,1700000000000,1700000000000 FROM cold;
INSERT INTO principals(id,tenant_id,external_id,created_at)
  SELECT p,t,'staff',1700000000000 FROM cold;
INSERT INTO credit_accounts(id,tenant_id,principal_id,currency,available_micros,reserved_micros,created_at,updated_at)
  SELECT a,t,p,'USD',0,0,1700000000000,1700000000000 FROM cold;
INSERT INTO key_records(id,tenant_id,principal_id,account_id,alias,currency,policy_json,status,
  credential_generation,created_at,updated_at,creation_source)
  SELECT k,t,p,a,'staff','USD',:'policy','suspended',1,1700000000000,1700000000000,'api' FROM cold;
INSERT INTO key_credentials(id,key_id,generation,secret_hash,fingerprint,created_at,revoked_at)
  SELECT gen_random_uuid()::text,k,1,uuid_send(gen_random_uuid())||uuid_send(gen_random_uuid()),
    left(k,12),1700000000000,1700000000000 FROM cold;
INSERT INTO account_usage_state(account_id,settled_lifetime_micros,updated_at)
  SELECT a,0,1700000000000 FROM cold;
INSERT INTO key_budget_state(key_id,settled_lifetime_micros,reserved_micros,updated_at)
  SELECT k,0,0,1700000000000 FROM cold;
CREATE TEMP TABLE edges ON COMMIT DROP AS
  SELECT t,k,slot,gen_random_uuid()::text AS u,gen_random_uuid()::text AS r
  FROM cold CROSS JOIN LATERAL generate_series(1,n%3) AS slots(slot);
INSERT INTO upstream_accounts(id,tenant_id,name,driver,auth_kind,config_json,status,credential_generation,created_at,updated_at)
  SELECT u,t,'account-'||slot,'http-json','api_key',
    '{"network_scope":"private","base_url":"http://127.0.0.1:18082/inactive"}',
    'disabled',0,1700000000000,1700000000000 FROM edges;
INSERT INTO model_routes(id,tenant_id,public_model,upstream_account_id,upstream_model,protocol,priority,enabled,created_at,updated_at)
  SELECT r,t,CASE WHEN slot=1 THEN 'lab-common' ELSE 'lab-private' END,
    u,'lab-origin','openai',0,0,1700000000000,1700000000000 FROM edges;
INSERT INTO model_route_upstream_accounts(tenant_id,model_route_id,upstream_account_id,upstream_model,created_at)
  SELECT t,r,u,'lab-origin',1700000000000 FROM edges;
INSERT INTO routing_grants(tenant_id,key_id,model_route_id,created_at)
  SELECT t,k,r,1700000000000 FROM edges;
COMMIT;
