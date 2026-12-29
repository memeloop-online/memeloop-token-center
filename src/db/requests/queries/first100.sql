-- Only this empty, freshly migrated, throwaway database is modified.
DO $$
DECLARE day0 bigint := floor(extract(epoch FROM statement_timestamp())/86400)::bigint * 86400000;
BEGIN
    FOR d IN 1..125 LOOP
        EXECUTE format('CREATE TABLE %I PARTITION OF request_records FOR VALUES FROM (%s) TO (%s)',
          'request_records_lab_'||d,day0-d*86400000::bigint,day0-(d-1)*86400000::bigint);
    END LOOP;
END $$;
CREATE TEMP TABLE lab_keys AS
SELECT i, md5('t'||i)::uuid::text t, md5('p'||i)::uuid::text p,
       md5('a'||i)::uuid::text a, md5('k'||i)::uuid::text k
FROM generate_series(0,8) i;
INSERT INTO tenants(id,external_id,created_at) SELECT t,'lab-'||i,1 FROM lab_keys;
INSERT INTO principals(id,tenant_id,external_id,created_at) SELECT p,t,'operator-'||i,1 FROM lab_keys;
INSERT INTO credit_accounts(id,tenant_id,principal_id,currency,available_micros,reserved_micros,created_at,updated_at)
SELECT a,t,p,'USD',0,0,1,1 FROM lab_keys;
INSERT INTO key_records(id,tenant_id,principal_id,account_id,alias,currency,policy_json,status,credential_generation,created_at,updated_at)
SELECT k,t,p,a,'lab-key','USD','{}','active',1,1,1 FROM lab_keys;
CREATE TEMP TABLE lab_data AS
SELECT n,t,p,a,k,md5('r'||n)::uuid::text rid,md5('res'||n)::uuid::text res,
       md5('route'||i)::uuid::text route,md5('up'||i)::uuid::text upstream,
       (extract(epoch FROM statement_timestamp())*1000)::bigint - (40960-n)/4*60000::bigint
          - greatest(32768-n,0)/4*240000::bigint AS ts
FROM generate_series(1,40960) n JOIN lab_keys ON i=n%4;
-- Dedicated tenants: 104 recent, exact 100+1 old, 7+104 old, and short 3+4.
-- The two timestamp cohorts straddle the inclusive UTC cutoff by exactly 1ms.
WITH cases(i,recent,total) AS (VALUES (4,104,104),(5,100,101),(6,7,111),(7,3,7),(8,101,101)),
extra AS (
    SELECT 50000+i*1000+j n, i,t,p,a,k,
      (floor(extract(epoch FROM statement_timestamp())/86400)::bigint-1)*86400000
        - CASE WHEN j<=recent THEN 0 ELSE 1 END ts
    FROM cases JOIN lab_keys USING (i) CROSS JOIN LATERAL generate_series(1,total) j
)
INSERT INTO lab_data(n,t,p,a,k,rid,res,route,upstream,ts)
SELECT n,t,p,a,CASE WHEN n=58001 THEN md5('no-visible-reservation')::uuid::text ELSE k END,
       md5('r'||n)::uuid::text,md5('res'||n)::uuid::text,
       md5('route'||i)::uuid::text,md5('up'||i)::uuid::text,ts FROM extra;
INSERT INTO request_record_locators(id,created_at,tenant_id,key_id)
SELECT rid,ts,t,k FROM lab_data ORDER BY n;
INSERT INTO request_records(id,tenant_id,key_id,created_at,completed_at,protocol,model,status_code,duration_ms,input_tokens,output_tokens,cost_micros,currency,request_object,reservation_id,upstream_account_id,model_route_id)
SELECT rid,t,k,ts,ts+25,'openai','lab-model',200,25,100,20,1,'USD','gap://fixture',res,upstream,route FROM lab_data ORDER BY n;
INSERT INTO proxy_operational_terminals(request_id,request_created_at,tenant_id,key_id,account_id,reservation_id,owner_token,fence,contract_digest,receipt_id,operational_digest,status_code,completed_at,duration_ms,response_object,upstream_account_id,model_route_id,recorded_at)
SELECT rid,ts,t,k,a,res,rid,res,md5(res),rid,md5(rid),200,ts+25,25,'gap://fixture',upstream,route,ts+26 FROM lab_data ORDER BY n;
INSERT INTO pending_proxy_settlements(request_id,tenant_id,key_id,account_id,reservation_id,owner_token,fence,contract_digest,contract_json,state,receipt_id,receipt_digest,cost_micros,status_code,response_object,created_at,updated_at,applied_at)
SELECT rid,t,k,a,res,rid,res,md5(res),'{}','applied',rid,md5(rid),1,200,'gap://fixture',ts,ts+26,ts+26 FROM lab_data ORDER BY n;
INSERT INTO conversation_projection_outbox(request_id,tenant_id,key_id,principal_id,request_json,hints_json,observed_at)
SELECT rid,t,k,p,'{}',json_build_object('session_id',res,'compaction',false,'labels',json_build_object('mtc_session_identity_source','header:thread-id'))::text,ts
FROM lab_data WHERE n%10 < 7 ORDER BY n;
INSERT INTO request_egress_attempts(request_id,attempt_id,outbound_attempt,connect_attempt,route_id,upstream_account_id,credential_generation,transport_revision,observed_at,snapshot_json,transport_json,final_response)
SELECT rid,'attempt',1,1,route,upstream,1,1,ts+25,'{"kind":"direct"}','{}',1 FROM lab_data ORDER BY n;
INSERT INTO generation_jobs(id,tenant_id,key_id,upstream_account_id,reservation_id,public_model,upstream_model,driver,status,request_object,estimated_units,billed_units,next_attempt_at,created_at,updated_at,completed_at)
SELECT md5('job'||n)::uuid::text,t,k,upstream,md5('g'||n)::uuid::text,'lab-gen','lab-gen','example','succeeded','gap://fixture',1,1,ts,ts,ts+25,ts+25
FROM lab_data WHERE n=1;
-- Tenant 8's 101st native record has no eligible identity. A real older
-- generation must be recovered by the full-page fallback, even after a hit.
INSERT INTO generation_jobs(id,tenant_id,key_id,upstream_account_id,reservation_id,public_model,upstream_model,driver,status,request_object,estimated_units,billed_units,next_attempt_at,created_at,updated_at,completed_at)
SELECT md5('job'||n)::uuid::text,t,k,upstream,md5('g'||n)::uuid::text,'lab-gen','lab-gen','example','succeeded','gap://fixture',1,1,ts-1,ts-1,ts+25,ts+25
FROM lab_data WHERE n=58002;
INSERT INTO generation_stats_facts(job_id,tenant_id,key_id,created_at,model,status_class,error_code,upstream_account_id,duration_ms,cost_micros,billed_units)
SELECT id,tenant_id,key_id,created_at,public_model,'success','',upstream_account_id,25,1,1 FROM generation_jobs;
INSERT INTO conversation_observations(id,cluster_id,request_id,key_id,atom_hashes_json,created_at,inference_version)
SELECT md5('obs'||n)::uuid::text,md5('cluster'||n)::uuid::text,rid,k,'{"context_prefix_v1":null,"atom_count":0}',ts,1
FROM lab_data WHERE n<=24576 ORDER BY n;
DO $$
BEGIN
    IF (SELECT count(*) FROM lab_data) <> 41384
       OR (SELECT count(*) FROM request_records r
           JOIN proxy_operational_terminals op ON op.request_id=r.id AND op.request_created_at=r.created_at
             AND op.tenant_id=r.tenant_id AND op.key_id=r.key_id AND op.reservation_id=r.reservation_id
           JOIN pending_proxy_settlements s ON s.request_id=op.request_id AND s.tenant_id=op.tenant_id
             AND s.key_id=op.key_id AND s.reservation_id=op.reservation_id AND s.account_id=op.account_id
             AND s.owner_token=op.owner_token AND s.fence=op.fence AND s.contract_digest=op.contract_digest
             AND s.receipt_id=op.receipt_id AND s.state='applied') <> 41384
       OR (SELECT count(*) FROM conversation_observations) <> 24576 THEN
        RAISE EXCEPTION 'invalid hot operator fixture';
    END IF;
END $$;
