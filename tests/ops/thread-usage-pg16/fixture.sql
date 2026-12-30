-- Synthetic PG16 test only. Spread the target over the heap instead of
-- appending its 31,073 members contiguously. Missing fact #4 offsets +1.
CREATE TEMP TABLE seed AS
WITH spread AS (
    SELECT (1 + (i::bigint * 104729) % 2700001)::int AS n
    FROM generate_series(0,2700000) i
)
SELECT n, md5('request-' || n)::uuid::text AS request_id,
       1700000000000::bigint + n AS at_ms,
       CASE WHEN n IN (31075,31076) OR (n>45104 AND n%4=0)
            THEN :'foreign_tenant' ELSE :'tenant' END AS tenant_id,
       CASE WHEN n=31074 OR (n>45104 AND n%4=1) THEN :'sibling'
            WHEN n=31075 OR (n>45104 AND n%4=0) THEN :'other_key'
            ELSE :'key_id' END AS key_id,
       md5('cluster-' || CASE WHEN n<=31073 THEN 1+(n-1)%14004
           WHEN n<=31100 THEN n WHEN n<=45104 THEN n-31100
           ELSE 100000+n%63268 END)::uuid::text AS cluster_id,
       CASE WHEN n<=31083 THEN :'thread' WHEN n=31084 THEN upper(:'thread')
            WHEN n BETWEEN 31101 AND 45104 THEN :'peer'
            WHEN n<=900000 THEN md5('noise-' || (n%50003))::uuid::text END AS explicit_id,
       n IN (1,2,8,10,31073) OR n BETWEEN 31101 AND 271096 AS pending,
       n IN (3,9,11,31073) OR n BETWEEN 271097 AND 751092 AS unprojected
FROM spread;

INSERT INTO key_records (id,tenant_id,principal_id,account_id,alias,currency,policy_json,status,
                         credential_generation,created_at,updated_at)
SELECT id,tenant,md5(id),md5(id),'synthetic','USD','{}','active',1,1,1
FROM (VALUES (:'key_id',:'tenant'),(:'sibling',:'tenant'),(:'other_key',:'foreign_tenant')) k(id,tenant);
INSERT INTO conversation_clusters (id,tenant_id,principal_id,explicit_session_id,created_at,updated_at)
SELECT cluster_id,tenant_id,md5(key_id),min(explicit_id),min(at_ms),max(at_ms)
FROM seed WHERE n<=900000 GROUP BY cluster_id,tenant_id,key_id;
INSERT INTO conversation_key_clusters (key_id,cluster_id,explicit_session_id,updated_at,request_count,candidate_edge_count)
SELECT key_id,cluster_id,min(explicit_id),max(at_ms),count(*),0
FROM seed WHERE n<=900000 AND n<>31077 GROUP BY key_id,cluster_id;

-- Keep untrusted metadata, an unauthorized cluster and a missing key link
-- on the same explicit ID. A same-key peer shares all 14,004 clusters.
INSERT INTO conversation_observations (id,cluster_id,request_id,key_id,explicit_session_id,created_at,
                                       inference_version,atom_hashes_json,metadata_source,labels_json)
SELECT request_id,cluster_id,request_id,key_id,explicit_id,at_ms,2,
       '{"context_prefix_v1":null,"atom_count":0}',
       CASE WHEN n<>31083 THEN 'declared' END,
       CASE n WHEN 31080 THEN '{invalid'
              WHEN 31081 THEN '{"mtc_session_identity_source":"body:thread_id","mtc_session_identity_source":"header:thread-id"}'
              WHEN 31082 THEN '{}'
              ELSE json_build_object('mtc_session_identity_source',
                   CASE WHEN n=31078 THEN 'body:prompt_cache_key'
                        WHEN n=31079 THEN 'compatibility_session_header'
                        ELSE (ARRAY['header:thread-id','body:client_metadata.thread_id',
                                    'body:metadata.thread_id','body:thread_id'])[1+n%4] END,
                   'padding',repeat('x',165))::text END
FROM seed WHERE n<=900000;

-- Preserve a nonzero stale fact for blocked requests. A wrong tenant, key,
-- cluster and a missing fact must not contribute, even if counts happen to match.
-- Leave roughly 24% of fact pages without an all-visible proof. Interleave
-- the target across both parts; vacuuming the entire synthetic DB hides this.
ALTER TABLE request_stats_facts SET (autovacuum_enabled=false);
CREATE TEMP VIEW fact_input AS
SELECT n,request_id,CASE WHEN n=5 THEN :'foreign_tenant' ELSE tenant_id END AS tenant_id,
       CASE WHEN n=6 THEN :'sibling' ELSE key_id END AS key_id,
       CASE WHEN n=7 THEN md5('wrong') ELSE cluster_id END AS session_id,at_ms
FROM seed WHERE n<>4;
INSERT INTO request_stats_facts
    (request_id,tenant_id,key_id,session_id,created_at,model,protocol,status_class,error_code,
     upstream_account_id,model_route_id,duration_ms,input_tokens,output_tokens,cached_input_tokens,
     cache_write_tokens,currency,cost_micros)
SELECT request_id,tenant_id,key_id,session_id,at_ms,'synthetic','openai','success','','','',10,
       150000+n,9001,45000,9000,'USD',1 FROM fact_input WHERE n%100<76;
VACUUM request_stats_facts;
INSERT INTO request_stats_facts
    (request_id,tenant_id,key_id,session_id,created_at,model,protocol,status_class,error_code,
     upstream_account_id,model_route_id,duration_ms,input_tokens,output_tokens,cached_input_tokens,
     cache_write_tokens,currency,cost_micros)
SELECT request_id,tenant_id,key_id,session_id,at_ms,'synthetic','openai','success','','','',10,
       150000+n,9001,45000,9000,'USD',1 FROM fact_input WHERE n%100>=76;

-- 240k unknowns PLUS one pending without a reason. Only #1 has matching
-- operational failure proof. #8 has a different fence; #10 is a sibling.
INSERT INTO pending_proxy_settlements
    (request_id,tenant_id,key_id,account_id,reservation_id,owner_token,fence,contract_digest,
     contract_json,state,unknown_reason,receipt_id,receipt_digest,cost_micros,status_code,
     response_object,created_at,updated_at,applied_at)
SELECT request_id,tenant_id,CASE WHEN n=10 THEN :'sibling' ELSE key_id END,
       md5(key_id),request_id,'owner','fence','digest','{}',
       CASE WHEN pending THEN 'pending' ELSE 'applied' END,
       CASE WHEN n IN (1,8) THEN 'authoritative_usage_unavailable'
            WHEN pending AND n<>2 THEN 'unavailable' END,
       CASE WHEN NOT pending THEN request_id END,CASE WHEN NOT pending THEN 'receipt' END,
       CASE WHEN NOT pending THEN 1 END,CASE WHEN NOT pending THEN 200 END,
       CASE WHEN NOT pending THEN 'gap://synthetic' END,at_ms,at_ms,
       CASE WHEN NOT pending THEN at_ms END
FROM seed WHERE n<=1670000;
INSERT INTO proxy_operational_terminals
    (request_id,request_created_at,tenant_id,key_id,account_id,reservation_id,owner_token,
     fence,contract_digest,receipt_id,operational_digest,status_code,completed_at,
     duration_ms,response_object,recorded_at)
SELECT request_id,at_ms,tenant_id,key_id,md5(key_id),request_id,'owner',
       CASE WHEN n=8 THEN 'stale' ELSE 'fence' END,'digest',request_id,'terminal',503,at_ms,0,'',at_ms
FROM seed WHERE n IN (1,8);

-- 480k unprojected. #9 awaits notification only, #11 is a sibling.
-- The last observation is blocked in both queues, not the latest settled fact.
INSERT INTO terminal_projection_outbox
    (request_id,reservation_id,tenant_id,key_id,account_id,created_at,completed_at,model,protocol,status_code,
     error_code,upstream_account_id,model_route_id,duration_ms,input_tokens,output_tokens,
     cached_input_tokens,cache_write_tokens,generation_units,billing_unit,service_tier,currency,
     cost_micros,usage_basis,session_id,response_object,projected_at,account_projected_at,statistics_outcome)
SELECT request_id,request_id,tenant_id,CASE WHEN n=11 THEN :'sibling' ELSE key_id END,
       md5(key_id),at_ms,at_ms+10,'synthetic','openai',200,'','','',10,150000+n,9001,
       45000,9000,0,'token','default','USD',1,'provider_reported',cluster_id,'gap://synthetic',
       CASE WHEN NOT unprojected THEN at_ms END,at_ms,
       CASE WHEN NOT unprojected OR n=9 THEN 'applied' END
FROM seed WHERE n<=1870000;
