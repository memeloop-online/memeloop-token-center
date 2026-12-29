-- All identities, timestamps and counters are synthetic. The first six
-- controls have verified thread membership, but no eligible settled fact.
CREATE TEMP TABLE seed AS
WITH cases(n, kind) AS (
    SELECT n, 'target' FROM generate_series(1,31073) AS g(n)
    UNION ALL
    SELECT 31073 + ord, name FROM unnest(ARRAY[
        'unknown', 'replacing', 'missing', 'fact-tenant', 'fact-key', 'fact-cluster',
        'other-thread', 'different-case', 'cache', 'compat', 'no-origin', 'bad-json',
        'not-declared', 'sibling-key', 'foreign', 'wrong-owner', 'missing-link'
    ]) WITH ORDINALITY c(name,ord)
)
SELECT n, kind, md5('request-' || n)::uuid::text AS request_id,
       1700000000000::bigint + n AS at_ms,
       CASE WHEN kind IN ('foreign','wrong-owner') THEN :'foreign_tenant' ELSE :'tenant' END AS tenant_id,
       CASE kind WHEN 'sibling-key' THEN :'sibling' WHEN 'foreign' THEN :'other_key' ELSE :'key_id' END AS key_id,
       md5('cluster-' || CASE WHEN kind IN ('foreign','wrong-owner','sibling-key','missing-link')
           THEN n ELSE 1 + (n - 1) % 14004 END)::uuid::text AS cluster_id,
       CASE kind WHEN 'other-thread' THEN md5('other')::uuid::text
                 WHEN 'different-case' THEN upper(:'thread') ELSE :'thread' END AS explicit_id,
       CASE kind WHEN 'cache' THEN 'body:prompt_cache_key'
                 WHEN 'compat' THEN 'compatibility_session_header'
                 ELSE (ARRAY['header:thread-id','body:client_metadata.thread_id',
                             'body:metadata.thread_id','body:thread_id'])[1 + (n % 4)::int] END AS origin
FROM cases;

INSERT INTO key_records (id,tenant_id,principal_id,account_id,alias,currency,policy_json,status,
                         credential_generation,created_at,updated_at)
SELECT id,tenant,md5(id),md5(id),'synthetic','USD','{}','active',1,1,1
FROM (VALUES (:'key_id',:'tenant'),(:'sibling',:'tenant'),(:'other_key',:'foreign_tenant')) k(id,tenant);
INSERT INTO conversation_clusters (id,tenant_id,principal_id,explicit_session_id,created_at,updated_at)
SELECT cluster_id,tenant_id,md5(key_id),min(explicit_id),min(at_ms),max(at_ms)
FROM seed GROUP BY cluster_id,tenant_id,key_id;
INSERT INTO conversation_key_clusters (key_id,cluster_id,explicit_session_id,updated_at,request_count,candidate_edge_count)
SELECT key_id,cluster_id,min(explicit_id),max(at_ms),count(*),0
FROM seed WHERE kind <> 'missing-link' GROUP BY key_id,cluster_id;
INSERT INTO conversation_observations (id,cluster_id,request_id,key_id,explicit_session_id,created_at,
                                       inference_version,atom_hashes_json,metadata_source,labels_json)
SELECT request_id,cluster_id,request_id,key_id,explicit_id,at_ms,2,'[]',
       CASE WHEN kind <> 'not-declared' THEN 'declared' END,
       CASE kind WHEN 'bad-json' THEN '{invalid' WHEN 'no-origin' THEN '{}'
            ELSE json_build_object('mtc_session_identity_source',origin)::text END
FROM seed;

INSERT INTO pending_proxy_settlements
    (request_id,tenant_id,key_id,account_id,reservation_id,owner_token,fence,contract_digest,
     contract_json,state,unknown_reason,receipt_id,receipt_digest,cost_micros,status_code,
     response_object,created_at,updated_at,applied_at)
SELECT request_id,tenant_id,key_id,md5(key_id),request_id,'owner','fence','digest','{}',
       CASE WHEN kind='unknown' THEN 'pending' ELSE 'applied' END,
       CASE WHEN kind IN ('unknown','replacing') THEN 'unavailable' END,
       CASE WHEN kind<>'unknown' THEN request_id END,
       CASE WHEN kind<>'unknown' THEN 'receipt' END,
       CASE WHEN kind<>'unknown' THEN 1 END, CASE WHEN kind<>'unknown' THEN 200 END,
       CASE WHEN kind<>'unknown' THEN 'gap://synthetic' END,at_ms,at_ms,
       CASE WHEN kind<>'unknown' THEN at_ms END
FROM seed;
INSERT INTO terminal_projection_outbox
    (request_id,reservation_id,tenant_id,key_id,account_id,created_at,completed_at,model,protocol,status_code,
     error_code,upstream_account_id,model_route_id,duration_ms,input_tokens,output_tokens,
     cached_input_tokens,cache_write_tokens,generation_units,billing_unit,service_tier,currency,
     cost_micros,usage_basis,session_id,response_object,projected_at,account_projected_at,statistics_outcome)
SELECT request_id,request_id,tenant_id,key_id,md5(key_id),at_ms,at_ms+10,'synthetic','openai',200,
       '','','',10,CASE WHEN kind='unknown' THEN 0 ELSE 150000+n END,
       CASE WHEN kind='unknown' THEN 0 ELSE 9001 END,
       CASE WHEN kind='unknown' THEN 0 ELSE 45000 END,
       CASE WHEN kind='unknown' THEN 0 ELSE 9000 END,0,'token','default','USD',
       CASE WHEN kind='unknown' THEN 0 ELSE 1 END,
       CASE WHEN kind='unknown' THEN 'unknown' ELSE 'provider_reported' END,
       cluster_id,'gap://synthetic',
       CASE WHEN kind<>'replacing' AND n<>1 THEN at_ms END,at_ms,
       CASE WHEN kind<>'replacing' THEN 'applied' END
FROM seed;
INSERT INTO request_stats_facts
    (request_id,tenant_id,key_id,session_id,created_at,model,protocol,status_class,error_code,
     upstream_account_id,model_route_id,duration_ms,input_tokens,output_tokens,cached_input_tokens,
     cache_write_tokens,currency,cost_micros)
SELECT request_id,
       CASE WHEN kind='fact-tenant' THEN :'foreign_tenant' ELSE tenant_id END,
       CASE WHEN kind='fact-key' THEN :'sibling' ELSE key_id END,
       CASE WHEN kind='fact-cluster' THEN md5('different')::uuid::text ELSE cluster_id END,
       at_ms,'synthetic','openai','success','','','',10,
       CASE WHEN kind IN ('unknown','replacing') THEN 0 ELSE 150000+n END,
       CASE WHEN kind IN ('unknown','replacing') THEN 0 ELSE 9001 END,
       CASE WHEN kind IN ('unknown','replacing') THEN 0 ELSE 45000 END,
       CASE WHEN kind IN ('unknown','replacing') THEN 0 ELSE 9000 END,'USD',
       CASE WHEN kind IN ('unknown','replacing') THEN 0 ELSE 1 END
FROM seed WHERE kind<>'missing';
