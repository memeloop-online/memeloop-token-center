-- One historical day per statement; no extra outbox, egress or receipts are
-- invented for these legacy records. Only tenants 0..3 get historical fill.
WITH historical AS (
    INSERT INTO request_records(id,tenant_id,key_id,created_at,completed_at,protocol,model,
        status_code,duration_ms,input_tokens,output_tokens,cost_micros,currency,request_object,
        response_object,reservation_id,conversation_cluster_id)
    SELECT lpad(to_hex(n),32,'0')::uuid::text,t,k,$3::bigint+(n-$1::bigint)*1000,
        $3::bigint+(n-$1::bigint)*1000+25,'openai','lab-historical',200,25,100,20,1,'USD',
        'gap://fixture','gap://fixture',md5('historic-reservation-'||n)::uuid::text,
        CASE WHEN n<=$4::bigint THEN md5('historic-cluster-'||n)::uuid::text END
    FROM generate_series($1::bigint,$2::bigint) AS series(n) JOIN lab_keys ON i=n%4
    RETURNING id,tenant_id,key_id,created_at,conversation_cluster_id
), located AS (
    INSERT INTO request_record_locators(id,created_at,tenant_id,key_id)
    SELECT id,created_at,tenant_id,key_id FROM historical RETURNING id
), observed AS (
    INSERT INTO conversation_observations(id,cluster_id,request_id,key_id,atom_hashes_json,created_at,inference_version)
    SELECT id,conversation_cluster_id,id,key_id,'{"context_prefix_v1":null,"atom_count":0}',created_at,1
    FROM historical WHERE conversation_cluster_id IS NOT NULL RETURNING request_id
)
SELECT (SELECT count(*) FROM historical) AS inserted,
       (SELECT count(*) FROM located) AS locators,
       (SELECT count(*) FROM observed) AS observations
