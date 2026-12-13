#!/bin/sh
# Isolated synthetic PG16 microbenchmark. Never use an application database.
set -eu
export PGUSER=token_center PGDATABASE=history_delivery_test
sql() { psql -XAtq -v ON_ERROR_STOP=1 "$@"; }
sql <<'SQL'
CREATE TABLE versions(id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, scope text NOT NULL,
    digest bytea NOT NULL, payload text NOT NULL, UNIQUE(scope,digest));
CREATE FUNCTION intern(s text,p text) RETURNS bigint LANGUAGE plpgsql AS $$
DECLARE k bigint; h bytea := sha256(convert_to(p,'UTF8'));
BEGIN
    SELECT id INTO k FROM versions WHERE scope=s AND digest=h AND payload=p;
    IF k IS NULL THEN
        INSERT INTO versions(scope,digest,payload) VALUES(s,h,p) ON CONFLICT DO NOTHING RETURNING id INTO k;
        IF k IS NULL THEN SELECT id INTO STRICT k FROM versions WHERE scope=s AND digest=h AND payload=p; END IF;
    END IF;
    RETURN k;
END $$;
SQL
for clients in 1 16; do
  for mode in original sparse tuple version; do
    price="'{\"id\":\"00000000-0000-4000-8000-000000000000\",\"input_micros_per_million\":500,\"output_micros_per_million\":2000,\"tiers\":[{\"service_tier\":\"default\",\"input_micros_per_million\":500,\"cached_input_micros_per_million\":50,\"cache_write_micros_per_million\":400,\"output_micros_per_million\":2000,\"source\":\"manual\"}],\"output_token_limit\":128}'"
    egress="'{\"kind\":\"proxy\",\"scheme\":\"https\",\"host\":\"example.org\",\"port\":443,\"group_id\":null,\"group_version\":1,\"group_name\":null,\"member_id\":null,\"member_name\":null}'"
    kind=text
    price_expr=:price
    egress_expr=:egress
    case "$mode" in
      sparse)
        egress="'{\"kind\":\"proxy\",\"scheme\":\"https\",\"host\":\"example.org\",\"port\":443}'"
        ;;
      tuple)
        price="'[1,\"00000000-0000-4000-8000-000000000000\",500,2000,[[\"default\",500,50,400,2000,\"manual\"]],128]'"
        egress="'[1,\"proxy\",\"https\",\"example.org\",443,null,1,null,null,null]'"
        ;;
      version)
        kind=bigint
        price_expr="intern('price:'||:scope,:price)"
        egress_expr="intern('egress:'||:scope,:egress)"
        ;;
    esac
    sql <<SQL
TRUNCATE versions;
CREATE TABLE prices(id uuid PRIMARY KEY, scope int, metadata text, payload $kind);
CREATE TABLE attempts(id uuid PRIMARY KEY, scope int, metadata text, payload $kind);
SQL
    printf '%s\n' '\set scope random(1, 8)' 'BEGIN;' \
      "INSERT INTO prices VALUES(gen_random_uuid(),:scope,repeat('a',260),$price_expr);" \
      "INSERT INTO attempts VALUES(gen_random_uuid(),:scope,repeat('b',310),$egress_expr);" \
      'COMMIT;' > /tmp/request-config.pgbench
    start=$(sql -c 'SELECT pg_current_wal_insert_lsn()')
    price=${price%\'}
    egress=${egress%\'}
    echo "mode=$mode clients=$clients"
    pgbench -n -M prepared -D price="${price#\'}" -D egress="${egress#\'}" -c "$clients" -j "$clients" -t "$((16384 / clients))" -f /tmp/request-config.pgbench
    sql <<SQL
SELECT 'rows,bytes,wal,versions',count(*),pg_total_relation_size('prices')+pg_total_relation_size('attempts')+
CASE WHEN '$mode'='version' THEN pg_total_relation_size('versions') ELSE 0 END,
pg_wal_lsn_diff(pg_current_wal_insert_lsn(),'$start'),(SELECT count(*) FROM versions) FROM prices;
DROP TABLE prices,attempts;
SQL
  done
done
