#!/usr/bin/env bash
# One disposable hosted-runner round. The existing oracle owns all 192 lanes.
set -euo pipefail
umask 077
[[ $GITHUB_ACTIONS == true && $RUNNER_ENVIRONMENT == github-hosted ]]
[[ $IMAGE_WORKER_FAIRNESS == true && $IMAGE_WAVE == 64 && $IMAGE_PGSS == false ]]
slot=$1
[[ $slot == a || $slot == b ]]
slot="$slot-$GITHUB_RUN_ID-$GITHUB_RUN_ATTEMPT"
binary=$(jq -er 'select(.revision == env.INPUT_SHA) | .sha256' "$RUNNER_TEMP/release-service-input-$slot/memory-binary.json")
image=$(docker image inspect --format '{{.Id}}' "mtc-image-under-test:$slot")
[[ $image =~ ^sha256:[0-9a-f]{64}$ && $INPUT_SHA =~ ^[0-9a-f]{40}$ ]]
echo "mixed_round=$slot revision=$INPUT_SHA image=$image"

# The oracle uses fixed loopback ports, container names and a mock marker file.
# Refuse collisions; never adopt or clean a previous fixture by name.
ports_free() {
  local listening
  listening=$(ss -Hltn '( sport = :5432 or sport = :8123 or sport = :18080 or sport = :18081 or sport = :18082 or sport = :18083 or sport = :19000 or sport = :19001 )') || return 1
  [[ -z $listening ]]
}
ports_free
label="mtc.mixed-round=$GITHUB_RUN_ID-$slot-$(openssl rand -hex 12)"
marker=/tmp/mtc-image-e2e-mock.jsonl
owned=$(mktemp /tmp/mtc-mixed-marker.XXXXXXXX)
groups=()
phase=setup
cleanup() {
  local rc=$? pid ids remaining
  trap - EXIT INT TERM
  echo "mixed_round=$slot phase=$phase exit=$rc"
  for pid in "${groups[@]}"; do
    kill -TERM -- "-$pid" 2>/dev/null || true
    wait "$pid" 2>/dev/null || true
  done
  ids=$(docker ps -aq --no-trunc --filter "label=$label")
  for id in $ids; do docker rm -fv "$id" >/dev/null; done
  remaining=$(docker ps -aq --filter "label=$label")
  [[ -z $remaining ]] || exit 1
  for pid in "${groups[@]}"; do
    if kill -0 -- "-$pid" 2>/dev/null; then exit 1; fi
  done
  if [[ ! $marker -ef $owned ]]; then unlink "$owned"; exit 1; fi
  unlink "$marker"
  unlink "$owned"
  ports_free || exit 1
  echo 'cleaned=yes' >> "$GITHUB_OUTPUT"
  exit "$rc"
}
trap cleanup EXIT
trap 'exit 130' INT TERM
ln -T "$owned" "$marker"
for spec in E2E_SERVICE_TOKEN:32 E2E_KEY_PEPPER:32 E2E_PG_PASSWORD:20 E2E_S3_PASSWORD:20; do
  value=$(openssl rand -hex "${spec#*:}")
  echo "::add-mask::$value"
  export "${spec%:*}=$value"
done

start() {
  phase=$1
  shift
  docker run -d --name "image-e2e-$phase" --label "$label" --log-driver none "$@" >/dev/null 2>&1
}
ready() {
  local attempts=$1 pause=$2
  shift 2
  for ((attempt=0; attempt<attempts; attempt++)); do
    if "$@" >/dev/null 2>&1; then return 0; fi
    sleep "$pause"
  done
  return 1
}
background() {
  setsid node "tests/ops/image-e2e/$1.ts" >/dev/null 2>&1 &
  groups+=("$!")
}

export POSTGRES_PASSWORD="$E2E_PG_PASSWORD"
start postgres -p 127.0.0.1:5432:5432 -e POSTGRES_USER=token_center -e POSTGRES_PASSWORD \
  -e POSTGRES_DB=token_center_test postgres:16-alpine
ready 60 1 docker exec image-e2e-postgres pg_isready -U token_center -d token_center_test
phase=mock
background mock
ready 30 1 curl -fsS http://127.0.0.1:18082/healthz

export RUSTFS_ACCESS_KEY=rustfs-test-fixture RUSTFS_SECRET_KEY="$E2E_S3_PASSWORD"
start rustfs -p 127.0.0.1:19000:9000 --memory 1g -e RUSTFS_ACCESS_KEY -e RUSTFS_SECRET_KEY \
  -e RUSTFS_ADDRESS=:9000 -e RUSTFS_CONSOLE_ENABLE=false -e RUSTFS_OBS_LOG_DIRECTORY= \
  --entrypoint /usr/bin/rustfs rustfs/rustfs:1.0.4@sha256:ed9210d6411d77ffceb70d94b964a3cb7d225983368bc25bebe01e995293dcc2 /data
ready 60 2 curl -fsS --aws-sigv4 'aws:amz:us-east-1:s3' --user "$RUSTFS_ACCESS_KEY:$RUSTFS_SECRET_KEY" \
  -X PUT http://127.0.0.1:19000/image-e2e
phase=proxy
background object_proxy
ready 30 1 curl -fsS http://127.0.0.1:19001/__test__/normal
start history -p 127.0.0.1:8123:8123 -e CLICKHOUSE_SKIP_USER_SETUP=1 clickhouse/clickhouse-server:25.8
ready 60 1 curl -fsS http://127.0.0.1:8123/ping

export MTC_DATABASE_URL="postgres://token_center:$E2E_PG_PASSWORD@127.0.0.1:5432/token_center_test"
export MTC_KEY_PEPPER="$E2E_KEY_PEPPER" MTC_SERVICE_TOKEN="$E2E_SERVICE_TOKEN" MTC_S3_SECRET_KEY="$E2E_S3_PASSWORD"
start service --network host -e MTC_REQUEST_HISTORY_URL=http://127.0.0.1:8123 -e MTC_DEFERRED_REQUEST_EVENTS=terminal \
  -e MTC_LISTEN=127.0.0.1:18080 -e MTC_ALLOW_OAUTH_LOOPBACK=true \
  -e MTC_DATABASE_URL -e MTC_KEY_PEPPER -e MTC_SERVICE_TOKEN \
  -e MTC_ARCHIVE_BACKEND=s3 -e MTC_S3_BUCKET=image-e2e -e MTC_S3_ENDPOINT=http://127.0.0.1:19001 \
  -e MTC_S3_REGION=us-east-1 -e MTC_S3_ALLOW_HTTP=true -e MTC_S3_ACCESS_KEY=rustfs-test-fixture \
  -e MTC_S3_SECRET_KEY "$image" serve --role gateway
ready 120 2 curl -fsS http://127.0.0.1:18080/readyz
phase=identity
actual=$(docker cp image-e2e-service:/usr/local/bin/memeloop-token-center - | tar -xOf - | sha256sum)
[[ ${actual%% *} == "$binary" ]]

phase=reader
E2E_HISTORY_IMAGE=1 node tests/ops/projector-delivery-reader/install.ts >/dev/null 2>&1
phase=mixed
# burst.ts emits the existing redacted 64-lane evidence. Its observer runs in
# the same process group; no independent history delivery process is started.
setsid node tests/ops/image-e2e/burst.ts 2>/dev/null &
driver=$!
groups+=("$driver")
wait "$driver"

# Post-acceptance only. Do not change the plan policy of any service connection.
# Explain both prepared probes without executing them. Count child relations
# retained by this backend, not surviving plan nodes after runtime pruning.
phase=partition_probe
scoped=false
if [[ $1 == b ]]; then scoped=true; fi
docker exec -i image-e2e-postgres psql -XqAt -U token_center -d token_center_test \
  -v ON_ERROR_STOP=1 -v scoped="$scoped" 2>/dev/null <<'SQL'
SET statement_timeout='5s';
SET plan_cache_mode=force_generic_plan;
SELECT r.id AS rid, r.tenant_id AS tid, r.key_id AS kid, r.created_at AS stamp,
       r.tableoid AS owner_oid, (r.created_at/86400000)*86400000 AS lo,
       (r.created_at/86400000)*86400000+86399999 AS hi
  FROM request_records r JOIN terminal_projection_outbox t ON t.request_id=r.id
 WHERE t.projected_at IS NOT NULL AND r.created_at > 0 LIMIT 1
\gset
\if :scoped
PREPARE receipt AS SELECT r.id FROM request_records r WHERE r.id=$1 AND r.created_at=$2 AND r.tenant_id=$3 AND r.key_id=$4 AND r.created_at >= :lo AND r.created_at <= :hi FOR UPDATE SKIP LOCKED;
PREPARE still_live AS SELECT COUNT(*) FROM request_records r WHERE r.id=$1 AND r.created_at=$2 AND r.tenant_id=$3 AND r.key_id=$4 AND r.created_at >= :lo AND r.created_at <= :hi;
\else
PREPARE receipt AS SELECT id FROM request_records WHERE id=$1 AND created_at=$2 AND tenant_id=$3 AND key_id=$4 FOR UPDATE SKIP LOCKED;
PREPARE still_live AS SELECT COUNT(*) FROM request_records WHERE id=$1 AND created_at=$2 AND tenant_id=$3 AND key_id=$4;
\endif
PREPARE lock_profile(text) AS
WITH children AS (
  SELECT inhrelid FROM pg_inherits WHERE inhparent='request_records'::regclass
), held AS (
  SELECT DISTINCT relation FROM pg_locks
  WHERE pid=pg_backend_pid() AND locktype='relation' AND granted
)
SELECT json_build_object('phase','partition_generic_plan','probe',$1,
  'generic_plans',(SELECT generic_plans FROM pg_prepared_statements WHERE name=$1),
  'child_count',count(*),'locked_children',count(h.relation),
  'owner_locked',bool_or(h.relation IS NOT NULL AND c.inhrelid=:owner_oid),
  'unrelated_locked',count(h.relation) FILTER (WHERE c.inhrelid<>:owner_oid))
FROM children c LEFT JOIN held h ON c.inhrelid=h.relation;
BEGIN;
\o /dev/null
EXPLAIN EXECUTE receipt(:'rid',:stamp,:'tid',:'kid');
\o
EXECUTE lock_profile('receipt');
ROLLBACK;
BEGIN;
\o /dev/null
EXPLAIN EXECUTE still_live(:'rid',:stamp,:'tid',:'kid');
\o
EXECUTE lock_profile('still_live');
ROLLBACK;
SQL
phase=mixed
