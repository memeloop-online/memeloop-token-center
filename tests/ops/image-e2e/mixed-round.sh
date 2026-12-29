#!/usr/bin/env bash
# One disposable hosted-runner round. The shared wave oracle owns all 64+4 lanes.
set -euo pipefail
umask 077
[[ $GITHUB_ACTIONS == true && $RUNNER_ENVIRONMENT == github-hosted && $GITHUB_EVENT_NAME == workflow_dispatch ]]
[[ $IMAGE_LIVE_READS == true && $IMAGE_WAVE == 64 && $IMAGE_PGSS == true ]]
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
  -e POSTGRES_DB=token_center_test postgres:16-alpine -c shared_preload_libraries=pg_stat_statements \
  -c pg_stat_statements.track=top -c pg_stat_statements.track_utility=off -c pg_stat_statements.track_planning=on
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
  -e MTC_S3_SECRET_KEY "$image"
ready 120 2 curl -fsS http://127.0.0.1:18080/readyz
phase=identity
actual=$(docker cp image-e2e-service:/usr/local/bin/memeloop-token-center - | tar -xOf - | sha256sum)
[[ ${actual%% *} == "$binary" ]]

phase=reader
E2E_HISTORY_IMAGE=1 node tests/ops/projector-delivery-reader/install.ts >/dev/null 2>&1
history_log="$RUNNER_TEMP/history-delivery-$slot.log"
setsid docker exec image-e2e-service /usr/local/bin/memeloop-token-center \
  request-history deliver-incremental --enabled --page-size 16 >"$history_log" 2>&1 &
delivery=$!
groups+=("$delivery")

# Keep the first failure, including a failed wave, while still collecting all
# four independent acceptance checks. Never retry a request or a round.
rc=0
check() {
  phase=$1
  shift
  echo "mixed_round=$slot phase=$phase"
  "$@" || {
    local status=$?
    echo "::error::round=$slot phase=$phase exit=$status"
    if [[ $rc == 0 ]]; then rc=$status; fi
  }
}
check wave env IMAGE_PGSS_SIDE="$1" node tests/ops/image-e2e/burst.ts
check normal node tests/ops/image-e2e/verify.ts
check slow env E2E_FAULT_MODE=slow node tests/ops/image-e2e/verify.ts
check unavailable env E2E_FAULT_MODE=fail node tests/ops/image-e2e/verify.ts
check retirement env E2E_REQUIRE_RETIRED=both node tests/ops/image-e2e/verify.ts
check history kill -0 "$delivery"
grep -Eo '(attempted|acked)=[0-9]+|batch deadline exceeded|delivery deferred' "$history_log" | sort | uniq -c || true
exit "$rc"
