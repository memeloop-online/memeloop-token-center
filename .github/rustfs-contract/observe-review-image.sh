#!/bin/bash
# Review only. Invoke serially in the existing archive-contract Docker job.
set -Eeuo pipefail
umask 077
d=$(cd -- "$(dirname -- "$0")" && pwd)
: "${RECEIPTS:?fresh private output directory}" "${WATCH_SECONDS:=480}"
: "${MTC_RUSTFS_TEST_ENDPOINT:?}" "${MTC_RUSTFS_TEST_BUCKET:?}"
: "${MTC_RUSTFS_TEST_ACCESS_KEY:?}" "${MTC_RUSTFS_TEST_SECRET_KEY:?}"
[[ "$MTC_RUSTFS_TEST_ENDPOINT" == http://127.0.0.1:19000 && "$MTC_RUSTFS_TEST_BUCKET" == conversation-contract-test ]]
if [[ ${STARTUP_ONLY:-0} == 0 ]]; then
: "${RUSTFS_EXISTING_OBJECT_PATH:?exact fixture CAS path}"
[[ "$RUSTFS_EXISTING_OBJECT_PATH" == /conversation-contract-test/contract-positive-control ]]
fi
[[ "$WATCH_SECONDS" =~ ^[0-9]+$ && "$WATCH_SECONDS" -ge 120 && "$WATCH_SECONDS" -le 600 ]]
mkdir -- "$RECEIPTS"
trap 'result=$?; if ((result)); then printf "%s exit=%s\n" "$(date -u +%FT%TZ)" "$result" > "$RECEIPTS/FAILED"; fi' EXIT
container=rustfs-contract
identity() {
  docker inspect -f '{"id":{{json .Id}},"pid":{{json .State.Pid}},"started":{{json .State.StartedAt}},"oom":{{json .State.OOMKilled}},"running":{{json .State.Running}}}' "$container" |
    jq -ce 'select(.running==true and .oom==false and .pid>1)'
}
expected=$(identity)
assert_identity() { [[ "$(identity)" == "$expected" ]]; }
if [[ -n ${RUSTFS_REVIEW_IMAGE_ID:-} ]]; then
  [[ ${GITHUB_ACTIONS:-} == true && $RUSTFS_REVIEW_IMAGE_ID =~ ^sha256:[0-9a-f]{64}$ ]]
  [[ "$(docker inspect -f '{{.Image}}' "$container")" == "$RUSTFS_REVIEW_IMAGE_ID" ]]
else
  [[ "$(docker inspect -f '{{.Config.Image}}' "$container")" == *@sha256:ed9210d6411d77ffceb70d94b964a3cb7d225983368bc25bebe01e995293dcc2 ]]
fi
test "$(docker inspect -f '{{.HostConfig.Memory}}' "$container")" = 1073741824
test "$(docker inspect -f '{{.HostConfig.NanoCpus}}' "$container")" = 2000000000
docker inspect -f '{{.Config.Image}} {{.HostConfig.Memory}} {{.HostConfig.NanoCpus}}' "$container" > "$RECEIPTS/limits"
pid=$(jq -r '.pid' <<< "$expected")
cgroup=$(awk -F: '$1=="0"{print "/sys/fs/cgroup"$3}' "/proc/$pid/cgroup")
[[ "$cgroup" == /sys/fs/cgroup/* && "$(cat "$cgroup/memory.max")" == 1073741824 ]]
cat "$cgroup/memory.swap.max" > "$RECEIPTS/swap-limit"
awk '$5=="/data"{print}' "/proc/$pid/mountinfo" > "$RECEIPTS/data-mount"
test -s "$RECEIPTS/data-mount"
assert_identity
docker exec --user 10001:10001 "$container" df -P /data > "$RECEIPTS/filesystem"
assert_identity
signed() {
  curl --fail --silent --show-error --max-time 5 --aws-sigv4 'aws:amz:us-east-1:s3' \
    --user "$MTC_RUSTFS_TEST_ACCESS_KEY:$MTC_RUSTFS_TEST_SECRET_KEY" "$@"
}
memory() {
  local current peak anon file oom kill limit
  limit=$(cat "$cgroup/memory.max")
  current=$(cat "$cgroup/memory.current")
  peak=$(cat "$cgroup/memory.peak")
  anon=$(awk '$1=="anon"{print $2}' "$cgroup/memory.stat")
  file=$(awk '$1=="file"{print $2}' "$cgroup/memory.stat")
  read -r oom kill < <(awk '$1=="oom"{o=$2}$1=="oom_kill"{k=$2}END{print o,k}' "$cgroup/memory.events")
  [[ "$limit" == 1073741824 && "$oom" == 0 && "$kill" == 0 ]] || return 1
  jq -nce --argjson limit "$limit" --argjson current "$current" --argjson peak "$peak" --argjson anon "$anon" --argjson file "$file" \
    --argjson oom "$oom" --argjson oom_kill "$kill" '{$limit,$current,$peak,$anon,$file,$oom,$oom_kill}'
}
capture() {
  local dst=$1 http scan=null mem=null io='' inode=null
  assert_identity
  if [[ "$dst" == quiet-* ]]; then
    scan=$(signed "$MTC_RUSTFS_TEST_ENDPOINT/rustfs/admin/v3/scanner/status" |
      jq -ce '{enabled,number:.metrics.current_cycle,active:.metrics.current_cycle_active,complete:.metrics.cycles_completed_at,result:.metrics.last_cycle_result,result_code:.metrics.last_cycle_result_code,partial_reason:.metrics.last_cycle_partial_reason,budget_limited:.metrics.pacing_pressure.last_cycle_budget_limited,checkpoint:(.metrics.scan_checkpoint!=null),persisted_count:(.metrics.scan_checkpoints_persisted | if type != "array" then error("missing persisted checkpoint array") elif any(.[]; type != "object" or (has("checkpoint")|not) or (.checkpoint != null and (.checkpoint | type != "object" or (.version|type) != "number" or (.resume_after|type) != "string" or (.reason|type) != "string" or (.last_event|type) != "string"))) then error("invalid persisted checkpoint record") else map(select(.checkpoint != null))|length end),checkpoint_used:.metrics.scan_checkpoint_used,checkpoint_save_failures:.metrics.scan_checkpoint_save_failures,timeouts:.metrics.cycle_timeout_total,recovery:.metrics.cycle_recovery_required_total}')
    mem=$(memory)
    io=$(cat "$cgroup/io.stat")
    [[ -n "$io" ]]
    inode=$(docker exec --user 10001:10001 "$container" df -Pi /data | awk 'NR==2{printf "{\"total\":%s,\"used\":%s,\"free\":%s}",$2,$3,$4}')
  fi
  http=$(signed "$MTC_RUSTFS_TEST_ENDPOINT/rustfs/admin/v3/realtime?types=512&n=1" |
    jq -ce '[.aggregated.http.requests[]|{method,operation,outcome,total}] | select(length>0)')
  assert_identity
  memory >/dev/null
  jq -nce --arg at "$(date -u +%FT%T.%NZ)" --argjson identity "$expected" --argjson http "$http" \
    --argjson scanner "$scan" --argjson memory "$mem" --arg io "$io" --argjson inodes "$inode" \
    '{$at,$identity,$http,$scanner,$memory,$io,$inodes}' > "$RECEIPTS/$dst.json"
}

if [[ ${STARTUP_ONLY:-0} == 1 ]]; then
  # Early capture uses no HTTP, so cold pre-readiness is not counted as auth failure.
  span=${STARTUP_SECONDS:-150}
  [[ "$span" =~ ^[0-9]+$ && "$span" -ge 120 && "$span" -le 240 ]]
  end=$((SECONDS+span))
  previous=$SECONDS
  while :; do
    assert_identity
    (( SECONDS - previous <= 10 ))
    previous=$SECONDS
    mem=$(memory)
    io=$(cat "$cgroup/io.stat")
    [[ -n "$io" ]]
    inode=$(docker exec --user 10001:10001 "$container" df -Pi /data | awk 'NR==2{printf "{\"total\":%s,\"used\":%s,\"free\":%s}",$2,$3,$4}')
    jq -nce --arg at "$(date -u +%FT%T.%NZ)" --argjson identity "$expected" --argjson memory "$mem" \
      --arg io "$io" --argjson inodes "$inode" '{$at,$identity,$memory,$io,$inodes}' >> "$RECEIPTS/startup.jsonl"
    if (( SECONDS >= end )); then break; fi
    sleep 2
  done
  assert_identity
  printf 'Startup receipt only; no scanner or quiet verdict.\n'
  exit 0
fi

capture pre-a
signed --range 0-0 --output "$RECEIPTS/range-byte.synthetic" --write-out '%{response_code} %{size_download}\n' \
  "$MTC_RUSTFS_TEST_ENDPOINT$RUSTFS_EXISTING_OBJECT_PATH" > "$RECEIPTS/range.txt"
test "$(wc -c < "$RECEIPTS/range-byte.synthetic")" -eq 1
capture pre-b
bash "$d/verify-http-delta.sh" "$RECEIPTS/pre-a.json" "$RECEIPTS/pre-b.json" single-get "$RECEIPTS/range.txt"

i=0
end=$((SECONDS + WATCH_SECONDS))
while :; do
  printf -v step 'quiet-%04d' "$i"
  capture "$step"
  (( SECONDS >= end )) && break
  sleep 10
  i=$((i+1))
done

capture post-a
MTC_TEST_S3_ENDPOINT="$MTC_RUSTFS_TEST_ENDPOINT" MTC_TEST_S3_BUCKET="$MTC_RUSTFS_TEST_BUCKET" \
MTC_TEST_S3_ACCESS_KEY="$MTC_RUSTFS_TEST_ACCESS_KEY" MTC_TEST_S3_SECRET_KEY="$MTC_RUSTFS_TEST_SECRET_KEY" \
  cargo test --locked --test archive_s3 minio_put_get_list_missing_and_read_limit -- --exact --nocapture |
  tee "$RECEIPTS/canary.log"
grep -F '1 passed; 0 failed; 0 ignored' "$RECEIPTS/canary.log"
capture post-b
python3 "$d/verify-receipt.py" quiet "$RECEIPTS"
