#!/usr/bin/env bash
set -euo pipefail

sample=$1
case "$sample" in
  exact|observed-1|observed-2) ;;
  *) exit 2 ;;
esac

pg=
ch=
# shellcheck disable=SC2317 # Called indirectly by the EXIT trap.
cleanup() {
  if [[ -n "$ch" ]]; then docker rm -fv "$ch" >/dev/null 2>&1 || true; fi
  if [[ -n "$pg" ]]; then docker rm -fv "$pg" >/dev/null 2>&1 || true; fi
}
trap cleanup EXIT

pg=$(docker run --detach --rm --publish 127.0.0.1::5432 \
  --env POSTGRES_DB=memeloop_token_center_test \
  --env POSTGRES_USER=token_center --env POSTGRES_PASSWORD=token_center \
  "$PG_IMAGE")
ch=$(docker run --detach --rm --publish 127.0.0.1::8123 \
  --env CLICKHOUSE_SKIP_USER_SETUP=1 "$CH_IMAGE")
pg_address=$(docker port "$pg" 5432/tcp)
ch_address=$(docker port "$ch" 8123/tcp)
[[ "$pg_address" =~ ^127\.0\.0\.1:[0-9]+$ && "$ch_address" =~ ^127\.0\.0\.1:[0-9]+$ ]]

ready=false
for (( attempt=0; attempt<40; attempt++ )); do
  if docker exec "$pg" pg_isready -h 127.0.0.1 -U token_center -d memeloop_token_center_test >/dev/null 2>&1 &&
     curl --fail --silent --max-time 2 "http://$ch_address/ping" >/dev/null; then
    ready=true
    break
  fi
  sleep 3
done
if [[ "$ready" != true ]]; then
  echo "::error::Isolated PostgreSQL/ClickHouse services did not become ready for $sample"
  exit 1
fi

export MTC_TEST_POSTGRES_URL="postgres://token_center:token_center@$pg_address/memeloop_token_center_test"
export MTC_TEST_CLICKHOUSE_URL="http://$ch_address"
export MTC_REQUEST_HISTORY_URL="$MTC_TEST_CLICKHOUSE_URL"
log="$RUNNER_TEMP/history-evidence/$sample.log"
echo "HISTORY_SAMPLE arm=$ARM sample=$sample postgres_port=${pg_address##*:} clickhouse_port=${ch_address##*:}"
set +e
cargo test --locked --all-features --lib request_history_real_services_acceptance -- --ignored --nocapture --test-threads=1 2>&1 | tee "$log"
codes=("${PIPESTATUS[@]}")
status=${codes[0]}
if (( codes[1] != 0 )); then status=1; fi
set -e
printf '%s\t%s\n' "$sample" "$status" | tee -a "$RUNNER_TEMP/history-evidence/samples.tsv"
if ! grep -Fx 'running 16 tests' "$log"; then
  echo "::error::The ordinary 16-test real services group did not execute for $sample"
  exit 1
fi
exit "$status"
