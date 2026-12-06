#!/usr/bin/env bash
# GHA diagnostic only. Run from the reviewed harness checkout after retrieving
# and verifying the original optimized artifact. Arguments: binary sha256 output-dir.
set -euo pipefail
binary=$(realpath "${1:?verified optimized binary}")
expected=${2:?verified binary sha256}
out=$(realpath -m "${3:?artifact output directory}")
[[ $expected =~ ^[0-9a-f]{64}$ ]]
[[ $(sha256sum "$binary" | cut -d' ' -f1) == "$expected" ]]
mkdir -p "$out"
command -v bpftrace >/dev/null || { echo 'Unavailable: existing runner has no bpftrace' >&2; exit 3; }
sudo -n bpftrace -q -e 'BEGIN { exit(); }' >"$out/preflight.log" 2>&1 ||
  { echo 'Unavailable: existing runner cannot attach BPF' >&2; exit 3; }
git rev-parse HEAD >"$out/harness-revision.txt"
printf '%s\n' "$expected" >"$out/binary-sha256.txt"
node "$MTC_DIAG_HARNESS" --profile acceptance --binary "$binary" \
  --gateway-limit-mib 256 --gateway-headroom-mib 32 --output "$out/acceptance-profile.json" \
  >"$out/harness.log" 2>&1 &
harness=$!
cleanup() {
  local role
  if [[ -n ${sampler:-} ]]; then kill "$sampler" 2>/dev/null || :; fi
  # The benchmark launches role processes in detached process groups. Restrict
  # cleanup to the verified binary and serve arguments under our Node process.
  while read -r role; do
    [[ $(readlink "/proc/$role/exe" 2>/dev/null || :) == "$binary" ]] || continue
    [[ $(tr '\0' ' ' <"/proc/$role/cmdline") == *' serve --role '* ]] || continue
    kill -TERM -- "-$role" 2>/dev/null || :
  done < <(pgrep -P "$harness" || :)
  kill -TERM "$harness" 2>/dev/null || :
  wait "$harness" 2>/dev/null || :
}
trap cleanup EXIT
pid=
for ((i=0; i<300; ++i)); do
  kill -0 "$harness" 2>/dev/null || { echo 'Harness exited before soak' >&2; exit 4; }
  pid=$(python3 - "$out/harness.log" <<'PY'
import json, sys
with open(sys.argv[1]) as f:
    for line in f:
        try: row = json.loads(line).get("soak_progress", {})
        except (json.JSONDecodeError, AttributeError): continue
        if row.get("phase") == "initial":
            print(int(row["process_pid"]))
            break
PY
)
  [[ -z $pid ]] || break
  sleep 1
done
[[ $pid =~ ^[0-9]+$ && $(readlink "/proc/$pid/exe") == "$binary" ]]
[[ $(tr '\0' ' ' <"/proc/$pid/cmdline") == *' serve --role gateway '* ]]
expected_glibc=glibc.malloc.mmap_threshold=65536
[[ $MTC_DIAG_AB_ARM == A ]] || expected_glibc+=:glibc.malloc.arena_max=2
tr '\0' '\n' <"/proc/$pid/environ" | awk -v wanted="GLIBC_TUNABLES=$expected_glibc" '$0==wanted { found=1 } END { exit !found }'
printf '%s\n' "$expected_glibc" >"$out/gateway-glibc-verified.txt"
# Read-only, role-scoped mapping and handle totals; never retain paths or contents.
(
  while [[ $(readlink "/proc/$pid/exe" 2>/dev/null || :) == "$binary" ]]; do
    date -u +%FT%TZ
    awk '/^(Rss|Pss_Anon|Pss_File|Anonymous|Private_Dirty|Swap):/ {print}' "/proc/$pid/smaps_rollup" 2>/dev/null || :
    awk '$6 ~ /sqlite|\.db(-wal|-shm)?$/ {db++} $6 ~ /^\/tmp\// {temp++} / \(deleted\)$/ {gone++} END {printf "db_maps=%d tmp_maps=%d deleted_maps=%d
", db,temp,gone}' "/proc/$pid/maps" 2>/dev/null || :
    readlink "/proc/$pid/fd/"* 2>/dev/null |
      awk '/sqlite|\.db(-wal|-shm)?( \(deleted\))?$/ {db++} /^\/tmp\// {temp++} / \(deleted\)$/ {gone++} END {printf "db_fds=%d tmp_fds=%d deleted_fds=%d
", db,temp,gone}' || :
    sleep 60 & wait $!
  done
) >"$out/gateway-residency-counts.log" &
sampler=$!

libc=$(awk '$6 ~ /\/libc\.so\.6$/ { print $6; exit }' "/proc/$pid/maps")
[[ -n $libc && -r $libc ]]
printf '%s\n' "$pid" >"$out/gateway-pid.txt"
printf '%s\n' "$libc" >"$out/glibc-path.txt"
cat >"$out/trace.bt" <<BT
uprobe:$libc:malloc /pid == $pid && (rand & 31) == 0/ {
  @malloc_size[ustack(20)] = hist(arg0);
}
uprobe:$libc:calloc /pid == $pid && (rand & 31) == 0/ {
  @calloc_size[ustack(20)] = hist(arg0 * arg1);
}
uprobe:$libc:realloc /pid == $pid && (rand & 31) == 0/ {
  @realloc_size[ustack(20)] = hist(arg1);
}
uprobe:$libc:free /pid == $pid && arg0 != 0 && (rand & 31) == 0/ {
  @free_calls[ustack(20)] = count();
}
interval:s:60 {
  time("%H:%M:%S UTC\n");
  print(@malloc_size); clear(@malloc_size);
  print(@calloc_size); clear(@calloc_size);
  print(@realloc_size); clear(@realloc_size);
  print(@free_calls); clear(@free_calls);
  @minutes++;
  if (@minutes >= 6) { exit(); }
}
BT
TZ=UTC sudo -n timeout --signal=INT 390s bpftrace -q -p "$pid" "$out/trace.bt" >"$out/glibc-stacks.log" 2>&1
if grep -q '@.*_size\[' "$out/glibc-stacks.log"; then
  printf '%s\n' captured >"$out/stack-status.txt"
else
  printf '%s\n' unavailable >"$out/stack-status.txt"
fi
harness_result=0
wait "$harness" || harness_result=$?
kill "$sampler" 2>/dev/null || :
wait "$sampler" 2>/dev/null || :
trap - EXIT
printf '%s\n' "$harness_result" >"$out/harness-exit-code.txt"
[[ $harness_result == 0 || $harness_result == 2 ]]
test -s "$out/acceptance-profile.json"
echo 'Diagnostic only; official acceptance unchanged.'
grep -qx captured "$out/stack-status.txt"
