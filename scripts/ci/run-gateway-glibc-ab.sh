#!/usr/bin/env bash
# Run only inside the existing, approved manual GHA diagnostic job.
set -euo pipefail
binary=$(realpath "${1:?signed optimized gateway from official artifact}")
expected=${2:?official artifact binary SHA256}
revision=${3:?official full 40-digit source revision}
out=$(realpath -m "${4:?evidence directory}")
[[ $expected =~ ^[0-9a-f]{64}$ && $revision =~ ^[0-9a-f]{40}$ ]]
[[ $(git rev-parse HEAD) == "$revision" ]]
git diff --quiet
git diff --cached --quiet
[[ $(sha256sum "$binary" | cut -d' ' -f1) == "$expected" ]]
mkdir -m 700 -p "$out"
[[ ! -e $out/A && ! -e $out/B ]]
script_dir=$(dirname "$(realpath "$0")")
harness_dir=$(realpath tests/load)
overlay="$harness_dir/.diagnostic-memory-ab-$$.ts"
trap 'rm -f -- "$overlay"' EXIT
python3 "$script_dir/prepare-gateway-glibc-ab.py" "$harness_dir/benchmark-memory.ts" "$overlay"
node --check "$overlay"
for arm in A B; do
  env MTC_DIAG_AB_ARM="$arm" MTC_DIAG_HARNESS="$overlay" bash "$script_dir/trace-gateway-glibc-ab-arm.sh" "$binary" "$expected" "$out/$arm"
done
python3 - "$out" "$expected" "$revision" <<'PY'
import json, pathlib, sys
out = pathlib.Path(sys.argv[1])
result = {}
for arm in ("A", "B"):
    r = json.loads((out / arm / "acceptance-profile.json").read_text())
    assert r["git_revision"] == sys.argv[3]
    assert r["binary_sha256"] == r["binary_sha256_after"] == sys.argv[2]
    soak = r["soak"]
    assert soak["configured_seconds"] == 900
    assert soak["ttfb_samples"] == soak["successes"]
    result[arm] = {k: r[k] for k in (
        "configuration", "profile", "system", "runtime_topology", "resource_budget",
        "native_allocator_environment", "diagnostic_gateway_glibc_tunables", "checks",
    )}
    result[arm]["soak"] = {k: v for k, v in soak.items() if k not in ("failure_samples", "first_failure_evidence")}
for k in ("configuration", "profile", "system", "runtime_topology", "native_allocator_environment"):
    assert result["A"][k] == result["B"][k], f"confounder: {k}"
assert result["B"]["diagnostic_gateway_glibc_tunables"] == result["A"]["diagnostic_gateway_glibc_tunables"] + ":glibc.malloc.arena_max=2"
(out / "comparison.json").write_text(json.dumps(result, indent=2) + "\n")
PY
