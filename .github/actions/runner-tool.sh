#!/usr/bin/env bash
set -euo pipefail
tool=$1 sha=$2 destination=$3
cached="${ACTIONS_RUNNER_ACTION_ARCHIVE_CACHE:-/opt/runner-action-archives}/tools/$tool.tar.gz"
verify() { echo "$sha  $destination" | sha256sum --check --strict; }
if [[ -f "$cached" && ! -L "$cached" ]] && install -m600 "$cached" "$destination" && verify; then
  echo "Using runner archive for $tool"
  exit 0
fi
# Without a URL the caller handles the same-run artifact fallback.
[[ $# == 4 ]] || exit 1
curl --fail --location --retry 3 --retry-all-errors --max-time 120 "$4" --output "$destination"
verify
