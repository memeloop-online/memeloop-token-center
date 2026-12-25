#!/usr/bin/env bash
set -euo pipefail

# npm can report success after dropping an optional platform package.
# Exercise the actual loaders before starting the build or browser workers.
check_bindings() {
  node --input-type=module -e "import 'rolldown'; import 'lightningcss';"
}

install=(npm ci --include=optional --prefer-offline --no-audit)
"${install[@]}"
if ! check_bindings; then
  echo "::warning::Web native bindings failed to load; retrying the locked install once from the npm cache."
  "${install[@]}" --fetch-retries=0
  check_bindings
fi
