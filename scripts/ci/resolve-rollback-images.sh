#!/usr/bin/env bash
set -euo pipefail

cd "${1:?release asset directory required}"
tag=${2:?expected version tag required}
revision=${3:?expected revision required}
[[ $tag =~ ^v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$ ]]
[[ $revision =~ ^[0-9a-f]{40}$ ]]
for file in release-identity.json ghcr-release-manifest.json; do
  awk -v name="$file" 'NF == 2 && $2 == name {print $1 "  " name}' SHA256SUMS |
    sha256sum --check --status
done
jq -er --arg tag "$tag" --arg revision "$revision" --slurpfile manifest ghcr-release-manifest.json '
  select(.schema_version == 1 and .tag == $tag and ("v" + .version) == $tag and
    .revision == $revision and .images == $manifest[0] and
    ([.images[].image] | sort) == [
      "ghcr.io/memeloop-online/memeloop-token-center",
      "ghcr.io/memeloop-online/memeloop-token-center-plugin-installer"
    ] and all(.images[]; .revision == $revision and .tag == ("sha-" + $revision) and
      (.digest | test("^sha256:[0-9a-f]{64}$")) and .reference == (.image + "@" + .digest)))
  | .images[].reference
' release-identity.json
