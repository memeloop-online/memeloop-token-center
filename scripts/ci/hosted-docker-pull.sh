#!/usr/bin/env bash
# Call only for public Docker Hub pulls, before any workflow registry login.
set -euo pipefail

anonymous=false
for image in "$@"; do
  if [[ "$anonymous" == false ]]; then
    if output=$(docker pull --quiet "$image" 2>&1); then
      printf '%s\n' "$output"
      continue
    fi
    # Match the hosted login failures, not image pull quotas or network errors.
    case "$output" in
      *"incorrect username or password"*|*"failed to fetch oauth token: unexpected status from POST request to https://auth.docker.io/token: 429 "*) ;;
      *) printf '%s\n' "$output" >&2; exit 1 ;;
    esac

    echo "::warning::Docker Hub rejected the hosted login; retrying public pulls anonymously."
    # Keep the runner config intact and share the new config with later GHCR login.
    DOCKER_CONFIG=$(mktemp -d "$RUNNER_TEMP/docker.XXXXXXXX")
    export DOCKER_CONFIG
    echo "DOCKER_CONFIG=$DOCKER_CONFIG" >> "$GITHUB_ENV"
    anonymous=true
  fi
  docker pull --quiet "$image"
done
