#!/usr/bin/env bash
set -euo pipefail

if [[ "$RUNNER_ENVIRONMENT" == github-hosted ]]; then
  case "$1" in
    start)
      docker run --detach --name rustfs-contract --publish 127.0.0.1:19000:9000 \
        --memory 1g --cpus 2 \
        --env RUSTFS_ACCESS_KEY --env RUSTFS_SECRET_KEY \
        --env RUSTFS_ADDRESS=:9000 --env RUSTFS_CONSOLE_ENABLE=false \
        --env RUSTFS_OBS_LOG_DIRECTORY= --env RUSTFS_OBS_LOGGER_LEVEL=warn \
        --entrypoint /usr/bin/rustfs \
        rustfs/rustfs:1.0.4@sha256:ed9210d6411d77ffceb70d94b964a3cb7d225983368bc25bebe01e995293dcc2 /data
      ;;
    restart) docker restart rustfs-contract ;;
    diagnostics)
      docker inspect rustfs-contract --format 'OOMKilled={{.State.OOMKilled}}' || exit 0
      docker stats --no-stream rustfs-contract
      docker logs --tail 100 rustfs-contract
      ;;
    *) exit 2 ;;
  esac
  exit 0
fi

test "$RUNNER_ENVIRONMENT" = self-hosted
dir="$RUNNER_TEMP/archive-rustfs"
case "$1" in
  start)
    mkdir -m 700 "$dir" "$dir/data"
    install -m 0400 /opt/gha-fixtures/rustfs/usr/bin/rustfs "$dir/rustfs"
    echo "96eab436e123765d17ca432419750ddc02836de503310615dfee7b6e9e0d5ecc  $dir/rustfs" | sha256sum --check --strict
    chmod 0500 "$dir/rustfs"
    ;;
  restart)
    # Require the original process to exit before probing the same data directory.
    pid=$(<"$dir/pid")
    test "$(readlink "/proc/$pid/exe")" = "$dir/rustfs"
    kill -TERM "$pid"
    for attempt in {1..30}; do
      [[ -e "/proc/$pid/exe" ]] || break
      sleep 1
    done
    test ! -e "/proc/$pid/exe"
    ;;
  diagnostics)
    if [[ -f "$dir/server.log" ]]; then tail -100 "$dir/server.log"; fi
    if [[ -f /sys/fs/cgroup/memory.events ]]; then cat /sys/fs/cgroup/memory.events; fi
    exit 0
    ;;
  *) exit 2 ;;
esac

RUSTFS_ADDRESS=127.0.0.1:19000 RUSTFS_CONSOLE_ENABLE=false RUSTFS_OBS_LOG_DIRECTORY= RUSTFS_OBS_LOGGER_LEVEL=warn \
  "$dir/rustfs" "$dir/data" </dev/null >>"$dir/server.log" 2>&1 &
echo "$!" > "$dir/pid"
