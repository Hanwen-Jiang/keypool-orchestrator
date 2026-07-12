#!/bin/sh
set -eu

app_root=${KEYPOOL_APP_ROOT:-/app}
worker_path=${KEYPOOL_GITHUB_WORKER_PATH:-$app_root/workers/github-node/src/worker.js}

case ${1:-stdio} in
  -h|--help)
    printf '%s\n' 'github-node worker entrypoint: [stdio|health|--help]'
    ;;
  health)
    output=$(
      printf '%s\n' \
        '{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersions":["keypool.worker/v1"],"controller":{"id":"container-health","version":"1.0.0"},"maxFrameBytes":4194304}}' \
        '{"jsonrpc":"2.0","id":2,"method":"health","params":{}}' |
        node "$worker_path"
    )
    printf '%s\n' "$output" | grep -q '"status":"healthy"'
    printf '%s\n' '{"status":"healthy","worker":"github-node"}'
    ;;
  stdio)
    if [ "$#" -gt 0 ]; then
      shift
    fi
    exec node "$worker_path" "$@"
    ;;
  *)
    printf '%s\n' "github-node worker: unsupported command $1" >&2
    exit 2
    ;;
esac
