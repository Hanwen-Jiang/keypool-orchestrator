#!/bin/sh
set -eu

app_root=${KEYPOOL_APP_ROOT:-/app}
python=${KEYPOOL_PYTHON:-}
if [ -z "$python" ]; then
  if [ -x "$app_root/.venv/bin/python" ]; then
    python=$app_root/.venv/bin/python
  else
    python=python3
  fi
fi
python_path=${KEYPOOL_PYTHONPATH:-$app_root/workers/compatibility-python/src}

case ${1:-stdio} in
  -h|--help)
    printf '%s\n' 'compatibility-python worker entrypoint: [stdio|health|--help]'
    ;;
  health)
    output=$(
      printf '%s\n' \
        '{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersions":["keypool.worker/v1"],"controller":{"id":"container-health","version":"1.0.0"},"maxFrameBytes":4194304}}' \
        '{"jsonrpc":"2.0","id":2,"method":"health","params":{}}' |
        PYTHONPATH="$python_path" "$python" -m keypool_compat.worker
    )
    printf '%s\n' "$output" | grep -q '"status":"healthy"'
    printf '%s\n' '{"status":"healthy","worker":"compatibility-python"}'
    ;;
  stdio)
    if [ "$#" -gt 0 ]; then
      shift
    fi
    exec env PYTHONPATH="$python_path" "$python" -m keypool_compat.worker "$@"
    ;;
  *)
    printf '%s\n' "compatibility-python worker: unsupported command $1" >&2
    exit 2
    ;;
esac
