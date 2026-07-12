#!/bin/sh
set -eu

umask 077

case ${1:-} in
  -h|--help)
    printf '%s\n' 'keypool-orchestrator container: [poold options|poolctl ...|poolmcp ...]'
    exit 0
    ;;
  poold|poolctl|poolmcp)
    command_name=$1
    shift
    exec "/app/bin/$command_name" "$@"
    ;;
  ?*)
    exec "$@"
    ;;
esac

data_directory=${KEYPOOL_DATA_DIR:-/var/lib/keypool}
run_directory=${KEYPOOL_RUN_DIR:-/var/run/keypool}
listen_address=${KEYPOOL_LISTEN_ADDRESS:-0.0.0.0:8080}
api_token_ref=${KEYPOOL_API_TOKEN_REF:-file:///run/secrets/keypool-api-token}
repository_root=${KEYPOOL_REPOSITORY_ROOT:-/app/repository}
github_worker=${KEYPOOL_GITHUB_WORKER_COMMAND:-/usr/local/bin/worker-entrypoint-github}
compatibility_worker=${KEYPOOL_COMPATIBILITY_WORKER_COMMAND:-/usr/local/bin/worker-entrypoint-compatibility}
local_sink_ids=${KEYPOOL_LOCAL_SINK_IDS:-sink-local}

if [ ! -w "$data_directory" ] || [ ! -w "$run_directory" ]; then
  printf '%s\n' 'container data and run directories must be writable by the runtime user' >&2
  exit 1
fi

exec /app/bin/poold \
  --database "$data_directory/keypool.db" \
  --listen "$listen_address" \
  --api-token-ref "$api_token_ref" \
  --repository-root "$repository_root" \
  --run-root "$run_directory/jobs" \
  --fixture-root "$repository_root/testdata/fixtures" \
  --github-worker "$github_worker" \
  --compatibility-worker "$compatibility_worker" \
  --local-sink-id "$local_sink_ids" \
  --local-sink-root "$data_directory/local-sink"
