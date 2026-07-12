#!/bin/sh
set -eu

if [ "${1:-}" = "--help" ] || [ "${1:-}" = "-h" ]; then
  printf '%s\n' 'worker-docker-compatibility.sh: run the compatibility worker over Docker stdio'
  printf '%s\n' 'requires KEYPOOL_RUN_ROOT; optional KEYPOOL_COMPATIBILITY_WORKER_IMAGE and KEYPOOL_WORKER_NETWORK'
  exit 0
fi

: "${KEYPOOL_RUN_ROOT:?KEYPOOL_RUN_ROOT must identify the controller run directory}"
case $KEYPOOL_RUN_ROOT in
  /*) ;;
  *) printf '%s\n' 'KEYPOOL_RUN_ROOT must be absolute' >&2; exit 2 ;;
esac

image=${KEYPOOL_COMPATIBILITY_WORKER_IMAGE:-keypool-orchestrator/compatibility-worker:local}
network=${KEYPOOL_WORKER_NETWORK:-none}

exec docker run --rm -i \
  --read-only \
  --tmpfs /tmp:rw,noexec,nosuid,size=256m \
  --user "$(id -u):$(id -g)" \
  --network "$network" \
  --env HOME=/tmp \
  --mount "type=bind,src=$KEYPOOL_RUN_ROOT,dst=$KEYPOOL_RUN_ROOT" \
  "$image" stdio
