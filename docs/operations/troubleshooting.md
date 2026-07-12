# Troubleshooting

## Controller never becomes ready

Read `docker compose logs poold`. `poold` reports ready only after database
recovery and successful `initialize` plus `health` for both workers. Run:

```bash
docker compose run --rm poold worker-entrypoint-github health
docker compose run --rm poold worker-entrypoint-compatibility health
```

Check that the data/run volumes are writable by UID/GID `1000:1000`, while the
application filesystem remains read-only.

## API authentication fails

The Compose default reads `deploy/fixture-api-token.txt`. A custom deployment
must set `KEYPOOL_API_TOKEN_FILE` before container creation. Recreate the
container after changing a Docker secret; changing the source file does not
replace an already mounted secret in every runtime.

## `poolctl` uses the wrong database

Inside the image, `KEYPOOL_DATA_DIR=/var/lib/keypool` is the default. Outside
the image, pass `--data-dir` or `--database` explicitly. Inspect
`<data-dir>/config/system.json` for references, not secret values.

## Run remains queued

Confirm `poold` is running with complete pipeline flags and that the job polling
loop did not stop after an earlier fatal job error. Check worker health and the
run's immutable profile `run.jobType`; valid fixture job types are
`site.register`, `github.session.produce`, and `site.oauth.consume`.

## OAuth reports no usable session

Run the independent production profile and wait for success, or recreate the
offline fixture state with `poolctl init --non-interactive --fixture`. Inspect
resources for an active, non-quarantined, non-released `github-session` with no
active lease.

## Delivery retries without completing

Do not rerun acquisition. Check sink discovery, authentication references,
remote idempotency lookup, destination groups, and retry due time. A deleted
group should pause at `stale_remote_config` and request only a replacement
group. Run `poolctl run resume RUN_ID`; choose `run-only` to preserve the
profile revision or `new-revision` to retain the original and create a repaired
revision. REST and MCP cannot bypass this checkpoint.

## Permission or artifact errors

Data, run, secret, and generated credential files must be owner-only. Artifact
references must be relative to the assigned run directory and cannot traverse
or cross symlinks. Correct ownership/modes instead of disabling validation.

## Docker is unavailable

Run `go test ./internal/distribution`, worker entrypoint health commands,
`make verify`, and `make test-race`. Record container build/up as an external
blocker; static inspection is not equivalent to a successful image build.
