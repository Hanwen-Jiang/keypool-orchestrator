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

## GitHub live mode is not advertised

Read the GitHub worker `enabledModes` and `readinessReason` in the first `poold`
status document. Native startup requires `--enable-live-workers`; Compose
requires exact `KEYPOOL_ENABLE_LIVE_WORKERS=1` and service recreation. Values
such as `true` do not enable it. `disabled` means the process gate is off;
`playwright_version_mismatch` requires the locked package;
`chromium_unavailable` or `chromium_not_executable` requires a regular
executable browser in the worker runtime. Browser paths are intentionally not
reported.

`KEYPOOL_ENABLE_LIVE_TESTS` does not enable a production worker, and
`KEYPOOL_ENABLE_LIVE_WORKERS` cannot authorize `make test-live`.

## Compatibility live mail mode is not advertised

Read the compatibility worker's `enabledModes`, `enabledTransports`, and
`readinessReason` in the first `poold` status document. `disabled` means the
exact process gate is off. `mail_transport_unavailable` means the worker found
none of the fixed mail transports. `ready` means at least one is available, not
that every transport is available; confirm that the profile's exact selected
source appears in `enabledTransports`. Reinstall the compatibility dependency
set or select a verified connector through a new immutable revision. Do not
edit a persisted revision or switch transports during an attempt.

## Live GitHub OTP fails before browser dispatch

The controller snapshots the selected mailbox before starting the browser. A
failure here usually means the immutable `connectors.mail-message` selection
does not exactly match `mail.message.source`, the connector schema is
incomplete, the address/auth reference cannot resolve, the mailbox lease is
invalid, or the compatibility transport failed. Inspect the typed run category
and sanitized diagnostic fields. Preserve the identity reservation and lease
evidence; do not add fixture OTP, direct mailbox access, or a fallback
transport.

If the snapshot succeeds but polling fails, check provider reachability,
mapping/remote shape, deadline, durable prior claims, and owner-only run/artifact
permissions. A stale mapping pauses only at its worker checkpoint; a timeout or
operator resend requirement remains manual. Reusing an already claimed message
ID is intentionally rejected across attempts, including after resource release.

## Run is paused for worker manual action

`worker.manual-required` identifies a worker/operator checkpoint, not a stale
configuration wizard node. `poolctl run resume` deliberately leaves it paused
and prints only the safe checkpoint name. Do not edit `checkpoint_json` or force
the job to preflight. A task-specific resume adapter must validate the external
action before clearing this state.

## Required proxy fails

A required proxy never falls back to direct access. For a provider profile,
verify `browser.proxyProviderId` exactly matches `connectors.proxy`, required
tags match inventory, `github.com` is eligible, capacity is available, the item
is unexpired, and cooldown is clear. For static/gateway material, verify the
secret reference resolves to a supported URL. For extraction, verify the
redirect-free endpoint returns one bounded strict `proxies[{id,url}]` payload
and that the owner-only `proxy-secrets` directory is writable.

For a legacy profile, verify the exact resource ID, paired transient reference,
active lease, and TTL. For production `optional`, the controller must decide a
complete binding or final direct mode before browser mutation. Verification and
refresh use the session's stored `proxyAffinityRef`; they do not select another
resource or change to direct when that affinity becomes unavailable. Do not
penalize or quarantine a proxy for an unrelated site, OTP, challenge, or worker
failure.

## GitHub session is quarantined

Suspension and explicit quarantine updates are persisted before terminal error
policy. Do not relabel the row as active. Inspect safe lifecycle reason codes,
replace or rotate the underlying identity only through a new controlled job,
and keep owner-only session material out of diagnostics.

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

## Any2API delivery is dead or retrying

Inspect the exact immutable profile, connector ID, and redacted delivery
mapping. `base_url` must identify the intended instance and
`admin_password_ref` must remain a supported secret reference. A first 401
causes one re-login; a second 401 is `invalid_config`. HTTP 408, 425, 429, 5xx,
deadline, cancellation, and transport failures are retryable without rerunning
acquisition.

For Kiro/Grok, confirm the mapping uses `cardinality: collection` and explicit
`activate: true`. A deterministic target with different credential material is
an occupied-ID fatal error and must be investigated, not bypassed with a random
ID. For Cursor/ChatGPT/Blink, confirm `cardinality: singleton` and review the
chosen `merge` or `replace` consequence. Windsurf, discovery, arbitrary paths,
redirects, oversized/non-JSON/duplicate-key responses, and unknown fields are
intentionally unsupported.

## Permission or artifact errors

Data, run, secret, and generated credential files must be owner-only. Artifact
references must be relative to the assigned run directory and cannot traverse
or cross symlinks. Correct ownership/modes instead of disabling validation.

## Docker is unavailable

Run `go test ./internal/distribution`, worker entrypoint health commands,
`make verify`, and `make test-race`. Record container build/up as an external
blocker; static inspection is not equivalent to a successful image build.
