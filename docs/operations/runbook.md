# Operations Runbook

## Start and readiness

```bash
docker compose up -d --wait
docker compose ps -a
docker compose exec poold poolctl health --url http://127.0.0.1:8080
```

`poold` performs database recovery and probes both workers before starting the
REST listener. `/healthz` indicates process health; `/readyz` indicates API
readiness. A failed worker preflight prevents a ready status.

The expected steady state is `keypool-secret-init` at `Exited (0)` and `poold`
healthy. The initializer has no network and is the only service that mounts the
raw Docker secret; `poold` reads its mode-`0400` staged copy from the run volume.

## Enable guarded GitHub and mail workers

Default startup explicitly forces child workers to fixture mode. For Compose,
set exact `1` and recreate the service:

```bash
KEYPOOL_ENABLE_LIVE_WORKERS=1 docker compose up -d --build --force-recreate --wait
docker compose logs poold
```

For a native controller, add `--enable-live-workers` to the full `poold`
command. Do not substitute `true` or another value in Compose. The startup JSON
must show GitHub `enabledModes` containing `live` and `readinessReason` equal to
`ready` before submitting a live-mode job. Compatibility must also show
`enabledModes` containing `live`, `readinessReason` equal to `ready`, and the
profile's selected source in `enabledTransports` (`mail-api`, `imap`, or
`pop3`). Only these sanitized readiness fields are exposed; browser paths, mail
endpoints, and dependency details are intentionally omitted.

This flag enables worker capability only. It does not authorize `make
test-live`, which still requires exact `KEYPOOL_ENABLE_LIVE_TESTS=1` plus named
disposable resources.

Before live GitHub work, verify all controller-owned inputs:

- a durable reserved identity with transient email/password references;
- the exact active mailbox resource and an available lease;
- `otp.providerTask=mail.otp.poll` and one exact selected
  `mail-message-api`, `mail-message-imap`, or `mail-message-pop3` connector;
- schema-valid `mail.message` settings whose `source` matches that connector,
  with request-scoped address and optional/required auth references;
- a writable owner-only attempt run directory;
- for provider proxy use, one installed `proxy-static-secret`,
  `proxy-extraction-api`, or `proxy-rotating-gateway` connector whose ID matches
  `browser.proxyProviderId`, plus eligible tags/sites and available capacity;
- for legacy proxy use, one exact resource ID/secret reference pair and
  sufficient lease TTL;
- an immutable `githubSession.mode=live` profile with no fixture-only fields.

Registration and refresh use delayed OTP. The worker starts the browser first
but `poold` first dispatches and commits a compatibility-worker mailbox
snapshot. The browser calls the single-use attempt broker only when the OTP
input is visible; only then does the provider poll using the same immutable
mail configuration and durable prior-claim set. The claim is committed before
the controller resolves its owner-only OTP file for the browser callback. A
snapshot, transport, process, mapping, claim, or artifact failure stops this
path with its typed policy. Do not work around it by injecting fixture OTP
fields, switching transports, or letting the browser worker access a mailbox
directly.

Proxy selection has no runtime fallback: `required` must use the leased proxy,
and production `optional` is resolved to a complete binding or final direct
mode before browser mutation. Verification/refresh read the session's stored
logical affinity and renew only that resource; an unavailable affinity fails
closed even when the original policy was optional.

For static and gateway providers, verify each URL field is a supported secret
reference and not plaintext. For extraction providers, verify endpoint TLS or
the explicit HTTP allowance, bearer reference, timeout/body/TTL bounds, and the
strict `proxies[{id,url}]` response. The controller does not follow redirects.
The run root and `proxy-secrets` directory must be `0700`; extracted material
files must be regular non-symlinks with mode `0600`. Do not edit staged files or
SQLite inventory rows manually.

Capacity is enforced with proxy-only lease slots while mailbox/session resources
retain single-active-lease semantics. A normal site, OTP, challenge, or worker
failure is neutral to proxy health. Investigate a cooldown only when the
recorded reason is an explicit proxy-attributable outcome. Never clear cooldown,
change `proxyAffinityRef`, or swap an extraction ID to force a retry.

For automated challenge handling, verify that the immutable profile selects
exactly one installed solver connector. A remote `solver-documented-api`
selection is valid only for the advertised 2Captcha/YesCaptcha provider/type
matrix, `proxy_policy=providerless`, and a `direct` browser. A
`solver-local-supervised` selection requires pre-provisioned absolute
executable/config paths; it starts lazily on the first supported challenge and,
when proxy policy is `required`, must receive the same lease and resolved URL as
the browser. Never configure the local service to choose its own proxy.

The attempt broker gives OTP and challenge operations different single-use
capabilities. Challenge handling begins only after Node classifies the page and
extracts a closed site key/metadata bundle. A solution is applied once. An
unsupported or interactive type, incomplete extraction, missing handler, or a
challenge that remains after application pauses at `worker.manual-required`;
do not retry via another provider, switch local/remote mode, change proxy
identity, or continue direct. Remote/local cancellation and attempt shutdown
own provider cancel and child-process cleanup. Challenge tokens, fields, task
IDs, provider text, proxy URLs, and solution artifacts must not appear in logs
or diagnostic bundles.

Review lifecycle resource updates after each attempt. Active results create or
replace owner-only session material; login-required results retain the resource
for operator handling; suspended results quarantine it before the job failure
policy runs. Never return a quarantined session to usable inventory manually.

A `worker.manual-required` checkpoint is not wizard repair. `poolctl run resume`
reports the safe worker checkpoint and leaves it paused; this milestone has no
generic command that performs the external operator action or clears that
checkpoint. Preserve it until a task-specific, tested resume adapter exists.

## Consume a live site through GitHub OAuth

Trigger `site.oauth.consume` independently from `github.session.produce`. Before
the consumption job, verify:

- the job uses the same immutable profile revision and `sourceIdentityRef` that
  produced the session;
- the derived `github-session` resource is `active`, has no conflicting lease,
  and any stored `proxyAffinityRef` can be renewed exactly;
- the target is selected under `sites.selected`, its selected groups and key
  options still validate, and the installed manifest/version declares
  `new-api-github-v1`;
- `naming.key_template` renders bounded deterministic names;
- every `sinks.selected` instance is installed and schema-valid, including an
  Any2API `delivery` object where applicable;
- GitHub worker readiness advertises `live`.

The controller does not produce a replacement session or choose a replacement
proxy. It projects the installed callback declaration, while Node makes the
actual callback request inside the one Playwright context that owns the target
cookie jar. Every selected group is revalidated before the first key mutation.
Key reconciliation is lookup-before-create and re-list-after-ambiguous-create;
do not change the name template to work around an uncertain response.

A successful attempt yields one credential per selected group and queues all
selected sink routes in one outbox transaction. If route compilation or batch
validation fails, there is no partial credential/delivery batch. A target or
transport failure does not damage the GitHub session. Only a GitHub login
redirect changes it to `login_required`, and only explicit suspension
quarantines it.

## Initialize and trigger

```bash
docker compose exec poold poolctl init --non-interactive --fixture
docker compose exec poold poolctl profile list
docker compose exec poold poolctl run --profile fixture-mail
```

For dynamic triggers, send an immutable revision, target, protocol, and job type
to `POST /v1/runs` with a bearer token and unique `Idempotency-Key`. Repeating
the same identity returns the same run instead of duplicating acquisition.

## Inspect and resume

Use `GET /v1/runs/{id}` or MCP `run.inspect` to read the sanitized run
projection. For a paused run, repair only the checkpoint field and resume with:

```bash
poolctl run resume RUN_ID
```

MCP `run.resume` provides the same state transition for external agents when
no repair checkpoint is present. For a run with a stale-option checkpoint,
only `poolctl` performs the required one-node prompt and confirmation; REST and
MCP resume calls return a conflict instead of bypassing repair. Terminal runs
cannot be resumed.

## Outbox operations

Delivery failures leave the acquired credential committed. Transient failures
leave the job in `delivery_pending` and the delivery in `retry_wait`; the daemon
keeps polling and retries due deliveries independently. Permanent malformed or
unsupported sink configuration records `dead` and moves the job to `failed`
after other independent deliveries are attempted. Do not rerun registration to
repair a sink outage. Verify the exact profile revision, selected sink
manifest, secret references, sink health, and remote idempotency lookup before
changing configuration.

For Any2API, verify the immutable profile's `delivery` provider/cardinality and
the compiled outbox mapping before retrying. Kiro/Grok profile delivery requires
`name_template` plus `activate: true`; creating either can switch the panel's
active item. Cursor/ChatGPT/Blink requires `singleton_policy` of `merge` or
`replace`. `merge` preserves other known panel fields; `replace` clears them.
Do not use a singleton route as a multi-account pool.

An Any2API attempt performs login, remote reconciliation, and only then a
write. One 401 may refresh the admin session. A second 401, an unknown response
shape, a deterministic-ID collision, or an unsupported provider is permanent
for that delivery; 408, 425, 429, 5xx, cancellation, deadline, and transport
failures remain in normal outbox retry. Never delete the committed credential
or rerun acquisition to clear an Any2API failure. Install separate connector
IDs for separate panel instances and rotate `admin_password_ref` at its owner
source rather than writing a password into the profile.

## Legacy import

Stop automated acquisition for the target profile, preserve a read-only copy
of every source, then run the confirmed command documented in
`docs/migration/legacy-import.md`. Use an exact immutable profile revision and
verify the requested sink is both installed and selected by that revision.

Import only queues pending outbox rows; it never uploads synchronously. Review
the redacted report and queued counts, then repeat the command and require zero
new credentials/deliveries before restarting normal delivery. Source bytes
must remain unchanged. Back up SQLite and the imported-secret directory
together.

## Graceful shutdown

```bash
docker compose stop -t 30 poold
```

SIGTERM cancels scheduler and job loops, stops accepting HTTP work, performs a
bounded HTTP shutdown, and lets active worker cancellation finish. On restart,
recovery interrupts stale attempts, releases leases, resets resumable jobs, and
recovers pending deliveries.

## Logs and diagnostics

Controller output is structured and redacted. Worker stdout is protocol-only;
bounded stderr is sanitized before inclusion in errors. Diagnostic bundles omit
resolved secret values and private runtime artifacts. For live GitHub attempts,
they also omit email/password/OTP values, cookies, browser profiles, proxy URLs,
page HTML, screenshots, query strings, worker error JSON, and quarantined
session material. Live site OAuth diagnostics additionally omit authorization
codes/state, target cookies, revealed keys, and partial key artifacts.

Build one owner-only bundle from persisted state with:

```bash
poolctl diagnostics build \
  --run-id RUN_ID \
  --attempt-id ATTEMPT_ID \
  --output ./diagnostics/RUN_ID.json
```

The attempt must belong to the run. The loader reads at most 4 MiB of resolved
config and at most 10,000 events plus 10,000 artifacts; an overflow or mismatch
fails before creating the output. SQLite is opened in query-only mode without
creating, migrating, or changing the database. The loader never selects event
messages/payloads, attempt error JSON, artifact metadata, credential rows, or
artifact contents.

The resulting `0600` file contains config field paths, event sequence/stage/
time/severity/category, and hashes of non-sensitive artifact paths. Stdout
contains only schema version, generation time, bundle hash, and counts.

## Routine checks

- Check `/readyz` and both worker entrypoint `health` commands.
- Monitor queued/paused/failed job counts and due outbox deliveries.
- Verify data, run, secret, and backup permissions.
- Run `make dependency-audit` and `make release-scan` before upgrades.
- Back up SQLite and referenced secret material as one consistency unit.
