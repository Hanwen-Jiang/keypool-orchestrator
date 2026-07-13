# Keypool Orchestrator

Keypool Orchestrator is a Go control plane for two offline-testable acquisition
protocols:

- `mail-register`: obtain mail, correlate OTP, register at a compatible site,
  normalize the resulting key, and deliver it through the outbox.
- `gh-session`: produce and manage GitHub session resources, then lease a
  session to an OAuth site and deliver the normalized site key through the same
  outbox.

The controller owns SQLite state, immutable profiles, schedules, leases,
credentials, and deliveries. Node and Python workers communicate only through
Worker Protocol v1 over stdio.

## Docker quickstart

The default Compose configuration binds to `127.0.0.1`, uses an explicitly
inert fixture API token, runs as a non-root user, and keeps application files
read-only.

Compose first runs the network-disabled `keypool-secret-init` one-shot service.
It stages the Docker secret atomically into the shared run volume as
`1000:1000` with mode `0400`; the long-running `poold` container never mounts
the raw secret. `docker compose ps -a` should show the initializer as
`Exited (0)` and `poold` as healthy.

```bash
docker compose up -d --build --wait
docker compose exec poold poolctl init --non-interactive --fixture
```

Run the two normalized fixture pipelines without editing source or supplying
real credentials:

```bash
docker compose exec poold poolctl run --profile fixture-mail
docker compose exec poold poolctl run --profile fixture-github
```

The commands return machine-readable JSON containing each run ID. Inspect a
run through the authenticated API, replacing `RUN_ID` with that value:

```bash
curl --fail --silent --show-error \
  -H "Authorization: Bearer $(cat deploy/fixture-api-token.txt)" \
  "http://127.0.0.1:8080/v1/runs/RUN_ID"
```

Resume a paused run after repairing its exact checkpoint:

```bash
docker compose exec poold poolctl run resume RUN_ID
```

GitHub session production remains independently triggerable. This is separate
from the seeded inert session used by the standalone OAuth fixture:

```bash
docker compose exec poold poolctl run --profile fixture-github-production
```

The fixture profiles are:

| Profile | Job type | Result |
| --- | --- | --- |
| `fixture-mail` | `site.register` | Normalized credential and local delivery |
| `fixture-github` | `site.oauth.consume` | Normalized credential and local delivery |
| `fixture-github-production` | `github.session.produce` | Reusable session resource only |

Stop and remove the fixture state:

```bash
docker compose down -v
```

The checked-in token is only for loopback fixture use. Before exposing the
controller, create an owner-only random token file, set
`KEYPOOL_API_TOKEN_FILE` in a local `.env` file, and recreate the Compose
project so the initializer stages the replacement. Do not commit that file.

## Guarded live workers

Worker processes are fixture-only by default. `poold` writes
`KEYPOOL_ENABLE_LIVE_WORKERS=0` into every child environment even if its own
environment inherited another value. Native deployments enable implemented
live worker modes only with the explicit process flag:

```bash
build/poold --enable-live-workers [other poold options]
```

Compose maps only the exact value `1` to that flag. Recreate the controller
after changing the value:

```bash
KEYPOOL_ENABLE_LIVE_WORKERS=1 docker compose up -d --build --force-recreate --wait
docker compose logs poold
```

The startup JSON reports only each worker's status plus closed readiness
fields. GitHub reports `enabledModes` and `readinessReason`; compatibility also
reports `enabledTransports`, restricted to `mail-api`, `imap`, and `pop3` in
that order. It never reports executable paths, mail endpoints, credentials, or
arbitrary worker health details. GitHub live readiness requires the locked
Playwright version and an executable Chromium. Compatibility live readiness
requires at least one implemented mail transport. No other environment value
enables either worker.

This process gate is separate from test authorization.
`KEYPOOL_ENABLE_LIVE_TESTS=1` plus explicit disposable
`KEYPOOL_LIVE_TEST_RESOURCES` is still required by `make test-live`; neither
test setting enables production workers, and `--enable-live-workers` cannot
authorize live tests.

The live Node worker implements `github.session.produce`,
`github.session.verify`, `github.session.refresh`, and the independent
`site.oauth.consume` task. Production `poold` composes delayed GitHub OTP
through the selected immutable
`mail-message-api`, `mail-message-imap`, or `mail-message-pop3` connector. It
captures and commits a mailbox snapshot before browser dispatch, then polls and
atomically claims one new message only after the browser calls the attempt
broker. Live profiles never fall back to fixture fields, another transport, or
direct mail access from the browser worker.

Live OAuth consumption never creates a GitHub session. It leases the exact
active session produced for the immutable profile, renews that session's exact
proxy affinity, and accepts only an installed `new-api-github-v1`
`oauthConsumption` declaration. Node reuses one Playwright context and cookie
jar for the fixed GitHub authorize flow and manifest-declared site callback.
All selected groups are revalidated before key mutation; deterministic key
names reconcile lookup/create/reveal retries. One credential per group and all
selected sink routes commit atomically through the normal outbox.

Live execution requires a durable identity reservation, exact mailbox/session
leases, transient email/password references, and an attempt-local delayed OTP
broker. The controller can lease a proxy from a static-secret,
extraction-API, or rotating-gateway provider; legacy exact resource/reference
pairs remain supported. The resolved URL is pinned once for Node and the local
solver, never stored in SQLite, and a required proxy never falls back to direct
access. Session lifecycle updates retain the logical proxy affinity and are
persisted before terminal policy, including login-required and quarantine
states. See the configuration reference and runbook before enabling this gate.

## Native controller

Native users need Go 1.26.5 or later, Node 20 or later, Python 3.12, and the worker
dependencies. Build the binaries with:

```bash
go build -o build/poolctl ./cmd/poolctl
go build -o build/poold ./cmd/poold
go build -o build/poolmcp ./cmd/poolmcp
```

Initialize state and start the controller with explicit worker commands:

```bash
build/poolctl --data-dir ./data init --non-interactive --fixture

build/poold \
  --database ./data/keypool.db \
  --repository-root "$PWD" \
  --run-root "$PWD/run/jobs" \
  --fixture-root "$PWD/testdata/fixtures" \
  --github-worker "$PWD/scripts/worker-entrypoint-github.sh" \
  --compatibility-worker "$PWD/scripts/worker-entrypoint-compatibility.sh"
```

Sink connection settings are not daemon-wide flags. Each delivery is resolved
from its exact immutable profile revision and selected installed sink manifest.
The fixture profiles store the absolute local directory under
`sinks.sink-local.directory`; Sub2API, Any2API, and custom profiles similarly
store only their endpoint settings and secret references.

Users who keep the controller native but run workers in containers can point
`--github-worker` and `--compatibility-worker` at
`scripts/worker-docker-github.sh` and
`scripts/worker-docker-compatibility.sh`. Set `KEYPOOL_RUN_ROOT` to the same
absolute run directory mounted into those containers. Both wrappers normalize
and forward only exact `KEYPOOL_ENABLE_LIVE_WORKERS=1`; all other values become
`0` inside the worker container.

## Configuration workflow

The modular CLI supports validated manifests and immutable revisions:

```bash
poolctl connector add sink --manifest-json '{...}'
poolctl site add https://site.invalid --manifest-json '{...}'
poolctl profile create --name example
poolctl profile list --name example
poolctl profile set-default example
poolctl run --profile example
poolctl run resume RUN_ID
```

`profile create` starts the guided wizard by default. It lists installed
connectors, sites, and sinks; asks only fields from the selected manifests;
validates those values against their JSON Schemas; renders one redacted diff;
and creates the immutable revision only after explicit confirmation. The same
confirmation atomically installs deterministic per-site schedules, plus an
independent GitHub-session production schedule when enabled. Enter arrays and
objects as JSON. Secret questions accept references and use non-echoing input
on an interactive terminal.

Remote manifest options are resolved only when their question is reached, so
earlier connection fields are available without persisting resolved secrets.
The built-in Sub2API sink discovers live group IDs/names after its base URL and
admin-key reference are entered. A SiteManifest may also bind group discovery
to an authenticated new-api session endpoint and model discovery to an
OpenAI-compatible bearer endpoint. Both use request-scoped secret references,
bounded HTTP, and no redirects. An undeclared family, endpoint, response shape,
or adapter returns `unsupported_capability` instead of accepting a guessed
value.

The built-in `any2api` sink is a separate reviewed driver behind the same
transactional outbox. Install one connector ID per panel instance and configure
`base_url`, `admin_password_ref`, and the closed `delivery` object in its
profile subtree. That object explicitly selects provider/cardinality plus the
collection name/activation or singleton policy. Delivery mappings support
fixture-verified Kiro/Grok collections and
Cursor/ChatGPT/Blink singleton configuration. Collection writes require
`activate: true` because the verified server always makes a newly created item
active. Singleton writes require an explicit `merge` or `replace` policy.
Windsurf is not advertised by this driver because the pinned upstream contract
has no matching admin route.

Any2API lookup runs before every write. Collection targets use a deterministic
ID, while singleton lookup compares the credential-owned configuration field.
An expired admin session may log in again once; broader retry remains an outbox
operation and never reruns registration. Passwords and upstream material are
resolved only for the delivery attempt, response bodies are bounded and
strictly decoded, and redirects are disabled.

Before worker execution, `poold` rebuilds remote-option questions from the
selected installed manifests and compares the run snapshot with fresh live
options. A missing selection atomically pauses the run with its detection
snapshot and one-node checkpoint. `run resume` refreshes that source and asks
only for the replacement field. It offers a run-only override or a new
immutable profile revision, shows the live ID/name diff, and applies nothing
until explicit confirmation. Scripts may select the mode with
`--repair-mode run-only` or
`--repair-mode new-revision`. REST and MCP resume calls refuse to bypass an
interactive repair checkpoint.

Automation that already owns validated profile JSON can bypass the guided
wizard explicitly:

```bash
poolctl profile create --name example --config-json '{"protocol":"mail-register"}'
```

Store only `env://`, `file://`, `keyring://`, or `docker-secret://` references
in profile JSON. Resolved values are request-scoped and are not written to
SQLite, logs, summaries, or diagnostics.

## Managed AI proposals

When an immutable profile selects an installed `llm` connector, create and
verify a proposal through the production CLI entrypoint:

```bash
poolctl proposal managed \
  --profile-revision PROFILE_REVISION_ID \
  --request-file ./proposal-request.json \
  --repository-root "$PWD"
```

The request file supplies proposal identity, subject kind/version, trusted
task metadata, explicitly untrusted sanitized evidence, and fixture paths. It
cannot choose an artifact destination; the controller derives the only
allowed root from the subject kind, ID, and version. The command uses the
exact revision rather than the default-profile pointer, runs schema, fixture,
contract, and secret-scan verification, and prints only proposal metadata plus
the canonical diff. It does not run a live probe.

Installation is a separate explicit action on the same command:

```bash
poolctl proposal managed \
  --profile-revision PROFILE_REVISION_ID \
  --request-file ./proposal-request.json \
  --repository-root "$PWD" \
  --install --confirm-install --approval-id APPROVAL_ID
```

All three installation flags are required together. See
[`docs/ai-slots.md`](docs/ai-slots.md) for the request contract and lifecycle.

## Import and diagnostics

Import supported legacy JSONL/NDJSON, JSON, or CSV records only after reviewing
the exact immutable profile, installed site version, selected sink, and mapping:

```bash
poolctl legacy import \
  --source ./legacy-keys.jsonl \
  --profile-revision PROFILE_REVISION_ID \
  --site-version SITE_VERSION \
  --secret-directory ./data/imported-secrets \
  --sink-id SINK_ID \
  --mapping-json '{"mode":"local"}' \
  --confirm-import
```

The command leaves source bytes unchanged, materializes key values only in
owner-only files, and atomically commits credential rows, pending outbox
deliveries, and source SHA-256 records. It does not call the sink. Stdout
contains only the redacted report and queued counts; repeating the same sources
uses the persisted hashes and credential dedupe keys.

Build a sanitized diagnostic bundle for one exact persisted run attempt:

```bash
poolctl diagnostics build \
  --run-id RUN_ID \
  --attempt-id ATTEMPT_ID \
  --output ./diagnostics/RUN_ID.json
```

The `0600` bundle contains config field paths, controlled event metadata, and
hashed non-sensitive artifact paths. It does not include config values, event
messages/payloads, attempt error JSON, artifact metadata/content, credential
values, or the output path in stdout. See the
[legacy migration guide](docs/migration/legacy-import.md) and
[operations runbook](docs/operations/runbook.md) for limits and replay steps.

## Verification

Default checks perform no live registrations or external mutations:

```bash
make verify
make test-race
make dependency-audit
make release-scan
```

Container checks require Docker:

```bash
make container-config
make container-build
```

`make test-live` refuses to run unless both `KEYPOOL_ENABLE_LIVE_TESTS=1` and
`KEYPOOL_LIVE_TEST_RESOURCES` are explicitly set to approved disposable test
resources.

## Documentation

- [Architecture](docs/architecture/overview.md)
- [Configuration reference](docs/config/reference.md)
- [Connector authoring](docs/connectors/authoring.md)
- [AI slots, Prompt Packs, and MCP](docs/ai-slots.md)
- [Legacy migration](docs/migration/legacy-import.md)
- [Operations runbook](docs/operations/runbook.md)
- [Backup and restore](docs/operations/backup.md)
- [Troubleshooting](docs/operations/troubleshooting.md)
- [Security policy](SECURITY.md)
- [Contribution guide](CONTRIBUTING.md)
- [Release procedure](docs/release.md)

## Publication status

The source repository and Go module use
`github.com/Hanwen-Jiang/keypool-orchestrator`. The owner decision approves an
initial public source publication without selecting a software license, so no
`LICENSE` file is included. The formal release workflow remains blocked until
a license is selected and reviewed.
