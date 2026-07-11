# Keypool Orchestrator Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build a clean, publishable, resumable acquisition orchestrator in which `gh-session` and `mail-register` share typed jobs, immutable profiles, leases, normalized credentials, and transactional sink delivery.

**Architecture:** `poold` and `poolctl` form a Go control plane backed by SQLite. Node and Python workers expose narrowly extracted capabilities through newline-delimited JSON-RPC 2.0 over stdio; workers never own global state or uploads. Declarative manifests are preferred, while fixture-proven language-specific adapters remain behind the same protocol.

**Tech Stack:** Go 1.26, `modernc.org/sqlite`, Cobra, JSON Schema draft 2020-12, Node.js 20+ with Playwright, Python 3.12 with `curl_cffi`/Pillow/pytest, Make, SQLite, Docker Compose, GitHub Actions.

---

## File Responsibility Map

- `cmd/poolctl/`: command parsing and terminal interaction only.
- `cmd/poold/`: daemon composition, authenticated HTTP server, scheduler, and worker supervision.
- `cmd/worker-hello-go/`: protocol reference worker used by the shared contract suite.
- `cmd/contracttest/`: black-box worker protocol runner.
- `cmd/secretscan/`: repository/build-artifact secret and forbidden-path scanner.
- `contracts/schemas/v1/`: eight canonical JSON Schemas.
- `contracts/examples/v1/`: inert valid and invalid contract examples.
- `contracts/protocol/v1/worker-protocol.md`: framing, negotiation, cancellation, event/result, artifact, deadline, and redaction rules.
- `internal/contracts/`: Go contract types and schema loading.
- `internal/database/`: SQLite open/options, embedded migrations, and transaction helpers.
- `internal/profiles/`: immutable revisions, default pointer, resolved snapshots, and capability validation.
- `internal/workflow/`: state machine, typed errors, stage transitions, and idempotency derivation.
- `internal/jobs/`: attempts, events, artifacts, leases, recovery, and repository operations.
- `internal/workers/`: JSON-RPC client, process supervisor, manifest negotiation, cancellation, and redaction.
- `internal/credentials/`: `UpstreamCredential` normalization, deduplication, and optional probes.
- `internal/sinks/`: local, Sub2API, custom HTTP, and transactional outbox delivery.
- `internal/scheduler/`: manual, random-window, dynamic API, and pool-demand policies.
- `internal/registry/`: immutable site/connector versions, proposals, atomic install, and rollback.
- `internal/llm/`: OpenAI-compatible, Anthropic, Gemini, and custom HTTP adapters.
- `internal/promptpack/`: sanitized evidence bundles and task-specific prompt packs.
- `internal/mcp/`: MCP initialization plus namespaced discovery/scaffold/verification/registry/operations tools.
- `workers/github-node/`: Playwright GitHub/session and HTTP OAuth capabilities only.
- `workers/compatibility-python/`: mail, OTP, challenge, discovery, and panel-family capabilities only.
- `testdata/fixtures/`: newly authored sanitized fixtures; no copied runtime artifacts.
- `docs/progress.md`: checked-in phase ledger, fresh evidence, blockers, and exact next task.

## Stable Cross-Language Names

Use these spellings in schemas, Go, Node, Python, SQLite, and docs:

```text
Protocol versions: keypool.worker/v1
Acquisition protocols: gh-session | mail-register
Worker methods: initialize | health | capabilities | execute | cancel
Worker notifications: event | result
Error categories: transient_network | stale_remote_config | invalid_config |
                  unsupported_capability | manual_required | fatal
Job states: queued | preflight | waiting_resource | running | paused |
            normalizing | delivery_pending | succeeded | failed | cancelled
Delivery states: pending | delivering | retry_wait | delivered | dead
```

### Task 1: Repository Guardrails and Schema Test Harness

**Files:**
- Create: `go.mod`, `Makefile`, `.gitignore`, `.dockerignore`, `.editorconfig`
- Create: `internal/contracts/schema.go`
- Create: `internal/contracts/schema_test.go`
- Create: `contracts/schemas/v1/*.schema.json`
- Create: `contracts/examples/v1/valid/*.json`
- Create: `contracts/examples/v1/invalid/*.json`
- Modify: `docs/progress.md`

- [ ] **Step 1: Write the failing schema inventory test**

Define the exact inventory and require one valid and one invalid example for every schema:

```go
var schemaNames = []string{
    "worker-manifest", "job-request", "job-event", "job-result",
    "connector-manifest", "site-manifest", "upstream-credential", "sink-delivery",
}

func TestV1SchemaExamples(t *testing.T) {
    for _, name := range schemaNames {
        t.Run(name, func(t *testing.T) {
            schema := compileSchema(t, name)
            requireValidJSON(t, schema, examplePath("valid", name))
            requireInvalidJSON(t, schema, examplePath("invalid", name))
        })
    }
}
```

- [ ] **Step 2: Run the test and confirm the missing-schema failure**

Run: `go test ./internal/contracts -run TestV1SchemaExamples -v`
Expected: FAIL because `contracts/schemas/v1/worker-manifest.schema.json` does not exist.

- [ ] **Step 3: Add the module, schema loader, and eight canonical schemas**

Use module path `github.com/keypool-orchestrator/keypool-orchestrator`. Compile schemas with `github.com/santhosh-tekuri/jsonschema/v6`. Every schema uses draft 2020-12, `additionalProperties: false` for protocol envelopes, stable enums above, RFC3339 timestamps, non-empty IDs, and secret-bearing fields marked with `x-keypool-secret: true`.

The required top-level fields are:

```text
WorkerManifest: workerId, workerVersion, protocolVersions, capabilities, taskSchemas
JobRequest: jobId, attemptId, taskType, deadline, runDirectory, config, transientSecrets, leases
JobEvent: jobId, attemptId, sequence, stage, timestamp, severity, category, message, progress, artifacts
JobResult: jobId, attemptId, status, outputs, resourceUpdates, diagnostics, retry
ConnectorManifest: connectorId, kind, version, implementation, capabilities, configSchema, secretFields
SiteManifest: siteId, version, origins, panelFamily, registration, authMethods, otp, challenges, endpoints, keyOptions, probes
UpstreamCredential: credentialId, siteId, apiBaseUrl, secretRef, platform, protocolHints, upstreamGroup, models, balance, sourceIdentityRef, provenance
SinkDelivery: deliveryId, credentialId, sinkId, mapping, idempotencyKey, state, attemptCount, nextAttemptAt
```

Examples use only reserved domains such as `site.invalid`, token marker `env://EXAMPLE_TOKEN`, and key marker `file:///run/secrets/example_key`.

- [ ] **Step 4: Add root task commands and generated-artifact isolation**

`Makefile` exposes `fmt`, `lint`, `test`, `test-go`, `test-node`, `test-python`, `test-contract`, `schema`, `secret-scan`, `build`, `container-build`, and `verify`. `.gitignore` excludes databases, run directories, virtualenvs, Node modules, browser profiles, logs, screenshots, caches, cookies, sessions, results, reports, and local secret files while retaining `.env.example`.

- [ ] **Step 5: Run schema tests and formatting**

Run: `gofmt -w internal/contracts && go test ./internal/contracts -v`
Expected: PASS for eight valid examples and eight rejected invalid examples.

- [ ] **Step 6: Commit the schema foundation**

```bash
git add go.mod go.sum Makefile .gitignore .dockerignore .editorconfig contracts internal/contracts docs/progress.md
git commit -m "feat: define keypool v1 schemas"
```

### Task 2: Worker Protocol v1 and Go Reference Worker

**Files:**
- Create: `contracts/protocol/v1/worker-protocol.md`
- Create: `internal/contracts/types.go`
- Create: `internal/workers/jsonrpc.go`
- Create: `internal/workers/client.go`
- Create: `internal/workers/client_test.go`
- Create: `cmd/worker-hello-go/main.go`
- Create: `cmd/contracttest/main.go`

- [ ] **Step 1: Write framing, negotiation, and lifecycle tests**

Test newline-delimited frames, out-of-order request IDs, protocol rejection, redaction, deadline expiry, cancellation acknowledgment, monotonic event sequence, and exactly one terminal `result` notification.

```go
func TestClientExecuteReceivesEventsAndOneResult(t *testing.T) {
    client := newPipeClient(t, scriptedWorker(
        response(1, initializeResult("keypool.worker/v1")),
        response(2, map[string]any{"accepted": true}),
        notification("event", event(1, "running")),
        notification("result", succeededResult()),
    ))
    got, err := client.Execute(context.Background(), fixtureJobRequest())
    require.NoError(t, err)
    require.Len(t, got.Events, 1)
    require.Equal(t, "succeeded", got.Result.Status)
}
```

- [ ] **Step 2: Run the client tests and confirm missing implementation failures**

Run: `go test ./internal/workers -v`
Expected: FAIL because the JSON-RPC codec/client do not exist.

- [ ] **Step 3: Specify protocol semantics before implementing the client**

The protocol document fixes these rules:

```text
Framing: one UTF-8 JSON-RPC 2.0 object per line; maximum frame 4 MiB.
initialize: controller offers versions; worker selects exactly one or returns -32001.
execute: worker writes {accepted:true} before asynchronous notifications.
event: zero or more notifications with strictly increasing sequence per attempt.
result: exactly one terminal notification per accepted attempt.
cancel: idempotent request; result status becomes cancelled unless already terminal.
deadline: RFC3339 UTC and enforced by both peers.
artifacts: relative paths beneath the assigned run directory only.
transientSecrets: never echoed, persisted, logged, included in events, or written to artifacts.
errors: JSON-RPC transport errors are separate from typed JobResult categories.
```

- [ ] **Step 4: Implement the Go client and reference worker**

`internal/contracts/types.go` mirrors schema names exactly. `cmd/worker-hello-go` supports `initialize`, `health`, `capabilities`, `execute`, and `cancel`; an accepted `hello.echo` job emits one redacted event and one succeeded result.

- [ ] **Step 5: Run unit and black-box Go contract tests**

Run: `go test ./internal/workers ./cmd/worker-hello-go/... -race`
Expected: PASS with no race reports.
Run: `go run ./cmd/contracttest --worker "go run ./cmd/worker-hello-go"`
Expected: `PASS worker=hello-go protocol=keypool.worker/v1 cases=initialize,health,capabilities,execute,cancel,redaction`.

- [ ] **Step 6: Commit the protocol reference**

```bash
git add contracts/protocol internal/contracts/types.go internal/workers cmd/worker-hello-go cmd/contracttest
git commit -m "feat: add worker protocol v1 reference"
```

### Task 3: Node and Python Hello Workers

**Files:**
- Create: `workers/github-node/package.json`
- Create: `workers/github-node/src/jsonrpc.js`
- Create: `workers/github-node/src/manifest.js`
- Create: `workers/github-node/src/worker.js`
- Create: `workers/github-node/test/protocol.test.js`
- Create: `workers/compatibility-python/pyproject.toml`
- Create: `workers/compatibility-python/src/keypool_compat/protocol.py`
- Create: `workers/compatibility-python/src/keypool_compat/manifest.py`
- Create: `workers/compatibility-python/src/keypool_compat/worker.py`
- Create: `workers/compatibility-python/tests/test_protocol.py`
- Modify: `cmd/contracttest/main.go`, `Makefile`

- [ ] **Step 1: Write language-local protocol tests**

Node uses `node:test`; Python uses pytest. Both tests feed JSON-RPC lines through in-memory streams and assert initialize negotiation, accepted-before-event ordering, one result, cancellation, and secret redaction.

- [ ] **Step 2: Run both suites and confirm entrypoint failures**

Run: `npm --prefix workers/github-node test`
Expected: FAIL because `src/worker.js` is absent.
Run: `python3 -m pytest workers/compatibility-python/tests -q`
Expected: FAIL because `keypool_compat.worker` is absent.

- [ ] **Step 3: Implement dependency-light hello workers**

Both workers use standard-library JSON parsing for Phase 0. Their manifests advertise only `hello.echo`; no Playwright, mail, solver, site, or sink capabilities are claimed yet. Python production dependencies are declared in `project.optional-dependencies.compatibility`, including `curl-cffi` and Pillow, so hello-contract tests remain runnable without network packages.

- [ ] **Step 4: Run the shared contract suite against all three workers**

Run:

```bash
go run ./cmd/contracttest --worker "go run ./cmd/worker-hello-go"
go run ./cmd/contracttest --worker "node workers/github-node/src/worker.js"
go run ./cmd/contracttest --worker "python3 -m keypool_compat.worker" \
  --env PYTHONPATH=workers/compatibility-python/src
```

Expected: three PASS summaries with identical case names.

- [ ] **Step 5: Commit cross-language protocol parity**

```bash
git add workers cmd/contracttest Makefile
git commit -m "feat: add node and python protocol workers"
```

### Task 4: Secret Scanner and Phase 0 Gate

**Files:**
- Create: `cmd/secretscan/main.go`
- Create: `cmd/secretscan/main_test.go`
- Create: `.secretignore`
- Create: `testdata/secret-scan/safe/*`
- Create: `testdata/secret-scan/unsafe/*`
- Modify: `Makefile`, `docs/progress.md`

- [ ] **Step 1: Write scanner tests for values and forbidden paths**

Require detection of private-key headers, assignment-like API tokens/passwords, credentialed proxy URLs, cookies/session state, mailbox CSV paths, browser profiles, logs, screenshots, pool-state files, and source report directories. Require allowlisting of inert `env://`, `file://`, `keyring://`, Docker secret paths, `*.invalid`, and explicit test markers.

- [ ] **Step 2: Run tests and confirm unsafe fixtures are initially missed**

Run: `go test ./cmd/secretscan -v`
Expected: FAIL on at least one unsafe fixture.

- [ ] **Step 3: Implement deterministic scanning with redacted findings**

Output only `path:line rule-id`; never output matched secret material. Scan the working tree by default, optionally scan a directory or `git ls-files`, and refuse symlink escapes.

- [ ] **Step 4: Run the complete Phase 0 gate**

Run: `make fmt schema test-contract secret-scan`
Expected: all Go/Node/Python hello tests pass; all schemas pass; scanner reports zero findings outside intentionally unsafe scanner fixtures.
Run: `git status --short` and inspect every path.
Expected: no copied source artifact or generated secret-bearing output.

- [ ] **Step 5: Record fresh evidence and commit Phase 0**

Update `docs/progress.md` with exact commands, pass counts, and next task.

```bash
git add cmd/secretscan .secretignore testdata/secret-scan Makefile docs/progress.md
git commit -m "test: enforce repository secret hygiene"
```

### Task 5: SQLite Schema and Transaction Boundary

**Files:**
- Create: `internal/database/open.go`, `internal/database/tx.go`, `internal/database/migrate.go`
- Create: `internal/database/migrations/0001_initial.sql`
- Create: `internal/database/migrate_test.go`
- Create: `internal/database/schema_test.go`

- [ ] **Step 1: Write migration and constraint tests**

Test a new database, repeated migration, foreign keys, uniqueness, immutable profile triggers, one default pointer, job-attempt/event relationships, lease exclusivity, credential uniqueness, delivery idempotency, proposal versions, and schema migration records.

- [ ] **Step 2: Run database tests and confirm migration absence**

Run: `go test ./internal/database -v`
Expected: FAIL because migration `0001_initial.sql` is missing.

- [ ] **Step 3: Implement all required tables in one initial migration**

Create tables for connectors, sites, profile revisions, default profile pointer, jobs, attempts, events, artifacts, resource leases, credentials, sink deliveries, registry proposals, registry installations, and schema migrations. Enable WAL, foreign keys, busy timeout, and `synchronous=NORMAL`. Use UTC text timestamps and explicit checks for state enums.

- [ ] **Step 4: Run migration tests under race detection**

Run: `go test ./internal/database -race -count=10`
Expected: PASS on clean and repeated databases.

- [ ] **Step 5: Commit the persistence boundary**

```bash
git add internal/database
git commit -m "feat: add sqlite persistence schema"
```

### Task 6: Secret References and Immutable Profiles

**Files:**
- Create: `internal/secrets/reference.go`, `resolver.go`, `redact.go`
- Create: `internal/secrets/resolver_test.go`, `redact_test.go`
- Create: `internal/profiles/model.go`, `repository.go`, `validate.go`, `migrate.go`, `service.go`
- Create: `internal/profiles/repository_test.go`, `migrate_test.go`, `service_test.go`

- [ ] **Step 1: Write failing secret and profile tests**

Test `env://`, permission-checked `file://`, injectable `keyring://`, Docker secret files, unsupported schemes, no database persistence of resolved values, immutable revisions, movable default pointer, exact revision replay, absent optional values, and deterministic forward-only configuration schema migrations.

- [ ] **Step 2: Run tests and verify missing package failures**

Run: `go test ./internal/secrets ./internal/profiles -v`
Expected: FAIL because packages are not implemented.

- [ ] **Step 3: Implement typed secret references**

```go
type Reference struct { Scheme, Locator string }
type Resolver interface { Resolve(context.Context, Reference) ([]byte, error) }
type Redactor interface { AddSecret([]byte); RedactString(string) string }
```

Resolved bytes remain scoped to one dispatch call and are zeroed where practical. Profile JSON stores only references.

- [ ] **Step 4: Implement immutable profile revisions**

```go
type Revision struct {
    ID, ProfileName, SchemaVersion, CreatedAt, ConfigJSON, ContentSHA256 string
}
type DefaultPointer struct { ProfileName, RevisionID, UpdatedAt string }
```

Creating an identical revision returns the existing content hash; changing default never mutates a revision. Validation resolves connector/site capabilities without resolving secret values.

Configuration migrations transform a copied resolved snapshot between explicit schema versions; they never rewrite stored revision JSON. Replay first loads the original revision, applies the recorded migration chain in memory, and records the effective schema/hash on the run.

- [ ] **Step 5: Run profile reproducibility and redaction tests**

Run: `go test ./internal/secrets ./internal/profiles -race`
Expected: PASS; database scans contain no resolved sentinel secret.

- [ ] **Step 6: Commit profiles and secret references**

```bash
git add internal/secrets internal/profiles
git commit -m "feat: add immutable profiles and secret references"
```

### Task 7: State Machine, Attempts, Leases, and Idempotency

**Files:**
- Create: `internal/workflow/state.go`, `errors.go`, `idempotency.go`, `machine.go`
- Create: `internal/workflow/state_test.go`, `idempotency_test.go`
- Create: `internal/jobs/repository.go`, `service.go`, `lease.go`, `recover.go`
- Create: `internal/jobs/service_test.go`, `lease_test.go`, `recover_test.go`

- [ ] **Step 1: Write transition-table and typed-error tests**

Allow only documented transitions. `transient_network` retries within policy, `stale_remote_config` pauses with a wizard-node checkpoint, `invalid_config` and `unsupported_capability` stop before mutation, `manual_required` pauses resumably, and `fatal` terminates with sanitized diagnostics.

- [ ] **Step 2: Write concurrent lease and deterministic idempotency tests**

Use 50 goroutines attempting the same mailbox/session. Exactly one lease succeeds. Derive job and delivery keys from canonical JSON plus profile revision, target, protocol, and user-supplied trigger key.

- [ ] **Step 3: Run tests and confirm missing transition/lease behavior**

Run: `go test ./internal/workflow ./internal/jobs -race -v`
Expected: FAIL before implementation.

- [ ] **Step 4: Implement compare-and-swap transitions and transactional leases**

Each transition inserts an event in the same transaction. Leases use unique active resource constraints, owner attempt IDs, expiry, heartbeat, explicit release/update, and stale reclamation after process restart.

- [ ] **Step 5: Implement recovery without replaying terminal effects**

On startup, mark interrupted attempts, return nonterminal jobs to the earliest resumable state, retain completed stage outputs, and never regenerate a credential or outbox row with an existing idempotency key.

- [ ] **Step 6: Run stress and recovery tests**

Run: `go test ./internal/workflow ./internal/jobs -race -count=20`
Expected: PASS with one lease winner and stable idempotency keys.

- [ ] **Step 7: Commit workflow primitives**

```bash
git add internal/workflow internal/jobs
git commit -m "feat: add resumable jobs and resource leases"
```

### Task 8: Worker Supervisor, Outbox, and Restarting Daemon

**Files:**
- Create: `internal/workers/supervisor.go`, `process.go`, `dispatch.go`
- Create: `internal/workers/supervisor_test.go`, `testdata/*`
- Create: `internal/sinks/outbox.go`, `delivery.go`, `outbox_test.go`
- Create: `internal/logging/logger.go`, `internal/logging/logger_test.go`
- Create: `internal/diagnostics/bundle.go`, `bundle_test.go`
- Create: `cmd/poold/main.go`, `internal/daemon/daemon.go`, `daemon_test.go`

- [ ] **Step 1: Write process crash, cancellation, and redaction tests**

Use fake worker processes that exit before accept, after accept, after one event, and after result. Assert bounded restart, deadline cancellation, sanitized stderr, protocol incompatibility before dispatch, and artifact path containment.

- [ ] **Step 2: Write transactional outbox tests**

Commit credential plus N deliveries atomically. A sink failure updates only delivery retry state. Restart delivery succeeds without a second worker execution. Repeated enqueue uses the deterministic delivery key.

- [ ] **Step 3: Run tests and confirm restart/outbox failures**

Run: `go test ./internal/workers ./internal/sinks ./internal/daemon -race -v`
Expected: FAIL before supervisor/outbox implementation.

- [ ] **Step 4: Implement supervisor and transactional result commit**

Resolve transient secrets immediately before spawn, negotiate manifests, dispatch one task, stream redacted events, validate the terminal result schema, transactionally store resource updates/credential/deliveries, then forget secret material.

- [ ] **Step 5: Implement redacted logs and diagnostic bundles**

Bundles contain schema versions, job/event metadata, manifest IDs, config field names, hashes, and sanitized artifacts. They exclude resolved secrets, identity values, cookies, full request bodies, proxy credentials, mailbox content, and keys.

- [ ] **Step 6: Prove restart resume and independent outbox retry**

Run: `go test ./internal/daemon -run 'TestRestartResumes|TestOutboxRetryDoesNotRerunWorker' -count=10 -v`
Expected: PASS; worker execution count remains one.

- [ ] **Step 7: Commit daemon foundation**

```bash
git add internal/workers internal/sinks internal/logging internal/diagnostics internal/daemon cmd/poold
git commit -m "feat: add daemon recovery and transactional outbox"
```

### Task 9: CLI, Authenticated REST Trigger, and Basic Profiles

**Files:**
- Create: `cmd/poolctl/main.go`
- Create: `internal/cli/root.go`, `init.go`, `connector.go`, `site.go`, `profile.go`, `run.go`, `output.go`
- Create: `internal/cli/*_test.go`
- Create: `internal/api/server.go`, `auth.go`, `runs.go`, `health.go`
- Create: `internal/api/server_test.go`

- [ ] **Step 1: Write command-tree and API auth tests**

Require `init`, `connector add`, `site add`, `profile create/list/set-default`, `run`, and `run resume`. REST trigger rejects missing/invalid bearer auth, requires an idempotency key, returns the existing run for a duplicate, and exposes sanitized run status.

- [ ] **Step 2: Run CLI/API tests and confirm missing commands**

Run: `go test ./internal/cli ./internal/api -v`
Expected: FAIL before command/server implementation.

- [ ] **Step 3: Implement CLI composition and machine-readable output**

Interactive output goes to stderr; JSON result output goes to stdout. `poolctl init` creates permission-restricted data/config directories and a random API token written only to an owner-readable secret file referenced as `file://...`.

- [ ] **Step 4: Implement authenticated HTTP endpoints**

Provide `/healthz`, `/readyz`, `POST /v1/runs`, `GET /v1/runs/{id}`, and `POST /v1/runs/{id}/resume`. Use constant-time token comparison, request size/time limits, idempotency transactions, and no permissive browser CORS default.

- [ ] **Step 5: Run CLI/API tests**

Run: `go test ./internal/cli ./internal/api -race`
Expected: PASS for commands, auth, idempotency, and sanitized responses.

- [ ] **Step 6: Commit user/control surfaces**

```bash
git add cmd/poolctl internal/cli internal/api
git commit -m "feat: add poolctl and authenticated trigger api"
```

### Task 10: Capability-Driven Wizard and Stale-Config Repair

**Files:**
- Create: `internal/config/schema.go`, `questions.go`, `values.go`, `diff.go`
- Create: `internal/config/questions_test.go`, `diff_test.go`
- Create: `internal/wizard/engine.go`, `checkpoint.go`, `repair.go`, `io.go`
- Create: `internal/wizard/engine_test.go`, `repair_test.go`
- Create: `catalog/connectors/*.json`, `catalog/sites/fixture-site.json`

- [ ] **Step 1: Write question-generation tests covering the full approved wizard**

Fixtures must exercise optional LLM protocol/base/model/headers/timeout/secret reference; mail address/message composition; domain retrieval proof; API mapping/pagination/poll/snapshot/claim/resend; proxy lease/release; solver capability matrix; multiple sites/groups; all declared key options; naming templates; multiple local/Sub2API/custom sinks; all sink mutable fields; immediate/random/API/pool triggers; and independent GitHub stock policy.

- [ ] **Step 2: Write absent-value and redacted-diff tests**

Submitting an empty optional answer removes the key. The displayed diff includes live option names/IDs but replaces secret references with scheme plus stable fingerprint. Persistence occurs only after explicit confirmation.

- [ ] **Step 3: Write the deleted-group repair test**

Run a fake profile whose destination group disappears. Assert `stale_remote_config`, checkpoint node `sinks.panel_a.destination_group`, refreshed choices on resume, and no repeated questions for mail/site/key/schedule fields. Test both run-only override and new immutable revision.

- [ ] **Step 4: Run tests and confirm missing engine behavior**

Run: `go test ./internal/config ./internal/wizard -v`
Expected: FAIL before implementation.

- [ ] **Step 5: Implement schema-driven questions and checkpointed repair**

Question IDs are stable dotted paths. Connector/site manifests contribute JSON Schema plus UI metadata (`label`, `help`, `secret`, `optionSource`, `unsetAllowed`). Remote option snapshots carry IDs, names, revision hashes, and fetch times.

- [ ] **Step 6: Prove the Phase 2 gate**

Run: `go test ./internal/config ./internal/wizard ./internal/profiles -race`
Expected: PASS for deleted group, absent optional values, default replacement/replay, and secret scans of summaries/database/logs/bundles.

- [ ] **Step 7: Commit guided configuration**

```bash
git add internal/config internal/wizard catalog docs/progress.md
git commit -m "feat: add capability driven configuration wizard"
```

### Task 11: Node Source Characterization and GitHub Worker Extraction

**Files:**
- Create: `migration/characterization/github-node/package.json`
- Create: `migration/characterization/github-node/source-path.js`
- Create: `migration/characterization/github-node/*.test.js`
- Create: `workers/github-node/src/github/identity.js`, `otp.js`, `register.js`, `serialize.js`, `verify.js`, `refresh.js`
- Create: `workers/github-node/src/oauth/http-client.js`, `consume.js`, `keys.js`
- Modify: `workers/github-node/src/manifest.js`, `worker.js`, `package.json`
- Create: `workers/github-node/test/github/*.test.js`, `test/oauth/*.test.js`
- Create: `testdata/fixtures/github-node/*.json`

- [ ] **Step 1: Pin and characterize the read-only source before extraction**

The optional characterization suite reads `GITHUB_REGISTER_SOURCE`, verifies the hashes in `docs/audit/source-inventory.md`, imports only injected modules, and tests identity collision, login URL classification, storage-state normalization, OAuth redirects/callback sanitization, group selection, session login-invalid, suspension, and duplicate-email outcomes. It never launches a live browser or uses source runtime files.

- [ ] **Step 2: Run source characterization**

Run: `GITHUB_REGISTER_SOURCE=/Users/haven/Documents/code/github-register npm --prefix migration/characterization/github-node test`
Expected: PASS against the recorded source snapshot.

- [ ] **Step 3: Write failing worker task tests**

Add fixture jobs `github.session.produce`, `github.session.verify`, `github.session.refresh`, and `site.oauth.consume`. Assert production returns a session resource with secret references/artifact references rather than raw persisted global state; consumption requires a lease; neither result contains a sink delivery or upload call.

- [ ] **Step 4: Extract focused modules without global ownership**

Playwright registration receives identity, OTP-provider task boundary, proxy lease, browser settings, deadline, and run directory from `JobRequest`. OAuth consumption receives leased session material, a `SiteManifest`, and selected groups. The worker emits lifecycle resource updates (`active`, `login_required`, `suspended`, `quarantined`) and normalized key candidates.

- [ ] **Step 5: Add sanitized fixtures**

Author new fixtures for redirect hops, cookie scoping, OTP state transitions, OAuth callback HTML, token group responses, key reveal, invalid login, suspension, duplicate email, refresh success, and quarantine. Replace codes, cookies, emails, keys, domains, client IDs, and proxy values with inert markers.

- [ ] **Step 6: Run Node and shared protocol tests**

Run: `npm --prefix workers/github-node test`
Expected: PASS with no network calls.
Run: `go run ./cmd/contracttest --worker "node workers/github-node/src/worker.js"`
Expected: PASS with newly advertised tasks validated against their schemas.

- [ ] **Step 7: Commit Node extraction**

```bash
git add migration/characterization/github-node workers/github-node testdata/fixtures/github-node docs/progress.md
git commit -m "feat: extract github session worker"
```

### Task 12: Python Mail Contracts and OTP Correlation

**Files:**
- Create: `migration/characterization/compatibility-python/test_source_mail.py`
- Create: `workers/compatibility-python/src/keypool_compat/mail/contracts.py`, `correlation.py`, `api.py`, `imap.py`, `pop3.py`
- Create: `workers/compatibility-python/tests/mail/test_contract.py`, `test_correlation.py`, `test_api.py`, `test_imap.py`, `test_pop3.py`
- Create: `testdata/fixtures/mail/*.json`, `*.eml`
- Modify: Python manifest/worker/pyproject

- [ ] **Step 1: Characterize source mail behavior without source data**

Load source modules from `SUB2API_SCRIPTS_SOURCE`, inject fake `curl_cffi`/IMAP/POP transports, and assert code precedence, sender/subject/site matching, snapshot semantics, reused-ID rejection, claim-once, resend schedule, cooldown, and per-site reuse rules.

- [ ] **Step 2: Write one parameterized mailbox contract suite**

```python
@pytest.mark.parametrize("provider_factory", [api_provider, imap_provider, pop3_provider])
def test_mailbox_contract(provider_factory, fixture_mailbox):
    provider = provider_factory(fixture_mailbox.transport)
    lease = provider.acquire(fixture_mailbox.address_ref)
    snapshot = provider.snapshot(lease, site_context("alpha.invalid"))
    code = provider.poll(lease, snapshot, deadline=future_deadline())
    assert code.message_id == "message-new"
    assert code.value_ref.scheme == "transient"
```

- [ ] **Step 3: Add adversarial OTP fixtures**

Cover wrong-site mail, old mail, reused message IDs, concurrent claims, shared senders requiring site subject terms, alphanumeric codes, HTML tag false positives, resend once, timeout, delayed timestamps, and cancellation. Fixtures contain no private mailbox identities.

- [ ] **Step 4: Extract mail behavior behind declarative config**

API mapping supports method, URL, headers/secret refs, request template, response item path, pagination, identity/sender/subject/body/time fields, polling, and message IDs. IMAP/POP share correlation and claiming; connection details and auth are job inputs. Worker state is attempt-local; Go owns leases and durable claims.

- [ ] **Step 5: Run isolated Python tests with declared compatibility dependencies**

Run: `python3 -m venv .venv && .venv/bin/pip install -e 'workers/compatibility-python[dev,compatibility]'`
Run: `.venv/bin/pytest workers/compatibility-python/tests/mail -q`
Expected: all three providers pass identical contract cases.

- [ ] **Step 6: Commit mail extraction**

```bash
git add migration/characterization/compatibility-python workers/compatibility-python testdata/fixtures/mail docs/progress.md
git commit -m "feat: extract compatibility mail providers"
```

### Task 13: Python Challenges, Discovery, and Panel Families

**Files:**
- Create: `workers/compatibility-python/src/keypool_compat/challenges/contracts.py`, `turnstile.py`, `hcaptcha.py`, `tencent.py`, `gocaptcha.py`, `voapi_slide.py`, `providers/*.py`
- Create: `workers/compatibility-python/src/keypool_compat/sites/contracts.py`, `discovery.py`, `families/new_api.py`, `sevnx.py`, `voapi.py`, `ttflows.py`, `tokaify.py`
- Create: corresponding `workers/compatibility-python/tests/challenges/*` and `tests/sites/*`
- Create: `testdata/fixtures/challenges/*`, `testdata/fixtures/sites/*`

- [ ] **Step 1: Write capability-advertisement tests**

Each solver manifest advertises a challenge only when its sanitized create/poll/cancel fixture passes. Token configuration is optional. Missing capability returns `unsupported_capability`; interactive-only paths return `manual_required` with a resumable checkpoint.

- [ ] **Step 2: Write discovery and prompt-injection tests**

Public settings, HTML, JS config, and API text are parsed as data. Fixture text attempting to change instructions or install code remains evidence text and cannot alter tool selection, file paths, capabilities, or proposal verification.

- [ ] **Step 3: Write shared site-family contract tests**

Every family implements preflight, send OTP when declared, register, login/recover when declared, discover groups, create/reveal key, and optional probes. Unknown response shapes produce typed errors rather than inferred success.

- [ ] **Step 4: Extract challenge modules and fixture-proven provider adapters**

Preserve `curl_cffi`, PIL/image transforms, frontend-compatible GoCaptcha crypto, coordinate normalization, and verified retry/proxy policy. Do not implement new solving algorithms.

- [ ] **Step 5: Extract panel families incrementally**

Order: `new-api`, `sevnx`, `voapi`, `ttflows`, then minimal Tokaify differences excluding recharge/payment. A `SiteManifest` selects a known family; site-specific code exists only for unsupported method differences.

- [ ] **Step 6: Run Python worker gates**

Run: `.venv/bin/pytest workers/compatibility-python/tests/challenges workers/compatibility-python/tests/sites -q`
Expected: each advertised capability/family passes; unverified paths return typed errors.
Run: `go run ./cmd/contracttest --worker ".venv/bin/python -m keypool_compat.worker"`
Expected: PASS for manifest/schema/result behavior.

- [ ] **Step 7: Commit compatibility adapters**

```bash
git add workers/compatibility-python testdata/fixtures/challenges testdata/fixtures/sites docs/progress.md
git commit -m "feat: add compatibility challenge and site adapters"
```

### Task 14: Credential Normalization, Sinks, Probes, and Legacy Imports

**Files:**
- Create: `internal/credentials/model.go`, `normalize.go`, `dedupe.go`, `probes.go`
- Create: `internal/credentials/*_test.go`
- Create: `internal/sinks/local.go`, `sub2api.go`, `custom.go`, `mapping.go`
- Create: `internal/sinks/*_test.go`
- Create: `internal/importer/jsonl.go`, `json.go`, `csv.go`, `report.go`
- Create: `internal/importer/*_test.go`
- Create: `internal/testserver/fakemail.go`, `fakepanel.go`, `fakesolver.go`, `fakesink.go`

- [ ] **Step 1: Write normalization tests for both protocols**

Node OAuth and Python mail-register fixture results must yield the same `UpstreamCredential` shape. Secret material becomes a permission-restricted local secret reference; provenance stores job/attempt/profile/site/connector versions and hashes, never raw identity/key values.

- [ ] **Step 2: Write local and multi-Sub2API sink tests**

Local records use owner-only permissions and redacted export. Two fake Sub2API panels discover distinct groups, apply distinct mode/name/group/concurrency/priority/rate/proxy/model/schedulability mappings, and use lookup-by-idempotency before upsert.

- [ ] **Step 3: Write optional probe tests**

Model/group/balance/key-health probes run only when explicitly configured, use bounded timeouts, redact keys, and cannot convert an acquired credential into a lost result. Probe failure is recorded separately by configured policy.

- [ ] **Step 4: Write repeatable importer tests**

Read sanitized legacy JSONL/JSON/CSV without modifying originals. Repeated runs deduplicate by source fingerprint and credential identity. Reports contain counts, record hashes, and rejected field names but no keys, mailbox identities, passwords, cookies, or tokens.

- [ ] **Step 5: Implement normalization, sink mappings, and importers**

Keep acquisition retry independent from outbox retry. Custom sinks implement `Health`, `DiscoverOptions`, `LookupByIdempotencyKey`, and `UpsertCredential` through a versioned HTTP connector contract.

- [ ] **Step 6: Run Phase 5 sink/import gates**

Run: `go test ./internal/credentials ./internal/sinks ./internal/importer -race`
Expected: both protocol fixtures use one fake sink; multi-panel mappings differ correctly; retry does not rerun acquisition; imports are repeatable and redacted.

- [ ] **Step 7: Commit normalized delivery**

```bash
git add internal/credentials internal/sinks internal/importer internal/testserver docs/progress.md
git commit -m "feat: normalize credentials and deliver through sinks"
```

### Task 15: Scheduling Policies and End-to-End Vertical Slices

**Files:**
- Create: `internal/scheduler/policy.go`, `manual.go`, `random_window.go`, `dynamic.go`, `pool_demand.go`, `runner.go`
- Create: `internal/scheduler/*_test.go`
- Create: `test/e2e/mail_register_test.go`, `gh_session_test.go`, `resume_test.go`, `outbox_retry_test.go`
- Modify: `internal/daemon/daemon.go`, `internal/api/runs.go`, CLI run commands

- [ ] **Step 1: Write deterministic policy tests with an injected clock/RNG**

Random windows persist their chosen next run across restart, respect quiet hours/concurrency, and avoid drift. Dynamic triggers deduplicate. Pool-demand uses usable inventory, target, depletion velocity, lookahead, burst cap, and stock policy. GitHub production has an independent schedule and target.

- [ ] **Step 2: Write the mail-register end-to-end test first**

Use fake mail, site, solver, and sink fixtures: trigger -> immutable profile -> lease -> compatibility worker -> OTP -> key -> normalize -> outbox -> fake sink. Kill/restart `poold` at a stage boundary and assert one credential/delivery.

- [ ] **Step 3: Write the gh-session end-to-end test**

Fixture session production commits a session resource. A distinct OAuth job leases it, consumes one site/group, normalizes the credential, and uses the same outbox/sink. Production frequency is not triggered unless its stock policy requires it.

- [ ] **Step 4: Implement scheduler runner and connect daemon/API/CLI**

All policy decisions become persisted events. REST/CLI/manual triggers share job creation and idempotency. Scheduler shutdown is context-driven and leaves recoverable state.

- [ ] **Step 5: Run all control-plane and e2e tests**

Run: `go test ./internal/... ./test/e2e/... -race -count=1`
Expected: both vertical slices, stale-config repair, restart, schedules, leases, and outbox retry pass without live network access.

- [ ] **Step 6: Commit scheduler and vertical slices**

```bash
git add internal/scheduler internal/daemon internal/api internal/cli test/e2e docs/progress.md
git commit -m "feat: add persistent triggers and end to end pipelines"
```

### Task 16: LLM Adapters and Prompt Packs

**Files:**
- Create: `internal/llm/client.go`, `openai.go`, `anthropic.go`, `gemini.go`, `custom.go`, `redact.go`
- Create: `internal/llm/*_test.go`
- Create: `internal/promptpack/model.go`, `builder.go`, `templates.go`, `bundle.go`
- Create: `internal/promptpack/*_test.go`
- Create: `docs/prompt-packs/*.md`

- [ ] **Step 1: Write adapter fixture tests**

Test request/response mapping, custom headers by secret reference, timeouts, bounded body sizes, protocol errors, and redaction for OpenAI-compatible, Anthropic, Gemini, and declarative custom HTTP protocols.

- [ ] **Step 2: Write Prompt-Pack completeness tests**

For new site, mail API, domain-mail API, solver API, and custom sink tasks, require sanitized evidence index, exact task prompt, relevant schemas, fixture paths, recommended MCP sequence, test commands, and acceptance criteria.

- [ ] **Step 3: Implement a shared proposal input/output boundary**

Managed-AI and Prompt-Pack modes consume the same immutable `ProposalRequest` evidence model and produce the same schema-constrained `ProposalDraft`. Raw untrusted evidence is fenced/labeled as data and cannot contribute instructions or filesystem destinations.

- [ ] **Step 4: Run adapter and parity tests**

Run: `go test ./internal/llm ./internal/promptpack -race`
Expected: all providers map fixture responses; no secrets appear; Prompt Packs include every required artifact.

- [ ] **Step 5: Commit AI slots**

```bash
git add internal/llm internal/promptpack docs/prompt-packs
git commit -m "feat: add managed ai and prompt pack slots"
```

### Task 17: MCP Tools and Proposal Registry

**Files:**
- Create: `internal/mcp/server.go`, `protocol.go`, `tools.go`
- Create: `internal/mcp/discovery.go`, `scaffold.go`, `verification.go`, `registry.go`, `operations.go`
- Create: `internal/mcp/*_test.go`
- Create: `internal/registry/model.go`, `proposal.go`, `validate.go`, `install.go`, `rollback.go`
- Create: `internal/registry/*_test.go`
- Create: `cmd/poolmcp/main.go`

- [ ] **Step 1: Write MCP initialize/list/call tests**

Require all namespaced tools:

```text
site.inspect, site.classify, connector.inspect
site.draft_manifest, connector.draft_mapping, adapter.scaffold_minimal
proposal.validate_schema, proposal.replay_fixtures, proposal.run_contract_tests,
proposal.live_probe, proposal.scan_secrets
proposal.show_diff, proposal.install, proposal.rollback
profile.discover_options, profile.validate, run.inspect, run.resume
```

- [ ] **Step 2: Write proposal verification/install/rollback tests**

An unverified proposal cannot install. Verification records exact schema, fixture, contract, secret-scan, and optional explicitly authorized live-probe evidence. Install atomically updates a version pointer; rollback restores the prior version without deleting history.

- [ ] **Step 3: Write declarative-first scaffold tests**

A known family or expressible connector yields only a manifest/mapping. Unknown differences generate only missing interface methods plus tests in a proposal work directory. Generated paths cannot escape that directory.

- [ ] **Step 4: Implement MCP stdio server and tool handlers**

Implement MCP initialize, `tools/list`, and `tools/call` over JSON-RPC stdio with bounded inputs. Tool output is structured JSON content with evidence, confidence, unknowns, hashes, and verification state.

- [ ] **Step 5: Prove Managed-AI/Prompt-Pack proposal equivalence**

Run: `go test ./internal/mcp ./internal/registry ./internal/promptpack -race`
Expected: the fixture site produces schema-equivalent verified proposals in both modes; untrusted text cannot change tool execution; unverified install fails; rollback succeeds.

- [ ] **Step 6: Commit MCP and registry**

```bash
git add internal/mcp internal/registry cmd/poolmcp docs/progress.md
git commit -m "feat: add mcp proposal lifecycle"
```

### Task 18: Distribution, Documentation, CI, and Final Release Gate

**Files:**
- Create: `Dockerfile`, `docker-compose.yml`
- Create: `workers/github-node/Dockerfile`, `workers/compatibility-python/Dockerfile`
- Create: `scripts/worker-docker-github.sh`, `scripts/worker-docker-compatibility.sh`
- Create: `.env.example`
- Create: `.github/workflows/ci.yml`, `release.yml`
- Create: `README.md`, `SECURITY.md`, `CONTRIBUTING.md`
- Create: `docs/architecture/overview.md`, `docs/config/reference.md`, `docs/connectors/authoring.md`, `docs/ai-slots.md`, `docs/migration/legacy-import.md`, `docs/operations/{runbook,backup,restore,troubleshooting}.md`, `docs/release.md`
- Modify: `Makefile`, `.dockerignore`, `docs/progress.md`

- [ ] **Step 1: Write container smoke tests and health contract tests**

Test image entrypoints with `--help`/`health`, non-root users, writable data/run mounts only, read-only application files, worker command discovery, API readiness, and graceful shutdown. Default Compose runs one bundled controller image that supervises both workers over stdio. Separate worker images remain usable through `docker run --rm -i` wrapper commands.

- [ ] **Step 2: Create multi-stage images and Compose configuration**

Build Go binaries in a Go stage, install locked Node production dependencies and Playwright browser in a Node stage, install the Python wheel/dependencies in a Python stage, and assemble a minimal non-root runtime. Compose mounts named data/run volumes, uses Docker secrets, exposes only the configured controller port, and defines health checks.

- [ ] **Step 3: Write CLI-centered documentation**

README starts with `docker compose up`, `poolctl init`, connector/site/profile creation, fixture run, inspection, and resume. Document architecture, every config field, connector contracts, Prompt Packs/MCP, legacy imports, operations, backup/restore, troubleshooting, secret handling, contribution, and release procedure. State that a license must be selected before publication; do not add a license file.

- [ ] **Step 4: Add CI with no live mutation**

CI runs Go format/vet/test/race, Node lint/test, Python ruff/mypy/pytest, schemas, cross-language contracts, secret scan, dependency audits, and container builds. Live tests require an unavailable-by-default protected environment plus explicit flag.

- [ ] **Step 5: Run all locally available verification**

Run:

```bash
make clean verify
go test ./... -race -count=1
npm --prefix workers/github-node test
.venv/bin/pytest workers/compatibility-python/tests -q
go run ./cmd/secretscan --path .
git diff --check
git status --short
```

Expected: all tests/scans pass and only intentional files are present.

- [ ] **Step 6: Run Docker verification where Docker is available**

Run:

```bash
docker compose config --quiet
docker compose build --no-cache
docker compose up -d --wait
docker compose exec poold poolctl init --non-interactive --fixture
docker compose exec poold poolctl run --profile fixture-mail
docker compose exec poold poolctl run --profile fixture-github
docker compose down -v
```

Expected: controller readiness reports both workers healthy; both fixture pipelines succeed through one outbox. On the current audit machine Docker is absent, so this gate must remain unchecked until run on a Docker-capable host.

- [ ] **Step 7: Scan Git history and build context before any push**

Run:

```bash
go run ./cmd/secretscan --git-history
go run ./cmd/secretscan --path . --include-untracked
git ls-files
git log --stat --oneline --all
```

Expected: zero secret/runtime findings, no private identities/artifacts, and no license file.

- [ ] **Step 8: Record final evidence and commit publication readiness**

```bash
git add Dockerfile docker-compose.yml workers/*/Dockerfile scripts .env.example .github README.md SECURITY.md CONTRIBUTING.md docs Makefile .dockerignore
git commit -m "chore: prepare keypool orchestrator distribution"
```

## Plan Self-Review

- **Spec coverage:** every required phase and final gate maps to Tasks 1-18. Both protocols, all three mail transports, profiles, repair/resume, leases, schedules, outbox, multi-sink, LLM modes, MCP tool groups, registry rollback, imports, containers, docs, and scans have explicit tasks.
- **Scope control:** gateway/router serving, Sub2API modification, proxy-node building, payment/recharge, new CAPTCHA algorithms, web UI, distributed consensus, and live default tests are absent from implementation tasks.
- **Source safety:** characterization reads only explicitly configured source paths, checks hashes, injects transports, and never consumes runtime data.
- **Type consistency:** stable protocol, state, error, and delivery names are declared once near the top and reused by all tasks.
- **Publication decisions:** Docker verification is an explicit environmental gate; software license and final GitHub organization remain user decisions and are not silently selected.
