# Node Playwright Live Mode Implementation Plan

**Date:** 2026-07-12  
**Status:** Ready to execute  
**Design:** `docs/superpowers/specs/2026-07-12-node-playwright-production-mode-design.md`  
**Reference audit:** `docs/audit/any-auto-register-reference.md`

## Goal

Implement an explicitly enabled, fail-closed `live` mode for GitHub session
production, verification, refresh, and lifecycle quarantine. Preserve the
existing offline fixture path and keep controller ownership of profiles,
identity reservations, leases, OTP providers, durable resources, schedules,
and sinks.

This milestone does not add a live `site.oauth.consume` adapter, a local solver
runtime, a global proxy pool, Any2API delivery, or live API/IMAP/POP mail
transport. Those remain separate follow-on milestones behind the boundaries
established here.

## Execution Rules

- Start each task with the named RED test and confirm the expected failure.
- Implement only the behavior needed to make that task GREEN.
- Default tests must not launch Chromium, access a network, register an
  identity, poll a real mailbox, or deliver to a sink.
- Use injected fake Playwright objects and local Unix sockets in tests.
- Never log or persist resolved email, password, OTP, cookie, proxy URL, broker
  token, page HTML, query string, or screenshot.
- Keep every commit runnable; run the task gate before committing it.
- Do not alter the reference source trees or copy reference implementation
  code, fixtures, runtime state, or AGPL source text.

## Task 1: Capability and Mode Negotiation

**Files:**

- Modify: `internal/workers/supervisor.go`
- Modify: `internal/workers/supervisor_test.go`
- Modify: `internal/workers/contractsuite.go`
- Modify: `internal/workers/protocol_doc_test.go`
- Modify: `docs/architecture/worker-protocol-v1.md` if present, otherwise
  `docs/architecture/overview.md`

### RED

Add supervisor tests proving:

1. `DispatchInput.Mode` is required and only accepts a non-empty advertised
   mode.
2. A task schema without a matching named capability is rejected before
   `execute`.
3. A matching capability with another mode is rejected before `execute`.
4. Duplicate capability names or duplicate modes fail closed.
5. A supported task/mode pair reaches `execute` unchanged.

Run:

```bash
go test ./internal/workers -run 'TestSupervisor.*Mode|TestSupervisor.*Capability' -count=1
```

Expected RED: `DispatchInput.Mode` and mode-validation behavior do not exist.

### GREEN

- Add `Mode string` to `workers.DispatchInput`; keep mode out of the public Job
  Request envelope because the selected value is already copied into
  `request.config.mode`.
- Validate one exact capability name, one exact mode, and the existing task
  schema after `initialize` but before `execute` acceptance.
- Return a stable pre-accept unsupported-capability error without restarting a
  worker that correctly advertised a mismatch.
- Update every current dispatch call to pass `fixture` explicitly.
- Extend the protocol contract assertions so capability modes are non-empty,
  unique, and consistent with task schemas.

Verify:

```bash
go test ./internal/workers -race -count=1
go test ./internal/pipeline ./internal/daemon -run TestNonExistent -count=1
make test-contract
```

Commit: `feat: enforce worker capability modes`

## Task 2: Node Readiness, Manifest Projection, and Mode Dispatch

**Files:**

- Create: `workers/github-node/src/runtime/readiness.js`
- Create: `workers/github-node/src/runtime/dependencies.js`
- Create: `workers/github-node/test/runtime/readiness.test.js`
- Modify: `workers/github-node/src/manifest.js`
- Modify: `workers/github-node/src/worker.js`
- Modify: `workers/github-node/test/protocol.test.js`
- Modify: `workers/github-node/test/worker-tasks.test.js`
- Modify: `workers/github-node/test-support/helpers.js`

### RED

Add tests proving:

- default manifest and health advertise fixture only;
- `KEYPOOL_ENABLE_LIVE_WORKERS=1` alone is insufficient when the package
  version or executable check fails;
- exact enablement plus Playwright `1.61.1` and an executable Chromium path
  advertises `live` only for produce/verify/refresh;
- `hello.echo` and `site.oauth.consume` remain fixture-only;
- readiness performs no browser launch or network operation;
- missing/unknown `config.mode`, a live task under fixture readiness, and
  fixture-only fields in live mode are rejected before the handler runs;
- fixture mode never constructs Playwright or the broker client.

Run:

```bash
npm --prefix workers/github-node test -- --test-name-pattern='readiness|mode'
```

Expected RED: readiness projection and request-scoped dependency selection do
not exist.

### GREEN

- Compute one immutable readiness snapshot at worker startup from explicit
  injected checks.
- Require the locked Playwright package version and an executable regular file;
  do not launch a browser during readiness.
- Build manifest, capabilities, and health details from the same snapshot.
- Select handler dependencies by exact task/mode pair. Never infer fixture mode
  from missing live dependencies and never fall back from live to fixture.
- Keep Playwright lazy-loaded until an accepted live request passes all worker
  input gates.
- Change event summaries from hardcoded `fixture task started` to a fixed,
  non-sensitive mode-aware summary.

Verify:

```bash
npm --prefix workers/github-node test
make test-contract
```

Commit: `feat: gate github worker live readiness`

## Task 3: Typed Node Errors and Attempt-Local Broker Client

**Files:**

- Create: `workers/github-node/src/github/errors.js`
- Create: `workers/github-node/src/broker/client.js`
- Create: `workers/github-node/test/broker/client.test.js`
- Modify: `workers/github-node/src/task-result.js`
- Modify: `workers/github-node/src/worker.js`
- Modify: `workers/github-node/test/protocol.test.js`

### RED

Test a local owner-only Unix socket and prove:

- one `mail.otp.poll` request is LF-framed and at most 16 KiB;
- request fields are closed and include the attempt token, identity reference,
  and purpose only;
- invalid token response, trailing JSON, oversized frame, EOF, timeout,
  cancellation, and typed provider failure fail closed;
- no token or OTP appears in result, event, error, or stderr projections;
- stable adapter errors map only to the six Worker Protocol categories and
  cancellation.

Run:

```bash
npm --prefix workers/github-node test -- --test-name-pattern='broker|typed error|redact'
```

Expected RED: broker and adapter-error modules do not exist.

### GREEN

- Implement a one-request-at-a-time Unix socket client with a 16 KiB limit,
  one JSON object plus LF in each direction, shared abort signal, and deadline
  ceiling.
- Implement stable error codes and category mapping without exposing the
  underlying exception text.
- Allow failed/paused results to carry validated resource updates and a stable
  checkpoint kind where applicable.
- Register broker token and returned OTP with the request redactor before any
  error or framing projection.

Verify:

```bash
npm --prefix workers/github-node test
```

Commit: `feat: add attempt broker client`

## Task 4: Browser Lifecycle and Page-State Classifier

**Files:**

- Create: `workers/github-node/src/browser/context.js`
- Create: `workers/github-node/src/browser/deadline.js`
- Create: `workers/github-node/src/github/page-state.js`
- Create: `workers/github-node/test/browser/context.test.js`
- Create: `workers/github-node/test/github/page-state.test.js`

### RED

Using fake browser/context/page/locator objects, prove:

- only fixed `https://github.com` origins and approved paths are accepted;
- headless, locale, timezone, and exact controller-supplied proxy are the only
  browser settings used;
- `direct` rejects a proxy value and `required` rejects missing matching proxy
  lease/value;
- no direct retry occurs after a proxy-backed browser starts;
- every operation uses the smaller of its stage bound and remaining deadline;
- abort closes context/browser/proxy bridge exactly once;
- cleanup runs for success, typed failure, cancellation, and unexpected error;
- unknown origin/page/challenge state returns a typed closed result without
  screenshot, HTML, trace, HAR, video, or console capture.

Run:

```bash
npm --prefix workers/github-node test -- --test-name-pattern='browser context|page state|proxy'
```

Expected RED: live browser lifecycle does not exist.

### GREEN

- Add lazy Playwright loading and an attempt-local persistent context beneath
  `runDirectory`.
- Apply a closed browser option allowlist and exact leased proxy input.
- Add bounded helpers for navigation, waits, and cleanup.
- Add stable classifiers for duplicate email, OTP input, device verification,
  login-required, suspended, known challenge, and unsupported page state.

Verify:

```bash
npm --prefix workers/github-node test
```

Commit: `feat: add bounded github browser lifecycle`

## Task 5: Delayed-OTP Live Registration

**Files:**

- Create: `workers/github-node/src/github/playwright-register.js`
- Create: `workers/github-node/test/github/playwright-register.test.js`
- Modify: `workers/github-node/src/github/register.js`
- Modify: `workers/github-node/src/github/otp.js`
- Modify: `workers/github-node/src/github/serialize.js`
- Modify: `workers/github-node/test/github/session.test.js`
- Modify: `migration/characterization/github-node/source-behavior.test.js`

### RED

First extend the read-only source characterization to assert the observed
ordering boundary without launching its browser: signup submission precedes
the visible `#launch-code-0` state, which precedes OTP polling.

Then use fake Playwright to prove:

- the identity is supplied by the controller and never generated or swapped;
- known cookie handling and the source-observed bounded second submit are
  deterministic;
- OTP callback is not called until the launch-code input is visible;
- duplicate email never calls OTP and never writes session material;
- known challenge returns `manual_required` with checkpoint
  `github.challenge` and never invokes a solver;
- active completion requires a scoped GitHub session cookie;
- the artifact is contained beneath `runDirectory`, mode `0600`, and contains
  no extra output material;
- cancellation/deadline/network/unknown state map to stable typed outcomes;
- injected email, password, OTP, cookie, proxy, and broker markers do not occur
  in output, events, stderr, or diagnostics.

Run:

```bash
GITHUB_REGISTER_SOURCE=/Users/haven/Documents/code/github-register \
  npm --prefix migration/characterization/github-node test
npm --prefix workers/github-node test -- --test-name-pattern='playwright register|delayed OTP'
```

Expected RED: `produceSession` still retrieves OTP before browser invocation
and no live registration state machine exists.

### GREEN

- Change registration to pass a delayed `requestOTP` callback into the browser
  adapter.
- Implement the fixed GitHub signup state sequence and profile-page lifecycle
  check using injected page primitives.
- Return typed duplicate/challenge/suspension outcomes and sanitized resource
  updates.
- Normalize standard Playwright storage state through the existing serializer.

Verify:

```bash
GITHUB_REGISTER_SOURCE=/Users/haven/Documents/code/github-register \
  npm --prefix migration/characterization/github-node test
npm --prefix workers/github-node test
```

Commit: `feat: produce live github sessions`

## Task 6: Live Verification and Refresh

**Files:**

- Create: `workers/github-node/src/github/playwright-session.js`
- Create: `workers/github-node/test/github/playwright-session.test.js`
- Modify: `workers/github-node/src/github/verify.js`
- Modify: `workers/github-node/src/github/refresh.js`
- Modify: `workers/github-node/src/github/serialize.js`
- Modify: `workers/github-node/test/github/session.test.js`

### RED

Prove with fake Playwright that:

- verify requires the exact session lease and bounded storage-state input;
- verify never receives password or calls OTP and returns active,
  login-required, or suspended/quarantine only;
- refresh imports the exact material, logs in only when required, and calls OTP
  only after device-verification input is visible;
- active refresh replaces material with a new `0600` artifact;
- login-required retains prior material; suspended quarantine survives a failed
  terminal result;
- malformed material, foreign origin, cancellation, timeout, and secrets are
  handled with the same closed/error/redaction rules as production.

Run:

```bash
npm --prefix workers/github-node test -- --test-name-pattern='live verify|live refresh'
```

Expected RED: only fixture verification/refresh adapters exist.

### GREEN

- Implement one shared storage-state loader and fixed settings-page classifier.
- Implement refresh login/device-OTP flow using the broker callback.
- Keep verify side-effect-free; emit controller-owned resource updates from
  refresh and lifecycle classification.

Verify:

```bash
npm --prefix workers/github-node test
make test-contract
```

Commit: `feat: verify and refresh live github sessions`

## Task 7: Durable Identity Reservations

**Files:**

- Create: `internal/database/migrations/0007_identity_reservations.sql`
- Create: `internal/identities/model.go`
- Create: `internal/identities/repository.go`
- Create: `internal/identities/service.go`
- Create: `internal/identities/service_test.go`
- Modify: `internal/database/schema_test.go`
- Modify: `internal/database/migrate_test.go`
- Modify: `internal/diagnostics/database_test.go`

### RED

Test that reservation is:

- idempotent for the same identity/job/profile/protocol;
- exclusive across different jobs forever, including rejected identities;
- restricted to `reserved`, `consumed`, and `rejected` transitions;
- safe under concurrent transactions and restart/reopen;
- free of email, username, password, OTP, cookie, and proxy values;
- absent from diagnostics except fixed counts if ever needed.

Run:

```bash
go test ./internal/identities ./internal/database -run 'Identity|0007' -count=1
```

Expected RED: migration and package do not exist.

### GREEN

- Add the strict `identity_reservations` table and indexes.
- Implement transactional reserve/transition/get APIs with compare-and-swap
  state checks and sanitized reason codes.
- Keep transient failures in `reserved`; consume success and reject only known
  duplicate identity outcomes.

Verify:

```bash
go test ./internal/identities ./internal/database -race -count=20
```

Commit: `feat: persist identity reservations`

## Task 8: Go OTP Provider and Attempt Broker

**Files:**

- Create: `internal/attemptbroker/protocol.go`
- Create: `internal/attemptbroker/server.go`
- Create: `internal/attemptbroker/server_test.go`
- Create: `internal/pipeline/github_otp.go`
- Create: `internal/pipeline/github_otp_test.go`
- Modify: `internal/workers/redact.go`

### RED

Test that:

- the socket is created only beneath a `0700` attempt directory and removed on
  every exit;
- the random capability token is request-scoped, resolved only in memory, and
  registered with both redactors;
- frames are one object plus LF and no larger than 16 KiB;
- `Prepare` runs before worker dispatch while `PollAndClaim` runs only after a
  valid Node request;
- wrong token, identity, purpose, operation, duplicate request, trailing JSON,
  oversized input, timeout, cancellation, and provider failure fail closed;
- provider secret buffers are wiped and no request/response is logged or
  persisted;
- an unavailable live provider prevents dispatch and browser start.

Run:

```bash
go test ./internal/attemptbroker ./internal/pipeline -run 'Broker|OTPProvider' -count=1
```

Expected RED: broker and provider interfaces do not exist.

### GREEN

- Define `OTPProvider.Prepare` and `OTPProvider.PollAndClaim` with attempt-local
  snapshot state and controller-applied resource updates.
- Implement a bounded single-use Unix socket server using the attempt context
  and absolute deadline.
- Supply a fake provider for offline integration; fail closed for production
  until a live compatibility-worker provider is composed.

Verify:

```bash
go test ./internal/attemptbroker ./internal/pipeline -race -count=10
```

Commit: `feat: broker delayed github otp`

## Task 9: Fixture/Live Profile Contract and Guided Configuration

**Files:**

- Create: `internal/pipeline/github_config.go`
- Create: `internal/pipeline/github_config_test.go`
- Modify: `internal/pipeline/github_session.go`
- Modify: `internal/cli/fixture.go`
- Modify: `internal/cli/profile_wizard.go`
- Modify: `internal/cli/profile_wizard_test.go`
- Modify: `catalog/connectors/profile-core.json`
- Modify: `internal/profiles/migrate.go`
- Modify: `internal/profiles/migrate_test.go`
- Modify: `docs/config/reference.md`

### RED

Prove:

- `githubSession.mode` is required and exactly `fixture` or `live`;
- fixture requires current fixture/session/OTP references and rejects broker,
  live browser, proxy, and live identity lease fields;
- live requires durable identity, email/password references, mailbox resource,
  OTP provider task, and closed browser config; it rejects every fixture field;
- proxy policy is exactly direct/optional/required with disjoint requirements;
- unknown browser keys and arbitrary executable/args/env/path/origin/script
  fields fail validation;
- fixture bootstrap writes `mode: fixture` explicitly;
- the deterministic profile migration adds fixture mode only when the legacy
  fixture shape is unambiguous and refuses ambiguous data;
- guided configuration asks live fields only for `gh-session` and preserves
  unset optional values.

Run:

```bash
go test ./internal/pipeline ./internal/profiles ./internal/cli \
  -run 'GitHub.*Config|Fixture.*Mode|Guided.*GitHub' -count=1
```

Expected RED: mode and disjoint validation do not exist.

### GREEN

- Extract a closed typed config decoder with explicit per-mode validation.
- Add the deterministic migration/fixture bootstrap update.
- Add capability-driven guided fields without putting mailbox transport config
  under `githubSession`.
- Keep `site.oauth.consume` fixture-only and validate it independently.

Verify:

```bash
go test ./internal/pipeline ./internal/profiles ./internal/cli -race -count=1
```

Commit: `feat: validate github worker modes`

## Task 10: Live Pipeline Resource Composition

**Files:**

- Modify: `internal/pipeline/runner.go`
- Modify: `internal/pipeline/github_session.go`
- Create: `internal/pipeline/github_session_live_test.go`
- Modify: `internal/resources/lease.go`
- Modify: `internal/resources/lease_test.go`
- Modify: `internal/workers/dispatch.go`

### RED

Add offline integration tests proving:

- production reserves identity before any lease or dispatch;
- identity and mailbox leases are exact and exclusive; optional/required proxy
  selection happens before dispatch and never falls back after mutation;
- broker preparation precedes dispatch and provider poll is driven by the
  worker request;
- verify/refresh lease the exact session and resolve storage material only for
  that dispatch;
- worker resource updates are validated/applied before terminal error policy;
- success consumes the identity reservation; duplicate rejects it; transient
  failure leaves it reserved;
- short-lived leases and broker/socket cleanup occur on every path;
- fixture results remain equivalent apart from explicit mode.

Run:

```bash
go test ./internal/pipeline ./internal/resources -run 'GitHub.*Live|GitHub.*Fixture' -count=1
```

Expected RED: live branch and resource composition do not exist.

### GREEN

- Branch pipeline composition on validated mode without fallback.
- Derive live session resource identity from immutable revision plus identity
  reference.
- Compose reservation, exact leases, provider/broker, secret references,
  dispatch mode, and resource updates in one attempt boundary.
- Preserve result updates even when the worker returns failed/paused.

Verify:

```bash
go test ./internal/pipeline ./internal/resources ./internal/workers -race -count=10
```

Commit: `feat: compose live github session pipeline`

## Task 11: Typed Daemon Failure Policy and Checkpoint Kinds

**Files:**

- Create: `internal/jobs/checkpoint_kind.go`
- Create: `internal/jobs/checkpoint_kind_test.go`
- Modify: `internal/jobs/checkpoint.go`
- Modify: `internal/cli/run.go`
- Modify: `internal/cli/run_repair.go`
- Modify: `internal/cli/run_repair_test.go`
- Modify: `internal/api/runs.go`
- Modify: `internal/mcp/operations.go`
- Modify: `internal/daemon/daemon.go`
- Modify: `internal/daemon/daemon_test.go`
- Modify: `internal/workflow/errors.go`

### RED

Test:

- checkpoint envelopes have a required kind and version;
- legacy stale-option checkpoints decode through an explicit compatibility
  path and new wizard checkpoints use kind `wizard.stale-option`;
- worker manual checkpoints use kind `worker.manual-required` and are not sent
  to `wizard.DecodeCheckpoint`;
- `poolctl run resume` explains that worker manual action is not wizard repair
  rather than corrupting or discarding the checkpoint;
- worker failed results convert to `workflow.TypedError` with category and safe
  fields intact;
- transient, manual, invalid, unsupported, fatal, and cancellation outcomes
  affect only their job, finish the attempt correctly, and leave the daemon
  loop processing later jobs;
- transient retries are bounded and manual failures pause atomically with the
  typed checkpoint;
- resource quarantine/update is already persisted when state policy runs.

Run:

```bash
go test ./internal/jobs ./internal/cli ./internal/daemon \
  -run 'CheckpointKind|WorkerFailure|AcquisitionErrorPolicy' -count=1
```

Expected RED: every checkpoint is currently assumed to be a wizard checkpoint
and acquisition errors escape the daemon loop.

### GREEN

- Introduce a small versioned checkpoint envelope and compatibility decoder.
- Route only stale-option checkpoints into wizard repair.
- Convert worker results/errors to `workflow.TypedError` at the pipeline
  boundary and apply `workflow.ErrorPolicy` per job in the daemon.
- Keep daemon polling after all job-scoped outcomes.

Verify:

```bash
go test ./internal/jobs ./internal/cli ./internal/api ./internal/mcp ./internal/daemon \
  -race -count=10
```

Commit: `fix: apply typed acquisition error policy`

## Task 12: Process Flag, Container Wiring, and Operator Documentation

**Files:**

- Modify: `cmd/poold/main.go`
- Modify: `cmd/poold/main_test.go`
- Modify: `internal/workers/process.go`
- Modify: `Dockerfile`
- Modify: `compose.yaml`
- Modify: `workers/github-node/Dockerfile`
- Modify: `internal/distribution/container_test.go`
- Modify: `README.md`
- Modify: `docs/architecture/overview.md`
- Modify: `docs/config/reference.md`
- Modify: `docs/operations/runbook.md`
- Modify: `docs/operations/troubleshooting.md`
- Modify: `docs/audit/completion-audit.md`
- Modify: `docs/progress.md`

### RED

Prove:

- `poold` defaults the worker environment to
  `KEYPOOL_ENABLE_LIVE_WORKERS=0` regardless of inherited environment;
- only `--enable-live-workers` sets the worker value to `1`;
- the container entrypoint maps exact
  `KEYPOOL_ENABLE_LIVE_WORKERS=1` to that flag and no other value enables it;
- test-live flags do not enable production workers and production flags do not
  bypass live-test resource gates;
- health exposes only sanitized readiness reason/modes;
- static container checks retain non-root/read-only boundaries and a writable
  attempt run directory.

Run:

```bash
go test ./cmd/poold ./internal/distribution -run 'LiveWorker|Container' -count=1
```

Expected RED: no process flag or exact environment wiring exists.

### GREEN

- Add the explicit flag and exact child environment override.
- Wire the all-in-one and separate-worker container paths without changing
  default offline startup.
- Document mode/process gates, live resource requirements, delayed OTP,
  lifecycle/quarantine, proxy non-fallback, fixture/live field separation,
  diagnostics omissions, and remaining fixture-only/live gaps.
- Advance `docs/progress.md` only after every milestone gate below passes.

Verify:

```bash
go test ./cmd/poold ./internal/distribution -race -count=1
```

Commit: `feat: expose guarded github live workers`

## Task 13: Fresh Milestone Gates

Run from a clean target worktree:

```bash
GITHUB_REGISTER_SOURCE=/Users/haven/Documents/code/github-register \
  npm --prefix migration/characterization/github-node test
npm --prefix workers/github-node test
go test ./internal/workers ./internal/attemptbroker ./internal/identities \
  ./internal/pipeline ./internal/jobs ./internal/daemon ./cmd/poold -race -count=1
make test-contract
make clean verify
make test-race
PATH="$(go env GOPATH)/bin:$PATH" make dependency-audit
make release-scan
git diff --check
git status --short
```

Required decisive results:

- source characterization passes without reading source runtime state;
- every Node test passes without a network operation or real browser launch;
- all Go/race and Worker Protocol suites pass;
- dependency audit reports no known vulnerabilities;
- working-tree, untracked, build-context, and Git-history scans report zero
  findings;
- `site.oauth.consume` still advertises fixture only;
- default `poold` startup still disables live workers;
- Docker runtime smoke remains recorded as pending when Docker CLI is absent.

Update `docs/progress.md` with exact outputs and make the next task the live
compatibility API/IMAP/POP OTP provider plus `challenge.solve` broker operation,
followed by the Go proxy runtime, Any2API sink family, and independent live site
OAuth adapter.

Commit: `docs: record github live worker milestone`

