# Live Compatibility Provider Implementation Plan

**Date:** 2026-07-12  
**Status:** Ready to execute  
**Primary design:** `docs/superpowers/specs/2026-07-11-go-keypool-orchestrator-design.md`  
**Reference decisions:** `docs/audit/any-auto-register-reference.md`

## Goal

Compose the fixture-characterized Python mail and challenge modules into an
explicitly enabled production boundary. The first vertical slice provides
delayed GitHub OTP through declarative mail API, IMAP, or POP3 transports and a
controller-owned `OTPProvider`. The second adds a closed `challenge.solve`
attempt broker for fixture-proven remote and supervised local solver
lifecycles.

Durable profiles, exact mailbox/proxy leases, message claims, solver selection,
retries, and resource state remain in Go. The compatibility worker owns only
request-scoped transports and provider handles. It does not own a mailbox pool,
proxy inventory, solver inventory, schedule, SQLite state, or sink delivery.

The Go proxy runtime, Any2API outbox sink family, independent live site OAuth
adapter, Docker runtime smoke, license choice, and publication target remain
separate milestones.

## Execution Rules

- Start each task with the named RED test and confirm the expected failure.
- Default tests perform no external network access, registration, mailbox poll,
  browser launch, solver mutation, or sink write.
- `KEYPOOL_ENABLE_LIVE_WORKERS=1` gates production capability only. Live tests
  additionally require exact `KEYPOOL_ENABLE_LIVE_TESTS=1` and explicit
  disposable resources.
- Fixture and live request documents are disjoint. Missing live fields never
  select fixture behavior, and a failed live transport never falls back.
- API, IMAP, and POP3 configuration supplies every method, URL/host, port, TLS,
  folder, mapping, pagination, timeout, and bound used at runtime.
- Resolved address, mail/solver auth, proxy URL, OTP, solver task ID, challenge
  solution, and broker token stay request-scoped and out of durable/output
  surfaces.
- Snapshot runs before browser OTP request; poll/claim runs only after the
  browser reaches the OTP state.
- Worker-proposed claims become authoritative only through the controller's
  atomic resource transaction.
- Broker operations, purposes, fields, variants, frame size, identity,
  deadline, and single-use behavior are closed. There is no generic RPC.
- A local solver is explicitly configured and supervised, binds locally, never
  downloads itself at job time, and receives only controller-leased resources.

## Task 1: Compatibility Readiness and Mode Gate

**Files:** create `keypool_compat/runtime/readiness.py` and its tests; modify
`manifest.py`, `worker.py`, and protocol tests.

### RED

Prove default fixture-only/`disabled`; exact enablement snapshots available
mail transports without network I/O; manifest, capabilities, and health share
one immutable snapshot; only `mail.otp.poll` gains live mode; missing/unknown
mode, mode mismatch, and mixed fixture/live fields fail before handler
construction; health contains only closed identifiers.

```bash
.venv/bin/pytest workers/compatibility-python/tests/runtime \
  workers/compatibility-python/tests/test_protocol.py -q
```

### GREEN

Snapshot the exact process gate and dependency imports at construction, keep
`curl_cffi` lazy, require `config.mode`, dispatch through an exact task/mode
table, and use fixed non-sensitive event/health summaries.

Gate: `.venv/bin/pytest workers/compatibility-python/tests -q && make test-contract`

## Task 2: Two-Phase Mail Task and Field Separation

**Files:** modify `mail/task.py`, `mail/contracts.py`, and mail worker tests.

### RED

Add closed `phase: snapshot` and `phase: poll` contracts. Snapshot requires one
exact unexpired mailbox lease and returns bounded message IDs plus capture time.
Poll requires exact snapshot, identity, mailbox, site/purpose, and claimed-ID
bindings. Fixture requires `fixture` and rejects live transport fields. Live
requires exactly one of `api`, `imap`, or `pop3` and rejects fixture fields.
Unknown fields, expired leases, foreign bindings, oversized lists, and malformed
deadlines fail before transport creation. Only poll can write a secret artifact
or claim update. Cancellation/deadline remain typed.

### GREEN

Decode into immutable typed inputs with explicit key sets, use one provider
path for all transports, and use purpose-specific owner-only artifact names.
Never return raw provider exception text.

Gate: `.venv/bin/pytest workers/compatibility-python/tests/mail -q`

## Task 3: Declarative Live Mail API

**Files:** modify `mail/api.py`, its tests, `catalog/connectors/mail-message-api.json`,
and configuration question tests.

### RED

With an injected session, prove exact method/URL/header/body rendering,
address/auth placeholders, cursor progression, page/body/message bounds,
timeout ceiling, status and JSON validation, redirect rejection, cancellation
between pages, and no secret reflection. Reject unknown placeholders, relative
URLs, URL userinfo/fragments, unsupported methods, and undeclared paths.

### GREEN

Make endpoint, method, headers, body, mappings, cursor fields, timeout, maximum
pages, response bytes, and message count explicit. Disable redirects and parse
only bounded bodies. Keep auth material in individual request rendering. Update
the catalog schema to describe only the implemented API shape.

```bash
.venv/bin/pytest workers/compatibility-python/tests/mail/test_api.py -q
go test ./internal/config -race -count=1
```

## Task 4: Explicit IMAP Transport

**Files:** modify `mail/imap.py` and tests; add
`catalog/connectors/mail-message-imap.json`; update catalog/config tests.

### RED

Prove explicit host, port, TLS mode, folder, timeout, message-count and byte
bounds; read-only selection; UID search/fetch order; cancellation; and cleanup.
Reject implicit defaults, malformed host/folder, unsupported TLS, missing auth,
and oversized messages before parsing.

### GREEN

Build `StdlibImapTransport` only from the live decoder. Support exactly the
implemented implicit-TLS and explicitly selected plain modes; never infer
STARTTLS. Publish a dedicated IMAP connector schema.

## Task 5: Explicit POP3 Transport

**Files:** modify `mail/pop3.py` and tests; add
`catalog/connectors/mail-message-pop3.json`; update catalog/config tests.

### RED

Mirror IMAP coverage for explicit host, port, TLS, timeout, message-count and
byte bounds, UIDL identity/order, cancellation, cleanup, missing auth, and
malformed/duplicate UIDL rows.

### GREEN

Build `StdlibPop3Transport` from the closed decoder and publish a dedicated
POP3 connector schema. Run the shared mailbox contract for API/IMAP/POP3.

Gate for Tasks 4-5:

```bash
.venv/bin/pytest workers/compatibility-python/tests/mail -q
go test ./catalog ./internal/config -race -count=1
```

## Task 6: Controller Compatibility OTP Provider

**Files:** create `internal/pipeline/compatibility_otp.go` and tests; modify
`github_otp.go`, `github_session_live.go`, `runner.go`, and the resource store.

### RED

Prove one fake-worker flow: decode the immutable selected mail config; resolve
zero secrets at construction; bind job/attempt/profile/identity/mailbox/run
directory to snapshot; commit snapshot updates before browser dispatch; start
poll only after the broker request; resolve only selected request secrets;
supply bounded controller claims; make concurrent duplicate claim lose before
OTP resolution; validate worker output/artifact/update provenance; and preserve
typed failure, process failure, cancellation, and deadline policy without
provider text leakage.

### GREEN

Add a runner-owned `CompatibilityOTPProvider` that dispatches snapshot and poll
phases to the compatibility process. Carry exact provenance and selected mail
configuration through `OTPPrepareInput`. Query claimed IDs from the resource
store, validate outputs and contained owner-only file references, and preserve
the existing fixture/injected providers.

```bash
go test ./internal/pipeline ./internal/resources \
  -run 'CompatibilityOTP|MailClaim' -race -count=10
```

## Task 7: Process, Container, and Readiness Wiring

**Files:** modify `cmd/poold`, compatibility entrypoint/wrappers, Compose,
distribution tests, configuration reference, and operations documentation.

### RED

Prove default fixture-only behavior, exact live enablement, sanitized
compatibility readiness, incomplete setup failure before daemon loops,
production/test gate independence, no arbitrary health details/paths, and exact
container `0`/`1` mapping.

### GREEN

Construct the live OTP provider only under explicit controller enablement while
retaining worker request gates. Project only status, closed enabled
modes/transports, and a fixed readiness reason. Preserve GitHub readiness.

```bash
go test ./cmd/poold ./internal/distribution ./internal/workers -race -count=1
bash -n scripts/worker-entrypoint-compatibility.sh \
  scripts/worker-docker-compatibility.sh scripts/container-entrypoint.sh
```

## Task 8: Live OTP Vertical Slice

Use the real compatibility stdio worker with injected or loopback fake mail
services to prove, for API, IMAP, and POP3:

```text
exact mailbox lease -> snapshot -> browser OTP request -> poll
-> atomic claim -> owner-only OTP reference -> browser callback
```

Cover wrong-site, old mail, reused ID, concurrent claim, timeout, cancellation,
process failure, and strict non-fallback. Default tests remain offline.

```bash
go test ./internal/pipeline ./cmd/poold -race -count=5
.venv/bin/pytest workers/compatibility-python/tests -q
make test-contract
```

## Task 9: Closed Challenge Broker

**Files:** modify `internal/attemptbroker` and the Node broker client/tests.

### RED

Prove `challenge.solve` with versioned challenge shapes, exact identity/purpose,
one capability token/use, 16-KiB frames, bounded URL/site-key/metadata, typed
response variants, and cancellation/deadline. Reject OTP fields on challenge
requests, challenge fields on OTP requests, unknown types, invalid coordinates,
arbitrary JSON, duplicate fields, and provider text.

### GREEN

Use operation-specific wire structs and decoders. Bind provider selection and
proxy policy server-side; the browser supplies only an observed closed shape.
Register returned secrets with redaction before projection.

## Task 10: Fixture-Proven Remote Solver Lifecycle

Add focused compatibility provider modules and tests. For every advertised
provider/type, prove explicit create/poll/cancel mappings, bounded HTTP and
polling, no redirects, optional token, exact proxy policy, stable task identity,
cancel-on-context/error, and typed status mapping. Unverified pairs remain
unadvertised. Implement one declarative lifecycle plus small verified mappings;
keep tokens/task IDs request-scoped.

Gate: `.venv/bin/pytest workers/compatibility-python/tests/challenges -q`

## Task 11: Supervised Local Solver

Create `internal/solver/` with tests proving explicit executable/config paths,
owner-only local endpoint, bounded readiness, process-group shutdown, crash
ceiling, create/poll/cancel, no job-time download, no arbitrary port killing,
no solver-owned proxy choice, and zero secret/task output. Start only when an
enabled selected attempt needs it and pass only the exact controller lease.

Gate: `go test ./internal/solver ./internal/attemptbroker -race -count=10`

## Task 12: Challenge Composition

Add a controller `ChallengeProvider` and compose it at the known browser
challenge boundary. RED tests prove broker invocation only after page
classification, unsupported/interactive states remain manual, browser/solver
proxy affinity is exact, solutions apply once, cancellation propagates, and no
direct fallback occurs. Advertise only fixture-proven task/type/mode pairs.

```bash
go test ./internal/pipeline ./internal/attemptbroker ./internal/solver -race -count=5
npm --prefix workers/github-node test
.venv/bin/pytest workers/compatibility-python/tests/challenges -q
```

## Task 13: Full Gate and Ledger

```bash
make fmt-check
make test
make lint
make test-contract
make build
go run ./cmd/secretscan --path .
make test-race
PATH="$(go env GOPATH)/bin:$PATH" make dependency-audit
make release-scan
git diff --check
git status --short
```

Update `docs/progress.md`, completion audit, configuration reference, and
operations docs only with fresh results. Make small commits at the worker mail
boundary, controller OTP vertical slice, and challenge boundary. Keep Docker
runtime smoke explicitly pending when Docker is unavailable. Do not mark the
overall Goal complete while proxy runtime, Any2API sink, live site OAuth,
Docker smoke, license, or publication decisions remain open.
