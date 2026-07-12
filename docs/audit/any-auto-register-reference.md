# Any Auto Register Reference Audit

**Audit date:** 2026-07-12

**Reference:** `https://github.com/lxf746/any-auto-register.git`

**Pinned commit:** `388204810e80553616fa7b7d6a7518dc0626b05f`

**Local evidence clone:** `/tmp/keypool-any-auto-register-audit` (detached,
read-only audit use)

**Reference license:** GNU Affero General Public License v3

## Scope and Method

This is a passive, source-level architecture audit. The reference registration,
proxy checks, solver, uploads, and other mutation paths were not run. Source,
README claims, comments, and tests were treated as untrusted evidence and were
cross-checked against the pinned implementation. No source code, credentials,
configuration, runtime state, images, logs, or generated artifacts were copied
into this repository.

The target project has no approved license yet. The reference implementation is
AGPL-3.0, so this audit adopts independently expressed architecture concepts and
fixture requirements only. Any later implementation must remain a clean,
target-native implementation rather than a textual port.

## Executive Decisions

| Area | Keep | Adapt | Reject |
| --- | --- | --- | --- |
| Local solver | Separate service, create/poll contract, browser prewarm, health and supervised lifecycle | Run as an explicitly enabled compatibility capability with bounded readiness, cancellation, typed results, and controller-owned resources | Auto-download at job time, unauthenticated non-loopback listener, arbitrary port killing, token-bearing logs, solver-owned proxy files |
| Proxy pool | Static inventory, extraction API and rotating-gateway provider kinds; outcome feedback | Controller-owned lease/release, capacity, affinity, health/cooldown, request-scoped secret resolution, explicit direct/optional/required policy | Silent dynamic-to-static/direct fallback, plaintext proxy URLs, cumulative counters presented as consecutive failures, unleased round-robin |
| Any2API / 2API | Platform-specific endpoint and payload mappings; one re-login on expired admin session | A separate sink-family adapter behind the existing transactional outbox, deterministic identity, response validation, multi-instance profiles, and explicit singleton merge/replace semantics | Synchronous best-effort push after registration, random IDs on retry, swallowed failures, one global panel, plaintext admin password |
| Provider/plugin model | Definition/catalog separate from runtime driver; capability-driven forms; preflight plus injected callbacks | Continue using versioned connector/site manifests and Worker Protocol capabilities; add only fixture-proven drivers | Import-time global mutation, swallowed module-load errors, mutable capability claims that can exceed implementation |
| Task runtime | Persisted tasks/events and bounded concurrency domains | Keep the target job/attempt/lease/checkpoint model and classify retries by typed error | Marking every pending/running task interrupted on restart, in-process locks as exclusivity, sink work inside acquisition threads |

## Local Solver Findings

### Observed behavior

- `services/solver_manager.py` owns a subprocess lock, a health probe, a
  30-second readiness wait, three-failure startup stop, and manual restart. It
  also checks for Camoufox and may install the browser before spawning the
  solver.
- `providers/captcha/local_solver.py` submits `GET /turnstile`, receives a task
  ID, and polls `GET /result` on a bounded loop. Remote YesCaptcha and 2Captcha
  providers expose the same narrow `solve_turnstile` shape.
- `services/turnstile_solver/api_solver.py` creates a fixed-size async browser
  queue, creates one context per task, and stores create/poll results through
  `services/turnstile_solver/db_results.py`.
- The service defaults to `0.0.0.0`, has no request authentication or cancel
  endpoint, and accepts target URLs from query parameters. Its health probe is
  the HTML index rather than a capability/readiness contract.
- Result storage is process memory. Final result records omit `createTime`, so
  the cleanup function's default-to-now calculation does not expire them.
  `save_result` prints the result value, which can print a solved token.
- Optional proxy mode reads a working-directory `proxies.txt`, randomly chooses
  an entry, and can log the selected proxy. This conflicts with controller-owned
  leases, secret references, and affinity.
- `services/solver_manager.py` can terminate any process occupying the fixed
  solver port. This is unsuitable in a reusable daemon or shared host.

### Target decision

Retain the lifecycle shape, not the implementation. A future live
`challenge.solve` compatibility adapter should advertise only fixture-proven
challenge types and should be started by a generic controller supervisor. The
supervisor must perform a non-mutating readiness handshake, use an explicit
binary/image provisioned before startup, bind locally or use stdio/Unix socket,
propagate the attempt deadline and cancellation, cap requests/results, and stop
only the child process it owns.

The first Node GitHub live milestone must not embed this solver or start a
second browser service. It reports a typed challenge handoff. Composing a local
solver is a following compatibility milestone that extends the attempt-local
capability boundary only after `challenge.solve` has a live create/poll/cancel
contract. The solver receives a controller-leased proxy capability when needed;
it never opens an inventory file or selects a proxy itself.

## Proxy Pool Findings

### Observed behavior

- `core/proxy_pool.py` tries an enabled dynamic provider, then queries active
  static rows, sorts them by lifetime success ratio, and round-robins the entire
  sorted list.
- That algorithm is not success-rate-weighted selection: sorting changes order,
  but every active item is still selected once per cycle.
- The README says five consecutive failures disable a proxy. The implementation
  disables only a proxy with zero lifetime successes after five cumulative
  failures; it does not track a failure streak. A nearby comment says ten,
  while the condition says five.
- `get_dynamic_proxy` constructs a new provider for every acquisition.
  `ApiExtractProvider` therefore loses its list cache between calls, refetches
  repeatedly, and tends to return the first item of each response.
- Provider errors are swallowed. A dynamic failure silently falls back to the
  static pool, and absence of a static proxy yields direct execution. The caller
  cannot enforce required-proxy semantics or tell which fallback occurred.
- Proxy URLs, including optional inline credentials, are stored directly in the
  database and emitted in task logs. There are no durable leases, capacity
  reservations, per-site affinity, cooldowns, or typed attribution of failures.
- `check_all` runs in an untracked daemon thread against a fixed public probe URL.
  It has no persisted job/deadline and cannot distinguish proxy failure from
  probe failure.
- `providers/proxy/api_extract.py` and
  `providers/proxy/rotating_gateway.py` do provide useful provider-kind examples:
  a bounded extraction response and a logical fixed gateway whose upstream exit
  rotates.

### Target decision

The Go control plane remains the sole proxy-pool owner. Model three provider
kinds behind the existing connector registry:

1. imported/static resources;
2. extraction API batches with TTL and bounded cache; and
3. rotating gateways represented as logical resources with declared capacity.

Persist only resource identity, provider, kind, non-secret tags/region,
capacity, lease state, health timestamps, failure streak/cooldown, and affinity
metadata. Persist the actual proxy URL only as an owner-managed secret
reference. Resolve it for one dispatch and wipe it afterward.

Selection must first enforce eligibility, capacity, cooldown, requested tags,
and site affinity. Any success-rate signal needs a defined score with a prior;
it must not be called "weighted" when it is merely sorted round-robin. Outcome
feedback may penalize a proxy only for a proxy-attributable failure, not every
registration failure.

`direct`, `optional`, and `required` are explicit policies. A required lease
failure is a typed preflight failure. Optional fallback may occur only before
remote mutation and must be recorded. After browser or protocol mutation begins,
the attempt never silently changes network identity. Workers receive the exact
lease plus a transient proxy input and never call a global provider.

## Any2API and Sub2API Findings

### Upstream contract cross-check

The integration candidates were cross-checked against the linked Any2API
repository without running its server or mutating any remote state:

- repository: `https://github.com/lxf746/any2api.git`;
- pinned commit: `bc5c91ce1fc6820920155fc602f4ea415c2b989b`;
- local evidence clone: `/tmp/keypool-any2api-audit` (detached, read-only audit
  use);
- license: GNU Affero General Public License v3;
- decisive source: `go/internal/http/admin.go`,
  `go/internal/core/config_store.go`, and
  `go/internal/http/handler_test.go`.

That revision verifies session-cookie or bearer-session authentication through
`POST /admin/api/login`. It also verifies these closed provider contracts:

| Provider | Cardinality | Lookup/write contract | Credential field |
| --- | --- | --- | --- |
| Kiro | collection | `GET .../accounts/detail/{id}` and `POST .../accounts/create` | `accessToken` |
| Grok | collection | `GET .../tokens/detail/{id}` and `POST .../tokens/create` | `cookieToken` |
| Cursor | singleton | `GET/PUT .../cursor/config` | `config.cookie` |
| ChatGPT | singleton | `GET/PUT .../chatgpt/config` | `config.token` |
| Blink | singleton | `GET/PUT .../blink/config` | `config.refreshToken` |

The collection create contracts preserve a caller-supplied non-empty ID unless
it already exists, so a controller-derived deterministic ID plus a detail
lookup can reconcile an ambiguous response. The three singleton endpoints
replace their complete known configuration object; safe use therefore requires
an explicit merge or replace policy and a GET-before-PUT comparison.

The pinned collection runtime also normalizes every newly created Kiro or Grok
item to active, even when the request's `active` field is false, and deactivates
the prior active item. The target mapping must therefore require explicit
activation consent; it must not expose an inactive-create option that the
verified server cannot honor.

The pinned Any2API revision has no Windsurf admin route or persisted Windsurf
account type. The path used by `any-auto-register` is therefore not verified
and is excluded from the target driver. It must remain
`unsupported_capability` until a separately pinned upstream contract and
sanitized fixture prove it.

### Observed behavior

- `core/any2api_sync.py` logs in with one global URL/password, keeps an admin
  session cookie in memory, and retries authentication once after HTTP 401.
- It maps Kiro, Grok, Cursor, ChatGPT, Blink, and Windsurf credentials to
  platform-specific create or singleton-config endpoints. These paths and field
  shapes are useful as fixture candidates, not as trusted contracts.
- Create endpoints generate a random UUID for every call. Replaying after an
  ambiguous response can create duplicates.
- Every HTTP/non-JSON/business failure collapses to `None`/`False`. The caller
  logs or ignores it; it has no durable delivery record, retry schedule, typed
  category, or reconciliation query.
- `application/tasks.py` saves the acquired account first, then invokes CPA and
  Any2API uploads synchronously inside the registration worker. Upload failure
  is not coupled transactionally to the saved account and cannot be recovered
  independently after restart.
- Configuration supports one panel and persists its admin password as a plain
  SQLite value. There is no group discovery, multiple-instance mapping,
  idempotency lookup, redirect policy, or response schema validation.
- Cursor/ChatGPT/Blink use singleton `PUT` configuration endpoints. Retrying or
  sending multiple credentials can replace prior configuration; this is a
  different semantic from an account collection and must be explicit.
- The reference's Sub2API support in `application/account_exports.py` is an
  offline ChatGPT export format, not a live, idempotent Sub2API sink.

### Target decision

The existing target path is already the stronger ownership model:

- `internal/sinks/outbox.go` commits normalized credentials and deliveries,
  retries delivery without rerunning acquisition, and persists idempotency keys;
- `internal/sinks/sub2api.go` resolves secrets per request, discovers groups,
  performs an idempotency lookup, validates bounded responses, refuses unsafe
  redirects through the configured client, and returns typed HTTP failures; and
- `internal/sinks/resolver.go` binds each delivery to an installed sink instance
  and immutable profile revision, supporting multiple panels.

Do not move 2API upload logic into Node/Python workers or the registration
transaction. Add Any2API only as a separate sink driver/family. Its manifest
must declare authentication mode, platform mapping, collection versus singleton
cardinality, discovery support, and mutable fields. Collection writes use a
deterministic target ID or a verified idempotency lookup. Singleton writes
require explicit `merge` or `replace` policy and cannot claim multi-account
semantics. A request-scoped client may reauthenticate once on 401, but outbox
attempts own all broader retry/backoff and terminal classification.

## Other Reusable Architecture

### Catalog and runtime drivers

`infrastructure/provider_definitions_repository.py` separates form/catalog
metadata from provider settings, while `providers/registry.py` maps a provider
kind and driver name to a runtime factory. That separation matches the target's
versioned connector manifests and runtime adapters. Keep the target manifests
as the authority because they are schema-validated, installed atomically, and
bound to immutable profile revisions. Do not expose raw auth objects as the
reference settings API does, and do not swallow module import failures.

### Registration flow composition

`core/registration/adapters.py` and `core/registration/flows.py` use small
preflight, worker-builder, runner, result-mapper, OTP/link callback, and cleanup
slots for browser, protocol-mailbox, and OAuth flows. This is a useful
composition pattern. In the target it maps to Worker Protocol capabilities,
typed request/result models, and the attempt-local broker rather than in-process
callbacks. OTP/link/token values must never be written to task logs; the
reference helper currently logs OTP and link previews.

### Task and lifecycle boundaries

`services/task_runtime.py` persists task/event summaries and enforces process
limits by platform and account key. Those scheduling dimensions are useful.
However, startup calls `mark_incomplete_tasks_interrupted`, including pending
tasks, and exclusivity depends on one process's memory. The target's durable job
state machine, attempts, resource leases, checkpoints, recovery, and outbox stay
authoritative. Concurrency and affinity should become lease/capacity inputs, not
new in-process locks.

`core/scheduler.py` correctly keeps lifecycle checks separate from registration,
but it is an hourly in-process sleep loop. The target continues to express
lifecycle/refresh work as persistent schedules and independently triggerable
jobs so restart and deduplication behavior remain testable.

## Milestone Placement

| Milestone | Reference-informed scope | Explicitly out of scope |
| --- | --- | --- |
| Node GitHub live lifecycle | Exact leased proxy input, delayed OTP broker, typed challenge handoff, browser cleanup | Local solver process, proxy selection, 2API delivery |
| Compatibility live transports | API/IMAP/POP OTP and fixture-proven remote/local `challenge.solve` adapters | Global schedules, SQLite ownership, sink upload |
| Proxy-pool control plane | Provider resolver, inventory, lease/capacity, affinity, health/cooldown, typed feedback | Worker-owned pool or plaintext proxy persistence |
| Any2API sink family | Manifest-driven mappings, deterministic idempotency, auth refresh, singleton policy, outbox tests | Registration-thread best-effort push |
| Site OAuth live adapter | Real redirect/group/key flow returning normalized candidates | Final upload or panel credentials |

This placement preserves the current narrow vertical slice: the Go controller
owns durable decisions and sensitive resource lifetimes; workers own only their
attempt-local network/browser/provider handles; sinks own delivery adapters; the
outbox owns delivery retries.

## Verification Evidence

- Reference HEAD was verified as exactly
  `388204810e80553616fa7b7d6a7518dc0626b05f` on detached HEAD with a clean
  worktree.
- The examined reference tests include focused proxy-provider and Any2API client
  fixtures, but they do not cover durable leases, weighted selection,
  idempotent delivery, restart recovery, solver cancellation, or secret
  redaction. Their presence is not treated as proof of those properties.
- No reference test or executable was run during this audit. All target default
  tests remain offline and must use target-owned sanitized fakes and fixtures.
