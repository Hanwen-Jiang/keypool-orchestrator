# Node Playwright Production Mode Design

**Date:** 2026-07-12
**Status:** Reference-audited; ready for implementation planning
**Scope:** First non-fixture worker milestone: GitHub session production,
verification, refresh, and quarantine through Node and Playwright

## 1. Outcome

Add an explicitly enabled `live` mode to the Node GitHub worker without
weakening the existing offline fixture mode or moving controller ownership into
the worker. The milestone provides concrete Playwright adapters for:

- `github.session.produce`;
- `github.session.verify`;
- `github.session.refresh`; and
- session lifecycle classification and quarantine.

The Go controller remains responsible for immutable profile selection, durable
identity reservation, resource leases, OTP-provider composition, worker mode
negotiation, SQLite state, schedules, and sinks. The Node worker receives one
attempt's minimum inputs, owns only its browser handles and files beneath the
assigned run directory, and returns resource updates rather than modifying
global state.

`site.oauth.consume` remains fixture-only in this milestone. Its production
implementation is a separate HTTP/OAuth milestone because it has an independent
redirect, group-discovery, key-creation, and secret-output surface. It may not
claim `live` mode while still consuming fixture key values.

The complete project goal still requires the follow-on OAuth adapter and Python
API/IMAP/POP/site transport composition. This document fixes the boundary and
order; it does not remove those requirements.

## 2. Authoritative Evidence

The following current behavior constrains this design:

- `workers/github-node/src/worker.js` dispatches all task handlers with only an
  abort signal and reports fixture health unconditionally.
- `workers/github-node/src/manifest.js` advertises only `modes: ["fixture"]`.
- `workers/github-node/src/github/register.js` currently resolves OTP before it
  invokes the browser adapter.
- The hash-pinned source flow in the read-only `github-register/index.js`
  submits the signup form, waits for `#launch-code-0`, and only then calls the
  OTP poller. Fetching the code before browser submission cannot reproduce the
  running system.
- The source keeps a live browser context throughout registration and OTP
  entry. There is no source evidence that closing at the OTP screen and
  reconstructing the state in a later process is reliable.
- `internal/pipeline/github_session.go` requires lifecycle and OAuth fixtures
  and never dispatches verify or refresh jobs.
- `internal/workers/supervisor.go` verifies only that a task schema exists; it
  does not verify that the requested mode is advertised.
- `internal/daemon/daemon.go` returns acquisition errors from the job loop
  without applying the existing typed error policy. Live worker failures would
  otherwise stop the daemon loop instead of retrying, pausing, or failing only
  the affected job.
- The existing Worker Protocol v1 has `initialize`, `health`, `capabilities`,
  `execute`, and `cancel` requests plus `event` and `result` notifications. It
  has no worker-to-controller request message during an active task.
- Default tests and CI must not perform live registration or any external
  mutation. `make test-live` already requires both
  `KEYPOOL_ENABLE_LIVE_TESTS=1` and an explicit
  `KEYPOOL_LIVE_TEST_RESOURCES` value.
- The read-only architecture reference
  `lxf746/any-auto-register@388204810e80553616fa7b7d6a7518dc0626b05f`
  confirms useful service boundaries for a supervised local solver, provider
  catalogs, proxy provider kinds, and 2API mappings. Its implementation also
  confirms why those concerns must stay outside this Node worker: the reference
  solver owns an unauthenticated HTTP listener and `proxies.txt`, its proxy pool
  silently falls back, and its Any2API upload is synchronous best effort without
  idempotent outbox recovery. The complete keep/adapt/reject record is
  `docs/audit/any-auto-register-reference.md`.

Source files remain read-only evidence. No source environment file, browser
profile, cookie file, session file, log, screenshot, proxy inventory, or other
runtime artifact enters the target repository.

The architecture reference is AGPL-3.0. This design uses independently
expressed boundaries and target-owned tests only; it does not authorize a
textual port into this currently unlicensed repository.

## 3. Alternatives Considered

### 3.1 Attempt-local controller broker (selected)

Keep Worker Protocol v1 unchanged. Before dispatching a browser task, the Go
controller creates an owner-only Unix socket beneath the attempt run directory.
The live browser adapter calls the socket only after it reaches a page state
that needs an OTP. The controller invokes the configured OTP provider and
returns the code over the authenticated, bounded socket response.

This preserves the proven single-browser flow, keeps mailbox configuration and
claims in the controller/compatibility boundary, works through the existing
run-directory bind mount, and does not add a public protocol method.

### 3.2 Interactive Worker Protocol revision (rejected for this milestone)

A protocol revision could add worker-originated input requests and controller
responses. That would be a useful general facility, but it would change all
three worker implementations, the shared contract suite, framing rules,
cancellation semantics, and version negotiation. The focused Node milestone
does not justify that cross-language protocol expansion.

### 3.3 Node-owned mail transports (rejected)

Node could directly implement mail API, IMAP, and POP polling. This is shorter
for one task but duplicates the Python compatibility contracts, splits message
claim and stale-code rules across languages, and makes the Node worker own
mailbox configuration. It conflicts with the approved architecture.

### 3.4 Close and resume the browser at the OTP boundary (rejected)

A two-dispatch flow could serialize browser state at the OTP screen, close the
browser, poll mail, and attempt to reconstruct the page. The source does not
prove that this state is reconstructible. Adopting it would replace observed
runtime behavior with an unverified assumption at the decisive registration
boundary.

### 3.5 Embed solver, proxy pool, or 2API clients in Node (rejected)

The architecture reference demonstrates all three capabilities, but also shows
the failure modes produced when their ownership is mixed into acquisition:
solver-selected proxy files, silent proxy fallback, and a best-effort upload
after account persistence. This milestone keeps the boundaries explicit:

- a known challenge returns a typed handoff; a later compatibility milestone
  may compose a live `challenge.solve` capability through the attempt boundary;
- the Go controller selects and leases a proxy resource, then gives Node only
  that lease and its request-scoped transient value; and
- normalized credentials reach Any2API/Sub2API/custom destinations only through
  controller-owned sink deliveries and the transactional outbox.

The local solver's create/poll API, browser prewarm, health probe, and startup
circuit breaker are useful follow-on patterns. Runtime browser downloads,
unauthenticated non-loopback listeners, arbitrary port cleanup, token-bearing
logs, and solver-owned proxy selection are not.

## 4. Mode Model and Gates

### 4.1 One explicit mode selection

The immutable profile field `githubSession.mode` is the sole per-run mode
selection and must be exactly `fixture` or `live`. The controller copies it to
`JobRequest.config.mode`. Every GitHub task rejects a missing or unknown mode.
There is no default and no fallback from live to fixture.

Fixture bootstrap profiles are migrated to include `mode: "fixture"` explicitly.
Fixture requests continue to carry sanitized fixture objects and never create a
browser or network client.

Live requests contain no lifecycle fixture object or fixture reference. A live
request that includes a fixture-only field is invalid configuration. Conversely,
a fixture request may not carry live broker or browser material.

### 4.2 Process-level enablement

Live worker capabilities are disabled by default. `poold` accepts an explicit
`--enable-live-workers` flag, and the container entrypoint maps
`KEYPOOL_ENABLE_LIVE_WORKERS=1` to that flag. When disabled, the controller
starts the worker with `KEYPOOL_ENABLE_LIVE_WORKERS=0` even if the parent
environment contains unrelated live-test variables.

The Node worker advertises `live` only when all of these checks pass without
launching a browser or making a network request:

1. `KEYPOOL_ENABLE_LIVE_WORKERS` is exactly `1`;
2. the installed Playwright package is the lockfile version; and
3. the configured Chromium executable exists as a regular executable file.

Failure leaves fixture mode healthy and omits `live` from the relevant
capabilities. Health details report enabled modes and a sanitized browser
readiness reason. Health checks never register, navigate, poll mail, or mutate
remote state.

### 4.3 Capability-mode negotiation

`workers.DispatchInput` gains an explicit `Mode` field. The supervisor finds
the named capability, verifies the task schema, and verifies that the exact mode
is advertised before sending `execute`. A missing capability or mode fails
before task acceptance and before any mutation.

For the Node manifest:

- `github.session.produce`, `github.session.verify`, and
  `github.session.refresh` advertise fixture mode always and live mode only when
  process readiness passes;
- `site.oauth.consume` advertises fixture mode only;
- `hello.echo` remains fixture-only.

### 4.4 Live-resource gate

Live production additionally requires controller-owned resource evidence:

- a durable reservation for `sourceIdentityRef`;
- a matching `github-identity` lease;
- a matching mailbox lease used by the OTP provider; and
- when proxy policy is `required`, a matching proxy lease and resolved
  request-scoped proxy secret.

Verify and refresh require a matching `github-session` lease. Refresh also
requires the identity secret references needed for login and an OTP provider
when device verification is encountered.

The worker validates the lease identities it receives. It never obtains a
resource from a global pool or silently switches to direct access when a
required proxy is unavailable.

Proxy provider resolution, extraction-batch caching, rotating-gateway capacity,
health/cooldown, success/failure attribution, and site affinity belong to a
separate Go control-plane milestone. A worker reports only a sanitized outcome
against the lease it used. `optional` can choose direct execution only during
preflight; it never changes network identity after browser mutation begins.

## 5. Profile Configuration

The `githubSession` profile subtree uses this closed shape for production:

```json
{
  "mode": "live",
  "sourceIdentityRef": "identity-example-001",
  "username": "example-user",
  "emailSecretRef": "file:///run/secrets/github-email",
  "passwordSecretRef": "file:///run/secrets/github-password",
  "mailboxResourceId": "mailbox-example-001",
  "otp": {
    "providerTask": "mail.otp.poll"
  },
  "browser": {
    "headless": true,
    "locale": "en-US",
    "timezoneId": "UTC",
    "proxyPolicy": "direct"
  }
}
```

`proxyPolicy` is one of `direct`, `optional`, or `required`. `direct` rejects a
proxy secret. `required` requires both `proxyResourceId` and `proxySecretRef`.
`optional` uses the configured proxy when its lease can be acquired but does not
turn a proxy failure into an implicit direct retry after browser mutation.

Browser settings are a closed allowlist. Profiles cannot supply arbitrary
Chromium arguments, executable commands, environment variables, profile paths,
URLs, init scripts, or JavaScript.

The controller derives a live session resource ID from the immutable profile
revision and identity reference. A scheduled profile therefore does not reuse a
fixed `sessionId` field. Fixture mode retains the existing explicit `sessionId`
for deterministic fixture assertions.

The guided profile planner exposes the GitHub production fields only when the
selected protocol is `gh-session`. It continues to select mail address/message
connectors because a GitHub-allowed address must have a retrieval provider.
Mail connector configuration remains under the existing `mail` subtree; it is
not duplicated under `githubSession`.

## 6. Durable Identity Reservation

Add a generic `identity_reservations` table rather than restoring the source's
append-only reservation file. It contains only:

- `identity_ref`;
- protocol;
- owner job ID;
- immutable profile revision ID;
- `reserved`, `consumed`, or `rejected` state;
- a sanitized reason code; and
- creation/update timestamps.

It never contains an email address, username, password, OTP, cookie, proxy URL,
or resolved secret.

Reservation is transactional and idempotent for the same job. A different job
cannot reserve an existing identity reference, including one previously
rejected as a duplicate email. On successful session creation the state becomes
`consumed`. A GitHub duplicate-email response changes it to `rejected`. A
transient browser or network failure leaves it `reserved` so the same job can
retry without another job taking the identity.

The short-lived `github-identity` lease prevents concurrent attempts of the
same job from operating on the reservation. The durable reservation prevents
historical reuse after the lease is released.

## 7. Attempt-Local Capability Broker

### 7.1 Ownership and transport

The broker is created by the Go pipeline before Node dispatch and removed in a
deferred cleanup. It listens at a fixed relative name beneath the stage run
directory. The directory is `0700`; the socket is restricted to the controller
runtime user. A random per-attempt capability token is passed to Node through
`transientSecrets`, registered with both redactors, and forgotten after the
attempt.

Each message is one UTF-8 JSON object followed by LF and is limited to 16 KiB.
Only one request is processed at a time. The initial supported operation is:

```json
{
  "schemaVersion": "v1",
  "operation": "mail.otp.poll",
  "capabilityToken": "<transient>",
  "identityRef": "identity-example-001",
  "purpose": "github-signup"
}
```

The successful response is:

```json
{
  "schemaVersion": "v1",
  "ok": true,
  "code": "<transient>"
}
```

Failure responses contain only a stable typed category and sanitized reason.
The broker never sends provider configuration, raw messages, mailbox
credentials, or message bodies to Node. Neither request nor response is logged
or persisted.

### 7.2 Provider boundary

The Go broker depends on an `OTPProvider` interface with two operations:

1. prepare a message snapshot before browser submission; and
2. poll and atomically claim a post-snapshot code when Node requests it.

The prepared snapshot is attempt-local. Provider resource updates, including a
claimed mail-message resource, are applied through the normal resource store.
The controller resolves the resulting secret reference, writes the code to the
socket, then wipes its buffer.

The Node milestone supplies a fake provider for offline integration tests and a
fail-closed readiness boundary for production. The immediately following Python
transport milestone supplies the real Worker Protocol-backed provider for API,
IMAP, and POP. Until that provider advertises the requested live mode, the Go
pipeline rejects live production during preflight and does not start a browser.

### 7.3 Cancellation and deadlines

The broker, provider poll, Node dispatch, and browser use the same attempt
context and absolute deadline. Closing or cancelling the attempt closes the
listener and any active connection. Node treats broker EOF, timeout, invalid
framing, or typed provider failure as a task failure and never reuses an old
code from another attempt.

## 8. Node Composition

### 8.1 Dependency selection

`worker.js` constructs dependencies per accepted request. The mode selector is
closed:

- fixture mode injects the existing fixture registration, verification,
  refresh, and OAuth functions;
- live mode injects Playwright registration/verification/refresh plus the
  attempt broker client; and
- any task/mode pair not advertised returns `unsupported_capability` before
  adapter invocation.

Handler functions no longer choose fixture behavior merely because a live
dependency is absent. This removes the current silent fallback.

### 8.2 File boundaries

The implementation is split by responsibility:

- mode/readiness and manifest projection;
- browser launch, timeout, cancellation, proxy, and cleanup;
- GitHub page selectors and state classification;
- registration state machine;
- storage-state verification and refresh;
- broker client; and
- typed adapter errors.

No module reads a source-tree `.env`, global session file, reservation file,
profile directory, proxy inventory, screenshot path, or sink configuration.

### 8.3 Browser lifecycle

Live Playwright is loaded lazily only after all controller and worker gates have
passed. The browser profile is a unique directory beneath `runDirectory` and is
removed after context close. Sensitive browser state is returned only through
the existing owner-only storage-state artifact.

An abort listener closes the context and proxy bridge. Every navigation,
selector wait, and broker request is bounded by the smaller of its stage limit
and the remaining job deadline. Cleanup is idempotent and occurs in `finally`
for success, typed failure, cancellation, and unexpected exceptions.

The adapter may use only `https://github.com` and fixed GitHub paths. Redirects
to a non-GitHub origin during registration, verification, or refresh are an
unsupported page state. The profile cannot override these origins.

## 9. Registration State Machine

The live registration adapter performs these states in order:

1. validate identity, lease, browser, broker, and deadline inputs;
2. launch the attempt-local persistent Chromium context;
3. navigate to the fixed GitHub signup URL;
4. dismiss the known cookie banner when present;
5. fill email and wait for GitHub's inline validation result;
6. return `duplicate_email` without changing identity when GitHub reports the
   address is already associated;
7. advance to and exactly fill password and username;
8. submit only the email signup form's Create account button, with the source's
   bounded second-click behavior;
9. classify any challenge before continuing;
10. wait for the launch-code input;
11. invoke the delayed OTP callback only after the input is visible;
12. enter the code and wait for navigation;
13. complete a bounded login confirmation when GitHub requires sign-in;
14. classify device verification through the same delayed OTP boundary;
15. navigate to the fixed profile settings page and distinguish active,
    login-required, and suspended states; and
16. capture Playwright storage state and require a scoped GitHub session cookie.

The adapter receives one controller-reserved identity and never generates or
silently swaps to another email. A duplicate is a typed result that lets the
controller reject the reservation and select a different resource on a new job.

Known challenge detection produces a capability handoff containing only type
and stage. The worker does not copy source solver credentials, create a new
CAPTCHA algorithm, write a screenshot, or sleep for a fixed manual window. With
no verified solver capability, the result is `manual_required` with checkpoint
`github.challenge`.

This milestone does not start the reference local solver from Node. After the
compatibility worker has a live, fixture-verified `challenge.solve`
create/poll/cancel lifecycle, a follow-on design may add `challenge.solve` to the
attempt-local broker. That operation must share the job deadline and
cancellation, accept only the controller-leased proxy capability, and return a
transient solution without persisting or logging it.

Standard Playwright storage state is normalized through one adapter boundary so
the existing fixture shape remains compatible. The result and diagnostics
contain only the relative artifact reference, identity reference, lifecycle
state, timestamps, and optional proxy affinity resource ID.

## 10. Verification and Refresh

### 10.1 Verification

`github.session.verify` requires a matching session lease and a transient
storage-state input resolved from the resource material reference. The adapter
parses a bounded JSON document, creates an ephemeral context with that state,
navigates to the fixed profile settings page, and returns one of:

- `active` with reason `session_live`;
- `login_required` with reason `github_login_required`; or
- quarantine state `suspended` with reason `github_suspended`.

Verification never receives or uses the account password and never refreshes as
a side effect.

### 10.2 Refresh

`github.session.refresh` requires the session lease, storage-state input,
identity reference, email/password transient inputs, and broker readiness. It
first imports the existing state. If login is required, it performs the fixed
login flow and uses the delayed OTP broker only when device verification is
observed. It then applies the same profile-page and suspension checks as
verification.

An active refresh writes a new owner-only storage-state artifact and updates the
resource material reference. A login-required result updates the lifecycle
state without replacing valid material. A suspended result quarantines the
resource. The controller applies resource updates before interpreting a failed
terminal result so quarantine is not lost.

## 11. Error and Job-State Semantics

Node adapter errors carry a stable code and one Worker Protocol category:

| Condition | Category | Retry/checkpoint |
| --- | --- | --- |
| malformed mode/config/lease/material | `invalid_config` | no retry |
| duplicate email | `invalid_config` | reject identity reservation |
| network timeout or broker/provider transient failure | `transient_network` | bounded retry |
| unknown GitHub page or unverified flow | `unsupported_capability` | no guessing |
| verified challenge with no configured handler | `manual_required` | `github.challenge` |
| account suspended | `fatal` | quarantine session |
| abort or expired deadline | cancelled result | no new operations |

Messages contain no email, username, password, OTP, cookie, proxy URL,
authorization code, page HTML, or query string.

The Go pipeline converts a failed worker result to `workflow.TypedError` without
flattening its category. The daemon applies `workflow.ErrorPolicy` to acquisition
failures:

- transient failures finish the current attempt and leave the job eligible for
  a bounded later attempt;
- manual-required failures pause only that job and record the checkpoint;
- invalid, unsupported, and fatal failures finish the attempt and transition
  only that job to `failed`;
- cancellation transitions the job to `cancelled`; and
- no task failure terminates the daemon's scheduler/job loop.

Resource updates returned with a failure are validated and applied before the
job-state decision. This is required for suspension quarantine and
login-required classification.

## 12. Security and Data Handling

- Resolved secrets exist only in `JobRequest.transientSecrets`, the broker's
  in-memory response buffer, and the live browser process for one attempt.
- Worker and controller redactors register all non-empty secret values before
  browser, provider, or framing work begins.
- Browser profiles, broker sockets, temporary files, and proxy bridges remain
  inside the attempt boundary and are cleaned deterministically.
- Only the normalized storage-state artifact survives successful production or
  refresh. It is `0600`, contained beneath the run directory, and marked
  sensitive by its resource ownership rather than included in diagnostics.
- No screenshot, HTML dump, trace archive, video, HAR, console credential
  output, or arbitrary page text is produced.
- Proxy credentials are transient. Persisted resource data contains only a
  proxy affinity resource ID.
- Fixture mode performs no browser import, network call, socket creation, or
  live readiness mutation.
- Node never imports a proxy provider, starts a solver process, reads a proxy
  inventory, or constructs a 2API/Sub2API sink client.
- Live-test flags do not enable production workers, and production-worker flags
  do not bypass the two live-test resource checks.

## 13. Testing Strategy

All default tests remain offline. Fake Playwright objects model browser,
context, page, locator, and storage-state behavior. A local Unix socket and fake
OTP provider exercise the broker without network access.

### 13.1 Node tests

Tests prove:

- missing/unknown mode fails closed;
- live mode cannot run when process enablement or browser readiness is absent;
- fixture mode never constructs Playwright or a broker client;
- manifest modes and health details reflect actual readiness;
- the exact order is Create account submission, visible OTP input, then broker
  poll;
- duplicate email never calls OTP or writes a session artifact;
- challenge handoff never writes a screenshot or invokes an unverified solver;
- no Node task starts a local solver, selects a global proxy, or performs a sink
  delivery;
- cancellation and deadline close context and proxy bridge once;
- active registration produces a valid `0600` storage-state artifact;
- verify distinguishes active, login-required, and suspended;
- refresh imports material, handles device OTP, updates active material, and
  quarantines suspension; and
- result, event, stderr, and error projections contain none of the injected
  secret markers.

### 13.2 Go tests

Tests prove:

- capability-mode negotiation rejects before execute;
- live and fixture profile validation require disjoint fields;
- identity reservation is durable, idempotent for one job, exclusive across
  jobs, and contains no resolved identity value;
- live production acquires identity/mailbox/proxy leases before dispatch and
  releases short-lived leases afterward;
- broker preparation occurs before browser dispatch and provider polling occurs
  only after the Node request;
- provider unavailability prevents browser start;
- verify and refresh lease the exact session and resolve its material only for
  dispatch;
- resource updates survive typed worker failures;
- transient/manual/fatal worker outcomes affect only their job and do not stop
  the daemon loop; and
- default fixture end-to-end jobs remain byte-compatible apart from the new
  explicit mode field.

### 13.3 Characterization and gates

The existing hash-pinned source characterization remains read-only and must
pass before and after extraction. New characterization assertions cover only
exported, dependency-injected source behavior and never launch its browser or
read source runtime state.

Required fresh commands for the milestone are:

```bash
GITHUB_REGISTER_SOURCE=/Users/haven/Documents/code/github-register \
  npm --prefix migration/characterization/github-node test
npm --prefix workers/github-node test
go test ./internal/workers ./internal/pipeline ./internal/daemon -race -count=1
make test-contract
make clean verify
make test-race
PATH="$(go env GOPATH)/bin:$PATH" make dependency-audit
make release-scan
```

An optional external smoke may run only through `make test-live` with both
existing live-test gates and explicitly approved disposable identity, mailbox,
proxy, and GitHub resources. This milestone does not perform that smoke on an
unconfigured workstation.

## 14. Documentation and Progress Ledger

Update the worker protocol documentation to explain capability modes and the
attempt-local provider boundary without presenting the broker as a new public
Worker Protocol method. Update configuration, operations, security, container,
and connector documentation with:

- the explicit profile and process gates;
- live resource and proxy requirements;
- fixture/live field separation;
- delayed OTP ownership;
- lifecycle and quarantine behavior;
- default offline guarantees; and
- the remaining fixture-only OAuth and compatibility transport scope.

`docs/progress.md` marks this Node milestone complete only after all fresh
commands pass. Its exact next task then becomes the Python compatibility live
transport and controller-provider composition, followed by the independent
Node OAuth HTTP live adapter. Docker runtime smoke, license, and publication
decisions remain external gates.

## 15. Acceptance Criteria

The design is implemented when all of the following are proven from a clean
worktree:

1. Fixture behavior remains the default and performs no live operation.
2. Live GitHub lifecycle capabilities are advertised only when explicitly
   enabled and locally ready.
3. Supervisor mode negotiation rejects unsupported mode/task pairs before
   execute.
4. The Playwright registration adapter calls OTP only after the submitted page
   displays the OTP input.
5. Identity reservation and required resource leases are durable and exclusive.
6. Registration, verification, and refresh use only attempt-local browser state
   and return controller-owned resource updates.
7. Active, login-required, suspended, duplicate-email, challenge, cancellation,
   and transient-network outcomes are classified and redacted.
8. Session material artifacts remain contained, owner-only, and absent from
   diagnostic bundles and ordinary output.
9. Typed acquisition failures drive per-job retry, pause, fail, or cancellation
   without stopping the daemon loop.
10. `site.oauth.consume` remains honestly fixture-only until its separate live
    implementation returns real acquired key material.
11. Default Node, Go, shared protocol, characterization, dependency, race, and
    secret/history gates pass with no network mutation.
