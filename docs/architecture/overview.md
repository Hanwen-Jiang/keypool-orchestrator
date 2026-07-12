# Architecture Overview

## Runtime components

```mermaid
flowchart LR
  DS["Docker secret"] --> SI["Network-disabled secret init"]
  SI --> RV["Owner-only run volume"]
  RV --> D["poold"]
  CLI["poolctl"] --> DB[(SQLite)]
  API["Authenticated REST API"] --> D["poold"]
  D --> DB
  D --> S["Scheduler"]
  D --> P["Typed pipeline"]
  P --> N["Node GitHub worker"]
  P --> Y["Python compatibility worker"]
  P --> O["Transactional outbox"]
  O --> L["Local sink"]
  O --> U["Sub2API sinks"]
  O --> A["Any2API sinks"]
  O --> C["Custom sinks"]
  MCP["poolmcp"] --> DB
  MCP --> R["Proposal registry"]
```

`poold` is the sole owner of persistent orchestration state. Workers are
short-lived capability processes and never own SQLite, schedules, global
configuration, or final uploads.

Local Compose implementations do not reliably apply secret `uid`, `gid`, or
`mode` metadata. The one-shot initializer is therefore the only service that
mounts the raw API token. It has no network, a read-only root filesystem, and
only the capabilities required to atomically install a `1000:1000` mode-`0400`
copy into the run volume. `poold` remains non-root and sees only that staged
file.

## Worker process gate

Production worker capability has a separate process gate. `poold` always
overrides inherited child state with `KEYPOOL_ENABLE_LIVE_WORKERS=0`; only
`--enable-live-workers` changes the child value to `1`. The all-in-one
container entrypoint and both separate worker wrappers normalize the same
boundary and map only exact `1`. Live-test authorization uses different
variables and cannot change this process gate.

Each worker snapshots readiness before protocol negotiation. `poold` projects
only `status`, closed `enabledModes`, a fixed `readinessReason`, and for the
compatibility worker the ordered `enabledTransports` allowlist. Arbitrary
health details, executable paths, endpoints, and dependency errors do not cross
the controller status boundary. The default remains fixture-capable when live
dependencies are unavailable, but a live request is rejected before mutation
unless its mode and selected transport were advertised.

## Job flow

1. CLI, REST, or a schedule selects an immutable profile revision.
2. The trigger service computes a deterministic idempotency key and snapshots
   the resolved non-secret configuration.
3. The daemon recovers interrupted work and polls queued nonterminal jobs.
4. The pipeline acquires resource leases and resolves transient secret
   references only for the worker request.
5. A worker negotiates Worker Protocol v1, emits ordered events, and returns a
   terminal result or typed error.
6. The controller persists resource updates and normalizes key candidates into
   `UpstreamCredential`.
7. Credential commit and sink-delivery enqueue occur transactionally.
8. Delivery retries use the outbox and never rerun acquisition.

Sink reconciliation receives the complete claimed delivery, including its
committed credential and immutable mapping. Local, Sub2API, and custom drivers
continue to reconcile by their delivery marker or remote idempotency metadata.
The Any2API driver uses that additional context to compare a deterministic
collection target or the credential-owned singleton field before writing.

Any2API is not part of either acquisition worker. Kiro and Grok are collection
contracts with deterministic target IDs and explicit activation consent.
Cursor, ChatGPT, and Blink are singleton contracts and require `merge` or
`replace`; they do not claim multi-account behavior. One resolved sink instance
holds only an attempt-local admin session, may reauthenticate once after a 401,
and is discarded after the delivery attempt. Outbox state owns all later retry
and backoff.

The stable job states are `queued`, `preflight`, `waiting_resource`, `running`,
`paused`, `normalizing`, `delivery_pending`, `succeeded`, `failed`, and
`cancelled`.

## Protocol separation

`mail-register` leases a mailbox, correlates one fresh OTP, registers at a site,
creates a key, and emits a credential.

`gh-session` has two independent job types. `github.session.produce` creates a
reusable session resource. `site.oauth.consume` leases an existing active
session and emits a site credential. Consumption does not silently create
unbounded GitHub accounts.

## Live GitHub composition

Live production, verification, and refresh retain controller ownership of
identity reservations, mailbox/session/proxy leases, secret resolution, and
resource persistence. The worker receives exact leases and never selects from
a global pool. Registration and refresh request delayed OTP only after the
browser reaches the corresponding input; an attempt-local single-use broker
then invokes the controller-owned compatibility provider.

The provider strictly decodes `connectors.mail-message` plus
`mail.message` from the job's immutable resolved configuration. It dispatches
a snapshot phase to the compatibility worker and commits the resulting
`mail-snapshot` resource before browser dispatch. After the broker request, it
passes the snapshot and a bounded set of all durable prior message claims to a
poll phase. The returned owner-only OTP reference is accepted only with exact
job, attempt, profile, identity, mailbox, purpose, timestamp, resource ID, and
artifact provenance. API, IMAP, and POP3 are explicit transports; there is no
transport guessing or live-to-fixture fallback.

The Go controller is the sole proxy inventory owner. Static references,
bounded extraction-API batches, and rotating gateways normalize into logical
proxy resources with tags, site eligibility, expiry, capacity, Bayesian health,
and cooldown state. SQLite stores references and metadata only. A URL is
resolved once into one attempt binding and the same bytes are supplied to Node
and an eligible local solver.

Proxy policy is finalized before mutation. `direct` has no proxy fields;
production `optional` receives either one complete binding or a prior direct
decision; and `required` must receive the exact leased resource plus transient
URL. A successful production run persists the logical `proxyAffinityRef`.
Verification and refresh renew that exact resource, never reselect, and never
fall back after a proxy or unrelated task failure. Only an explicit
proxy-attributable outcome changes failure health.

Validated create/update/quarantine resource updates are committed before the
terminal worker result is classified. Verification can retain an active
session, mark login required, or quarantine suspension. Production/refresh
retain strict proxy affinity and replace owner-only material only on a valid
active result.

Live `site.oauth.consume` is a separate job and never invokes session
production. Go validates the installed `new-api-github-v1` SiteManifest,
leases the exact active session, and renews its exact proxy affinity. Node owns
one attempt-local Playwright context and uses its cookie-aware request client
for the fixed GitHub authorize flow plus the declared target callback. Go owns
the callback declaration, resource update validation, normalization, and an
atomic multi-credential outbox commit. Login-required updates the session;
only explicit suspension quarantines it. Target-site failures do not damage the
GitHub resource.

## Persistence boundaries

SQLite stores immutable profile revisions, defaults, jobs, attempts, ordered
events, artifacts, leases, resources, credentials, sink deliveries, schedules,
registry proposals, and migrations. Resolved secrets stay outside SQLite in
owner-only files, environment values, keyrings, or Docker secrets.

Artifacts are relative to an owner-only run directory. The controller rejects
absolute, traversal, symlink, and permission-unsafe artifact references before
persisting them.

## Failure model

Typed categories are `transient_network`, `stale_remote_config`,
`invalid_config`, `unsupported_capability`, `manual_required`, and `fatal`.
Network failures use bounded retries. Stale configuration pauses at the exact
wizard node before worker mutation; the checkpoint stores the validated live
snapshot and immutable/run identities needed for compare-and-swap repair.
Manual work is resumable. Terminal attempts are immutable.

Persisted checkpoints use a versioned envelope. `wizard.stale-option` is the
only kind routed into one-node configuration repair;
`worker.manual-required` remains an operator checkpoint and is never decoded
as wizard data. Transient task failures use bounded new attempts, while worker
process/transport interruption remains nonterminal for restart recovery.

## AI and extension boundary

Managed AI and Prompt Packs produce the same proposal model. Untrusted evidence
cannot select tools, commands, paths, acceptance checks, or installation state.
Only schema-valid, fixture-replayed, contract-tested, secret-scanned, explicitly
approved proposals can be installed. Registry changes are versioned and
rollbackable.
