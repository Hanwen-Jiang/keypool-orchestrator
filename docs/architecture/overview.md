# Architecture Overview

## Runtime components

```mermaid
flowchart LR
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
  O --> C["Custom sinks"]
  MCP["poolmcp"] --> DB
  MCP --> R["Proposal registry"]
```

`poold` is the sole owner of persistent orchestration state. Workers are
short-lived capability processes and never own SQLite, schedules, global
configuration, or final uploads.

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

## AI and extension boundary

Managed AI and Prompt Packs produce the same proposal model. Untrusted evidence
cannot select tools, commands, paths, acceptance checks, or installation state.
Only schema-valid, fixture-replayed, contract-tested, secret-scanned, explicitly
approved proposals can be installed. Registry changes are versioned and
rollbackable.
