# Go Proxy Runtime Implementation Plan

**Scope:** replace profile-pinned proxy URL ownership with a controller-owned,
reference-informed provider, inventory, lease, affinity, and feedback runtime.
Default tests remain offline and use only injected or loopback services.

## Decisions

- Reuse `resources` and `resource_leases`; do not create a worker-owned pool.
- Add a proxy-only lease slot. Mailbox, identity, and session callers retain
  their existing single-active-lease behavior.
- Persist only secret references plus sanitized provider/kind/tag/capacity and
  health state. Resolved proxy URLs exist only in one attempt `Binding` and are
  wiped after dispatch.
- Support three closed built-in provider kinds: static secret references,
  bounded extraction API batches, and rotating gateways.
- A request selects by provider, required tags, site eligibility, capacity,
  expiry, cooldown, and a documented Bayesian health score. Lifecycle work
  leases the exact persisted affinity resource.
- `optional` may become direct only before browser mutation and records that
  decision. `required` fails closed. Neither policy changes network identity
  after dispatch starts.
- Successful proxy use may reset the failure streak. Failure counters and
  cooldown change only for explicit proxy-attributable outcomes; unrelated
  registration or site failures are neutral.

## Task 1: Schema and Lease Core

Add migration `0008_proxy_runtime.sql` with proxy inventory/health state and a
bounded `lease_slot`. Replace the active-resource unique index with an exact
resource/slot index and add a proxy-owner uniqueness boundary. Write concurrent
tests proving declared capacity, one binding per attempt, expiry reclamation,
tag/site/cooldown eligibility, and unchanged generic single-lease behavior.

Gate:

```bash
go test ./internal/database ./internal/resources ./internal/proxy -race -count=10
```

## Task 2: Provider Materialization

Strictly decode the selected immutable proxy connector and its disjoint config.
Materialize static and gateway references without resolution. For extraction,
perform one bounded redirect-free GET, optional request-scoped bearer auth,
strict JSON decoding, deterministic resource identity, and owner-only secret
file staging. Reject duplicate/malformed entries, cross-field ambiguity,
oversized bodies, unsafe HTTP, and arbitrary provider text.

Prove cache TTL, refresh, no plaintext URL in SQLite, no secret reflection, and
no static/extraction/gateway fallback.

## Task 3: Pipeline Composition

Extend the closed GitHub browser profile with optional proxy tags and allow a
selected provider to satisfy `required`/`optional` when no legacy exact pair is
present. Preserve exact pair compatibility. Acquire and resolve once before
OTP/challenge/browser mutation, pass the same bytes to Node and local solver,
persist only the logical resource affinity, reuse it for verify/refresh, and
release through cancellation-independent cleanup.

RED tests cover required exhaustion, optional pre-mutation direct decision,
exact affinity, resolver called once, reference changes after binding, worker
cancellation, and neutral versus attributable feedback.

## Task 4: Catalog, Operations, and Full Gate

Replace the placeholder proxy catalog with three Go-backed manifests, update
guided-question coverage and operator/configuration documentation, and record
fresh evidence in `docs/progress.md`.

```bash
make fmt-check
make lint
go test ./internal/proxy ./internal/pipeline ./internal/resources ./internal/database -race -count=5
make test
make test-contract
make build
go run ./cmd/secretscan --path .
git diff --check
```
