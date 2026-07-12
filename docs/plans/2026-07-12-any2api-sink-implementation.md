# Any2API Sink Implementation Plan

**Date:** 2026-07-12
**Status:** Completed
**Reference audit:** `docs/audit/any-auto-register-reference.md`

## Goal

Add a clean, target-native Any2API sink family behind the existing
transactional outbox. Keep acquisition workers unaware of delivery, preserve
request-scoped secret resolution, and make retries reconcile remote state
before any write.

The fixture-proven v1 surface supports Kiro and Grok collections plus Cursor,
ChatGPT, and Blink singleton configuration. Windsurf remains unsupported
because the pinned Any2API source has no matching admin contract.

## Invariants

- Default tests use local `httptest` servers only and perform no live upload.
- Any2API is a closed `implementation.driver`, not a custom mapping language.
- Every outbox attempt performs a delivery-aware lookup before upsert.
- Kiro/Grok target IDs are deterministic functions of the delivery
  idempotency key; retries never generate a fresh ID.
- Kiro/Grok creation requires explicit `activate: true` consent because the
  verified server always activates the newly created item.
- Collection lookup verifies both the target ID and credential value.
- Singleton lookup compares the credential-owned fields. A write requires an
  explicit `merge` or `replace` policy.
- Login password and upstream material are resolved per operation and wiped.
  A provider request may reauthenticate once after one 401; a second 401 is
  terminal for that outbox attempt.
- Redirects, oversized bodies, non-JSON, unknown response shapes, unsupported
  providers, and mismatched cardinality fail closed.
- HTTP transport failures, 408, 425, 429, and 5xx are transient. Wider retry and
  backoff remain owned by the outbox.
- Multiple connector IDs can point to independent panel instances and secret
  references without shared sessions.

## Task 1: Delivery-Aware Reconciliation Contract

**Files:**

- Modify: `internal/sinks/delivery.go`
- Modify: `internal/sinks/outbox.go`
- Modify: existing sink implementations and test fakes

Start with compile-time and outbox tests proving the complete claimed
`Delivery` reaches lookup before upsert. Adapt local, Sub2API, and custom HTTP
sinks without changing their wire behavior.

Verify:

```bash
go test ./internal/sinks ./internal/daemon -run 'Lookup|Outbox' -count=1
```

## Task 2: Closed Any2API Mapping and HTTP Adapter

**Files:**

- Create: `internal/sinks/any2api.go`
- Create: `internal/sinks/any2api_test.go`
- Modify: `internal/sinks/mapping.go`

Write RED fixtures for:

1. Kiro/Grok detail lookup before deterministic create;
2. ambiguous create response followed by a retry that finds the same target;
3. collision detection when the deterministic ID has different material;
4. explicit singleton merge and replace behavior;
5. first 401 re-login and second 401 failure;
6. redirects, response overflow, non-JSON, trailing JSON, unknown fields,
   business-shape failure, and typed status handling;
7. unsupported provider/cardinality combinations, including Windsurf;
8. request-scoped password/upstream resolution and wiping.

Verify:

```bash
go test ./internal/sinks -run 'Any2API' -race -count=10
```

## Task 3: Resolver, Manifest, and Schema Wiring

**Files:**

- Modify: `contracts/schemas/v1/connector-manifest.schema.json`
- Create: `catalog/connectors/sink-any2api.json`
- Modify: `internal/sinks/resolver.go`
- Modify: `internal/sinks/resolver_test.go`
- Modify: catalog/config tests

Add the closed `any2api` HTTP driver and a schema-valid catalog manifest. The
manifest advertises only the five verified providers and their collection or
singleton cardinality. Resolver tests must prove two instance URLs/password
references remain isolated and that malformed configuration is rejected before
network access.

Verify:

```bash
go test ./internal/sinks ./internal/config ./catalog -race -count=5
make schema
```

## Task 4: Production Documentation and Ledger

**Files:**

- Modify: `README.md`
- Modify: `docs/architecture/overview.md`
- Modify: `docs/config/reference.md`
- Modify: `docs/connectors/authoring.md`
- Modify: `docs/operations/runbook.md`
- Modify: `docs/operations/troubleshooting.md`
- Modify: `docs/audit/completion-audit.md`
- Modify: `docs/progress.md`

Document provider cardinality, merge/replace consequences, secret references,
multi-instance configuration, retry/reconciliation behavior, and the verified
support boundary.

## Final Gate

```bash
go test ./internal/sinks ./internal/daemon ./internal/config ./catalog -race -count=10
make fmt-check
make lint
make test
make test-contract
make build
go run ./cmd/secretscan --path .
git diff --check
```

Commit only after every offline gate passes with fresh output.

## Completion Evidence

Completed on 2026-07-12. The focused Any2API race suite passed ten repeated
runs; the complete Go race suite passed; Node reported 92/92 and Python
reported 120/120; all three Worker Protocol runners passed; format, lint,
schema, build, secret scan, and diff checks passed. All Any2API HTTP fixtures
used loopback `httptest` servers and performed no external mutation.
