# Operational Import and Diagnostics Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Expose confirmed legacy imports and database-backed diagnostic bundles through safe `poolctl` operations.

**Architecture:** Persist source fingerprints in a new migration and extend the transactional outbox with a validated batch/callback boundary so imported credentials, deliveries, and fingerprints commit together. Add database services that compose the existing importer and diagnostics builder; Cobra commands only decode bounded flags, enforce explicit confirmation, and project redacted results.

**Tech Stack:** Go 1.26, SQLite, Cobra, existing importer/credentials/sinks/workflow/diagnostics packages.

---

### Task 1: Persistent Source Ledger and Transactional Outbox Batch

**Files:**
- Create: `internal/database/migrations/0006_legacy_import_records.sql`
- Modify: `internal/sinks/outbox.go`
- Modify: `internal/sinks/outbox_test.go`

- [x] **Step 1: Write migration and batch rollback RED tests**

Add an outbox test with two credential/delivery items and a callback that
inserts source hashes. Assert one transaction commits all rows; a callback
error leaves credentials, deliveries, and source hashes at zero. Existing
`Enqueue` idempotency behavior must remain unchanged.

- [x] **Step 2: Verify RED**

Run: `go test ./internal/sinks -run 'TestOutboxEnqueueBatch' -count=1`

Expected: build failure because `EnqueueBatchWith` and its input type do not
exist.

- [x] **Step 3: Implement migration and one shared enqueue transaction**

Create a strict table containing only `source_sha256`,
`profile_revision_id`, and `processed_at`. Refactor `Enqueue` to delegate to:

```go
type EnqueueBatchInput struct {
    Credential CredentialRecord
    Deliveries []DeliveryInput
}

func (outbox *Outbox) EnqueueBatchWith(
    context.Context,
    []EnqueueBatchInput,
    func(database.Tx) error,
) ([]CredentialRecord, [][]Delivery, error)
```

Prevalidate every item before opening the transaction. Reuse the exact
credential/delivery idempotency comparisons already used by `Enqueue`.

- [x] **Step 4: Verify GREEN**

Run: `go test ./internal/database ./internal/sinks -race -count=1`

Expected: PASS.

### Task 2: Database-Backed Legacy Import Service

**Files:**
- Create: `internal/importer/database.go`
- Create: `internal/importer/database_test.go`

- [x] **Step 1: Write service RED tests**

Create installed profile/site/sink fixtures and JSONL/JSON/CSV sources. Prove
one call queues credentials and deliveries plus source hashes, replay reports
persisted duplicates, source bytes remain identical, imported secret files are
`0600`, and report/database projections contain no source key or identity.
Test profile protocol/site/version/sink mismatches and transactional callback
failure with zero database rows.

- [x] **Step 2: Verify RED**

Run: `go test ./internal/importer -run 'TestDatabaseService' -count=1`

Expected: build failure because the service API does not exist.

- [x] **Step 3: Implement exact-profile validation and atomic enqueue**

Implement `DatabaseService.Execute` with bounded inputs. Load known source
hashes and credential dedupe keys, call the existing `Importer`, validate each
normalized credential against profile protocol/selected site/installed
version and selected sink, clear synthetic source-job foreign keys, derive
delivery keys with `workflow.DeliveryIdempotencyKey`, then use
`EnqueueBatchWith` to commit rows and fingerprints.

- [x] **Step 4: Verify GREEN**

Run: `go test ./internal/importer ./internal/sinks -race -count=1`

Expected: PASS.

### Task 3: Confirmed `poolctl legacy import`

**Files:**
- Create: `internal/cli/legacy.go`
- Create: `internal/cli/legacy_test.go`
- Modify: `internal/cli/root.go`
- Modify: `cmd/poolctl/main_test.go`

- [x] **Step 1: Write command RED tests**

Use an initialized fixture database. Without `--confirm-import`, assert zero
source reads, secret-directory creation, credentials, deliveries, or ledger
rows. With confirmation, assert safe JSON report/counts, unchanged sources,
queued outbox rows, replay dedupe, and no key, private identity, secret
reference, or source path in stdout/stderr/SQLite report fields.

- [x] **Step 2: Verify RED**

Run: `go test ./internal/cli ./cmd/poolctl -run 'LegacyImport|Legacy' -count=1`

Expected: missing command/API failure.

- [x] **Step 3: Implement strict flags and safe result projection**

Add repeatable `--source`, required revision/site-version/secret-directory/
sink flags, strict one-object `--mapping-json`, and required
`--confirm-import`. Emit only schema version, redacted report, and queued
counts.

- [x] **Step 4: Verify GREEN**

Run: `go test ./internal/cli ./cmd/poolctl ./internal/importer -race -count=1`

Expected: PASS.

### Task 4: Database-Backed Diagnostic Bundle Service

**Files:**
- Create: `internal/diagnostics/database.go`
- Create: `internal/diagnostics/database_test.go`

- [x] **Step 1: Write loader RED tests**

Persist one job/attempt with sensitive config values, event messages/payloads,
and safe/sensitive artifacts. Assert the bundle includes only config paths,
controlled event metadata, and hashed non-sensitive artifact paths. Test
run/attempt mismatch, more than configured event/artifact limits, oversized
config, and no output file on failure.

- [x] **Step 2: Verify RED**

Run: `go test ./internal/diagnostics -run 'TestDatabaseService' -count=1`

Expected: build failure because `DatabaseService` does not exist.

- [x] **Step 3: Implement bounded SQLite projection**

Join the exact job/attempt, parse at most 4 MiB of resolved config, query only
event sequence/stage/time/severity/category, and query artifact
kind/hash/path/size/sensitive with 10,000-row defaults plus one overflow row.
Never select event message/payload, error JSON, artifact metadata, credentials,
or secret values. Pass the projection to the existing `Builder`.

- [x] **Step 4: Verify GREEN**

Run: `go test ./internal/diagnostics -race -count=1`

Expected: PASS.

### Task 5: `poolctl diagnostics build`

**Files:**
- Create: `internal/cli/diagnostics.go`
- Create: `internal/cli/diagnostics_test.go`
- Modify: `internal/cli/root.go`
- Modify: `cmd/poolctl/main_test.go`

- [x] **Step 1: Write command RED tests**

Build a bundle from a fixture run/attempt and assert `0600` output, safe
stdout summary, stable content hash, omitted message/config values/artifact
paths, and no file for a mismatched attempt. Verify binary help exposes all
required flags.

- [x] **Step 2: Verify RED**

Run: `go test ./internal/cli ./cmd/poolctl -run 'Diagnostic' -count=1`

Expected: missing command/API failure.

- [x] **Step 3: Implement command composition**

Require `--run-id`, `--attempt-id`, and `--output`; open SQLite, call the
database service, and emit only schema version, generated time, content hash,
event count, and artifact count.

- [x] **Step 4: Verify GREEN**

Run: `go test ./internal/cli ./cmd/poolctl ./internal/diagnostics -race -count=1`

Expected: PASS.

### Task 6: Documentation, Ledger, Gates, and Commit

**Files:**
- Modify: `README.md`
- Modify: `docs/migration/legacy-import.md`
- Modify: `docs/operations/runbook.md`
- Modify: `docs/audit/completion-audit.md`
- Modify: `docs/progress.md`

- [x] **Step 1: Document operations and remaining gates**

Document explicit confirmation, exact profile/sink checks, source immutability,
queued delivery semantics, safe report fields, diagnostic run/attempt bounds,
file permissions, and output omissions. Close only the legacy/diagnostic
user-entrypoint gap and advance the exact next task to non-fixture workers.

- [x] **Step 2: Run fresh full verification**

```bash
gofmt -w internal/sinks/outbox.go internal/sinks/outbox_test.go internal/importer/database.go internal/importer/database_test.go internal/diagnostics/database.go internal/diagnostics/database_test.go internal/cli/legacy.go internal/cli/legacy_test.go internal/cli/diagnostics.go internal/cli/diagnostics_test.go internal/cli/root.go cmd/poolctl/main_test.go
go test ./internal/sinks ./internal/importer ./internal/diagnostics ./internal/cli ./cmd/poolctl -race -count=1
make clean verify
make test-race
PATH="$(go env GOPATH)/bin:$PATH" make dependency-audit
make release-scan
git diff --check
```

Expected: all commands exit 0; Node 13/13, Python 46/46, all Worker Protocol
contracts pass, audits report no known vulnerabilities, and both scans report
zero findings.

- [x] **Step 3: Commit the implementation milestone**

```bash
git add README.md cmd/poolctl docs internal/cli internal/database/migrations/0006_legacy_import_records.sql internal/diagnostics internal/importer internal/sinks
git commit -m "feat: expose import and diagnostic operations"
```
