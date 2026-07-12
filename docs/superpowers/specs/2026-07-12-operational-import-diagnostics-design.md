# Operational Import and Diagnostics Design

**Date:** 2026-07-12
**Status:** approved as the focused production composition of the existing
legacy-import and diagnostic-bundle requirements in the project design.

## Objective

Expose two existing internal capabilities through narrow `poolctl` operations:

1. import sanitized legacy JSONL/NDJSON, JSON, or CSV records into the normal
   credential and sink-outbox persistence boundary;
2. build an owner-only diagnostic bundle for one persisted run attempt from a
   database-backed safe projection.

These operations must not modify source artifacts, expose credential values,
or accept caller-authored diagnostic payloads.

## CLI Contracts

Legacy import is explicit and mutating:

```text
poolctl legacy import \
  --source PATH [--source PATH ...] \
  --profile-revision ID \
  --site-version VERSION \
  --secret-directory PATH \
  --sink-id ID \
  --mapping-json OBJECT \
  --confirm-import
```

`--confirm-import` is required before creating the secret directory, reading
source records, or mutating SQLite. The command emits a v1 JSON result with the
existing redacted `importer.Report` plus queued credential/delivery counts. It
does not emit source paths, normalized credentials, secret references, or sink
payloads.

Diagnostic export is explicit and read-only except for its destination file:

```text
poolctl diagnostics build \
  --run-id ID \
  --attempt-id ID \
  --output PATH
```

The command emits only bundle hash/time and event/artifact counts. It does not
emit the destination, resolved config, event messages, payloads, or artifact
paths.

## Legacy Import Data Flow

1. Load the exact immutable profile revision and validate persistent config.
2. Require the requested sink to be installed and listed by that revision in
   `sinks.selected`.
3. Load persisted source fingerprints and credential dedupe keys.
4. Run the existing bounded importer against non-symlink regular files. It
   materializes only key values as deterministic `0600` files below a `0700`
   secret directory and leaves every source byte unchanged.
5. Require each normalized credential protocol/site to agree with the profile,
   and require the installed site version to equal `--site-version`.
6. Convert normalized credentials through
   `sinks.CredentialRecordFromNormalized`, clear synthetic import job/attempt
   foreign-key columns, and derive one delivery key from credential, sink, and
   canonical mapping.
7. Commit all credential rows, delivery rows, and processed source hashes in
   one SQLite transaction. A callback failure rolls back the entire batch.

A new `legacy_import_records` table stores only lowercase source SHA-256,
profile revision ID, and processing time. It contains no source path or value.
Repeated runs seed the importer from this table and the existing credential
dedupe index, so they produce no duplicate output or delivery.

If filesystem materialization succeeds but the SQLite transaction fails, a
content-addressed owner-only secret file may remain. Retrying is safe: its hash
and contents must match before reuse, and no controller credential references
it until the transaction commits.

## Transaction Boundary

Extend the existing outbox with a batch enqueue method that prevalidates every
credential/delivery, inserts all rows through the same idempotency checks used
by `Enqueue`, and accepts one transaction callback. Existing single-credential
callers continue through `Enqueue`, which delegates to the batch path.

The importer uses the callback only to insert `legacy_import_records`. No sink
network request occurs during import; normal daemon delivery remains an
independent retryable stage.

## Diagnostic Data Flow

A database-backed diagnostics service loads exactly one `(run_id, attempt_id)`
pair and rejects mismatches. It reads:

- job state, profile revision, effective/stored schema version, and resolved
  config;
- attempt worker ID/version;
- ordered event sequence, stage, timestamp, severity, and category;
- artifact kind, content hash, relative path, size, and sensitivity flag.

The loader caps resolved config at 4 MiB and events/artifacts at 10,000 each.
It never selects event message/payload, attempt error JSON, artifact metadata,
credential rows, or secret values. The existing builder then:

- emits only config field paths and never values;
- omits sensitive artifacts and hashes every remaining artifact path;
- emits controlled worker/event metadata;
- writes one atomic `0600` JSON file and rejects a symlink destination.

Worker Protocol v1 is reported only when the attempt has a worker identity.
Capabilities remain empty because attempts persist no verified manifest
snapshot; the service does not guess them.

## Error and Security Boundaries

- Unknown fields or trailing JSON in `--mapping-json` are rejected.
- Source paths are bounded regular files and are never written or renamed.
- Profile, site, sink, protocol, manifest version, and foreign-key mismatches
  fail before database mutation.
- Import reports contain counts, hashes, and rejected field names only.
- Diagnostic output excludes messages, payloads, raw config, sensitive
  artifact metadata, and all resolved secrets.
- Cancellation before commit returns without database state. SQLite failures
  roll back the batch.
- Neither operation performs a live registration, live probe, or sink upload.

## Verification

Focused tests must prove:

- missing import confirmation performs zero filesystem/database mutation;
- JSONL/JSON/CSV inputs are unchanged, one confirmed batch queues normalized
  credentials/deliveries, and replay deduplicates from persisted hashes;
- a callback or malformed later source leaves credentials, deliveries, and
  source fingerprints at zero;
- stdout/stderr/report/SQLite contain no source credential value or private
  identity;
- diagnostic run/attempt mismatch and count overflow fail without output;
- diagnostic bundles are `0600`, omit sensitive values/messages/paths, and
  include stable content/path hashes;
- default verification, race, dependency audit, and release scans remain
  clean.

## Out of Scope

- Importing mailbox accounts, browser sessions, cookies, proxies, or source
  deployment configuration.
- Delivering synchronously from `poolctl`; the daemon owns outbox delivery.
- Accepting arbitrary diagnostic JSON or reading artifact file contents.
- Adding retention, archive upload, notification, or telemetry backends.
