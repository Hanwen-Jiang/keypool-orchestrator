# Legacy Import

The legacy importer reads JSONL/NDJSON, JSON arrays or objects, and CSV without
modifying the source. It limits each source file to 16 MiB and each record to 1
MiB, rejects symlinks, and processes all input before committing in-memory
dedupe state.

## Accepted fields

A usable record needs a key value, site ID, and API base URL. Recognized aliases
include:

- key: `key`, `api_key`, `apiKey`, or `token`;
- site: `site_id`, `siteId`, or `site`;
- API origin: `api_base_url`, `apiBaseUrl`, `api_base`, or `base_url`;
- group ID/name, platform, protocol, models, balance, and currency.

The default protocol is `mail-register`, the default platform is `openai`, and
the default group is `default`.

Fields such as email, mailbox, password, cookie, session, and proxy are listed
as rejected in the report and are not copied into normalized credential
metadata.

## Output and secrets

Imported key material is written to deterministic owner-only files under the
configured secret directory. Results contain only `file://` references.
Reports include counts, sorted source-record hashes, duplicate counts, and
rejected field names, never source values.

The production entrypoint is explicit and mutating:

```bash
poolctl legacy import \
  --source ./legacy-a.jsonl \
  --source ./legacy-b.csv \
  --profile-revision PROFILE_REVISION_ID \
  --site-version SITE_VERSION \
  --secret-directory ./data/imported-secrets \
  --sink-id SINK_ID \
  --mapping-json '{"mode":"local"}' \
  --confirm-import
```

`--confirm-import` is checked before source reads, secret-directory creation,
or opening SQLite. All other flags are required; `--source` may be repeated up
to 256 times and `--mapping-json` must contain exactly one JSON object.

The command loads only `--profile-revision`; it does not consult the default
profile pointer. The profile protocol must match every imported credential,
each site must appear in `sites.selected`, the installed site version must
equal `--site-version`, and `--sink-id` must be an installed sink selected in
`sinks.selected`.

After normalization, the controller atomically writes:

- normalized credential rows with the exact profile revision;
- one pending sink delivery per accepted credential;
- `legacy_import_records` rows containing only source SHA-256, profile revision
  ID, and processing time.

No sink request occurs during import. `poold` delivers pending outbox rows
later through its normal independent retry path. A database or ledger failure
rolls back credentials, deliveries, and source fingerprints together.

The required constructor inputs are a secret directory, target immutable
profile revision ID, and site version. Existing source fingerprints and
credential dedupe keys make repeated imports deterministic.

If secret materialization succeeds but the SQLite transaction fails, a
content-addressed `0600` file may remain without a credential row. Retrying is
safe: the importer requires its existing bytes to match the content hash before
reuse. Back up SQLite and the secret directory as one consistency unit.

## Safe migration procedure

1. Stop automated acquisition and make a read-only copy of the legacy source.
2. Create or select the immutable target profile revision.
3. Confirm the requested site version and sink both belong to that revision.
4. Run `poolctl legacy import` with `--confirm-import` and an owner-only secret
   directory.
5. Review only stdout report counts, hashes, rejected fields, and queued counts.
6. Verify credentials and pending deliveries committed without a sink request.
7. Repeat the same command and verify every source deduplicates with zero new
   credentials or deliveries.
8. Compare source bytes with the read-only copy and back up the database and
   secret directory together.

The service and CLI contracts are covered by
`go test ./internal/importer ./internal/cli ./cmd/poolctl -race -count=1`.
