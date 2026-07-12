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

The current v1 importer is a Go integration API in `internal/importer`; it does
not mutate the controller database or source files on its own. A migration
integration must review the returned normalized credentials and route accepted
records through the normal credential/outbox transaction.

The required constructor inputs are a secret directory, target immutable
profile revision ID, and site version. Existing source fingerprints and
credential dedupe keys make repeated imports deterministic.

## Safe migration procedure

1. Stop automated acquisition and make a read-only copy of the legacy source.
2. Create or select the immutable target profile revision.
3. Run the importer against the copy with a new owner-only secret directory.
4. Review only the sanitized report counts and hashes.
5. Reject malformed or unexpected records; do not edit the originals.
6. Commit accepted credentials through the normal store and outbox.
7. Repeat the same input and verify all records deduplicate.
8. Back up the new database and secret directory together.

The contract is covered by `go test ./internal/importer -race -count=1`.
