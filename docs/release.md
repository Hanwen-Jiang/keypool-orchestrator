# Release Procedure

## Publication decisions

Before the first public release, the owner must select:

- the final GitHub organization and Go module path;
- a software license and reviewed `LICENSE` file;
- supported-version and governance policy;
- release signing and provenance mechanism.

The repository intentionally has no license today and still uses a placeholder
Go module. `scripts/publication-gate.sh` makes the release workflow fail closed
until `LICENSE` is non-empty and the module is exactly
`github.com/<organization>/keypool-orchestrator` with an owner-selected
organization. The workflow only builds a candidate artifact; it does not
publish a GitHub release automatically.

## Candidate checklist

1. Start from a clean branch and review every staged path.
2. Confirm source migration trees were not copied or modified.
3. Run `make clean verify`.
4. Run `make test-race` and `make dependency-audit`.
5. Run `make container-config` and `make container-build` on a Docker host.
6. Start Compose, wait for health, initialize fixtures, and run both normalized
   fixture profiles plus independent GitHub production.
7. Run `make release-scan` with complete Git history and untracked files.
8. Inspect `git ls-files` and `git log --stat --oneline --all`.
9. Verify there are no real secrets, identities, sessions, logs, caches,
   databases, reports, or runtime artifacts.
10. Review changelog, compatibility window, migration notes, image base digests,
    and dependency audit results.

## Versioning and artifacts

Use semantic versions for controller releases and independently record worker
and protocol versions. Worker Protocol v1 changes must remain backward
compatible or introduce a negotiated version.

Candidate artifacts contain `poolctl`, `poold`, and `poolmcp` for supported
platforms plus SHA-256 checksums. Container tags must pin the controller commit,
worker versions, and Playwright runtime version.

## Rollback

Application rollback requires a database backup compatible with the prior
binary. Registry proposals use their own atomic version pointer and can roll
back without deleting proposal history. Never reverse or edit an applied SQLite
migration in place.
