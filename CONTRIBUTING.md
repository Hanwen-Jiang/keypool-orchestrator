# Contributing

## Development setup

Use Go 1.26.5 or later, Node 20 or later, and Python 3.12. Install locked Node packages
and an isolated Python environment:

```bash
npm --prefix workers/github-node ci
python3 -m venv .venv
.venv/bin/pip install --upgrade 'pip==26.1.2'
.venv/bin/pip install -e 'workers/compatibility-python[dev,compatibility]'
.venv/bin/pip install 'pip-audit==2.9.0'
go install golang.org/x/vuln/cmd/govulncheck@v1.1.4
```

## Change discipline

1. Add a focused failing test and verify the expected RED result.
2. Implement the smallest behavior that turns it GREEN.
3. Refactor only while the focused and related suites remain green.
4. Keep the Node and Python migration source trees read-only.
5. Use sanitized fixtures; never add runtime state or real identities.
6. Update `docs/progress.md` with fresh verification evidence for phase work.

Run before submitting a change:

```bash
make verify
make test-race
make dependency-audit
git diff --check
```

Run `make container-build` when Dockerfiles, dependencies, entrypoints, or
Compose configuration change. Live tests require the protected environment and
the explicit flags documented in the README.

## Contracts and compatibility

Worker and connector changes must preserve the v1 JSON Schemas and shared
contract suite. Add schema-compatible examples and rejected fixtures when a
contract changes. Prefer declarative manifests over site-specific code.

## Commits and review

Keep commits scoped to one component or phase. Reviewers should prioritize
state-machine correctness, idempotency, secret handling, cancellation, process
cleanup, and tests that reproduce the claimed behavior.

Do not add a license or code-of-conduct policy without an explicit project
owner decision.
