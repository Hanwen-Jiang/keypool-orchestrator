# Completion Audit

**Audit date:** 2026-07-12
**Audited commit:** `b190fe7`
**Authority:** `docs/goal-prompts/2026-07-11-build-go-keypool-orchestrator.md`

This file is the immutable point-in-time audit for `b190fe7`, not the live
completion ledger. Later closures and fresh verification evidence are tracked
in `docs/progress.md`.

This audit distinguishes implemented packages from user-reachable production
flows. A unit test proves the package behavior it executes; it does not prove
that `poolctl`, `poold`, or `poolmcp` composes that package for a new user.

## Proven Gates

| Requirement | Direct evidence |
| --- | --- |
| Worker Protocol v1 and eight v1 schemas | `make test-contract`, `make schema`, and the Go/Node/Python black-box runners |
| SQLite state, immutable profiles, leases, recovery, and transactional outbox | `internal/database`, `internal/profiles`, `internal/jobs`, `internal/daemon`, and `internal/sinks` race suites |
| Fixture-backed GitHub production/OAuth and mail-register pipelines | `test/e2e` plus `cmd/poold.TestRunProcessesFixtureBootstrapProfilesThroughOneOutbox`; final state is 2 credentials, 2 deliveries, and 2 local records |
| API/IMAP/POP contracts, OTP correlation, site families, challenges, and typed unknown behavior | 46 compatibility-worker tests and the shared Worker Protocol suite |
| Managed LLM protocol clients and Prompt-Pack/MCP proposal parity | `internal/llm`, `internal/promptpack`, `internal/mcp`, and `internal/registry` race suites |
| Offline source characterization still matches the read-only evidence | `GITHUB_REGISTER_SOURCE=... npm --prefix migration/characterization/github-node test` reports 8/8; `SUB2API_SCRIPTS_SOURCE=... .venv/bin/pytest migration/characterization/compatibility-python -q` reports 10/10 |
| Default repository checks, dependency audit, and secret/history scan | `make clean verify`, `make test-race`, `make dependency-audit`, and `make release-scan` pass at `b190fe7` |

## Incomplete Production Composition

| Goal requirement | Current evidence | Missing proof or implementation |
| --- | --- | --- |
| Interactive, capability-driven `poolctl profile create` | `internal/config` generates questions and `internal/wizard` executes/repairs them in unit tests | `internal/cli/profile.go` accepts only `--config-json`; no CLI command imports or invokes the wizard, discovers selections, displays a redacted diff, or persists after terminal confirmation |
| Stale-option repair through `poolctl run resume` | `internal/wizard.Repairer` proves one-node repair in unit tests | `internal/cli/run.go` resumes job state only and does not load or execute a persisted wizard checkpoint |
| Wizard-selected schedules and independent GitHub stock policy | Scheduler policies and persistence are tested directly | No CLI or profile-commit path installs a schedule from wizard output |
| Multiple local/Sub2API/custom sinks in the production daemon | `poold` composes the database/profile resolver; four-route local/two-panel/custom outbox tests, request-scoped secrets, redirect refusal, and restart retry pass | Closed; Docker runtime smoke remains an environmental gate |
| Managed-AI works when configured | `poolctl proposal managed` loads the exact profile revision, validates the installed LLM manifest, preserves the shared request/parser boundary, runs the registry's four offline checks, and optionally installs with a confirmed approval ID | Closed after the audited commit; Docker runtime smoke remains an environmental gate |
| Extracted Node Playwright acquisition and Python compatibility execution | Narrow source behavior is hash-characterized; worker modules expose fixture-backed boundaries | Both worker manifests advertise only `modes: ["fixture"]`; the Node worker has no concrete Playwright browser adapter, and the compatibility stdio tasks do not compose live API/IMAP/POP/site transports |
| Legacy migration available to a new user | `poolctl legacy import` requires explicit confirmation, validates an exact profile/site/sink, and atomically queues credentials/deliveries with source hashes | Closed after the audited commit; non-fixture worker and Docker runtime gates remain separate |
| Sanitized diagnostics available operationally | `poolctl diagnostics build` projects one exact run/attempt through bounded SQLite queries into an owner-only bundle and safe stdout summary | Closed after the audited commit; Docker runtime smoke remains an environmental gate |

## External Gates

| Requirement | Status |
| --- | --- |
| `docker compose config/build/up` and container fixture smoke | Not run because Docker CLI is absent on the audit host |
| Final GitHub organization/module path | Requires owner decision |
| Software license | Requires owner decision; no `LICENSE` exists |

## Post-audit Live Worker Update

This section records implementation after audited commit `b190fe7`; it does not
rewrite the historical findings above. The live ledger and fresh command output
remain in `docs/progress.md`.

- Node now implements Playwright-backed live GitHub session production,
  verification, and refresh behind `poold --enable-live-workers`, exact child
  environment override, locked dependency/browser readiness, controller-owned
  identity/mailbox/session/proxy leases, delayed OTP brokerage, and closed
  resource lifecycle updates.
- The compatibility worker now conditionally advertises live API, IMAP, and
  POP3 mail transports behind the same exact process gate. Production `poold`
  owns the immutable connector selection and secret resolution, persists a
  mailbox snapshot before browser dispatch, polls only through the attempt
  broker, supplies bounded durable message claims, and accepts only an exact
  provenance-bound owner-only OTP artifact. Real stdio API, IMAP, and POP3
  paths are proven with loopback services; wrong-site, old-mail, reused-ID,
  concurrent-claim, timeout/cancellation, process-failure, and non-fallback
  behavior are covered without external mutation.
- The default process and all container paths start fixture-only. Compose and
  both separate worker wrappers map only exact
  `KEYPOOL_ENABLE_LIVE_WORKERS=1`; live-test authorization remains independent.
- Live GitHub production now composes a closed challenge broker with
  fixture-proven remote solver lifecycles and an attempt-local supervised
  solver. OTP and challenge operations use distinct single-use capabilities;
  supported solutions are applied once with exact browser/solver proxy
  affinity, while interactive, unsupported, incomplete, or persistent
  challenges remain manual without fallback.
- The Go controller now owns static-secret, bounded extraction-API, and rotating
  gateway proxy providers. It materializes reference-only inventory, enforces
  tags/sites/capacity/expiry/cooldown, resolves one attempt-local binding, pins
  the same bytes for Node and the local solver, persists only logical session
  affinity, and renews that exact affinity for verification/refresh. Optional
  direct fallback exists only before production browser mutation; only explicit
  proxy-attributable feedback changes failure health.
- The Go controller now includes a production `any2api` sink driver behind the
  transactional outbox. It supports fixture-verified Kiro/Grok collections and
  Cursor/ChatGPT/Blink singletons, deterministic reconciliation, explicit
  activation or merge/replace semantics, request-scoped authentication, one
  401 re-login, strict bounded responses, and independent multi-instance
  profiles with a required closed `delivery` choice. Windsurf remains
  unadvertised because the pinned upstream contract has no route.
- `site.oauth.consume` now has an independent live path. Go validates the
  installed `new-api-github-v1` declaration, leases the already-active session
  from the same immutable profile revision, renews exact proxy affinity,
  validates lifecycle updates, normalizes one credential per selected group,
  and atomically queues every selected sink route. Node owns only the
  attempt-local cookie context and OAuth/key HTTP sequence; it validates all
  groups before mutation and reconciles deterministic key names. Docker
  build/up smoke remains an external gate on this host.

## Execution Order

1. Wire the existing schema-driven wizard into `poolctl profile create`, with
   terminal and deterministic test IO, installed-registry option discovery,
   redacted confirmation, and immutable commit.
2. Persist and reopen stale-configuration checkpoints through `poolctl run
   resume`, then install selected schedule policies from confirmed profiles.
3. Replace the local-only daemon sink resolver with a profile/registry-backed
   local/Sub2API/custom resolver.
4. Add a managed proposal entrypoint that composes `internal/llm`, MCP tools,
   verification, and registry approval without weakening Prompt-Pack mode.
5. Expose legacy import and diagnostic bundle operations.
6. Add explicitly enabled non-fixture worker modes behind the existing
   interfaces and live-resource gates; keep default tests offline.
7. Run the Docker gate, then obtain publication decisions and repeat the full
   release audit.
