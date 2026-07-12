# Execution Ledger

**Objective:** implement the approved Go Keypool Orchestrator design from the read-only Node and Python source evidence.
**Current phase:** completion audit and production integration gaps.
**Last updated:** 2026-07-12.

## Decisions

- The source trees remain read-only. Their dirty/ignored state is recorded in `docs/audit/source-inventory.md`.
- Runtime artifacts and credential values are never copied. Only credential identifiers and source locations are recorded for owner rotation.
- The Go controller exclusively owns SQLite, immutable profiles, jobs, leases, schedules, normalized credentials, and sink delivery.
- Worker Protocol v1 is newline-delimited JSON-RPC 2.0 over stdio. Workers receive one job's resolved inputs and transient secrets and emit typed events/results.
- Node retains Playwright/GitHub browser behavior. Python retains `curl_cffi`, PIL/image, IMAP, POP, mail correlation, solver, discovery, and panel-family behavior until fixtures prove replacement parity.
- The first vertical slice is fixture-backed `mail-register -> UpstreamCredential -> local sink outbox`; `gh-session` then joins the same pipeline.
- SQLite uses a pure-Go driver to avoid a CGO runtime requirement.
- Persistent configuration accepts only secret references; `file://` values require owner-only regular files, Docker secret names cannot traverse their configured directory, and resolved buffers are never passed to the profile repository.
- Profile revisions use canonical JSON plus deterministic content hashes. Configuration migrations are forward-only, operate on copies, and must produce identical canonical output when replayed twice.
- Job and attempt state changes use explicit compare-and-swap boundaries. Every job transition records its event in the same SQLite transaction; terminal states are immutable through the service API.
- One job may have only one active attempt, and one resource may have only one active lease. Restart recovery interrupts active attempts, releases their leases, moves `running` jobs back to `waiting_resource`, and leaves normalization/outbox boundaries and prior events intact.
- Worker processes may restart only before the `execute` acceptance boundary. An accepted interruption is persisted for recovery rather than replayed in-process; terminal results win over a subsequent process exit.
- Credential and sink-delivery rows commit atomically. Delivery workers perform remote idempotency lookup before upsert, and delivery retry/recovery never invokes the acquisition runner.
- Structured logs apply dynamic exact-value redaction before JSON encoding. Diagnostic bundles are permission-restricted whitelist projections containing field paths and hashes rather than configuration values, messages, identities, or sensitive artifact paths/content.
- `poolctl` writes machine-readable JSON only to stdout and progress/errors only to stderr. Initialization stores the generated API token only in an owner-readable file and persists a `file://` reference.
- Basic connector/site installation accepts only schema-valid v1 manifests and rejects a CLI kind or site URL that disagrees with the manifest before writing SQLite state.
- REST authentication stores only a SHA-256 token digest and compares candidate digests in constant time. Run status and CLI output use explicit projections that exclude resolved configuration and transient secret material.
- Capability contributions expand connector `configSchema` and site `keyOptions` into stable dotted question IDs. Manifest `secretFields` always force secret display handling, including existing camelCase schema fields.
- Remote option snapshots carry IDs, names, a revision SHA-256, and fetch time. Wizard diffs show live option identity while replacing secret references with scheme plus a stable domain-separated fingerprint.
- A stale remote option checkpoint persists atomically with the paused job and event. `poolctl run resume` verifies it against the immutable revision and current run snapshot, refreshes and asks only that node, then uses checkpoint/config compare-and-swap to apply either a run-only override or a new immutable revision; REST and MCP cannot bypass interactive repair.
- Empty optional configuration fields remain absent rather than receiving invented defaults.
- API, IMAP, and POP message sources share one immutable mailbox contract and one correlation/claim implementation. Go supplies the mailbox lease and prior durable claims; the Python worker returns a claim resource update and never owns a global mailbox pool.
- `mail.otp.poll` is fixture-only in the advertised v1 capability. Retrieved OTP values use an owner-only attempt artifact and sanitized reference; address and auth material remain transient request inputs.
- Challenge providers advertise only supported capabilities with complete fixture-proven create, poll result, and cancel lifecycles. Provider tokens remain optional inputs; challenge tokens and frontend field bundles use owner-only attempt artifacts.
- Site discovery parses only approved public/runtime fields from structured settings, exact `window.__APP_CONFIG__` JSON, and HTML `data-sitekey` attributes. Served HTML, JavaScript, and API text remain bounded SHA-256 evidence and cannot select tools, paths, capabilities, or proposal verification.
- `new-api`, `sevnx`, `voapi`, `ttflows`, and minimal non-payment Tokaify differences share one fixture family contract. Unknown families, envelopes, preflight fields, and key shapes return typed `unsupported_capability`; interactive challenge requirements return resumable `manual_required`.
- Default tests are offline and mutation-free. Live probes require an explicit flag plus explicit test resources.
- Node OAuth and Python mail-register results normalize into one schema-validated `UpstreamCredential`; stable credential identity is derived from site/API/platform/group plus the owner-only secret artifact hash, while provenance contains only versions, references, and hashes.
- Model, group, balance, and key-health probes are explicit optional stages with a 30-second ceiling. Probe failures retain the acquired credential and emit only a fixed redacted summary under the configured continue/pause policy.
- Local sink records and route markers are separate owner-only files. Sub2API and custom HTTP sinks resolve secrets only at delivery time, use remote idempotency lookup before upsert, and send fixed public credential projections plus adapter-declared mappings.
- Legacy JSONL/JSON/CSV imports are read-only, content-address secret material into owner-only files, deduplicate by source fingerprint and credential identity, and commit importer seen-state only after an entire batch parses successfully.
- Persistent schedules use compare-and-swap decision sequences and store every decision plus random-window or inventory state. Manual CLI, dynamic API, random-window, and pool-demand policies share one trigger service whose created/existing result comes from the job insertion transaction.
- Confirmed guided profiles compile deterministic schedules by immutable revision, purpose, site target, and policy, then commit the new revision and full schedule batch in one transaction. Site pool-demand schedules keep the acquisition site separate from the inventory sink; GitHub production uses an independent stock target/job and random-window production stops at configured usable stock. Dynamic REST triggers require an exact enabled schedule before job creation.
- Worker-owned resources are controller-persisted with create/update/quarantine/release semantics, owner-only artifact containment, immutable creation provenance, active inventory, and atomic lease selection. GitHub production and OAuth consumption use independent minimal profile revisions while sharing this resource pool.
- Worker event sequences are local to one worker process; the controller records them under an attempt-global sequence and retains the worker sequence in sanitized payload evidence. A claimed OTP binds its owner-only material reference to the resource so restart recovery skips mailbox polling and resumes at site execution.
- Docker Compose uses an all-in-one controller runtime image so `poold` can supervise Node and Python over stdio. Separate worker images support native `poold` through `docker run --rm -i` worker commands.
- Managed LLM adapters snapshot validated configuration, reject canonical header conflicts, resolve API keys and secret headers for each request, clone caller HTTP clients with redirect following disabled, bound request/response bodies and time, dynamically redact reflected values, and map one proposal response schema through OpenAI-compatible, Anthropic, Gemini, or declarative custom HTTP protocols.
- Managed-AI and Prompt-Pack modes prepare one immutable `ProposalRequest` snapshot. Raw evidence appears only in explicitly labeled `untrusted-data` envelopes; the shared draft parser binds request/task/subject identity, exact evidence hashes, trusted tests/acceptance, content-addressed artifacts, and controller-selected relative artifact roots.
- Prompt Pack bundles preflight the complete path tree, reject symlink ancestors, stage every owner-only directory/file before replacement, and retain the previous destination on validation or staging failure.
- The MCP server negotiates protocol `2025-06-18` over bounded newline-delimited JSON-RPC stdio. Every tool publishes closed input/output schemas and returns fixed structured failure codes without serializing underlying error text.
- Production profile option discovery reads installed site/sink identities from SQLite and discovers configured Sub2API groups plus manifest-declared new-api groups/OpenAI-compatible models with request-scoped secret resolution, bounded HTTP, and redirects disabled. Site discovery accepts only the fixed `new-api-session-groups` and `openai-bearer-models` adapters; unknown family, endpoint, auth, or response shapes fail closed. The guided engine resolves a missing `optionSource` just in time from prior answers and caches the validated snapshot.
- Production `poold` preflight rebuilds selected sink/site option questions from installed manifests, checks the exact run snapshot through the database option discoverer, and atomically pauses with a validated checkpoint before any worker mutation when an ID disappears. Profiles without selected remote-option questions do not invoke discovery.
- Sink ConnectorManifests use one closed driver contract: `local` binds to Go, while `sub2api` and `custom-http` bind to HTTP. Production delivery resolves each `sinkId` from the producing job's exact immutable profile revision plus the matching currently installed registry manifest; startup-wide sink allowlists and directories are not configuration sources.
- Outbox delivery is claimed before sink resolution, so malformed/unsupported configuration is persisted as `dead` and terminates the job after other independent deliveries are attempted. Transient HTTP/cancellation failures persist as `retry_wait`, do not stop the daemon poll loop, and never rerun acquisition. HTTP sink clients are cloned with a 10-second ceiling and redirects disabled; admin/auth/upstream secrets are resolved separately per request.
- Proposal fixture paths reject every symlink component. Adapter contract checks stage content-addressed source/test artifacts in a private temporary module, execute a fixed language-specific test command with a scrubbed environment, then run the repository contract suite; overflow is a hard error and command output persists only as SHA-256 evidence.
- Registry installation never writes generated code into the live source tree. One transactional SQLite current-installation pointer resolves to the immutable proposal document and its content-addressed artifacts; site/connector manifests update their controller tables in the same transaction, while adapter consumers resolve `CurrentProposal`. Rollback writes a new approved installation history row and switches the pointer without deleting proposals or prior installations.
- Install, rollback, and optional live probes require persisted explicit approval IDs. Migration 0005 preserves pre-migration rows with the non-empty `legacy-unrecorded` marker while all service-created installation rows require a caller-supplied approval ID.
- Distribution security baselines pin Go 1.26.5, Playwright 1.61.1, and pip 26.1.2 across local contracts, CI, release, and image builds. Dependency audit failures are fixed at their source rather than excluded.
- The checked-in Compose API token is an explicitly inert fixture for loopback-only startup. Non-fixture or non-loopback use requires an external secret file selected through `KEYPOOL_API_TOKEN_FILE`.
- Release scanning covers tracked working-tree content, untracked content, forbidden runtime paths, and every reachable Git blob without printing matched values.
- Completion claims require a user-reachable production call chain. Internal package tests do not by themselves prove that `poolctl`, `poold`, or `poolmcp` composes the tested capability.
- No license is selected without user confirmation.

## Completed Evidence Checks

- [x] Read the goal prompt and approved design specification.
- [x] Confirmed target repository did not previously exist; initialized a new Git repository on `main`.
- [x] Captured both source Git states without modifying them.
- [x] Mapped Node entrypoints, Stage A/Stage B flow, session lifecycle, upload coupling, and stock-trigger behavior.
- [x] Mapped Python mail, OTP, challenge, panel-family, discovery, scheduler, probe, importer, and excluded gateway/payment behavior.
- [x] Recorded runtime artifacts that must not migrate.
- [x] Recorded credential/deployment identifiers and locations without copying values.
- [x] Ran safe Node baseline: `npm test` -> 214 passed, 0 failed.
- [x] Ran safe dependency-free Python baseline: 15 passed, 0 failed.
- [x] Recorded Python dependency baseline: 10 additional tests cannot import because `curl_cffi` is absent from the current interpreter.
- [x] Recorded toolchains: Go 1.26.1, Node 26.4.0, SQLite 3.51.0, GNU Make 3.81; the source-audit interpreter was Python 3.12.13 and the target repository's isolated environment is Python 3.14.5 with a declared project minimum of 3.12.
- [x] Phase 0 Task 1 schema gate: eight v1 schemas, eight valid examples, eight rejected invalid examples, embedded canonical loading, and unknown-schema rejection pass through `make schema`.
- [x] Phase 0 Task 2 protocol gate: framing/version/4 MiB limits, manifest negotiation, health, capability drift validation, execute ordering, job/attempt correlation, monotonic events, deadline cancellation, terminal-result race handling, structured redaction, and the Go reference worker pass under `go test ./... -race -count=1`.
- [x] Shared black-box runner result for Go: `PASS worker=hello-go protocol=keypool.worker/v1 cases=initialize,health,capabilities,execute,cancel,redaction`.
- [x] Phase 0 Task 3 local gates: Node `node:test` 2 passed; Python pytest 2 passed; Python ruff and strict mypy reported no issues.
- [x] Shared black-box runner result for Node: `PASS worker=github-node protocol=keypool.worker/v1 cases=initialize,health,capabilities,execute,cancel,redaction`.
- [x] Shared black-box runner result for Python: `PASS worker=compatibility-python protocol=keypool.worker/v1 cases=initialize,health,capabilities,execute,cancel,redaction`.
- [x] Phase 0 Task 4 scanner gate: six synthetic content-rule classes, forbidden runtime paths, symlink escapes, safe secret references, ignore scoping, and the full repository pass; CLI result is `PASS secret-scan findings=0`.
- [x] Fresh Phase 0 verification: `make fmt schema test-contract secret-scan`, `make lint test`, and `go test ./... -race -count=1` all pass.
- [x] Phase 1 Task 5 persistence gate: the embedded initial migration creates all 14 required SQLite tables with foreign keys, JSON/state checks, immutable profile triggers, deterministic uniqueness constraints, active-lease/current-installation partial indexes, and migration checksum enforcement.
- [x] Fresh Task 5 verification: `go test ./internal/database -race -count=10`, `go test ./... -race -count=1`, `make fmt lint test`, and `go run ./cmd/secretscan --path .` all pass; Node and Python worker suites remain at 2 passed each and the scanner reports `PASS secret-scan findings=0`.
- [x] Phase 1 Task 6 profile/secret gate: `env://`, permission-checked `file://`, injectable `keyring://`, and traversal-safe `docker-secret://` resolution; dynamic redaction and explicit buffer wiping; plaintext secret-field rejection; immutable deduplicated revisions; movable defaults; exact replay; absent optional preservation; and deterministic forward-only in-memory migrations are covered.
- [x] Fresh Task 6 verification: `go test ./internal/secrets ./internal/profiles -race -count=10`, `go test ./... -race -count=1`, `make fmt-check lint test`, and `go run ./cmd/secretscan --path .` pass. Scanner regression tests still reject quoted hardcoded values while allowing source expressions, and root-only ignore rules no longer hide `internal/secrets` from Git or Docker build context.
- [x] Phase 1 Task 7 workflow/jobs gate: documented state transitions and terminal semantics, six typed error policies, canonical job/delivery idempotency keys, idempotent job creation, transactional transition events, immutable terminal attempts, one active attempt per job, 50-way resource lease exclusion, owner heartbeat/release, expiry reclaim, and idempotent restart recovery are covered.
- [x] Fresh Task 7 stress verification: `go test ./internal/database ./internal/workflow ./internal/jobs -race -count=20` passes. Separate 10-run concurrent tests produce exactly one job-transition winner and one attempt-start winner; full repository race/lint/worker/scanner gates remain green with `PASS secret-scan findings=0`.
- [x] Phase 1 Task 8 supervisor/outbox/daemon gate: bounded pre-accept worker restart, accepted-interruption handling, deadline cancellation, protocol preflight, stderr/event/result redaction, artifact containment, atomic credential-plus-delivery enqueue, remote idempotency lookup, independent retry/recovery, structured JSON logging, sanitized diagnostic bundles, and `poold --recover-only` are covered.
- [x] Fresh Task 8 verification: `go test ./internal/workers ./internal/sinks ./internal/logging ./internal/diagnostics ./internal/daemon ./cmd/poold -race -count=10`, `go test ./... -race -count=1`, `make fmt-check lint test`, and `go run ./cmd/secretscan --path .` pass. `TestOutboxRetryDoesNotRerunWorker` keeps runner executions at one across restart while the sink retries independently.
- [x] Phase 1 Task 9 CLI/API gate: `poolctl init`, schema-validated connector/site add, immutable profile create/list/default selection, named/default/revision run selection, deterministic trigger idempotency, paused-run resume, owner-only token storage, health/readiness, authenticated REST create/status/resume, body/time limits, and sanitized response projections are covered.
- [x] Fresh Task 9 verification: `go test ./cmd/poolctl ./internal/cli ./internal/api -race -count=10`, `go test ./... -race -count=1`, `make fmt-check lint test`, and `go run ./cmd/secretscan --path .` pass. Go vet is clean, Node and Python worker suites remain at 2 passed each, and the scanner reports `PASS secret-scan findings=0`.
- [x] Phase 2 Task 10 guided-configuration gate: ten schema-valid catalog manifests generate the approved LLM/mail/proxy/solver/site/key/sink/trigger/GitHub-stock questions; optional empty answers remain absent; diffs redact secret references and retain live option names/IDs; and persistence requires explicit confirmation.
- [x] Fresh Task 10 verification: `go test ./internal/config ./internal/wizard ./internal/profiles -race -count=10`, `go test ./... -race -count=1`, `make fmt-check lint test`, and `go run ./cmd/secretscan --path .` pass. Deleted-group repair emits `stale_remote_config` at `sinks.panel_a.destination_group`, refreshes choices, asks only that node, rejects answers outside the snapshot, and proves both run-only and new-revision outcomes.
- [x] Phase 3 Task 11 Node-worker gate: seven audited GitHub source files are hash-pinned and characterized without source runtime state; fixture-only session production, verification, refresh, and OAuth consumption are separate advertised tasks; OAuth consumption requires a matching session lease; browser state and key material remain owner-only attempt artifacts referenced from sanitized results; duplicate identities create no resource or artifact; and login-required, suspended, quarantine, partial-key, and cancellation paths are covered.
- [x] Fresh Task 11 verification: source characterization passes 7 tests against the recorded read-only snapshot; the Node worker passes 13 offline tests; `go run ./cmd/contracttest --worker "node workers/github-node/src/worker.js"` reports all six protocol cases passing; `go test ./... -race -count=1`, `make fmt-check lint test`, `go run ./cmd/secretscan --path .`, and `git diff --check` pass. The OAuth fixture embeds a schema-valid v1 `SiteManifest`, and the scanner reports `PASS secret-scan findings=0`.
- [x] Phase 4 Task 12 mail gate: four read-only Python mail modules are hash-pinned and characterized with injected transports and aliases; declarative mail API mapping covers request templates, response fields, cursor pagination, snapshots, polling, resend, cancellation, and stable message IDs; stdlib IMAP UID and POP3 UIDL transports use only attempt inputs; and all three providers share sender/site/time/code correlation plus claim-once behavior.
- [x] Fresh Task 12 verification: compatibility source characterization passes 4 tests; the Python worker passes 18 offline tests; API, IMAP, and POP pass the same parameterized mailbox contract; ruff and strict mypy pass for 11 source files; `go run ./cmd/contracttest --worker "./.venv/bin/python -m keypool_compat.worker" --env PYTHONPATH=workers/compatibility-python/src` reports all six protocol cases passing; and `go test ./... -race -count=1`, `make fmt-check lint test`, `go run ./cmd/secretscan --path .`, and `git diff --check` pass. The target `.venv` successfully installs declared `dev,compatibility` extras without modifying the source interpreter.
- [x] Phase 4 Task 13 adapter gate: four read-only challenge/discovery/family sources are hash-pinned and characterized; 2Captcha and YesCaptcha advertise only complete fixture lifecycles while incomplete CapSolver coverage remains unadvertised; Turnstile, hCaptcha, Tencent fields, GoCaptcha crypto/coordinates, and PIL slide positioning are covered; and discovery preserves prompt-like page/API text only as hashed evidence.
- [x] Five sanitized panel-family fixtures pass the same preflight, optional OTP, registration, login, group discovery, key create/reveal, and probe contract. Unknown capabilities and shapes are typed, Tokaify hCaptcha is resumable, non-OTP execution leaves OTP absent, mailbox leases are required, and site/challenge secrets are emitted only through owner-only artifacts.
- [x] Fresh Task 13 verification: compatibility source characterization passes 8 tests and the Python worker passes 46 offline tests; ruff passes and strict mypy reports no issues across 34 source files; the shared Python worker contract reports all six cases passing; `make fmt-check lint test schema secret-scan`, `go test ./... -race -count=1`, `make test-contract`, `go build ./...`, and `git diff --check` pass. Node remains at 13 tests and the scanner reports `PASS secret-scan findings=0`.
- [x] Phase 5 Task 14 normalization/sink/import gate: Node OAuth and Python mail-register normalize into the same credential contract and deliver through one SQLite outbox/local sink; optional probes are explicit, bounded, and non-destructive; two fake Sub2API panels receive distinct group and mutable-field mappings; custom HTTP v1 supports health/discovery/lookup/upsert with a public credential allowlist; and legacy JSONL/JSON/CSV imports are read-only, repeatable, deduplicated, permission-restricted, and redacted.
- [x] Fresh Task 14 verification: `go test ./internal/credentials ./internal/sinks ./internal/importer ./internal/testserver -race -count=1` passes; compatibility source characterization passes 9 tests including the hash-pinned legacy importer; `make verify` passes Go vet/tests, Node 13 tests, Python 46 tests, ruff, strict mypy across 34 files, schemas, and secret scan with 0 findings; all three Worker Protocol contracts pass; `go test ./... -race -count=1`, `go build ./...`, and `git diff --check` pass. A malformed later import file is proven not to commit earlier source or credential dedupe state.
- [x] Phase 5 Task 15 scheduling/e2e gate: persistent random-window and pool-demand decisions retain next-run/inventory state across restart, enforce quiet hours, lookahead, burst and concurrency caps, and keep GitHub production stock independent. CLI, REST, daemon, and scheduler use one trigger path; 16-way concurrent trigger tests report exactly one created job. Controller resources persist worker lifecycle updates, exclude leased/quarantined/released stock, and assign one active session once under concurrency.
- [x] Fixture-backed mail-register executes the real compatibility worker over stdio from mailbox lease through OTP claim, site registration, normalization, and outbox. A pre-site worker-start failure resumes from the persisted OTP material with one site-worker start; a post-outbox sink failure survives daemon restart with one acquisition, one credential, and one delivery. Fixture-backed GitHub production commits a resource-only session job; a separately profiled OAuth job leases and consumes it, updates resource state, and delivers through the same outbox/sink contract without implicitly creating another production job.
- [x] Fresh Task 15 verification: `make verify` passes Go vet/tests, Node 13 tests, Python 46 tests, ruff, strict mypy across 34 files, schemas, and secret scan with 0 findings; all three Worker Protocol black-box contracts pass; `go test ./internal/... ./test/e2e/... -race -count=1`, `go build ./...`, and `git diff --check` pass. Read-only source characterization passes Node 7/7 and Python scheduler/adapter 6/6 with pinned source roots.
- [x] Phase 6 Task 16 AI-slot gate: OpenAI-compatible, Anthropic, Gemini, and custom HTTP clients map fixture requests/responses and provider-native response schemas; configuration is snapshotted, canonical header conflicts are rejected, secret-reference headers are request-scoped, redirects cannot forward them, body/time limits are enforced, and protocol errors/completions redact reflected values.
- [x] Managed-AI and external Prompt-Pack fixtures use the same task prompt, response schema, evidence index, trusted artifact roots, and `ParseProposalDraft` boundary. Drafts with changed IDs/tasks/evidence, mismatched content hashes, injected commands/acceptance, duplicate or escaping artifacts, unknown fields, or trailing data are rejected.
- [x] All five task-specific Prompt Packs contain sanitized evidence envelopes/indexes, canonical schemas, fixture references, MCP sequences, executable tests, acceptance criteria, and standalone documentation. Bundle writes are deterministic with `0700` directories and `0600` files, reject symlink ancestors/path escape, and leave no partial replacement on failure.
- [x] Fresh Task 16 verification: `go test ./internal/llm ./internal/promptpack -race -count=1`, `go vet ./internal/llm ./internal/promptpack`, `make verify`, `make test-contract`, `go test ./... -race -count=1`, `go build ./...`, format checks, and `git diff --check` pass. Node reports 13/13, Python 46/46, strict mypy covers 34 files, all three Worker Protocol contracts pass, and secret scan reports 0 findings.
- [x] Phase 6 Task 17 MCP/registry gate: all 18 required tools expose closed schemas and structured evidence/confidence/unknown/hash/verification projections; initialize/list/call framing, cancellation, frame limits, declarative-first scaffolding, minimal adapter methods/tests, profile validation/options, run inspect/resume, verification, approval, atomic install, content-addressed adapter resolution, and rollback history are covered.
- [x] Managed-AI and written Prompt-Pack fixtures pass through the same parser and produce equivalent verified proposals. Prompt-like evidence cannot choose tools, paths, methods, checks, or installation state; unverified proposals fail install, failed checks remain draft with typed error codes, and explicitly approved verified site, connector, and adapter proposals install and roll back.
- [x] Local verification validates canonical proposal/manifest schemas, rejects root-internal and escaping fixture symlinks, runs fixed task fixture suites, executes generated adapter tests in an owner-only staged module with a scrubbed environment, treats bounded-output overflow as a hard failure, and stores only content/command output hashes. Production option discovery returns registry sites/sinks and redirect-safe Sub2API groups without exposing resolved secrets.
- [x] Fresh Task 17 verification: `go test ./internal/mcp ./internal/registry ./internal/promptpack -race -count=1`, `go vet ./internal/mcp ./internal/registry ./cmd/poolmcp`, `make verify`, `make test-contract`, `go test ./... -race -count=1`, `go build ./...`, `git diff --check`, and `go run ./cmd/secretscan --path .` pass. MCP coverage is 76.4% and registry coverage is 68.4%; Node reports 13/13, Python 46/46, strict mypy covers 34 files, all three Worker Protocol contracts pass, and secret scan reports 0 findings.
- [x] Phase 7 Task 18 distribution gate: the bundled controller and separate worker Dockerfiles use multi-stage, non-root runtimes; Compose keeps application files read-only, mounts only named data/run volumes plus tmpfs and a Docker secret, drops all capabilities, prevents privilege gain, binds loopback by default, and defines bounded health/shutdown behavior. Native controller users can invoke either worker through restricted `docker run --rm -i` wrappers.
- [x] `poolctl init --non-interactive --fixture` installs the local sink, two sanitized sites, three immutable runnable profiles, and an inert GitHub session. Fixture values exist only in `0600` files referenced by SQLite; repeated initialization creates no duplicate revision/resource and preserves an existing default profile. Profile `run.targetId` and `run.jobType` supply CLI defaults.
- [x] The production `poold` entrypoint performs recovery, probes both real stdio workers, exposes authenticated REST plus unauthenticated readiness, runs scheduler and sequential job polling loops, routes local outbox deliveries, and shuts HTTP/runtime loops down within bounds. The full fixture test completes GitHub production, OAuth consumption, and mail registration with 2 credentials, 2 deliveries, and 2 owner-only local records.
- [x] Documentation now covers CLI-first quickstart, architecture, configuration, connectors, AI slots/MCP, migration, operations, backup/restore, troubleshooting, security, contribution, and release. CI covers all language checks, race/contracts/schemas, dependency audit, secret/history scans, container builds, and an explicitly gated live-test job; release remains fail-closed without an owner-selected `LICENSE`.
- [x] Fresh Task 18 local verification: `make clean verify`, `make test-race`, `PATH="$(go env GOPATH)/bin:$PATH" make dependency-audit`, `make release-scan`, `go test ./internal/distribution -race -count=1`, focused `cmd/poold` race tests, both worker entrypoint health/help probes, Python wheelhouse construction, actionlint 1.7.7, and `git diff --check` pass. Go/Node/Python audits report no known vulnerabilities and both secret scans report `findings=0`.
- [x] Fresh completion-audit source characterization: the hash-pinned read-only GitHub suite passes 8/8 and the compatibility suite passes 10/10 without loading source runtime state or invoking live mutation.
- [x] `poolctl profile create` now starts a two-stage guided wizard when `--config-json` is absent: it snapshots installed connector/site/sink choices, expands only selected manifest schemas and the selected trigger branch, parses typed terminal answers, hides secret input on a TTY, validates selected subtrees with format assertions and no external `$ref`, shows one fully redacted diff, and commits only after `y`/`yes`. The explicit JSON automation path remains compatible.
- [x] Guided `optionSource` resolution now runs at the exact question after prior answers are available, validates and caches each snapshot once, and composes the built-in Sub2API group endpoint with a request-scoped secret resolver. CLI integration proves the exact `GET /api/v1/admin/groups?page_size=50` request, live group ID/name diff, persisted selected ID, absent admin reference/value output, and fail-closed 307 behavior with zero redirected requests and zero revisions.
- [x] Fresh guided-option verification: `make clean verify`, `make test-race`, `PATH="$(go env GOPATH)/bin:$PATH" make dependency-audit`, and `make release-scan` pass. Node reports 13/13, Python 46/46, all Go race packages pass, Go/Node/Python audits report no known vulnerabilities, and working-tree plus Git-history scans both report `findings=0`.
- [x] Persisted stale-option repair now spans SQLite, `jobs`, `wizard`, and `poolctl`: validated checkpoints include the detection snapshot, pause and repair updates are atomic, both repair modes refresh a fake Sub2API group and ask one node, decline changes nothing, run-config CAS prevents concurrent overwrite, and REST/MCP resume calls fail closed instead of bypassing the checkpoint.
- [x] Fresh stale-repair verification: `make clean verify`, `make test-race`, `PATH="$(go env GOPATH)/bin:$PATH" make dependency-audit`, and `make release-scan` pass. Node reports 13/13, Python 46/46, all Go race packages pass, all dependency audits report no known vulnerabilities, and both working-tree and Git-history scans report `findings=0`.
- [x] Production stale detection is now composed in `poold`: a manifest-driven validator uses the live database discoverer, current selections continue without a checkpoint, a deleted fake Sub2API group produces a validated checkpoint, and the daemon persists `preflight -> paused` while the acquisition runner remains at zero calls.
- [x] Fresh production-preflight verification: `make clean verify`, `make test-race`, `PATH="$(go env GOPATH)/bin:$PATH" make dependency-audit`, and `make release-scan` pass. The new preflight package participates in the all-package race run; Node remains 13/13, Python 46/46, dependency audits report no known vulnerabilities, and both scans report `findings=0`.
- [x] Confirmed guided profiles now install persistent `manual`, `random-window`, `dynamic`, or `pool-demand` schedules per selected site with deterministic IDs and idempotent replay. New revisions and schedule batches roll back together, dynamic REST requests require an exact enabled policy, quiet hours require an explicit IANA timezone, pool-demand inventory is isolated by sink and site, and enabled GitHub stock adds an independent manual/random/pool-demand production schedule.
- [x] Fresh profile-schedule verification: `make clean verify`, `make test-race`, `PATH="$(go env GOPATH)/bin:$PATH" make dependency-audit`, and `make release-scan` pass. Node reports 13/13, Python 46/46, every Go race package passes, Go/Node/Python audits report no known vulnerabilities, and working-tree plus Git-history scans both report `findings=0`.
- [x] Supported SiteManifest `optionDiscovery` now composes authenticated `GET /api/user/self/groups` and bearer-authenticated `GET /v1/models` through one shared production adapter used by guided CLI, MCP discovery, run repair, and daemon preflight. Guided integration proves exact request order, live ID/name diff, selected group/model persistence, request-scoped credential resolution, zero secret output, and fail-closed 307 behavior. Production preflight independently proves deleted group and model selections pause at only their corresponding checkpoint while worker mutation calls remain zero.
- [x] Fresh site-option verification: `make clean verify`, `make test-race`, `PATH="$(go env GOPATH)/bin:$PATH" make dependency-audit`, and `make release-scan` pass. Node reports 13/13, Python 46/46, all Go race packages including `internal/siteoptions` pass, Go/Node/Python audits report no known vulnerabilities, and working-tree plus Git-history scans both report `findings=0`.
- [x] Production sink-resolution gate: `poold` now constructs one database/profile resolver for closed local, Sub2API, and custom HTTP drivers. One profile routes a committed credential to local storage, two distinct fake panels, and a custom endpoint; exact per-instance endpoints/mappings are observed, secrets are absent during construction and resolved only for their individual requests, and credentialed 307 responses reach zero redirect-target requests.
- [x] Resolver/outbox failure gate: unselected, malformed, identity/version-mismatched, relative-path, unknown-driver, and unsupported-encryption configurations fail closed with typed categories. Resolver failures are recorded after claim, permanent failures move the job to `failed`, independent deliveries still run, cancellation is retryable, and a 503 survives reconstructed outbox/resolver instances with one credential/delivery row and no acquisition replay.
- [x] Fresh production-sink verification: `make clean verify`, `make test-race`, `PATH="$(go env GOPATH)/bin:$PATH" make dependency-audit`, and `make release-scan` pass. Node reports 13/13, Python 46/46, all Go race packages pass, all three Worker Protocol contracts pass, Go/Node/Python audits report no known vulnerabilities, and working-tree plus Git-history scans both report `findings=0`.

## Completion Audit Gaps

- [x] Supported site group/model `optionSource` fields use authenticated, manifest-declared production adapters shared by guided creation, MCP, repair, and preflight; unknown sources return `unsupported_capability` without guessing.
- [x] `poolctl run resume` reopens a persisted stale-option checkpoint and applies either a run-only override or a new immutable profile revision after one-node confirmation.
- [x] Production daemon preflight detects newly stale supported remote selections and calls the persisted checkpoint boundary before worker mutation.
- [x] Confirmed profile trigger policies install persistent schedules, including independent GitHub-session stock policy.
- [x] Production `poold` resolves configured local, Sub2API, and custom sinks from each delivery's immutable profile revision and installed manifest.
- [ ] Managed-AI must have a production entrypoint that composes the LLM client with MCP verification/registry lifecycle; Prompt-Pack mode is already reachable through `poolmcp`.
- [ ] Legacy import and diagnostic bundle builders need user-facing operations.
- [ ] Non-fixture worker modes need concrete Playwright and compatibility transport composition behind explicit live-resource gates; both manifests currently advertise fixture mode only.
- [ ] Docker Compose build/up/smoke and the publication decisions remain external gates.

## Phase Gates

### Pre-implementation audit

- [x] Source inventory covers entrypoints, actual flows, reusable tests, coupling, forbidden artifacts, capability matrix, and migration decisions.
- [x] Master implementation plan has passed placeholder, coverage, and type-consistency review.
- [x] Audit and plan commit exists in the new repository (`91b89ec`).

### Phase 0: repository and contracts

- [x] Go, Node, and Python hello workers pass one shared protocol contract suite.
- [x] All eight v1 JSON Schemas validate examples and reject incompatible fixtures.
- [x] Secret and forbidden-runtime-path scan passes on working tree and generated test artifacts.
- [x] No source runtime artifact is present.

### Phase 1: control-plane foundation

- [x] Restart resumes nonterminal work without duplicate output delivery.
- [x] Concurrent lease tests prevent double assignment.
- [x] Outbox retry does not rerun acquisition.
- [x] Immutable profile history remains reproducible after the default pointer changes.

### Phase 2: guided configuration

- [x] Deleted fake sink group pauses and resumes only at destination-group repair.
- [x] Empty optional values stay absent.
- [x] Default profile replacement and revision replay pass.
- [x] Secrets are absent from summaries, SQLite, logs, and diagnostic bundles.

### Phase 3: Node GitHub worker

- [x] Fixture-backed session production returns a normalized session resource.
- [x] Separate OAuth consumption leases and consumes that session.
- [x] Production trigger/stock policy is independent.
- [x] Refresh, login-invalid, suspension/quarantine, and duplicate-email tests pass.

### Phase 4: Python compatibility worker

- [x] API, IMAP, and POP providers pass the same mailbox contract suite.
- [x] OTP wrong-site, old-mail, reused-ID, concurrent-claim, resend, and timeout tests pass.
- [x] Solver manifests advertise only fixture-verified capabilities.
- [x] Each supported panel family has sanitized registration/key fixtures.
- [x] Unknown behavior returns `unsupported_capability` or `manual_required`.

### Phase 5: normalization, sinks, and scheduling

- [x] Both acquisition protocols deliver through the same fake sink/outbox.
- [x] Multiple fake Sub2API instances receive distinct mappings from one profile.
- [x] Upload retry remains independent from acquisition retry.
- [x] Legacy imports are repeatable, deduplicated, read-only, and redacted.
- [x] Manual, random-window, dynamic API, and pool-demand triggers persist decisions and deduplicate through one job-creation boundary.
- [x] Fixture-backed mail-register and gh-session vertical slices prove leases, resource persistence, restart resume, worker events, normalized delivery, and outbox retry.

### Phase 6: AI slots and MCP

- [x] Fixture site yields equivalent verified proposals in Managed-AI and Prompt-Pack modes.
- [x] Declarative connectors produce no code adapter.
- [x] Custom connector scaffolds only missing methods/tests.
- [x] Untrusted evidence cannot inject proposal instructions.
- [x] Unverified proposals cannot install; verified installs can roll back.

### Phase 7: distribution and publication readiness

- [ ] A Docker-capable host proves `docker compose config/build/up`, controller readiness with both workers healthy, and all three fixture jobs end to end.
- [x] Local distribution contracts prove non-root/read-only container definitions, worker health entrypoints, writable data/run boundaries, API readiness, bounded graceful shutdown, and native worker-container wrappers.
- [x] A new user can initialize three runnable fixture profiles without source edits; both protocols complete through the same local outbox in the native integration gate.
- [x] CI covers format, lint, unit/race, contracts, schemas, secret scan, dependency audit, container images, and explicit live-test gating.
- [x] Final working-tree, artifact, build-context, and Git-history scans pass with zero findings.
- [x] License and final publication organization remain explicit owner decisions; no `LICENSE` file was added.

## Current Blockers and Constraints

- Docker CLI is not installed on this machine. Dockerfiles/Compose can be implemented and statically inspected, but the final `docker compose up` gate requires a Docker-capable environment.
- The source Python interpreter lacks `curl_cffi`. The target project will use an isolated dependency environment/container; the source tree will not be modified to compensate.
- Project GitHub organization/module publication path and software license are not yet user-approved. Local implementation can proceed without either publication decision.

## Exact Next Task

Add a production Managed-AI entrypoint that composes a configured LLM client with the existing MCP verification and registry lifecycle while preserving the same immutable proposal request/parser boundary as Prompt-Pack mode. Docker and publication gates remain explicit outstanding work.
