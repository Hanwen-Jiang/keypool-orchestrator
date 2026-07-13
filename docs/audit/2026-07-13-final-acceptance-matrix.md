# Final Acceptance Matrix

**Date:** 2026-07-13  
**Candidate implementation:** `df6185b` plus the refreshed distribution
evidence recorded in this audit
**Authority:**
`/Users/haven/Documents/code/github-register/docs/goal-prompts/2026-07-11-build-go-keypool-orchestrator.md`

This is the live final-acceptance audit. The older
`docs/audit/completion-audit.md` remains an immutable point-in-time audit of
`b190fe7`; findings closed after that commit are not reopened merely because
they remain in the historical document.

`Closed` means the requirement has implementation plus fresh executable
evidence at the appropriate boundary. `Accepted boundary` means the objective
explicitly permits the narrower fixture/declarative behavior and the product
fails closed outside it. `Owner decision` means no technical implementation
choice may be made without the repository owner's answer. `Owner deferred`
means the owner explicitly chose to omit the item from the initial source
publication while keeping the formal release boundary closed.

## User-Reachable Runtime Evidence

| User boundary | Decisive evidence | Status |
| --- | --- | --- |
| Docker startup | On the dedicated `keypool-docker` Lima VM, a clean-volume `docker compose up -d --build --wait` left the network-disabled initializer at `Exited (0)` and the UID/GID `1000:1000` controller healthy. Startup reported both stdio workers healthy in fixture mode. See `docs/audit/2026-07-13-docker-compose-runtime-smoke.md`. | Closed |
| First-use fixture flow | Real `poolctl init --non-interactive --fixture` created three independently runnable profiles. `fixture-mail`, `fixture-github-production`, and `fixture-github` all succeeded; the two normalized protocols produced two credentials, two delivered local outbox rows, mode-`0600` records/markers, and zero active leases. | Closed |
| Guided configuration | Real interactive `poolctl profile create --name runtime-guided-audit` installed revision `profile-revision-130fb3ee87b863038da4aae316746c127d599cbc0fae14f0b9fd3c151ad57ae7` and one manual `mail-register/site.register` schedule. The diff showed only an `env://#...` fingerprint; the environment-variable identifier was not rendered, and SQLite retained only the secret reference. A real flag-free `poolctl run --profile runtime-guided-audit` inferred the sole target/job type; the uninstalled live site adapter failed only that job with a typed outcome while `poold` remained healthy. | Closed |
| MCP operations | Real `poolmcp` stdio against the Compose SQLite database negotiated MCP `2025-06-18`, identified server `keypool-orchestrator`, listed exactly 18 required tools, and executed `run.inspect` against a persisted terminal run with a fixed redacted projection and content hash. | Closed |
| Repeated acquisition isolation | Repeating fixture mail, GitHub production, and OAuth consumption first exposed resource/outbox conflicts that stopped `poold`. TDD now classifies only deterministic resource-create and outbox-idempotency conflicts as fixed `fatal` job outcomes. Real recovered runs reached `failed`, a later queued job was processed, and `poold` remained healthy; infrastructure errors retain restart recovery semantics. | Closed |
| Native plus separate worker containers | Native `poold` accepts explicit GitHub/Python worker commands. Fresh `make container-build` from implementation commit `0cf0fd9` produced controller `sha256:27daf71f94b99edae152ba8f1d812159f6966cecc041f802f2261304054b472b`, GitHub worker `sha256:c34d3fdd3745611e5264395213fe96e648c2c69b67c6505bfb779761c8ad4514`, and compatibility worker `sha256:a001ae3c359bea7fb5918016220278a60b1538ca46ed44731285ccba7e75d2cd`. Each worker image passed read-only, network-disabled `health`, Worker Protocol initialization, and protocol health for `keypool.worker/v1`; Compose recreated the same controller image with both bundled workers healthy in fixture mode. | Closed |
| Public source publication | GitHub repository `Hanwen-Jiang/keypool-orchestrator` was created as `PUBLIC`. Its default branch is `main`; GitHub API and `git ls-remote` both resolved initial publication commit `55f4471d8ded5fd950ff8f14ddbe04b5fb64a35d`, and the remote `go.mod` is user-readable. Implementation candidate `df6185b7b3d6bbd69760dc3655db29fa8f4c0fca` passed GitHub Actions run `29223401136`. | Closed |

## Objective Matrix

| Goal requirement | Implementation and verification evidence | Status |
| --- | --- | --- |
| Read-only source inspection and migration decisions | `docs/audit/source-inventory.md` records entrypoints, runtime flows, reusable tests, deployment coupling by identifier, excluded artifacts, capability decisions, and safe characterization commands for both source trees. | Closed |
| `any-auto-register` architecture reference | `docs/audit/any-auto-register-reference.md` pins `lxf746/any-auto-register` at `388204810e80553616fa7b7d6a7518dc0626b05f`. Local solver lifecycle, proxy provider kinds, Any2API mappings, runtime/catalog boundaries, and callback composition were adapted behind controller-owned leases, workers, and the transactional outbox; AGPL code and unsafe fallbacks were not copied. | Closed |
| Project-level `superpowers` disablement | Root `AGENTS.md` prohibits every `superpowers:*` skill and `.codex/config.toml` disables `superpowers@openai-curated`. Existing `docs/superpowers/**` design/plan records remain unchanged and authoritative historical artifacts. | Closed |
| Clean multi-language repository and task runner | Independent Git repository, Go module, Node package, Python package, root Makefile, format/lint/test/schema/scan/audit/build/container targets, inert examples, and CI are checked in. | Closed |
| Eight v1 schemas and Worker Protocol v1 | The eight required schemas live under `contracts/schemas/v1`; Go, Node, and Python black-box workers share JSON-RPC 2.0 stdio negotiation, health, capabilities, execute, cancel, events/results, deadlines, artifacts, redaction, and typed failure contracts. | Closed |
| SQLite control-plane foundation | Migrations cover registry, immutable profiles/default pointer, jobs, attempts, events, artifacts, generic/proxy leases, credentials, outbox, schedules, proposals/install history, imports, identities, and schema versions. Explicit state/CAS, recovery, bounded retry, and typed terminal/manual policy have race tests. Writable connections begin immediate transactions before read snapshots, transition CAS is the first statement, and deterministic plus 20-way stress regressions prevent `SQLITE_BUSY` from escaping as a domain result. | Closed |
| Resumability, leases, and outbox separation | Restart recovery interrupts active attempts, releases leases, resumes nonterminal state, and never reacquires after a committed outbox boundary. Generic resources are single-lease; proxy resources alone honor declared capacity. Sink retries never rerun acquisition. Repeated deterministic conflicts now terminate only their job. | Closed |
| Secret references, logs, and diagnostics | Persistent config accepts only `env://`, `file://`, `keyring://`, or `docker-secret://` references. Resolution is request-scoped; files are owner-only; structured logs dynamically redact exact values; diagnostic bundles use bounded whitelist projections and mode `0600`. | Closed |
| Guided CLI and immutable profiles | `poolctl init`, connector/site install, guided or explicit profile create/list/default, run, and resume are user-reachable. Manifest schemas drive questions for mail, sites, sinks, proxies, solvers, LLMs, key options, mappings, and triggers. Static pool, catch-all domain, and allocation API have separate address manifests, and every allowed domain maps exactly to the selected message connector. Confirmation atomically commits the immutable revision and schedules; a manual run derives a unique schedule target/job type or requires an explicit target for multiple sites. | Closed |
| Remote option discovery and one-node repair | Authenticated Sub2API groups, new-api groups, and OpenAI-compatible models use closed manifest-declared adapters. Preflight persists a versioned checkpoint before mutation; CLI resume refreshes and repairs only the missing node as run-only or a new immutable revision. REST/MCP cannot bypass interactive wizard repair. | Closed |
| Trigger policies | Manual, random-window, dynamic API, and pool-demand decisions persist through one idempotent trigger boundary. GitHub production has a separate stock schedule and inventory target from OAuth consumption. | Closed |
| Node GitHub worker | Fixture and guarded live modes keep session production/verify/refresh separate from site OAuth consumption. Playwright stays in Node; the controller owns identities, OTP brokerage, proxies, leases, persistence, schedules, and uploads. Duplicate-email, invalid-login, suspension/quarantine, refresh, proxy affinity, challenge, and cleanup paths are tested. | Closed |
| Python mail compatibility | Declarative API, IMAP UID/FETCH, and POP3 UIDL/RETR transports share snapshot/correlation/claim semantics. Real stdio loopback slices cover wrong site, old mail, reused IDs, concurrent claim, resend/timeout, cancellation, malformed responses, and strict no-fallback behavior. | Closed |
| Panel families and direct mail registration | Sanitized fixtures and contracts cover `new-api`, `sevnx`, `voapi`, `ttflows`, and the verified non-payment Tokaify subset. The v1 normalized end-to-end `mail-register` acceptance remains fixture-backed for site mutation, as required by the objective; unknown/live-unverified site behavior returns `unsupported_capability` or `manual_required`. | Accepted boundary |
| Solvers | Remote capability is fixture-gated to `2captcha:{turnstile,hcaptcha,tencent}` and `yescaptcha:{turnstile,hcaptcha}`. The supervised local solver advertises verified Turnstile behavior, uses an authenticated attempt-local Unix socket and the controller's exact proxy lease. CapSolver, FunCaptcha solving, coordinates/slide mutation, fallback, and arbitrary mappings remain unadvertised. | Accepted boundary |
| Controller-owned proxy pool | Static-secret, bounded extraction-API, and rotating-gateway providers resolve to leased inventory with tags, site eligibility, capacity, expiry, cooldown, health, and exact session affinity. URLs remain request-scoped; required mode never falls back to direct access. | Closed |
| Credential normalization and optional probes | Both protocols schema-normalize to `UpstreamCredential`. Model, group, balance, and key-health probes are explicit bounded stages whose failure policy cannot discard or expose the acquired credential. | Closed |
| Local, Sub2API, Any2API, and custom sinks | Each outbox row resolves the exact immutable profile plus installed manifest. Multi-panel Sub2API, custom HTTP, and reference-informed Any2API Kiro/Grok/Cursor/ChatGPT/Blink mappings use request-scoped secrets, no redirects, lookup-before-upsert, strict responses, and independent retries. Unverified Windsurf is not advertised. | Closed |
| Local storage and legacy import | Local records/markers are mode `0600`; redacted export omits material. Confirmed JSONL/JSON/CSV imports are read-only, content-addressed, repeatable, deduplicated, atomically queued into the normal outbox, and emit sanitized reports. | Closed |
| Managed AI and Prompt Pack parity | OpenAI-compatible, Anthropic, Gemini, and documented custom HTTP adapters produce one validated proposal shape. `poolctl proposal managed` and Prompt Pack preparation share the immutable request/parser/verification boundary; untrusted evidence is data-only and cannot select tools or paths. | Closed |
| MCP discovery/scaffold/verification/registry/operations | All 18 required namespaced tools publish closed schemas. Declarative-first drafting, minimal missing-method scaffolding, fixed verification, explicit live-probe approval, approved install, immutable pointer history, and rollback are implemented. Unverified proposals cannot install. | Closed |
| Distribution, docs, and CI | Docker/Compose, native binaries, separate worker containers, CLI-first README, config/architecture/authoring/AI/migration/operations/troubleshooting/backup/security/contribution/release docs, inert `.env.example`, and explicit live-test CI gating are present. GitHub Actions run `29223401136` passed format, verify, explicit secret scan, race, cross-language contracts, dependency audit, history scan, and all three image builds; mutation-capable live tests remained gated off. The release workflow calls one tested gate that rejects a missing/empty `LICENSE`, the placeholder module, and any path outside `github.com/<organization>/keypool-orchestrator`. | Closed |
| Offline and secret-safe defaults | Default tests use fixtures, injected services, or loopback only. Live registration, solver mutation, and remote sink writes require separate explicit process/test gates and resources. Working tree, untracked artifacts, build context, and reachable Git history are scanned without printing matches. | Closed |
| Software license | The owner approved an initial public source publication without a license. No `LICENSE` file exists, and the tested publication gate continues to reject formal release candidates until one is selected. | Owner deferred |
| Final GitHub module path | The module is `github.com/Hanwen-Jiang/keypool-orchestrator`, matching the authenticated personal GitHub publication target and the tested required path shape. | Closed |

## Remaining Formal Release Input

Local implementation and runtime acceptance are closed, and the owner has
authorized a simple public source push to the selected personal repository.
Formal release candidates remain intentionally blocked until a software
license is selected and the other governance choices in `docs/release.md` are
finalized.
