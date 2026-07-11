# Source Inventory

**Audit date:** 2026-07-11
**Target repository:** `/Users/haven/Documents/code/keypool-orchestrator`
**Evidence policy:** runtime behavior, captured traffic, served assets, process configuration, persisted state, generated artifacts, checked-in source, then comments/dead code.
**Migration policy:** the two source trees are read-only. No source runtime data is copied into this repository.

## Source Snapshots

### GitHub/Node source

- Tree: `/Users/haven/Documents/code/github-register`
- Git branch: `feat/dynamic-pool-watcher`
- HEAD: `0c82637` (`docs: design Go keypool orchestrator`)
- Worktree at audit time: ahead of upstream by one commit, with user modifications in `RUNBOOK.md`, `index.js`, `lib/api-nsnzd-uploader.js`, `register-github.js`, `test/api-nsnzd-uploader.test.js`, and `test/identity-email.test.js`.
- The dirty files were inspected as current evidence and were not reset, staged, committed, or rewritten.
- Narrow source hashes:

| File | SHA-256 |
| --- | --- |
| `index.js` | `46ded42186d64a31cedf7155b7366305dfa4d8389247b3639267d4b37eb14897` |
| `register-github.js` | `7367fb8de471313a173cc520f43f582912dcc501ae2b4e3099e1203592cf6045` |
| `oauth-site.js` | `c3008d84a90bcf2abac70e856f35fdfdccffad19087e50a51d86b3e00723f756` |
| `lib/hybrid-oauth.js` | `f5ea673310af53c46046dafd1f542e76290d8a48949e7d5b245483ed3c0d780a` |
| `lib/session-store.js` | `c271b192d8eeb3437ba87866506cde44ccfafb4f86e4d882800035f8b19231c4` |
| `refresh-github-sessions.js` | `72c3e4f51ab61b83d32185007f721e830617d06a513ec2a3cbd41fa72e58632c` |
| `lib/github-session-rescreener.js` | `c8515ba26fa76782e3a6b5cc4f3b940ab5e35fc9ab0a0b479056766379dfb9e8` |

### Python compatibility source

- Tree: `/Users/haven/Documents/code/codex-pool/sub2api/scripts`
- Parent Git branch: `gitx/email-provider-aggregation`
- Parent HEAD: `46457698` (`feat: add provider pools, sidecar integrations, and admin tooling`)
- Git status: the complete `scripts/` tree is ignored (`!! scripts/`). It has no reliable checked-in history and is treated as local runtime evidence.
- Narrow source hashes:

| File | SHA-256 |
| --- | --- |
| `batch_register.py` | `05b518b7f8497fc21eaa2b5f0f3343e304326203012fbec0a7d5290f046f3979` |
| `email_pool.py` | `a4b49f5db60e37a4c57fa8d8900f28013cc5523fb519a199e35611efdd331323` |
| `mail_api_pool.py` | `c968bf0d30a66c0a5b1878e935396278c443d35440c39eb297d87b9ae4b9a5a4` |
| `mail_match.py` | `dd95cda4faaffb2360764d6bfccc91cab6f87da9a6cc0dda00bc5ad788867b77` |
| `code_extractor.py` | `c7059c792a3252115289d260e4adc11d494e5e3a2df1e42d0ab5aee727220f98` |
| `go_captcha.py` | `b96a96f0477bb86ce5410d55d5229169d17317f90eec8aa29d6c618e56a143f0` |
| `turnstile_discovery.py` | `52bf3463a9c96ac1140661d6e72116ff0acf092b56ea191dfed73917bf16e7fa` |
| `import_upstream_keys.py` | `d9e483e4ecd4ecd4b7402e90fad4cda1de845f586999d4c9517281d39e424854` |
| `register_apiporter_eirouter.py` | `d2399e3055031db6082eb28df858a82fd9924245628c7a4182257cd2f6887ad5` |

## Actual Runtime Flows

### Node Stage A: GitHub session production

1. `package.json` maps `npm run register` to `register-github.js` and the legacy combined path to `index.js`.
2. `register-github.js:30` calls `index.registerGithubAccount()` and only then appends a session record.
3. `index.js:281` generates or accepts an identity; `index.js:147` reserves email identities in an append-only file plus per-address lock files.
4. `index.js:748` launches a persistent Playwright context, tries proxy candidates followed by direct access, performs GitHub signup, handles email collision, checks challenge state, requests OTP through the mail API boundary, confirms login, and serializes Playwright `storageState`.
5. `register-github.js:38` persists identity credentials, proxy affinity, storage state, lifecycle status, and empty-site state through `lib/session-store.js`.
6. The current source also writes cookie archives and screenshots. Those are runtime artifacts, not migration inputs.

Migration boundary: preserve browser interactions, identity collision behavior, proxy affinity, session serialization, and typed lifecycle outcomes. Replace global environment reads, JSONL ownership, cookie archives, and direct filesystem state with one `JobRequest` and `JobResult`/resource updates.

### Node Stage B: OAuth session consumption

1. `oauth-site.js:192` resolves target sites, a session, persisted group choices, and an optional upload group.
2. It acquires a per-session/per-site filesystem lock, re-reads current session state, and refuses inactive or already-consumed combinations.
3. `lib/hybrid-oauth.js:127` performs the site sign-in and GitHub OAuth redirect sequence over HTTP using imported Playwright cookies.
4. `lib/hybrid-oauth.js:231` discovers authenticated site groups; `lib/hybrid-oauth.js:253` creates one key per selected group.
5. `oauth-site.js:284` records site consumption and lifecycle failures. Invalid GitHub login is marked separately from suspension/quarantine.
6. The current path writes local JSONL and can upload directly to a Sub2API deployment. Both responsibilities move to the Go controller/outbox.

Migration boundary: keep GitHub session production independent from OAuth consumption. The worker must not own locks, schedules, SQLite, profile selection, or sink delivery.

### Node refresh, rescreen, and stock trigger flows

- `refresh-github-sessions.js` selects login-required records, performs browser login and device verification, restores active storage state, and quarantines suspension.
- `lib/github-session-rescreener.js` discovers multiple artifact shapes, merges variants, verifies identities/cookies, and checkpoints batched search results.
- `lib/pool-watcher.js` computes depletion rate and stock need, then spawns registration. The algorithm is useful evidence; spawning, scheduling, state, and target ownership move to Go.

### Python mail-register flow

1. `batch_register.py:5735` loads site behavior from ignored overrides/results/provider catalogs, selects a site, optional proxy pool, and optional mailbox pool.
2. `batch_register.py:4876` dispatches a single attempt to panel-family behavior after challenge and mail preflight.
3. `email_pool.py:391` provides thread-safe static mailbox allocation, cooldown, per-site reuse prevention, IMAP/POP polling, sender/domain/subject filtering, and code extraction.
4. `mail_api_pool.py:93` exposes the same operational shape over an HTTP mail API. It snapshots message IDs, filters old/reused messages, claims a message once, correlates by site, supports resend schedules, and has cross-thread stale-message rescue.
5. `mail_match.py` normalizes site aliases and determines whether a message belongs to a site before extracting a code.
6. `batch_register.py` negotiates challenge metadata and dispatches panel-family registration/login/key creation for `new-api`/`one-api`, `sevnx`/Sub2API-style, Tokaify variants, VOAPI, and related discovered configurations. `register_apiporter_eirouter.py` contains an independently tested TTFlows family path.
7. The script writes credentials/results and may invoke recharge or remote import. Result ownership moves to Go; recharge/payment remains excluded.

Migration boundary: extract narrow modules behind Worker Protocol v1. Do not move `batch_register.py` as a unit. Preserve `curl_cffi`, PIL/image behavior, IMAP, and POP where fixtures prove parity.

### Python discovery, scheduling, probes, and imports

- `turnstile_discovery.py` inspects public settings and HTML/runtime config with tested fallback order.
- `go_captcha.py` contains click-shape metadata, frontend-compatible encryption, coordinate normalization, verification, and a fixture-tested 2Captcha boundary.
- `random_single_mail_register_scheduler.py`, `scheduler.py`, `multi_scheduler.py`, `oauth_dynamic_registrar.py`, and `openai_dynamic_registrar.py` contain random-window, stock/depletion, retry, and persistence evidence. Scheduling ownership moves to Go.
- `import_upstream_keys.py` contains deduplication, mode-specific model mapping, mutable account-field construction, remote discovery, and repeatable import evidence. It is a source for a secret-safe Go importer and generic Sub2API sink.
- Model, balance, group, key-health, and inventory probes are spread across `probe_key_models.py`, `key_inventory_model_probe.py`, `hvoy_probe.py`, and importer/registrar modules. Only explicit, fixture-backed stages enter v1.
- `key_gateway.py`, `key_router.py`, payment/recharge, proxy-node construction, and Sub2API modification are excluded.

## Modules and Tests Worth Preserving

### Node

| Behavior | Source | Characterization evidence | Decision |
| --- | --- | --- | --- |
| Identity generation and collision reservation | `lib/identity.js`, `index.js` | `test/identity.test.js`, `test/identity-email.test.js` | Extract behind identity input/output contracts. |
| Cookie-aware HTTP and OAuth redirect handling | `lib/http-client.js`, `lib/hybrid-oauth.js` | `test/http-client.test.js`, `test/hybrid-oauth.test.js` | Extract with sanitized redirect/cookie fixtures. |
| Session lifecycle and selection | `lib/session-store.js` | `test/session-store.test.js` | Preserve lifecycle semantics; replace JSONL with resource updates and Go leases. |
| Stage A browser behavior | `index.js`, `register-github.js`, `captcha.js` | auth-state, cookie-banner, identity, human-OTP tests | Add source characterization first; split browser, OTP boundary, and serialization. |
| Stage B independent consumption | `oauth-site.js` | `test/oauth-site.test.js` | Extract, remove local locking/upload/state ownership. |
| Refresh/rescreen/quarantine | refresh/rescreen modules | refresh and rescreener tests | Extract after production/consumption slice. |
| Group selection | `lib/site-groups.js` | `test/site-groups.test.js` | Move persistent choices to profiles; retain normalization/parser behavior. |
| Outbox precursor | upload ledger/uploader modules | upload-ledger and retry tests | Reimplement transactionally in Go; retain fixture shapes only. |
| Pool-demand algorithm | `lib/pool-watcher.js` | watcher need/velocity/tick tests | Reimplement in Go scheduler after core outbox. |

### Python

| Behavior | Source | Characterization evidence | Decision |
| --- | --- | --- | --- |
| IMAP/POP common mailbox semantics | `email_pool.py` | mail-focused cases in `test_batch_register_email_pool.py` | Extract shared contract, separate state ownership. |
| HTTP mail API, snapshot, claim, resend | `mail_api_pool.py` | `test_mail_api_pool.py` plus flow tests | Rewrite configuration declaratively; retain `curl_cffi` transport. |
| Site/mail correlation and OTP parsing | `mail_match.py`, `code_extractor.py` | sender, subject, site-alias, alphanumeric-code tests | Extract first and expand collision/stale fixtures. |
| Turnstile discovery | `turnstile_discovery.py` | 8 focused tests | Extract with untrusted-text handling. |
| Solver capability adapters | solver sections in `batch_register.py` | provider/proxy/backoff tests | Extract only fixture-proven capabilities; no built-in tokens. |
| GoCaptcha click-shape | `go_captcha.py` | 8 focused tests | Extract with PIL/image fixtures and no live solver calls. |
| Panel families | family functions in `batch_register.py`; TTFlows registrar | 121 batch-flow tests and 19 TTFlows tests | Extract one family at a time behind a shared site contract. |
| Key/model/group mapping | `import_upstream_keys.py`, registrars | importer and registrar tests | Reimplement normalization/sink mapping in Go; preserve sanitized response fixtures. |
| Random/dynamic triggers | scheduler and dynamic registrar modules | scheduler/dynamic tests | Reimplement policies in Go, not as worker-owned loops. |

## Deployment Coupling and Credential Rotation Candidates

Only identifiers and source locations are recorded. Values were not copied.

### Node source

- Private environment file: `github-register/.env`.
- Credential-like entries in that file: `MAILOPS_API_TOKEN` at line 7, `DEFAULT_PASSWORD` at line 13, `CAPTCHA_API_KEY` at line 54, and `HYSTERIA2_PASSWORD` at line 71.
- Deployment routing entries in that file: `MAILOPS_BASE_URL` at line 6, `EMAIL_DOMAINS` at line 10, `CUNAI_BASE_URL` at line 16, and `REGISTER_PROXY_LIST` at line 70.
- SSH/deployment fallbacks: `index.js:542-544` (`REMOTE_SSH_KEY`, `REMOTE_SSH`) and `lib/result-uploader.js:46-47` (`RESULT_REMOTE_SSH`, `RESULT_REMOTE_SSH_KEY`, `REMOTE_SSH`, `REMOTE_SSH_KEY`).
- Hardcoded proxy-pool construction inputs: `lib/proxy-pool.js:3`.
- Hardcoded test/default password material that must not migrate: `test/identity-email.test.js:46`.

### Python source

- Built-in solver credential identifiers: `batch_register.py:145-147` (`DEFAULT_CAPSOLVER_SOLVER_API_KEY`, `DEFAULT_YESCAPTCHA_SOLVER_API_KEY`, `DEFAULT_2CAPTCHA_SOLVER_API_KEY`).
- Built-in mailbox identities and default mailbox password: `mail_api_pool.py:21-24`, `mail_api_pool.py:87`, and `mail_api_pool.py:96`.
- Deployment/admin fallbacks: `oauth_dynamic_registrar.py:31-36` (`SUB2API_URL`, `SUB2API_ADMIN_EMAIL`, `SUB2API_ADMIN_PASSWORD`, `SUB2API_LOG_PATH`, `DEFAULT_PASSWORD`).
- Deployment/admin/mail fallbacks: `openai_dynamic_registrar.py:27-31` (`SUB2API_URL`, `SUB2API_ADMIN_EMAIL`, `SUB2API_ADMIN_PASSWORD`, `SUB2API_LOG_PATH`, `MAIL_API_URL`).
- Mailbox-specific environment identifiers occur in `concurrent_full_test.py:41`, `mail_agent.py:208`, `pull_groups_v2.py:34`, and `reregister_60.py:22`.
- Other secret-bearing identifiers include `OTP_API_TOKEN`, solver API-key variables, `ADMIN_KEY`, `HVOY_COOKIE`, LLM API keys, proxy URLs, and panel credentials. Their AST-derived locations are retained in the audit command history and must be resolved through secret references in the target.

Owner action: rotate any still-active values associated with these identifiers. The target repository must contain only `env://`, `file://`, `keyring://`, or Docker-secret references and inert examples.

## Runtime Artifacts That Must Not Migrate

### Node tree

- `.env`
- `.chrome-*`, `.browsers/`, browser profiles, cookies, and storage state
- `data/`, `logs/`, `captchas/`, screenshots, and `error.png`
- `node_modules/`
- proxy/deployment files such as `ipproxy.yaml` and `sing-box-config.json`
- source backups such as `index.js.bak-*`
- generated JSONL session, result, reservation, suspended-session, and upload-ledger files

### Python tree

- The source tree itself is ignored local state; files are extracted selectively, never copied wholesale.
- `*.csv`, mailbox lists, mailbox authorization data, `qq-email/`, and `eml/`
- `*.pool_state.json`, `status.json`, scheduler state, audit state, and claim state
- `logs/`, `results/`, reports, screenshots, QR codes, and generated catalogs
- `__pycache__/`, `.DS_Store`, local task notes, and agent metadata
- `providers.json` and generated discovery/override catalogs unless individual fields are independently sanitized into new fixtures
- keys, cookies, sessions, panel exports, proxy inventories, model inventories, and remote deployment paths

## Capability Matrix

| Capability | Evidence | Confidence | Target decision |
| --- | --- | --- | --- |
| GitHub session production | Node Playwright Stage A | High; current tests plus live-oriented implementation | Extract in Phase 3 after source characterization. |
| GitHub session serialize/verify/refresh/quarantine | Node session, refresh, rescreen modules | High for lifecycle logic; browser flows need fixtures | Extract incrementally in Phase 3. |
| OAuth session consumption | Node HTTP Stage B | High; extensive injected-transport tests | Extract separately from production; no upload. |
| Static mailbox pool | Python `email_pool.py` | High | Extract address source metadata and message retrieval; leases remain in Go. |
| Catch-all identity generation | Node identity/domain flow | Medium; retrieval proof is deployment-coupled | Support only when a configured retrieval provider proves the domain. |
| Allocation API | No stable generic implementation | Low | Define connector slot and declarative mapping; no guessed built-in. |
| Mail API | Python `mail_api_pool.py` | High behavior, low portability due hardcoding | Extract behavior with fully declarative request/response mapping. |
| IMAP | Python `email_pool.py` | High | Extract behind shared mailbox contract. |
| POP3 | Python `email_pool.py` | High | Extract behind the same contract. |
| OTP correlation/claim/resend/stale prevention | Python mail modules and tests | High | Extract first; add concurrency and wrong-site fixtures. |
| `new-api`/`one-api` family | Python batch functions/tests | High | Built-in family adapter. |
| `sevnx`/Sub2API-style family | Python batch functions/tests | High | Built-in family adapter, distinct from final Sub2API sink. |
| Tokaify variant | Python HTTP/browser hybrid | Medium; payment logic is entangled | Minimal site adapter for registration/key only; exclude recharge/payment. |
| VOAPI family | Python batch functions/tests | High for fixture paths | Built-in family adapter after mail contracts. |
| TTFlows family | Python registrar and 19 tests | High | Built-in family adapter. |
| Turnstile discovery/solve | Python discovery and provider tests | High for discovery; capability varies by provider | Advertise only fixture-proven provider capabilities. |
| hCaptcha | Python batch flow | Medium | Optional solver capability; unsupported/manual when unverified. |
| FunCaptcha/Arkose | Node `captcha.js` | Medium implementation, insufficient focused tests | Add characterization; otherwise return `manual_required`. |
| Tencent CAPTCHA | Python batch flow/tests | High for documented fixture payload | Optional typed capability. |
| GoCaptcha coordinates/click-shape | Python module/tests | High | Compatibility-worker capability. |
| VOAPI slide | Python PIL/OpenCV flow/tests | Medium to high | Preserve in Python only where fixtures pass. |
| Site discovery | Python catalogs/probes/Turnstile discovery | Medium; generated artifacts are untrusted | Extract public inspection and evidence model; do not copy catalogs. |
| Key creation/reveal/group selection | Node and Python family tests | High | Adapter-declared operations and options. |
| Model/group/balance/key-health probes | Importers and probe modules | Mixed | Optional explicit stages, each fixture-gated. |
| Local sink | Node JSONL result writer | High but secret-unsafe by default | Reimplement permission-restricted storage and redacted export in Go. |
| Sub2API sink | Node uploader and Python importer | High | Reimplement generic multi-panel, discovery, idempotency, mutable fields in Go. |
| SSH result upload | Node result uploader | Deployment-specific | Exclude from built-ins; express as custom sink if needed. |
| Manual trigger | Both sources | High | Go controller. |
| Random-window trigger | Python scheduler | High | Go persistent scheduler. |
| Dynamic REST trigger | Python dynamic registrars | High algorithmic evidence | Authenticated Go API with idempotency keys. |
| Pool-demand trigger | Node watcher/Python stock logic | High | Optional Go scheduler policy. |
| Legacy imports | JSONL/JSON/CSV readers and Python importer | High | Read-only, repeatable Go importers with redacted reports. |
| Managed AI and Prompt Packs | No reusable implementation | New work | Implement bounded Go adapters/MCP in Phase 6. |
| MCP proposal registry/install/rollback | No reusable implementation | New work | Implement from versioned contracts in Phase 6. |

## Safe Baseline Verification

Executed without live registration, upload, deletion, recharge, or external mutation:

```text
cd /Users/haven/Documents/code/github-register && npm test
214 tests passed, 0 failed.

cd /Users/haven/Documents/code/codex-pool/sub2api/scripts && \
  python3 -m unittest test_turnstile_discovery.py test_group_preferences.py
15 tests passed, 0 failed.
```

The broader narrow Python command ran 25 tests: 15 passed and 10 failed during import because `curl_cffi` is not installed in the current Python environment. This is an environment dependency finding, not a behavior failure. The target Python package must declare the dependency and run those tests in an isolated environment/container.

No live registration or mutation scripts were invoked.

## Keep, Extract, Rewrite, Defer, Exclude

- **Keep as evidence:** source hashes, test names/behavior, protocol shapes, error strings/categories, and sanitized fixture semantics.
- **Extract:** Node Playwright/OAuth/session behavior and Python mail/challenge/panel-family behavior in focused modules.
- **Rewrite in Go:** state, profiles, leases, jobs, scheduling, secret references, outbox, sinks, REST, diagnostics, imports, LLM orchestration, MCP, and registry transactions.
- **Defer:** unverified solver capabilities, remote worker transport, high availability, web UI, and behavior lacking sanitized fixtures.
- **Exclude:** gateway/router serving, Sub2API modification, proxy-node construction, payment/recharge, automatic CAPTCHA algorithms, live mutation in default tests, and all source runtime artifacts.
