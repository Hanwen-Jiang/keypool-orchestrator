# Live Site OAuth Implementation Plan

**Date:** 2026-07-12
**Status:** Completed
**Reference audit:** `docs/audit/any-auto-register-reference.md`

## Goal

Add an independently triggerable live `site.oauth.consume` path. The path must
lease an already-active GitHub session, retain its exact controller-owned proxy
affinity, complete one manifest-declared new-api GitHub OAuth flow, reconcile
deterministically named keys, normalize one credential per selected group, and
atomically queue all configured sink deliveries through the existing outbox.

This milestone does not create a GitHub session implicitly and does not move
SQLite, registry, proxy selection, profile selection, or sink delivery into the
Node worker.

## Ownership Decisions

- Go validates and projects the installed SiteManifest, selects the immutable
  profile revision, leases the exact session/proxy resources, applies lifecycle
  updates, normalizes credentials, and owns the transactional outbox.
- Node owns only the attempt-local Playwright browser context and its cookie-
  aware `BrowserContext.request` client. It performs the OAuth redirect,
  callback, group validation, and key lookup/create/reveal sequence.
- The controller-owned callback guarantee means Go accepts only a closed,
  installed callback declaration and passes that projection to the attempt.
  The callback HTTP request remains in Node because the target-site cookie jar
  exists only in the attempt-local Playwright context.
- Every selected group is fetched and validated before the first key mutation.
  A missing group is `stale_remote_config`, not a partial success.
- Key names are deterministic from immutable profile/site/group inputs. Lookup
  precedes create, and a post-commit ambiguous response is reconciled by a
  second lookup without choosing a new name.
- Only an explicit GitHub suspension quarantines a session. A login redirect
  updates it to `login_required`; target-site and transport failures do not
  damage the GitHub resource.
- Default tests use injected Playwright/request fakes or loopback services and
  perform no live OAuth, registration, key creation, or sink mutation.

## Task 1: Closed Manifest and Configuration Contract

**Files:**

- Modify: `contracts/schemas/v1/site-manifest.schema.json`
- Modify: `catalog/sites/fixture-site.json`
- Modify: schema/catalog tests and sanitized fixtures
- Modify: `internal/pipeline/github_config.go`

Add optional `oauthConsumption` with the sole v1 adapter
`new-api-github-v1`. It declares a public client ID, fixed endpoint references
for sign-in, state, API callback, current user, group list, key list/create,
and an `{id}` key-reveal path, plus the allowed frontend callback prefix. Go
must cross-check every reference, method, origin, auth method, panel family,
template occurrence, and installed manifest version before leasing a session.

Keep fixture and live OAuth shapes disjoint. Live configuration is projected
from `targetId`, `githubSession`, `sites.<instance>`, `sinks.selected`, and the
installed registry instead of accepting a persisted manifest or endpoint
override.

## Task 2: Node Live OAuth Adapter

**Files:**

- Create: `workers/github-node/src/oauth/playwright-consume.js`
- Expand: `workers/github-node/src/oauth/http-client.js`
- Modify: `workers/github-node/src/oauth/consume.js`
- Modify: `workers/github-node/src/runtime/dependencies.js`
- Modify: `workers/github-node/src/manifest.js`
- Add focused tests under `workers/github-node/test/oauth`

Write RED tests for mode negotiation, exact session/proxy inputs, login and
suspension classification, redirect/origin/state validation, response size and
JSON bounds, stale groups before mutation, deterministic lookup-before-create,
ambiguous create reconciliation, duplicate remote names, reveal failures,
cancellation, and secret/code redaction.

The adapter must reuse the same ephemeral context for GitHub and site requests,
disable automatic redirects, restrict every hop to the declared origins, and
return key bytes only to the existing owner-only artifact writer. It must never
return sink configuration or upload a credential.

## Task 3: Controller Composition and Proxy Affinity

**Files:**

- Create: `internal/pipeline/github_oauth_live.go`
- Modify: `internal/pipeline/github_session.go`
- Reuse: `internal/pipeline/github_proxy.go`
- Add focused Go pipeline tests

Resolve the live target from the job snapshot and installed registry, lease the
exact active session derived from the immutable profile identity, validate its
material and proxy binding, and reacquire the same affinity before dispatch.
Apply only the closed OAuth lifecycle update shapes before typed worker failure
policy. No session production job or fixture fallback may be started.

## Task 4: Atomic Multi-Credential Result

**Files:**

- Modify: `internal/daemon/daemon.go`
- Modify: daemon tests
- Modify: OAuth normalization/delivery composition

Extend `AcquisitionResult` with a batch of credential/delivery inputs while
retaining the single-record fields for existing runners. Validate that exactly
one result form is used and commit the entire OAuth group batch through
`Outbox.EnqueueBatchWith` in one transaction. A validation or delivery-route
error must leave zero credentials and zero deliveries.

## Task 5: Guided Multi-Sink Delivery Projection

**Files:**

- Add a focused profile-to-delivery compiler under `internal/pipeline`
- Modify sink catalog schemas only where a closed delivery mapping is missing
- Modify guided-profile and pipeline tests

Compile every `sinks.selected` instance from the immutable profile and its
installed manifest. Local, Sub2API, custom HTTP, and Any2API mappings must use
their existing closed builders and configured fields; unsupported driver or
credential/provider combinations fail before outbox commit. Render names from
the configured naming template with bounded deterministic site/group values.

## Task 6: Documentation, Ledger, and Full Verification

**Files:**

- Modify: `README.md`
- Modify: `docs/architecture/overview.md`
- Modify: `docs/config/reference.md`
- Modify: `docs/operations/runbook.md`
- Modify: `docs/operations/troubleshooting.md`
- Modify: `docs/audit/completion-audit.md`
- Modify: `docs/progress.md`

Focused gates:

```bash
npm --prefix workers/github-node test
go test ./internal/pipeline ./internal/daemon ./internal/contracts ./internal/config ./catalog -race -count=5
```

Final gate:

```bash
make fmt-check
make lint
make test
make test-race
make test-contract
make build
go run ./cmd/secretscan --path .
git diff --check
```

Docker runtime smoke and license/publication choices remain external gates and
must not be inferred from static build success.

## Completion Evidence

Completed on 2026-07-12. The focused Node OAuth tests and full Node suite pass
with 105/105 cases. The focused controller packages pass five repeated
race-enabled runs; the complete Go suite and complete Go race suite pass;
Python reports 120/120; and all three Worker Protocol runners pass. Format,
lint, schema/contract, build, secret scan, and diff checks pass.

All OAuth tests use injected Playwright/request objects, local script workers,
or existing offline fixtures. They launch no real browser and perform no live
OAuth, key creation, solver request, or sink mutation. Docker Compose runtime
smoke, the repository license, and the final publication organization/module
path remain external gates.
