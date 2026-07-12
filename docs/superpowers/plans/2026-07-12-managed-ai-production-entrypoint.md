# Managed-AI Production Entrypoint Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Add a production `poolctl proposal managed` path that resolves an LLM from one immutable profile revision, preserves the shared proposal parser boundary, runs the existing registry verification lifecycle, and installs only with explicit confirmation and approval.

**Architecture:** Extract the registry state transition from the MCP handler into one exported lifecycle function, then compose it from a small `internal/managedai` orchestration service. A database-backed LLM resolver validates the exact profile revision and currently installed LLM manifest before constructing the existing request-scoped `llm.Client`; the CLI owns strict request-file decoding, controller-selected artifact roots, safe output projection, and optional installation intent.

**Tech Stack:** Go 1.26, SQLite, Cobra, JSON Schema 2020-12, existing `internal/llm`, `internal/promptpack`, `internal/mcp`, and `internal/registry` packages.

---

### Task 1: Shared Verification Lifecycle

**Files:**
- Modify: `internal/mcp/verification.go`
- Modify: `internal/mcp/registry_test.go`

- [x] **Step 1: Write the failing lifecycle parity test**

Add a test that creates two equivalent draft proposals, verifies one through an MCP tool and the other through `RunProposalVerification`, and compares the persisted check and proposal state. Add a failed-executor case proving the failed check remains persisted in `draft` state.

- [x] **Step 2: Verify RED**

Run: `go test ./internal/mcp -run 'TestMCPAndDirectVerificationShareLifecycle|TestDirectVerificationPersistsFailedCheck' -count=1`

Expected: build failure because `RunProposalVerification` does not exist.

- [x] **Step 3: Extract the minimal shared function**

Implement:

```go
func RunProposalVerification(
    ctx context.Context,
    registryService *registry.Service,
    verifier VerificationExecutor,
    proposalID string,
    kind registry.CheckKind,
    authorization *registry.LiveAuthorization,
) (registry.Proposal, VerificationExecution, error)
```

The function must validate dependencies/check authorization, load the proposal, execute the verifier, record the check, and return the updated proposal even when `Passed` is false. Keep MCP parameter decoding and `ToolOutput` projection in the handler.

- [x] **Step 4: Verify GREEN**

Run: `go test ./internal/mcp -run 'TestMCPAndDirectVerificationShareLifecycle|TestDirectVerificationPersistsFailedCheck|TestMCPVerificationInstallAndRollbackUseOneRegistryLifecycle|TestFailedVerificationReturnsTypedCodeAndPersistsFailedCheck' -count=1`

Expected: PASS.

### Task 2: Managed Proposal Boundary and Service

**Files:**
- Create: `internal/managedai/request.go`
- Create: `internal/managedai/request_test.go`
- Create: `internal/managedai/service.go`
- Create: `internal/managedai/service_test.go`

- [x] **Step 1: Write strict request-document RED tests**

Define a v1 request document containing proposal ID, subject kind, version, and the existing proposal request without caller-controlled artifact roots. Test controller derivation of exactly one root under `registry/sites`, `registry/connectors`, or `registry/adapters`, and reject unknown fields, trailing JSON, invalid kinds, and escaping identities/versions.

- [x] **Step 2: Verify request RED**

Run: `go test ./internal/managedai -run 'TestParseRequestDocument' -count=1`

Expected: build failure because the package/API does not exist.

- [x] **Step 3: Implement strict decoding and root derivation**

Use `json.Decoder.DisallowUnknownFields`, require one bounded JSON object, validate the derived `promptpack.ProposalRequest` by calling `BuildManagedRequest`, and never accept `allowedArtifactRoots` from disk input.

- [x] **Step 4: Write service RED tests**

Use a recording `llm.Client`, real prompt-pack parser, SQLite registry service, and recording verifier. Prove the completion receives `ProposalDraftSchema`, the fixed offline order is schema/fixtures/contracts/secret-scan, the diff is available, no live probe runs, and installation requires `Install + ConfirmInstall + ApprovalID` together. Mutated request ID/evidence/root/trailing completion data must leave registry/verifier counts at zero.

- [x] **Step 5: Verify service RED**

Run: `go test ./internal/managedai -run 'TestService' -count=1`

Expected: build failure because `Service.Run` does not exist.

- [x] **Step 6: Implement the service**

Compose only:

```text
BuildManagedRequest -> Client.Complete -> ParseProposalDraft -> registry.Create
-> RunProposalVerification x4 -> registry.ShowDiff -> optional registry.Install
```

Return canonical proposal/diff/installation structures but never completion text or resolved configuration.

- [x] **Step 7: Verify GREEN**

Run: `go test ./internal/managedai ./internal/mcp -count=1`

Expected: PASS.

### Task 3: Immutable Profile-Backed LLM Resolver

**Files:**
- Create: `internal/managedai/resolver.go`
- Create: `internal/managedai/resolver_test.go`
- Modify: `catalog/connectors/llm.json`

- [x] **Step 1: Write resolver RED tests**

Test exact revision selection despite a different default profile, installed connector ID/kind/version/schema/capability checks, all four protocol mappings, strict scalar/map/custom-protocol types, and zero secret-resolution calls during construction. Call the resolved client against redirect-safe fixture servers and prove each secret is resolved only for its request.

- [x] **Step 2: Verify RED**

Run: `go test ./internal/managedai -run 'TestProfileClientResolver' -count=1`

Expected: build failure because `ProfileClientResolver` does not exist.

- [x] **Step 3: Extend the manifest schema and implement mapping**

Add `secret_headers`, request/response byte limits, and the documented custom HTTP request/response mapping to the embedded LLM connector. Mark the whole secret-header map secret. Resolve references with `secrets.ParseReference` only; delegate request-time resolution and HTTP hardening to `llm.NewClient`.

- [x] **Step 4: Verify GREEN**

Run: `go test ./internal/managedai ./internal/config ./internal/contracts -count=1`

Expected: PASS.

### Task 4: `poolctl proposal managed`

**Files:**
- Create: `internal/cli/proposal.go`
- Create: `internal/cli/proposal_test.go`
- Modify: `internal/cli/root.go`
- Modify: `cmd/poolctl/main_test.go`

- [x] **Step 1: Write command integration RED tests**

Use a fixture OpenAI-compatible server, exact profile revision, owner-controlled request file, local verification executor with a recording fixed-command runner, and request-scoped secret resolver. Assert verified and explicitly installed results, exact four-check order, no redirect credential forwarding, no resolved secret in stdout/stderr/SQLite/workspace, and zero installation when confirmation or approval is absent.

- [x] **Step 2: Verify RED**

Run: `go test ./internal/cli ./cmd/poolctl -run 'Managed|Proposal' -count=1`

Expected: command-not-found or missing API failure.

- [x] **Step 3: Implement command composition and safe projection**

Add required flags `--profile-revision`, `--request-file`, and `--repository-root`; optional `--max-output-tokens`; and the closed install triple `--install --confirm-install --approval-id`. Read one bounded non-symlink regular request file and emit only proposal identity/state/hash, canonical diff, and optional installation metadata.

- [x] **Step 4: Verify GREEN**

Run: `go test ./internal/cli ./cmd/poolctl ./internal/managedai -count=1`

Expected: PASS.

### Task 5: Documentation, Gates, and Commit

**Files:**
- Modify: `README.md`
- Modify: `docs/ai-slots.md`
- Modify: `docs/config/reference.md`
- Modify: `docs/audit/completion-audit.md`
- Modify: `docs/progress.md`

- [x] **Step 1: Document production behavior and remaining gates**

Document the request-file contract, exact profile revision, four offline checks, absence of automatic live probes, explicit installation triple, supported LLM fields/protocols, safe output, and rollback through existing MCP/registry operations. Mark only the Managed-AI production-entrypoint gap complete; keep legacy operations, non-fixture workers, Docker runtime, license, and publication gates open.

- [x] **Step 2: Run focused and full verification**

Run, in order:

```bash
gofmt -w internal/mcp/verification.go internal/mcp/registry_test.go internal/managedai internal/cli/proposal.go internal/cli/proposal_test.go cmd/poolctl/main_test.go
go test ./internal/mcp ./internal/managedai ./internal/cli ./cmd/poolctl -race -count=1
make clean verify
make test-race
PATH="$(go env GOPATH)/bin:$PATH" make dependency-audit
make release-scan
git diff --check
```

Expected: every command exits 0; Node remains 13/13, Python remains 46/46, all three Worker Protocol contracts pass, dependency audits report no known vulnerabilities, and both working-tree and Git-history scans report zero findings.

- [x] **Step 3: Review and commit only this milestone**

Inspect `git status --short`, `git diff --stat`, the safe CLI output projection, the request/parser call chain, and scan output. Commit with:

```bash
git add README.md catalog/connectors/llm.json cmd/poolctl internal/cli internal/managedai internal/mcp docs
git commit -m "feat: add managed AI proposal entrypoint"
```
