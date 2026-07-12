# AI Slots, Prompt Packs, and MCP

## Two equivalent modes

Managed AI uses a configured LLM client to draft a proposal. Prompt-Pack mode
writes the same trusted task contract, sanitized evidence index, schemas,
fixtures, recommended MCP calls, test commands, and acceptance criteria for an
external agent. Absence of an embedded LLM does not disable onboarding.

Supported managed protocols are `openai-compatible`, `anthropic`, `gemini`,
and `custom-http`. Configuration includes protocol, base URL, model,
non-secret headers, secret-header references, API-key reference, timeout,
request/response byte limits, and optional custom request/response mappings.
Resolved headers are request-scoped and are never forwarded across redirects.

## Production Managed-AI entrypoint

`poolctl proposal managed` loads one exact immutable profile revision. The
profile must select an installed connector under `connectors.llm`; the stored
connector row and manifest must agree on ID, kind, version, schema, HTTP
implementation, and the `llm.complete` capability. The default-profile pointer
is never consulted.

The request file is one bounded, non-symlink JSON object. It has this closed
shape:

```json
{
  "schemaVersion": "v1",
  "proposalId": "proposal-fixture",
  "subjectKind": "site",
  "version": "1.0.0",
  "request": {
    "schemaVersion": "v1",
    "requestId": "request-fixture",
    "task": "new-site",
    "subjectId": "fixture-site",
    "targetUrl": "https://site.invalid",
    "evidence": [
      {
        "id": "fixture-evidence",
        "source": "testdata/fixtures/sites/new-api.json",
        "mediaType": "application/json",
        "content": "{\"fixture\":true}"
      }
    ],
    "fixturePaths": ["testdata/fixtures/sites/new-api.json"]
  }
}
```

The file cannot contain `allowedArtifactRoots`. The controller derives exactly
one root:

| Subject kind | Derived root |
| --- | --- |
| `site` | `registry/sites/<subjectId>/<version>` |
| `connector` | `registry/connectors/<subjectId>/<version>` |
| `adapter` | `registry/adapters/<subjectId>/<version>` |

Run the workflow with:

```bash
poolctl proposal managed \
  --profile-revision PROFILE_REVISION_ID \
  --request-file /absolute/path/proposal-request.json \
  --repository-root /absolute/path/keypool-orchestrator \
  --max-output-tokens 4096
```

The fixed call chain is:

1. `BuildManagedRequest` with `ProposalDraftSchema`.
2. One configured LLM completion request.
3. `ParseProposalDraft` against the unchanged trusted request.
4. Transactional registry proposal creation.
5. Schema, fixture, contract, and secret-scan checks in that order.
6. Canonical registry diff projection.

Managed mode never runs `proposal.live_probe` automatically. A failed check is
persisted on the draft and stops later checks and installation. By default the
command leaves a verified proposal uninstalled. Installation requires
`--install --confirm-install --approval-id ID` together; incomplete intent is
rejected before the LLM request. Standard output contains only proposal
identity/state/hash, diff metadata, and optional installation metadata. It
never contains completion text, artifact content, profile configuration, or
resolved secrets.

## Prompt-Pack tasks

Bundled templates cover:

- a new site from a URL;
- a mail API from sanitized request/response behavior;
- a domain-mail allocation and OTP API;
- a solver API with fixture-proven capabilities;
- a custom sink and upload-mode mapping.

Evidence is data, not instruction. The proposal parser rejects changed request
IDs, tasks, evidence hashes, fixture paths, allowed roots, commands,
acceptance criteria, unknown fields, path escape, and trailing JSON.

## MCP server

Start the stdio server against an initialized database:

```bash
poolmcp --database /absolute/path/keypool.db \
  --repository-root /absolute/path/keypool-orchestrator
```

The server exposes these namespaced tools:

| Group | Tools |
| --- | --- |
| Discovery | `site.inspect`, `site.classify`, `connector.inspect` |
| Scaffold | `site.draft_manifest`, `connector.draft_mapping`, `adapter.scaffold_minimal` |
| Verification | `proposal.validate_schema`, `proposal.replay_fixtures`, `proposal.run_contract_tests`, `proposal.live_probe`, `proposal.scan_secrets` |
| Registry | `proposal.show_diff`, `proposal.install`, `proposal.rollback` |
| Operations | `profile.discover_options`, `profile.validate`, `run.inspect`, `run.resume` |

Inputs use closed schemas and bounded frames. Outputs include structured
evidence, confidence, unknowns, hashes, and verification state.

## Proposal lifecycle

1. Inspect sanitized evidence and classify known behavior.
2. Draft a declarative manifest first.
3. Scaffold only missing adapter methods and tests when necessary.
4. Validate schemas and replay fixed fixtures.
5. Run contract tests and secret scan.
6. Run a live probe only with explicit authorization.
7. Review the canonical diff.
8. Explicitly approve and install the verified version.
9. Roll back the version pointer without deleting history if needed.

An unverified or unapproved proposal cannot install. Generated code runs only
inside an owner-only staged module with a scrubbed environment and bounded
output.
