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
