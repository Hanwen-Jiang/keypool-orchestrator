# Connector Authoring

## Start with a manifest

Use a declarative ConnectorManifest or SiteManifest whenever the required
behavior fits an existing worker or panel family. Code adapters are reserved
for missing behavior that cannot be expressed by a manifest.

Validate a connector before installation:

```bash
poolctl connector add KIND --manifest-json "$(cat connector.json)"
```

Validate a site in the same way:

```bash
poolctl site add https://site.invalid --manifest-json "$(cat site.json)"
```

The CLI checks the v1 JSON Schema and rejects a manifest whose ID, kind, URL,
or version does not match the requested installation.

## Connector contract

A ConnectorManifest includes:

- stable `connectorId`, `kind`, and semantic `version`;
- implementation type and optional endpoint;
- advertised capabilities and task types;
- a closed configuration schema;
- JSON Pointer paths for every secret field;
- a bounded health task.

Sink connectors additionally declare a closed `implementation.driver`:
`local` requires `type: go`, while `sub2api`, `any2api`, and `custom-http`
require `type: http`. The driver selects reviewed controller code; arbitrary
driver names, manifest-selected hooks, and sink drivers on non-sink connectors
are schema-invalid. Install separate connector IDs for separate panel
instances.

Advertise only capabilities proven by sanitized fixtures. Unknown behavior
must return `unsupported_capability`; interactive work must return
`manual_required` with a resumable checkpoint.

Minimal connector slots are:

| Kind | Required operations |
| --- | --- |
| Mail | acquire/release mailbox, snapshot, poll messages |
| Sink | health, discover options, idempotency lookup, upsert credential |
| Solver | capabilities, create, poll, cancel |
| Site | only unsupported registration/auth/key methods |

## Site option discovery

Do not infer that a group or model endpoint is anonymous. A supported
SiteManifest declares `optionDiscovery`, references an existing GET endpoint,
selects its `site` or `api` origin, and names one fixed adapter.
`new-api-session-groups` reads a complete Cookie
header value through `credentialField` and a numeric user ID through
`identityField`; `openai-bearer-models` reads a bootstrap API-key reference.
The referenced profile fields belong in `keyOptions`. `credentialField` must
end in `_ref`; the controller forces the generated question to be secret even
when `x-keypool-ui.secret` is omitted.

The controller resolves credentials only for the request, wipes the resolved
buffer, limits response size and time, refuses redirects, and rejects option
text that reflects authentication or contains terminal control characters.
New families, authentication schemes, or response envelopes require sanitized
HTTP fixtures and a new closed adapter value. Do not use arbitrary
manifest-selected headers, JSON paths, or code hooks to bypass that review
boundary.

## Live GitHub OAuth site contract

A site can opt into the reviewed live consumption path only with
`panelFamily: new-api`, `authMethods` containing `github-oauth`, and
`oauthConsumption.adapter: new-api-github-v1`. The declaration contains a
public GitHub client ID, one callback path prefix, and unique references to
existing sign-in, state, callback, current-user, group-list, key-list,
key-create, and key-reveal endpoints. Methods are fixed by role, and the reveal
path contains exactly one `{id}` placeholder.

The controller validates the currently installed manifest/version and projects
only those fields to Node. It does not project discovery secret references,
evidence, arbitrary headers, or the SiteManifest key-option schema. Node uses
one attempt-local Playwright context for the fixed GitHub authorize origin and
the declared site origin. Callback paths must match the declared path boundary,
with exactly one `code` and one matching `state`; automatic redirects remain
disabled.

Every configured group must be observed before any key create. Deterministic
names are looked up before create and reconciled by a second lookup after an
ambiguous response. New panel families, OAuth providers, authorize origins,
callback envelopes, or key APIs require a new reviewed adapter and sanitized
fixtures; they are not free-form manifest extensions.

## Worker-backed implementation

Workers use newline-delimited JSON-RPC 2.0 over stdio. They must implement
`initialize`, `health`, `capabilities`, `execute`, and `cancel`, then emit
ordered `event` and one terminal `result` notification. Do not write logs to
stdout; stdout is reserved for protocol frames.

Each execution receives a deadline, absolute owner-only run directory,
resolved non-secret config, transient secret inputs, and resource leases. A
worker must not own global config, schedules, SQLite, or sink delivery.

Run the shared suite against a worker command:

```bash
go run ./cmd/contracttest --worker "path/to/worker"
```

## HTTP custom sink v1

The custom sink sends a POST envelope with `schemaVersion`, `operation`, and
`params`. Supported operations are `health`, `discover`, `lookup`, and
`upsert`. Responses contain the same schema version, `ok: true`, and a result
object. Only the public credential allowlist is forwarded; the resolved key is
request-scoped and is wiped after the call.

Its manifest uses `implementation.driver: custom-http`. The profile subtree
contains the endpoint and optional authentication reference; the committed
delivery row supplies the per-delivery mapping and idempotency key.

## Any2API sink family

`implementation.driver: any2api` selects controller-owned code, not a
manifest-provided path or JSON mapping language. Its profile subtree requires
`base_url`, `admin_password_ref`, and one closed `delivery` object. That object
selects one of Kiro/Grok collection or Cursor/ChatGPT/Blink singleton behavior;
the controller compiles it into the immutable per-credential outbox mapping.

Collection IDs are derived from the delivery idempotency key and reconciled by
detail lookup before create. Because the verified server always activates a new
collection item, profile `delivery` must include `name_template` and explicitly
consent with `activate: true`. Singleton delivery must choose
`singleton_policy: merge|replace` and cannot include collection fields; adding
another singleton provider requires separately pinned endpoint, request,
response, and replacement-semantics fixtures.

Do not add provider names, endpoints, field pointers, authentication schemes,
or response envelopes as free-form manifest options. Extend the closed driver
only after sanitized fixtures prove lookup, write, ambiguous-response recovery,
401 reauthentication, and cardinality. The current contract deliberately does
not advertise discovery or Windsurf.

## Verification checklist

1. Schema validation passes for valid and rejected examples.
2. Fixture replay covers success, cancellation, typed failures, and stale
   remote options.
3. The shared protocol or connector contract passes.
4. Artifact paths remain within the run directory and owner-only.
5. Secret scanning reports zero findings.
6. Any live probe is separately authorized and uses disposable resources.
7. Installation is an explicit, atomic, versioned action with rollback.

See `docs/prompt-packs` for new-site, mail API, domain-mail API, solver, and
custom-sink onboarding templates.
