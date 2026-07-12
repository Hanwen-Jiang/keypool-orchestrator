# Configuration Reference

## System configuration

`poolctl init` creates `<data-dir>/config/system.json`, an owner-only API token,
and the SQLite database. The system document contains only:

| Field | Meaning |
| --- | --- |
| `databasePath` | Absolute SQLite path |
| `apiTokenRef` | Secret reference used by the REST controller |

`KEYPOOL_DATA_DIR` changes the default CLI data directory. `--data-dir` and
`--database` override it for one command.

`poold` accepts:

| Flag | Required | Meaning |
| --- | --- | --- |
| `--database` | yes | SQLite database path |
| `--listen` | with token | REST listen address |
| `--api-token-ref` | with listen | Bearer-token secret reference |
| `--repository-root` | pipeline | Canonical read-only repository root |
| `--run-root` | pipeline | Owner-only artifact root |
| `--fixture-root` | pipeline | Sanitized fixture root |
| `--github-worker` | pipeline | Absolute executable worker path |
| `--compatibility-worker` | pipeline | Absolute executable worker path |
| `--enable-live-workers` | no | Set implemented worker modes to live-capable after dependency readiness; requires pipeline configuration |
| `--poll-interval` | no | Queued-job polling interval, default `500ms` |
| `--recover-only` | no | Recover persisted state and exit |

All five pipeline values must be configured together. Both workers must pass
`initialize` and `health` before `poold` reports ready.

Compose resolves the controller token from
`file:///var/run/keypool/secrets/api-token`. The network-disabled
`keypool-secret-init` service stages `KEYPOOL_API_TOKEN_FILE` there before
`poold` starts; the controller service does not mount `/run/secrets`.

## Worker process and test gates

`poold` does not trust an inherited `KEYPOOL_ENABLE_LIVE_WORKERS` value. It
sets the variable to `0` in both child process environments unless the
`--enable-live-workers` flag is present, in which case it sets exactly `1`.
The Compose entrypoint exposes this as
`KEYPOOL_ENABLE_LIVE_WORKERS=${KEYPOOL_ENABLE_LIVE_WORKERS:-0}` and maps only
the exact value `1`; values such as `true`, `yes`, or `01` remain disabled.
Both separate worker container wrappers apply the same normalization.

GitHub health in the `poold` startup document has this closed projection:

```json
{
  "status": "healthy",
  "enabledModes": ["fixture"],
  "readinessReason": "disabled"
}
```

When the locked Playwright package and executable Chromium are ready under the
explicit gate, `enabledModes` is `["fixture", "live"]` and
`readinessReason` is `ready`. Fixed non-ready reasons include
`playwright_unavailable`, `playwright_version_mismatch`,
`chromium_unavailable`, and `chromium_not_executable`. Paths and arbitrary
health values are never projected.

Compatibility health uses the same closed modes plus an ordered transport
allowlist:

```json
{
  "status": "healthy",
  "enabledModes": ["fixture", "live"],
  "enabledTransports": ["mail-api", "imap", "pop3"],
  "readinessReason": "ready"
}
```

With the process gate off, it reports fixture-only modes, no
`enabledTransports`, and `disabled`. With the gate on but no usable transport,
the fixed reason is `mail_transport_unavailable`. `ready` requires at least one
transport and live mode. Unknown, duplicate, or out-of-order transport values
and inconsistent mode/reason combinations prevent controller startup; worker
paths and arbitrary details are never projected.

This setting is not a live-test authorization. `make test-live` independently
requires exact `KEYPOOL_ENABLE_LIVE_TESTS=1` and non-empty
`KEYPOOL_LIVE_TEST_RESOURCES`. Neither test variable changes worker modes, and
the production flag cannot satisfy either test guard.

## Secret references

Accepted schemes are:

- `env://NAME`
- `file:///absolute/path`
- `keyring://service/account`
- `docker-secret://name`

Secret-shaped profile fields and every value inside `keySecretRefs` must use a
supported reference. Files must be regular, non-symlink, and owner-restricted.

## Profile envelope

All executable profiles contain:

```json
{
  "protocol": "mail-register",
  "run": {
    "targetId": "site-id",
    "jobType": "site.register"
  }
}
```

`run.targetId` and `run.jobType` are defaults for `poolctl run`; explicit CLI
flags take precedence. Profiles without `run.jobType` retain the generic
`acquire` fallback.

## Embedded LLM profile

The guided wizard may leave the embedded LLM unselected. Once an installed
`llm` connector is selected, `protocol`, `base_url`, and `model` are required:

```json
{
  "connectors": {
    "llm": "llm-embedded"
  },
  "llm": {
    "protocol": "openai-compatible",
    "base_url": "https://llm.invalid/v1",
    "model": "fixture-model",
    "headers": {
      "X-Public-Metadata": "fixture"
    },
    "secret_headers": {
      "X-Provider-Token": "env://LLM_PROVIDER_TOKEN"
    },
    "api_key_ref": "env://LLM_API_KEY",
    "timeout_ms": 30000,
    "max_request_bytes": 1048576,
    "max_response_bytes": 1048576
  }
}
```

| Field | Meaning |
| --- | --- |
| `protocol` | `openai-compatible`, `anthropic`, `gemini`, or `custom-http` |
| `base_url` | Absolute HTTP(S) provider base URL without query, fragment, or user info |
| `model` | Provider model identifier |
| `headers` | Optional non-secret header-name/value map |
| `secret_headers` | Optional header-name to secret-reference map; the entire map is redacted in wizard output |
| `api_key_ref` | Optional provider API-key reference |
| `timeout_ms` | Optional request timeout from 100 through 300000 milliseconds |
| `max_request_bytes` | Optional encoded request limit from 1024 through 4194304 bytes |
| `max_response_bytes` | Optional response limit from 1024 through 4194304 bytes |
| `custom_protocol` | Required only for `custom-http`; declarative method/path, request template/bindings, and response pointers |

`custom_protocol.method` is `POST`, `PUT`, or `PATCH`. Bindings map JSON
pointers in `request_template` to `model`, `system`, `messages`,
`max_output_tokens`, or `response_schema`. The response mapping requires
`text_pointer` and may map model, finish reason, input tokens, and output
tokens. Paths and pointers are validated by the existing LLM client.

Profile resolution validates the exact revision and currently installed
manifest without resolving secrets. API keys and secret headers are resolved
separately for each completion request. The HTTP client enforces configured
time/body limits and does not follow redirects.

## Guided profile creation

`poolctl profile create --name <name>` is interactive unless
`--config-json` is explicitly supplied. The guided path reads installed
connector and site manifests from SQLite, then asks for:

1. acquisition protocol;
2. mail address and message connectors plus any installed optional
   proxy/solver/LLM connector;
3. one or more installed sites and sinks;
4. trigger mode;
5. only the configuration fields contributed by those selections.

Static and installed options are displayed with their IDs and snapshot hash.
Array and object answers use JSON syntax. Boolean, integer, and number answers
are parsed into their JSON types. Each selected configuration subtree is
validated against its original manifest JSON Schema with format assertions;
external schema references are rejected rather than fetched.

For a missing manifest `optionSource`, the wizard resolves a snapshot just
before asking that question and caches it for later questions using the same
source. Built-in Sub2API group discovery therefore runs only after that sink's
`base_url` and `admin_key_ref` answers exist. Supported SiteManifest discovery
similarly runs after its declared authentication-reference fields have been
answered. Secret values are resolved for one request only; HTTP has a
10-second ceiling, a 1 MiB response limit, and does not follow redirects.
Undeclared site families, endpoints, response shapes, and adapters fail with
`unsupported_capability` rather than becoming free text.

Before persistence, the CLI writes one complete diff to stderr. Secret
references appear only as their scheme plus a stable fingerprint, and an
interactive terminal disables echo while reading a secret question. Answering
anything other than `y` or `yes` leaves profile history unchanged. Machine
automation may use `--config-json` as the explicit advanced bypass.

After confirmation, the guided path installs one deterministic schedule per
selected site for the immutable revision. `immediate`, `random-window`, `api`,
and `pool-demand` map to `manual`, `random-window`, `dynamic`, and
`pool-demand` policies respectively. Repeating the same confirmed profile
reuses both the content-addressed revision and its schedules. All schedule
definitions are validated before the revision is created and installed as one
transactional batch; a transient batch failure can be retried with the same
answers without duplicating rows.

## Stale-option run repair

Before dispatching a worker, `poold` rebuilds the selected sink/site manifest
questions and compares configured remote option IDs with fresh snapshots. A
missing ID atomically records `preflight -> paused`, a sanitized event, and a
validated one-node checkpoint. `poolctl run resume <run-id>` verifies that
checkpoint against the immutable profile revision and current run snapshot,
refreshes the recorded `optionSource`, and asks only the recorded question.
The mode can be selected interactively or supplied as
`--repair-mode run-only|new-revision`.

A confirmed run-only repair updates only the run's `config` subtree. A
confirmed new-revision repair also creates and selects a new immutable profile
revision while retaining the original. Both paths use checkpoint and run
config compare-and-swap, clear the checkpoint, write a sanitized event, and
return the run to `preflight` atomically. Declining leaves the paused run,
checkpoint, run config, and profile history unchanged. Authenticated REST and
MCP resume operations return a conflict for runs that require this interactive
repair.

## Production sink resolution

Every outbox delivery is resolved with its own `sinkId` and the producing
job's immutable `profileRevisionId`. The exact revision must list that ID in
`sinks.selected` and contain its configuration under `sinks.<instance-key>`.
The installed connector row must have matching identity/version metadata and a
schema-valid sink manifest.

Sink manifests use one closed `implementation.driver` value:

| Driver | Implementation | Connection fields consumed by the resolver |
| --- | --- | --- |
| `local` | `go` | Absolute `directory` |
| `sub2api` | `http` | `base_url`, `admin_key_ref` |
| `any2api` | `http` | `base_url`, `admin_password_ref` |
| `custom-http` | `http` | `endpoint`, optional `auth_ref` |

Multiple Sub2API, Any2API, or custom instances use distinct connector IDs and
profile subtrees while retaining the same driver. Unknown drivers, unselected
sinks, identity/version mismatches, schema violations, relative local paths,
and malformed references fail closed. `encryption_key_ref` remains reserved;
production resolution returns `unsupported_capability` until encrypted local
storage is implemented rather than silently ignoring it.

The resolver consumes connection fields only. The immutable outbox row owns
the delivery mapping selected by the acquisition pipeline. Remote admin/auth
references and the upstream credential are resolved only when the adapter
operation requires them, with a 10-second ceiling, a 1 MiB response limit, and
redirects disabled. Resolved values are never cached in the resolver or
persisted. An Any2API password is resolved only for login; the returned admin
session exists only in the resolved sink for that delivery attempt and may be
refreshed once after a 401.

Resolution occurs after the delivery row is claimed. Malformed or unsupported
configuration records a permanent `dead` delivery and transitions the job to
`failed` after other independent deliveries have been attempted. HTTP 5xx,
transport failures, cancellation, and deadline expiry use `transient_network`
plus `retry_wait`; the daemon keeps polling and retries only the outbox
delivery without rerunning acquisition.

### Any2API delivery mapping

The `sink-any2api` manifest advertises only the pinned, fixture-verified
provider contracts. Its immutable profile subtree requires all three top-level
fields: `base_url`, `admin_password_ref`, and a closed `delivery` object. The
guided profile compiler turns `delivery` into the immutable mapping committed
with each outbox row; the sink resolver consumes only the two connection fields.

`delivery` requires `provider` and `cardinality`. A collection additionally
requires `name_template` plus explicit `activate: true`; the template supports
`{site}`, `{group}`, and `{credential}`. A singleton instead requires
`singleton_policy: merge|replace` and rejects collection fields. These choices
belong to the immutable profile rather than being invented by the acquisition
runner.

The verified provider contracts are:

| Provider | Cardinality | Mapping and remote behavior |
| --- | --- | --- |
| `kiro` | `collection` | Deterministic account ID; credential becomes `accessToken`; a deterministic machine ID is supplied |
| `grok` | `collection` | Deterministic token ID; credential becomes `cookieToken` |
| `cursor` | `singleton` | Credential becomes `WorkosCursorSessionToken=...` in `config.cookie` |
| `chatgpt` | `singleton` | Credential becomes `config.token` |
| `blink` | `singleton` | Credential becomes `config.refreshToken` |

Collection delivery mapping is closed and requires all four fields:

```json
{
  "provider": "kiro",
  "cardinality": "collection",
  "name": "resolved-account-name",
  "activate": true
}
```

The verified Any2API create runtime always activates a new Kiro/Grok item and
may deactivate the prior active item. `activate` therefore accepts only
`true`; there is no inactive-create promise. The controller first performs a
detail lookup at its deterministic target ID and verifies the credential
value. A mismatched occupied ID is fatal rather than creating another random
item.

Singleton mapping is also closed:

```json
{
  "provider": "cursor",
  "cardinality": "singleton",
  "singletonPolicy": "merge"
}
```

`merge` reads the complete known configuration, changes only the credential
field, and verifies the full returned configuration. `replace` explicitly
clears the other known fields before writing. Every retry first compares the
current credential field. A singleton sink cannot represent multiple accounts.
Windsurf and arbitrary provider paths are `unsupported_capability`.

Any2API accepts only the pinned 200/404 response envelopes, JSON media type,
unique object keys, at most 32 JSON levels, and at most 1 MiB. Redirects are
not followed. HTTP 408, 425, 429, 5xx, transport failure, cancellation, and
deadline expiry remain retryable outbox failures. A second 401 after one
re-login is invalid configuration for that attempt; all other unverified
status or payload shapes fail closed.

## Mail-register profile

`mailRegister` fields are:

| Field | Meaning |
| --- | --- |
| `mailboxResourceId` | Lease identity for the mailbox |
| `sourceIdentityRef` | Non-secret provenance identifier |
| `addressSecretRef` | Address secret reference |
| `accountSecretRef` | Site account secret reference |
| `mailFixtureRef` | Relative fixture path for offline execution |
| `siteFixtureRef` | Relative panel-family fixture path |
| `selectedGroupId` | Live or fixture group ID |
| `keyOptions` | Adapter-declared key creation options |
| `apiBaseURL` | Normalized upstream API origin |
| `platform` | Credential platform, such as `openai` |
| `siteVersion` | Installed site version |
| `connectorVersions` | Connector ID to immutable version map |
| `sinkId` | Delivery sink ID |
| `sinkMapping` | Sink-specific groups and mutable fields |

## GitHub-session profiles

Every GitHub task requires an explicit `githubSession.mode`. There is no default
and no live-to-fixture fallback. The fixture bootstrap writes `mode: fixture`;
the guided `gh-session` profile flow writes `mode: live` and asks the production
fields only for that protocol.

Fixture-backed production uses this closed shape:

| Field | Meaning |
| --- | --- |
| `mode` | Exactly `fixture` |
| `sessionId` | Deterministic fixture session resource ID |
| `sourceIdentityRef` | Non-secret identity provenance |
| `emailSecretRef` | GitHub email reference |
| `passwordSecretRef` | GitHub password reference |
| `otpSecretRef` | OTP reference |
| `lifecycleFixtureRef` | Offline lifecycle fixture |

Live production rejects every fixture-only field and uses:

| Field | Meaning |
| --- | --- |
| `mode` | Exactly `live` |
| `sourceIdentityRef` | Durable reserved identity reference |
| `username` | Username bound to the reservation |
| `emailSecretRef` | Attempt-scoped GitHub email reference |
| `passwordSecretRef` | Attempt-scoped GitHub password reference |
| `mailboxResourceId` | Exact controller-owned mailbox resource |
| `otp.providerTask` | Exactly `mail.otp.poll` |
| `browser.headless` | Required Playwright headless flag |
| `browser.locale` | Optional bounded locale; an empty wizard answer remains absent |
| `browser.timezoneId` | Optional bounded timezone; an empty wizard answer remains absent |
| `browser.proxyPolicy` | Exactly `direct`, `optional`, or `required` |
| `browser.proxyProviderId` | Selected controller-owned provider; must exactly match `connectors.proxy` |
| `browser.proxyTags` | Up to 16 unique eligibility tags; valid only with `proxyProviderId` |
| `browser.proxyResourceId` | Legacy exact proxy resource ID |
| `browser.proxySecretRef` | Legacy attempt-scoped URL reference paired with `proxyResourceId` |

`direct` rejects all four provider/tag/legacy fields. Provider selection and the
legacy exact pair are mutually exclusive; legacy fields must appear together,
and tags require a provider. `required` needs either one provider or the exact
legacy pair. `optional` may use either form or remain unconfigured. The
controller resolves `optional` to a complete lease or final `direct` before
browser mutation and never falls back after mutation. Browser configuration is
a closed allowlist and cannot provide executable paths, command arguments,
environment variables, profile directories, origins, URLs, scripts, or
JavaScript.

### Proxy provider connectors

Install exactly one selected provider under `connectors.proxy`; its immutable
configuration is stored under `proxy`. The built-in Go providers are:

| Connector | Required configuration | Runtime behavior |
| --- | --- | --- |
| `proxy-static-secret` | `resources[]` with stable `id`, `url_ref`, `tags`, `site_ids`, and `capacity` | Materializes a bounded inventory from secret references without resolving them globally |
| `proxy-extraction-api` | HTTPS `endpoint`, explicit HTTP allowance, optional `auth_ref`, request/body/TTL bounds, shared tags/sites/capacity | Performs one redirect-free bounded GET, strictly decodes `{"proxies":[{"id","url"}]}`, and caches the validated batch for the declared TTL |
| `proxy-rotating-gateway` | Stable `resource_id`, `gateway_url_ref`, tags/sites, and capacity | Treats one rotating gateway as a logical capacity-bounded resource |

IDs, tags, site lists, capacities, and Bayesian health counters are safe
inventory metadata. SQLite stores only secret references; it never stores a
resolved proxy URL or extraction bearer value. Extraction results are staged as
content-addressed owner-only `0600` files under the run root's
`proxy-secrets` directory. Refresh never overwrites material held by an active
lease, and unreferenced old files are deleted only after related leases release.

Selection filters the exact provider, required tags, `github.com` eligibility,
expiry, cooldown, and declared capacity. Successful browser use may reset the
failure streak. Only an explicitly proxy-attributable failure may increment
failure health and start exponential cooldown; registration, site, OTP,
challenge, and worker failures are otherwise neutral. Production persists the
selected logical resource as `proxyAffinityRef`; verification and refresh
renew that exact affinity and never select a replacement or fall back to direct.

The guided mail boundary exposes three separate AddressSource connectors. A
selected connector contributes only its own fields; choosing one mode never
asks for another mode's endpoint, domain, template, or pool reference:

| Connector | `source` | Mode-specific configuration |
| --- | --- | --- |
| `mail-address-static-pool` | `static-pool` | Owner-managed `pool_ref`; pool identities remain secret material rather than profile values |
| `mail-address-catch-all-domain` | `catch-all-domain` | Catch-all `domain` and a bounded `local_part_template` containing `{random}` |
| `mail-address-allocation-api` | `allocation-api` | Allocation URL/method and the declarative response address path |

All three declare unique `allowed_domains` plus a `retrieval_providers` object.
The object must contain exactly one entry for every allowed domain, with no
extra domains, and every value must equal the immutable profile's selected
`connectors.mail-message` ID. A catch-all domain must itself be in that map.
The profile planner enforces this cross-connector proof after collecting the
manifest fields and before confirmation. Custom address connectors that do not
declare this built-in shape retain their own schema contract.

The worker process gate must advertise `live` before this shape can dispatch.
The controller then reserves the identity, leases the exact mailbox, and
acquires the final proxy binding. OTP is delayed until the browser requests it through the
attempt-local broker; the browser worker cannot poll mail directly. Production
`poold` constructs the compatibility OTP provider only with explicit live
enablement. It requires the immutable profile to select exactly one installed
mail-message connector under `connectors.mail-message`, with that connector's
schema-valid configuration under `mail.message`:

| Connector | `source` | Transport configuration | Authentication |
| --- | --- | --- | --- |
| `mail-message-api` | `mail-api` | `api` request/response mapping and hard bounds | Optional `auth_ref`; templates may use only `{address}` and `{auth}` |
| `mail-message-imap` | `imap` | Explicit host, port, `implicit` or `plain`, folder, timeout, message and byte limits | Required `auth_ref`; mailbox address is the login name |
| `mail-message-pop3` | `pop3` | Explicit host, port, `implicit` or `plain`, timeout, message and byte limits | Required `auth_ref`; mailbox address is the login name |

The selected connector ID must match `source`, exactly one transport object is
allowed, and unknown fields fail before worker dispatch. API redirects are
disabled; accepted statuses, pages, response bytes, messages, fields, and
polling are bounded by the declarative catalog schema. `allow_insecure_http`
must be explicit. IMAP does not infer STARTTLS, and neither IMAP nor POP3
guesses a host, port, folder, TLS mode, or credential.

Before browser dispatch, the provider captures and persists one mailbox
snapshot bound to the job, attempt, profile revision, identity, mailbox lease,
and OTP purpose. The broker-triggered poll receives that snapshot plus a
bounded list of all durable prior message claims, including released resources.
Only a deterministic `mail-message` claim and exact owner-only OTP artifact are
accepted. Worker/process failures remain typed, and no API/IMAP/POP3 or fixture
fallback is attempted.

Live GitHub production may select exactly one solver connector under
`connectors.solver`. With no selection, the controller does not issue a
challenge broker capability and observed challenges remain manual. The built-in
verified matrix is deliberately narrow:

| Connector | Provider/type matrix | Browser/proxy rule |
| --- | --- | --- |
| `solver-documented-api` | `2captcha`: Turnstile, hCaptcha, Tencent; `yescaptcha`: Turnstile, hCaptcha | Solver must be `providerless`; browser must be `direct` |
| `solver-local-supervised` | Turnstile only | `providerless` with a direct browser, or `required` with the exact browser proxy lease |

Remote configuration requires same-origin create, poll, and cancel endpoints,
explicit timeout/poll/body bounds, an optional token reference, and exact
`proxy_policy: providerless`. HTTP is rejected unless
`allow_insecure_http` is explicitly enabled. Requests use bounded
`curl_cffi`, do not follow redirects, retain one remote task identity, and
attempt one cancel cleanup after a post-create cancellation or failure.

Local configuration requires fixed absolute non-symlink executable and config
paths, an owner-restricted config file, bounded readiness/shutdown/poll/restart
settings, and exact `providerless` or `required` policy. The process is not
started during profile decoding or browser startup; it starts only when the
classified page requests its first supported solve. With `required`, the
controller resolves the browser proxy reference once before mutation and gives
the same bytes and lease identity to Node and the local solver. The solver never
selects inventory or reads a proxy file.

The browser sends only a versioned observed challenge shape. It removes URL
query/fragment data, accepts closed site-key metadata, and applies a returned
token once to the standard response input. FunCaptcha, unsupported types,
missing handlers, incomplete metadata, and a challenge still present after
application produce `manual_required`; there is no retry through another
solver, proxy mode, fixture, or direct connection. Solution artifacts are
owner-only, consumed immediately, and deleted without following symlinks.

Live worker lifecycle results may create or update active material, retain a
login-required session, or quarantine suspension. The controller applies the
closed resource update before typed terminal policy. A manual challenge is
persisted as `worker.manual-required`; it is not a stale-option wizard repair.
Fixture and live fields remain disjoint, and there is no live-to-fixture fallback.

OAuth consumption is independently triggerable and keeps fixture and live
configuration disjoint. Fixture mode uses this closed shape:

| Field | Meaning |
| --- | --- |
| `mode` | Exactly `fixture` |
| `oauthFixtureRef` | Offline site/OAuth fixture |
| `selectedGroupIds` | Required installed group IDs |
| `keySecretRefs` | Worker input name to secret reference map |
| `connectorVersions` | Connector ID to immutable version map |
| `sinkId` | Delivery sink ID |
| `sinkMapping` | Sink-specific delivery mapping |

Live `site.oauth.consume` reuses the exact `mode: live` production shape above;
it does not accept `oauthFixtureRef`, `keySecretRefs`, a persisted endpoint, or
a client-ID override. The job target comes from `run.targetId`, and the same
immutable revision supplies:

- `sites.selected` plus `sites.<instance>.selected_groups` and every declared
  key option;
- `naming.key_template`, rendered from immutable profile/site/group values;
- every entry in `sinks.selected` and its schema-valid instance configuration.

The session identity is derived from that revision and
`sourceIdentityRef`, so consumption leases only the already-active session
produced for the same immutable revision. It never starts production implicitly.
If the session has `proxyAffinityRef`, the controller must renew that exact
logical resource; it does not select another proxy or fall back to direct.

The installed SiteManifest must expose `panelFamily: new-api`, include
`github-oauth`, and carry the sole v1 `oauthConsumption.adapter` value
`new-api-github-v1`. Go cross-validates the installed version, public client ID,
callback prefix, unique endpoint references/methods, and the single `{id}`
reveal template, then sends Node only that closed projection and the selected
groups. Site key-option schemas, option-discovery credentials, and evidence are
not worker inputs. Node retains the attempt-local cookie jar, while Go owns the
callback declaration and lifecycle/result validation.

All selected remote groups are validated before the first key mutation. The
worker performs deterministic lookup-before-create and re-lists after an
ambiguous create response. It writes one bounded stable artifact ID per group;
the controller normalizes one credential per group and atomically commits the
complete credential/delivery batch for all selected sinks. A route or batch
validation failure leaves no partial outbox batch.

The explicit `GitHubSessionModeMigration` may upgrade a legacy schema only when
the old production-fixture or OAuth-fixture shape is complete and unambiguous.
Mixed, incomplete, or live-like mode-less data is rejected instead of guessed.

## Connector manifests

The canonical fields are defined by
`contracts/schemas/v1/connector-manifest.schema.json`. Every manifest declares
`schemaVersion`, `connectorId`, `kind`, `version`, `implementation`,
`capabilities`, `configSchema`, `secretFields`, and `healthCheck`. Optional task
schemas describe worker-backed capabilities. Sink manifests additionally
require the closed driver/type pair documented above; non-sink manifests may
not declare a sink driver.

Built-in configuration fields are declared under `catalog/connectors`. They
cover LLM protocol/base URL/model/public and secret headers, timeout/body
limits, key reference, and custom HTTP mapping; mail address
allocation and retrieval mapping; proxy lease/release; solver capability and
token reference; local, Sub2API, Any2API, and custom sinks; and profile trigger
policy.
Those JSON Schemas are authoritative for required, optional, enum, range,
secret, and live-option constraints.

## Site manifests

The SiteManifest schema requires origins, panel family, registration state,
auth methods, OTP stage and sources, challenges, endpoints, key options,
optional probes, and evidence. It may additionally declare the closed
`oauthConsumption` block described above. `catalog/sites/fixture-site.json` is
the complete offline example, including a `new-api-github-v1` declaration.

`optionDiscovery` is optional and closed. The currently supported declarations
are:

| Source | Adapter | Authentication | Response |
| --- | --- | --- | --- |
| `groups` | `new-api-session-groups` | Complete Cookie header value from `credentialField`, plus the numeric `new-api-user` value from `identityField` | `{"success":true,"data":{...}}` group map or list |
| `models` | `openai-bearer-models` | Bearer credential from `credentialField` | OpenAI-compatible `{"data":[{"id":"..."}]}` list |

Each declaration names an existing GET entry under `endpoints` and explicitly
selects `origin: site` or `origin: api`. Its relative profile fields must exist
under `keyOptions`; `credentialField` must end in
`_ref` and is always treated as secret even if UI metadata omits that marker.
Model discovery needs a pre-existing bootstrap API key and does not create
one. Option IDs/names that contain control characters, exceed their bounds, or
reflect resolved authentication material are rejected. At daemon preflight,
only option sources that have a selected value in the exact run snapshot are
queried, and each source is queried once even when several questions share it.

## Schedules

Manual CLI and authenticated REST triggers share the same idempotent boundary.
Persistent schedules support:

- `manual`: persisted policy metadata for explicit CLI runs.
- `dynamic`: persisted `enabled` state for authenticated API triggering. The
  REST trigger must match the revision, site target, protocol, and job type of
  an enabled dynamic schedule; missing, disabled, or mismatched policies are
  rejected before job creation.
- `random-window`: `minimumDelay`, `maximumDelay`, `concurrency`, and optional
  `quietHours` with `start`, `end`, and `timeZone`.
- `pool-demand`: site execution `target_id` plus a distinct sink
  `inventoryTargetId`, `minimumUsable`, `target`, `lookahead`, `burstCap`,
  `snapshotWindow`, `concurrency`, and `stockPolicy` (`automatic`, `manual`,
  or `disabled`). Inventory counts are isolated by both sink and site.

GitHub production uses a separate `github-session-stock` target and
`github.session.produce` job type. Its `manual`, `random-window`, and
`pool-demand` modes are independent from `site.oauth.consume`. Random-window
production checks usable session resources at each due window and advances
without producing when the configured stock target is already satisfied.

## REST API

`GET /healthz` and `GET /readyz` are unauthenticated probes. The following
routes require `Authorization: Bearer <value>`:

- `POST /v1/runs` with an `Idempotency-Key` header
- `GET /v1/runs/{id}`
- `POST /v1/runs/{id}/resume`

Requests reject unknown fields, multiple JSON values, bodies above 1 MiB, and
operations exceeding the bounded request timeout.
