# Worker Protocol v1

**Protocol identifier:** `keypool.worker/v1`

Worker Protocol v1 is the local capability boundary between the Go controller and
language-specific workers. It uses JSON-RPC 2.0 over stdio. The controller owns
configuration, persistence, profiles, schedules, leases, normalized credentials,
and sink delivery. A worker owns only the execution of accepted tasks and files it
creates beneath the assigned run directory.

## Framing

- Each frame is one UTF-8 JSON-RPC 2.0 object followed by LF. Readers may accept
  CRLF, but writers emit LF.
- A frame is at most 4 MiB excluding the line delimiter.
- JSON-RPC batch arrays are not supported.
- The controller assigns positive integer request IDs. Workers echo the exact ID.
- Worker stdout contains protocol frames only. Sanitized human diagnostics go to
  stderr and must not be required to interpret a task result.
- A malformed, oversized, unterminated, or non-`2.0` frame is a transport failure.
  The controller stops using that worker process and applies the persisted job
  recovery policy.

## Initialization

`initialize` is the first request after process start. No other request is valid
until initialization succeeds.

Controller request:

```json
{
  "jsonrpc": "2.0",
  "id": 1,
  "method": "initialize",
  "params": {
    "protocolVersions": ["keypool.worker/v1"],
    "controller": { "id": "poold", "version": "0.1.0" },
    "maxFrameBytes": 4194304
  }
}
```

Worker response:

```json
{
  "jsonrpc": "2.0",
  "id": 1,
  "result": {
    "protocolVersion": "keypool.worker/v1",
    "manifest": {
      "schemaVersion": "v1",
      "workerId": "hello-go",
      "workerVersion": "0.1.0",
      "protocolVersions": ["keypool.worker/v1"],
      "capabilities": [
        { "name": "hello.echo", "version": "v1", "modes": ["fixture"] }
      ],
      "taskSchemas": {
        "hello.echo": {
          "request": "https://schemas.keypool-orchestrator.invalid/tasks/hello-echo-request.json",
          "result": "https://schemas.keypool-orchestrator.invalid/tasks/hello-echo-result.json"
        }
      }
    }
  }
}
```

The worker selects exactly one version offered by the controller and also listed
in its manifest. If no version overlaps, it returns JSON-RPC error `-32001` and
does not accept work. The controller validates the manifest against
`worker-manifest.schema.json` before dispatch.

Every task schema has exactly one same-named capability. Every capability
advertises at least one unique mode. The controller selects one explicit mode
for a dispatch and requires the same value in `JobRequest.config.mode`. After
initialization it verifies the exact task, task schema, capability, and mode
before sending `execute`. A missing capability or unsupported mode is a
pre-accept failure and is never silently replaced with another mode.

## Requests

### `health`

`health` accepts an empty object and returns:

```json
{
  "status": "healthy",
  "checkedAt": "2026-07-11T12:00:00Z",
  "details": { "mode": "fixture" }
}
```

`status` is `healthy`, `degraded`, or `unhealthy`. Health checks do not perform
registration, upload, deletion, payment, or any other external mutation.

### `capabilities`

`capabilities` accepts an empty object and returns the worker's current
`capabilities` array and `taskSchemas` map using the same shapes as
`WorkerManifest`. The controller revalidates this response so dependency drift
cannot silently enable unverified behavior.

### `execute`

`execute` params are a complete `JobRequest`. The worker validates protocol,
task type, deadline, run directory, required leases, resolved non-secret config,
transient secret names, and the explicit `config.mode` before accepting. A
worker executes only a mode it currently advertises for that task; in
particular, `live` never falls back to `fixture`.

An accepted request receives this response before any notification for the
attempt:

```json
{
  "jsonrpc": "2.0",
  "id": 2,
  "result": { "accepted": true }
}
```

`accepted: false` means the worker performed no task mutation. An accepted
attempt emits zero or more `event` notifications and exactly one terminal
`result` notification. `jobId` and `attemptId` must match the request on every
notification. Workers reject a simultaneously active duplicate `attemptId`.

The worker event loop remains able to process `cancel` while an attempt is
running. A worker may serialize execution internally when its manifest or health
details state a capacity of one, but it cannot block protocol reads.

### `cancel`

`cancel` params contain `attemptId` and an optional sanitized reason:

```json
{
  "jsonrpc": "2.0",
  "id": 3,
  "method": "cancel",
  "params": {
    "attemptId": "attempt-example-001",
    "reason": "deadline exceeded"
  }
}
```

Cancellation is idempotent. An active or already-cancelling attempt returns
`{"accepted":true}`. An unknown or already-terminal attempt returns
`{"accepted":false}`. An accepted cancellation ends with one `result` whose
status is `cancelled`, unless a terminal result had already been emitted.

## Notifications

### `event`

`event` params validate against `job-event.schema.json`. Sequence numbers begin
at one and increase strictly within an attempt. Events are progress and sanitized
diagnostic records; they are not a persistence or secret channel.

```json
{
  "jsonrpc": "2.0",
  "method": "event",
  "params": {
    "schemaVersion": "v1",
    "jobId": "job-example-001",
    "attemptId": "attempt-example-001",
    "sequence": 1,
    "stage": "hello.running",
    "timestamp": "2026-07-11T12:00:01Z",
    "severity": "info",
    "message": "fixture task started",
    "artifacts": []
  }
}
```

### `result`

`result` params validate against `job-result.schema.json`. A result is the only
terminal worker message for an accepted attempt. Duplicate results, a result
before the execute acknowledgement, a non-monotonic event, or mismatched job and
attempt IDs are protocol violations.

Task-specific outputs remain inside the `outputs` array. Resource lifecycle
changes remain inside `resourceUpdates`. Workers do not write global state or
create sink deliveries.

## Deadlines and Cancellation

- `JobRequest.deadline` is an RFC 3339 UTC timestamp.
- The controller and worker both enforce the deadline.
- When the deadline or caller context ends, the controller sends `cancel` with a
  fresh request ID and keeps the attempt registered during a bounded cancellation
  grace period.
- The worker stops initiating new task operations, releases attempt-local
  handles, and emits a `cancelled` result.
- Network libraries, browsers, mailbox polling, and solver polling receive the
  remaining deadline rather than independent unbounded timeouts.
- A process crash is not a `fatal` result. It is a transport interruption that the
  controller records before deciding whether the persisted stage is resumable.

## Artifact Containment

- The controller creates a unique `runDirectory` before dispatch.
- Workers create files only beneath that directory and return relative artifact
  paths using `JobEvent.artifacts` or `JobResult.diagnostics.artifactRefs`.
- Absolute artifact references, `..` traversal, and symlink escapes are rejected.
- Workers use restrictive permissions for sensitive artifacts. The controller
  decides retention, export, and diagnostic-bundle inclusion.
- Browser profiles, cookies, mailbox messages, keys, solver payloads, and raw
  credentials are sensitive and are never ordinary diagnostic artifacts.

## Transient Secrets and Redaction

`JobRequest.transientSecrets` contains only the minimum resolved values needed by
one attempt. Secret references stay in persistent configuration; resolved values
exist only for dispatch.

Workers must:

- never echo transient secret values in a response, `event`, `result`, artifact,
  stderr log, exception, command-line argument, environment dump, or diagnostic;
- register every non-empty transient secret with the attempt redactor before any
  operation can fail;
- replace exact secret occurrences with `[REDACTED]`, matching longer overlapping
  values first;
- avoid persisting transient secrets or retaining them after the terminal result;
- return secret-bearing acquired output through the controller's designated
  transient output boundary, never through logs or global files.

The controller applies a second redaction pass before persisting worker messages.
Secret field names may be retained for diagnosis; secret values may not.

## Error Categories

Typed task errors use exactly one stable category:

- `transient_network`: bounded retry/backoff without configuration repair.
- `stale_remote_config`: pause at the exact invalid option checkpoint and refresh
  remote choices.
- `invalid_config`: reject before mutation and identify the invalid field and
  allowed constraint.
- `unsupported_capability`: stop rather than guessing an adapter or solver path.
- `manual_required`: preserve a resumable manual checkpoint.
- `fatal`: terminal task failure with sanitized diagnostics and no automatic
  replay.

JSON-RPC errors describe transport/request failures, not task outcomes. Standard
JSON-RPC codes retain their meanings. Worker-specific codes are:

```text
-32001 incompatible protocol
-32002 initialize required
-32003 duplicate active attempt
-32004 unsupported task type
-32005 invalid job request
```

After execute acceptance, expected task failures use a terminal `JobResult` and
one of the six categories rather than a JSON-RPC error response.

## Process End

EOF before a terminal result is an interrupted attempt. The controller records
the last validated event and uses persisted workflow state to decide resume. A
worker never infers that a missing response authorizes replay, upload, or resource
reuse.
