# Docker Compose Runtime Smoke

**Date:** 2026-07-13
**Candidate base:** `6928574`
**Host:** dedicated `keypool-docker` Lima VM; the repository mount is read-only
inside the VM and the unrelated `netlab` VM was not changed.

## Environment

| Component | Value |
| --- | --- |
| Lima | 2.1.3 |
| Docker Engine | 29.6.1, rootless |
| Docker Compose | 5.3.1 |
| Buildx | 0.35.0 |
| Architecture | `aarch64` |
| VM resources | 4 CPU, 6 GiB RAM, 20 GiB disk |

The Playwright base image resolved and pulled at the Dockerfile-pinned digest
`sha256:5b8f294aff9041b7191c34a4bab3ac270157a28774d4b0660e9743297b697e48`.

## Build And Startup Gate

The following commands ran from a clean Compose volume baseline:

```bash
docker compose config --quiet
docker compose build --no-cache
docker compose down --volumes --remove-orphans
docker compose up -d --wait
docker compose ps -a
docker compose exec -T poold poolctl health --url http://127.0.0.1:8080
```

The final no-cache build completed with image manifest list
`sha256:4dd528f67a8a89e42eb17c791b77ef461476adf4ea7052a37e2b97f204a3944f`.
`keypool-secret-init` exited `0`; `poold` ran as `1000:1000`, was healthy, and
mounted only the data and run volumes. The staged API token was owned by
`1000:1000` with mode `0400`. Startup reported both GitHub and compatibility
workers `healthy`, with fixture mode enabled and the live process gate disabled.
The final project had exactly the explicit `keypool-data` and `keypool-run`
named volumes; the image declares no implicit volumes that could create an
anonymous mount for the one-shot service.

A separate clean project used a previously absent image tag and port `18080`
to replay the README's combined `docker compose up -d --build --wait` command.
Compose built the shared image first, the initializer exited `0`, the
controller became healthy, and the temporary project and volumes were removed.

Two runtime-only defects were found and closed before this successful gate:

- Ubuntu's distribution-installed pip has no wheel `RECORD`; the runtime now
  bootstraps pinned pip with `--ignore-installed`, installs worker wheels in a
  separate step, and verifies `pip 26.1.2` in the image layer.
- Local/rootless Compose ignores secret `uid`, `gid`, and `mode`. A
  network-disabled one-shot service now stages the raw secret atomically into
  the shared run volume; the non-root controller never mounts the raw source.

The first registry pull also encountered one truncated Playwright layer. A
standalone pull resumed and verified the pinned digest; the subsequent clean
build completed. This was an environmental transfer failure, not a source
change.

## Fixture Gate

Fixture state was initialized without source edits:

```bash
docker compose exec -T poold poolctl init --non-interactive --fixture
docker compose exec -T poold poolctl profile list
```

The three independently triggered profiles were then submitted with stable
smoke idempotency keys and polled through authenticated `GET /v1/runs/{id}`:

| Profile | Protocol | Job type | Terminal state |
| --- | --- | --- | --- |
| `fixture-mail` | `mail-register` | `site.register` | `succeeded` |
| `fixture-github-production` | `gh-session` | `github.session.produce` | `succeeded` |
| `fixture-github` | `gh-session` | `site.oauth.consume` | `succeeded` |

The persisted non-secret aggregate evidence was:

```text
credentials: gh-session=1, mail-register=1
sink_deliveries: sink-local/delivered=2
local sink records: 2, all mode 0600
local delivery markers: 2, all mode 0600
resources: github-session/active=2, mail-message/claimed=1
active resource leases: 0
```

Initialization also creates one expected terminal `fixture.bootstrap` job and
attempt. Including it, SQLite contained four succeeded jobs and four succeeded
attempts. No credential value, token value, cookie, mailbox identity, or
session material was printed or copied into this audit.

## Remaining Decisions

The Docker distribution gate is closed. Publication still requires the owner
to select a software license and the final GitHub organization/module path.
