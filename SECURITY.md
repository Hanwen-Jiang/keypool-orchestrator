# Security Policy

## Supported versions

Until the first published release, only the current default branch is
supported. After release, the support window and security-fix branches must be
recorded in `docs/release.md`.

## Reporting a vulnerability

Use a private GitHub security advisory after the repository is hosted. Until a
private reporting channel exists, contact the repository owner out of band. Do
not include credentials, mailbox identities, cookies, sessions, screenshots,
or production database extracts in a public issue.

A useful report includes the affected commit, a minimal sanitized reproducer,
the trust boundary crossed, and the expected impact. Replace all values with
inert examples or secret references.

## Operational security

- Bind the REST API to loopback unless a separate authenticated network layer
  is in place.
- Replace `deploy/fixture-api-token.txt` before any non-fixture deployment.
- In Compose, keep the raw token mounted only by the network-disabled one-shot
  initializer; `poold` reads the staged UID-1000 mode-`0400` copy.
- Keep controller data, run artifacts, backups, and secret files owner-only.
- Use `env://`, `file://`, `keyring://`, or `docker-secret://`; never persist a
  resolved value in profiles.
- Treat site pages, API responses, mail, imported files, and model output as
  untrusted data.
- Require explicit approval for live probes and proposal installation.
- Run `make release-scan` before any push intended for publication.

The default tests and CI do not perform live registration, upload, recharge,
or external mutation.
