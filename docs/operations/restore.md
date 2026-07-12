# Restore

Restore only into an empty data/run root using a backup created from a known
application version.

## Compose restore

```bash
docker compose down
docker compose up -d --no-start
docker compose cp backup/keypool-data/. poold:/var/lib/keypool/
docker compose cp backup/keypool-run/. poold:/var/run/keypool/
docker compose start poold
docker compose exec poold poolctl health --url http://127.0.0.1:8080
```

Ensure restored files are owned by runtime UID/GID `1000:1000`, directories are
`0700`, and secret/config/database files are `0600`. Do not merge two backups or
copy a database over a running controller.

## Post-restore checks

1. Confirm the expected schema migrations and immutable profile revisions.
2. Resolve a sample secret reference without printing its value.
3. Inspect nonterminal jobs and recovered deliveries.
4. Confirm no active resource has two leases.
5. Verify local sink and configured remote sink health.
6. Keep live schedules disabled until the restore is validated.

If the restored version is older, start the matching binary first, take another
backup, then perform one documented forward migration. Downgrades are not
supported by rewriting migration history.
