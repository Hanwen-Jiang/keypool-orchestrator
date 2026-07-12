# Backup

Back up the controller database, owner-only secret files, local-sink records,
and any persistent run artifacts needed for resume as one consistency unit.
Never back up only SQLite when it contains `file://` references.

## Compose backup

Stop writes first:

```bash
docker compose stop -t 30 poold
mkdir -p backup/keypool-data backup/keypool-run
docker compose cp poold:/var/lib/keypool/. backup/keypool-data/
docker compose cp poold:/var/run/keypool/. backup/keypool-run/
chmod -R go-rwx backup
docker compose start poold
```

Record the application commit, image digest, schema migration version, and
backup timestamp outside the archive. Encrypt backup media using an
owner-approved mechanism.

## Native backup

After stopping `poold`, copy the entire configured data and run roots while
preserving modes. A SQLite online backup tool may be used while running, but
referenced files still require a coordinated snapshot.

Verify a backup by restoring it to an isolated directory, starting with
loopback networking and fixture-only sinks, checking `/readyz`, and inspecting
nonterminal jobs without triggering live work.
