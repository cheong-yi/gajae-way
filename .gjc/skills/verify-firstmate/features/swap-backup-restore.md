# Swap backup restore

Each swap takes a consistent database backup from the running gateway before it stops anything. The backup is `backups/swap-<stamp>.db`. A backup is self-contained, passes `PRAGMA integrity_check`, and restores into a home with `gajaeway-gateway restore <backup>`. The restore replaces the live database with the backup bytes, preserves the previous database under `backups/pre-restore-<id>/`, and prints `restore_ok` and `restore_post_check schema=<n> fork=<n>`.

## Sub-features

- `backup-integrity` reads the backup copy with `PRAGMA integrity_check` and gets `ok`.
- `backup-self-contained` rejects a backup with a nonempty `-wal` sidecar.
- `restore-replaces-database` restores a backup into a scratch home that holds a different `gateway.db`, with exit 0, `restore_ok`, and `restore_post_check schema=<n> fork=<n>`, and removes the restore journal.
- `restore-byte-identical` leaves the restored `gateway.db` byte-identical to the backup and passing `PRAGMA integrity_check`.
- `restore-preserves-replaced-database` keeps the replaced scratch database under `backups/pre-restore-*/gateway.db` with its original hash.

## How to get to it (user POV)

- After a swap or a rollback rehearsal, an operator needs to know the pre-swap database backup is readable and can be restored. They point the check at the newest swap backup or name one with `--backup`.

## Driving it with verify-firstmate

Preconditions:

- `test-home-guard.sh` passes.
- A swap backup exists under `/home/cheongnet/gajaeway/test-state-firstmate-20261015/backups/swap-*.db`, or pass `--backup PATH`.
- This check makes no model call, does not post to Discord, does not touch a service, and does not write the test home.

Steps:

- Run the check:
  `.gjc/skills/verify-firstmate/scripts/backup-restore-check.py [--backup PATH] [--keep]`
  Exit 0 is the pass, exit 1 a failed check, exit 2 a guard or setup refusal, exit 64 usage.
- Without `--backup`, the script picks the newest `backups/swap-*.db` by mtime. It copies the backup to a `mktemp` directory under `/tmp`, checks there is no nonempty `-wal` sidecar, checks `PRAGMA integrity_check` returns `ok`, and reads the highest upstream version (below 1000) and the highest fork version (1000 and above) from `schema_migrations`.
- It creates a scratch home under `/tmp`, seeds `gateway.db` with a distinct SQLite database, and runs the installed test gateway (`bin/gajaeway-gateway.new restore <copy>`) with `GAJAEWAY_HOME` set to the scratch home. It records stdout and stderr in the output directory.
- It asserts exit 0, `restore_ok`, `restore_post_check` with both of the backup's versions, restored file hash equals the backup copy hash, restored `PRAGMA integrity_check` is `ok`, both restored versions equal the backup's, the restore journal is gone, and the seeded database is preserved under `backups/pre-restore-*/gateway.db` with its original hash.
- On pass the temporary scratch directory is removed; with `--keep` or a failure it stays and its path is printed. Evidence files (`restore.stdout`, `restore.stderr`) stay under `/home/cheongnet/gajaeway/verify-scratch/<run>/`.

## Gotchas

- The restore binary expects the backup path and the scratch home on the same device because it checks the preservation boundary. The script puts both under `/tmp`.
- The gateway binary on the test home is `bin/gajaeway-gateway.new`, the name the test swap installs. The script falls back to `bin/gajaeway-gateway` when `.new` is absent.
- A backup with a nonempty `-wal` sidecar is not self-contained and restore refuses it. The script fails that check before restoring.
- The check copies the backup before opening it, and never opens `/home/cheongnet/gajaeway/state` or its socket.

## Observed on Promy

- Run by hand on 2026-12-16 and passed. The script was saved on 2026-12-17 and has not been run in a release sweep yet.
