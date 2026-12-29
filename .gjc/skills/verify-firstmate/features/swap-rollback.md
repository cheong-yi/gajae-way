# Swap rollback

`scripts/swap.sh --test` installs a release after stopping `gajaeway-test-broker` and `gajaeway-test-gateway`. When the new stack fails its health check, the swap rolls back: it restores the previous program files, the previous `gjc/<pin>` copy and the `gjc/current` link, restores the pre-swap database with `gajaeway-gateway restore`, starts the test units and exits 1 with `RESULT ROLLED_BACK`. The failed staged `gjc` copy is parked under `backups/swap-<stamp>/gjc/failed-<pin>-<stamp>`. The units come back active and the doctor passes.

## Sub-features

- `health-failure-rolls-back` exits 1 with `RESULT ROLLED_BACK` and a swap log line for the failed health check.
- `program-files-restored` keeps every swapped binary and `package.json` byte-identical and same mode after rollback.
- `gjc-copy-restored` keeps `gjc/<pin>` byte-identical, removes the staged marker from the live prefix, leaves `gjc/current` unchanged, and parks the staged copy under the backup directory's `gjc/failed-<pin>-<stamp>`.
- `database-restored` restores the pre-swap backup: the swap log has `restore_ok` and `restore_post_check schema=<before> fork=<before>`, the live schemaVersion matches before, and live and backup pass `PRAGMA integrity_check`.
- `services-healthy-after-rollback` leaves both test units active, the enabled adapter active, gateway `readiness.ready` true, and `doctor-test-home.sh` exits 0.

## How to get to it (user POV)

- A release is installed on the test home and starts, but the new gateway never becomes ready. The swap must put the previous install and its database back and bring the test services up healthy rather than leaving a broken stack.

## Driving it with verify-firstmate

Preconditions:

- `doctor-test-home.sh` exits 0 before the run, and `scripts/gw.sh status` reports `readiness.ready: true`.
- No lane is running. `swap.sh` refuses `lanes-running` and the check exits 2 as a setup refusal.
- The test home has `bin/gajaeway`, `bin/gajaeway-gateway.new`, `bin/gajaeway-discord`, `bin/gajaeway-admin`, `bin/package.json`, and a `gjc/current` link to a directory in the test home's `gjc/` with the matching lane-switch receipt. That directory is `gjc/<pin>`, or `gjc/<pin>+<id>` after a same-version repair.
- Run from a checkout whose `scripts/swap.sh` is the swap under test. The check does not build or install anything by hand; `scripts/swap.sh` is the only installer.

Steps:

- Run the check:
  `.gjc/skills/verify-firstmate/scripts/swap-rollback-check.sh [--run RUN] [--out DIR]`
  Start it once, through `scripts/run-drive.sh DIR swap-rollback ...`: it takes about 6.5 minutes, longer than a tool command may run, and it restarts the gateway twice.
  Exit 0 is the pass. Exit 2 is a guard or setup refusal. Evidence is under `/home/cheongnet/gajaeway/verify-scratch/<run>/`.
- The script runs `test-home-guard.sh` and `doctor-test-home.sh`, then records manifests of the swapped `bin` files (`sha256` and mode) of the directory that `gjc/current` resolves to and of `gjc/<pin>` (or its absence), the `gjc/current` target, and `status` before the swap.
- It creates a new `staging.XXXXXX` directory under the output directory and builds a scratch release there from the installed files with `gajaeway-gateway` replaced by a script that prints a marker and exits 1. It stages a hardlinked copy of the directory that `gjc/current` resolves to, with a `.vfm-stage-marker` file.
- It runs `scripts/swap.sh --release <staging>/release --gjc <staging>/gjc-stage --test --wait 30`. The swap installs, starts the units, fails its health gate and rolls back.
- The script asserts the exit code and `RESULT ROLLED_BACK`, the swap log's health failure, `restore_ok`, `restore_post_check schema=<before> fork=<before>`, and the `gjc prefix` replacement line. It compares the `bin` and `gjc` manifests against before, checks the marker is gone from the live prefix and present under `backups/swap-<stamp>/gjc/failed-<pin>-<stamp>`, checks `gjc/current`, the unit states, gateway readiness, schemaVersion and forkSchemaVersion, `PRAGMA integrity_check` on the live database and the swap backup, and the doctor after rollback.
- The swap leaves its own `backups/swap-<stamp>/` directory and `backups/swap-<stamp>.db` under the test home. The script removes only its own staging directory on exit and keeps evidence files in the output directory.

## Gotchas

- The swap stops and starts `gajaeway-test-broker` and `gajaeway-test-gateway` only. A `PartOf` adapter follows the gateway; the script checks `gajaeway-test-adapter-discord` when it is enabled.
- `--wait 30` shortens the readiness wait for the deliberately broken gateway and leaves enough time for the restored gateway to become ready; the swap still stops, installs and rolls back through its normal steps.
- The database exactness is enforced by `gajaeway-gateway restore` and recorded in the swap log: `restore_ok` is printed only after its post-check hashes the installed database against the backup bytes (`restore_post_check_backup_bytes_mismatch` otherwise). The script asserts that line and the schema and integrity after the restarted gateway is up. Do not compare the live file hash after the restart; the gateway may write new rows.
- The failed database stays under `backups/pre-restore-<id>/` by design. A rollback that fails exits 3 with `RESULT ROLLBACK_FAILED` and manual steps, which the script reports as a failed check.
- The script refuses or stops before swap if any lane is running. It never touches `/home/cheongnet/gajaeway/state`.

## Observed on Promy

- Run by hand on 2026-12-16 and passed. The script was saved on 2026-12-17 and has not been run in a release sweep yet.
