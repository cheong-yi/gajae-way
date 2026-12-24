#!/usr/bin/env python3
"""Check the swap's database backup: integrity and restore. Test home only.

    backup-restore-check.py [--backup PATH] [--keep] [--out DIR]

Defaults to the newest $TEST_HOME/backups/swap-*.db. Takes a sqlite backup of
the file into a temporary directory under /tmp (never a raw copy), refuses a
backup that resolves inside the production home, a default backup that resolves
outside the test home's backups, and an --out outside verify-scratch, checks
it is self-contained (no nonempty -wal),
runs PRAGMA integrity_check and reads its upstream and fork schema versions. Then seeds a scratch
home with a different gateway.db, restores the backup into that scratch home
with the installed test gateway (`gajaeway-gateway.new restore`), and asserts
restore exit 0 with restore_ok and restore_post_check, the restored database is
byte-identical to the backup, integrity_check is ok, both schema versions match,
and the replaced scratch database is preserved under backups/pre-restore-*.
No service is touched and the test home is not written. Exit 0 checks pass,
1 failed, 2 guard/setup refusal, 64 usage.
"""
import argparse
import datetime as dt
import glob
import hashlib
import os
import shutil
import sqlite3
import subprocess
import sys
import tempfile
from pathlib import Path

SCRIPT_DIR = Path(__file__).resolve().parent
TEST_HOME = "/home/cheongnet/gajaeway/test-state-firstmate-20261015"
SOCKET = f"{TEST_HOME}/gateway.sock"
GUARD = SCRIPT_DIR / "test-home-guard.sh"
SCRATCH_ROOT = "/home/cheongnet/gajaeway/verify-scratch"
PROD_HOME = "/home/cheongnet/gajaeway/state"

failures = 0


def pass_(message):
    print(f"PASS {message}", flush=True)


def fail(message):
    global failures
    print(f"FAIL {message}", flush=True)
    failures += 1


def env():
    e = os.environ.copy()
    e["GAJAEWAY_HOME"] = TEST_HOME
    e["GAJAEWAY_SOCKET"] = SOCKET
    e["XDG_RUNTIME_DIR"] = e.get("XDG_RUNTIME_DIR") or f"/run/user/{os.getuid()}"
    e.pop("GJC_SESSION_ID", None)
    e.pop("GAJAEWAY_SESSION_TOKEN", None)
    return e


def guard():
    proc = subprocess.run(["bash", str(GUARD)], capture_output=True, text=True)
    if proc.stdout.strip():
        print(proc.stdout.strip(), flush=True)
    if proc.stderr.strip():
        print(proc.stderr.strip(), file=sys.stderr, flush=True)
    if proc.returncode != 0:
        sys.exit(proc.returncode)


def sha256(path):
    digest = hashlib.sha256()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def inspect_sqlite(path):
    """Integrity detail, `schema=N fork=N` as the gateway reports it, and the read error if any."""
    db = None
    try:
        db = sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=10)
        db.execute("PRAGMA busy_timeout = 5000")
        rows = db.execute("PRAGMA integrity_check").fetchall()
        detail = "; ".join(str(row[0]) for row in rows)
        # Fork migrations are recorded at 1000 and above, upstream's below.
        schema, fork = db.execute(
            "SELECT COALESCE(MAX(CASE WHEN version < 1000 THEN version END), 0),"
            " COALESCE(MAX(CASE WHEN version >= 1000 THEN version END), 0) FROM schema_migrations"
        ).fetchone()
        return detail, f"schema={schema} fork={fork}", None
    except Exception as exc:  # noqa: BLE001
        return None, None, str(exc)
    finally:
        if db is not None:
            db.close()


def copy_sqlite(source_path, target_path):
    source = sqlite3.connect(f"file:{source_path}?mode=ro", uri=True, timeout=10)
    try:
        target = sqlite3.connect(target_path)
        try:
            source.backup(target)
        finally:
            target.close()
    finally:
        source.close()


def main(argv):
    parser = argparse.ArgumentParser(add_help=False)
    parser.add_argument("--backup")
    parser.add_argument("--keep", action="store_true")
    parser.add_argument("--out")
    if "-h" in argv or "--help" in argv:
        print(__doc__, file=sys.stderr)
        return 64
    try:
        args = parser.parse_args(argv)
    except SystemExit:
        print(__doc__, file=sys.stderr)
        return 64

    guard()
    out = Path(args.out) if args.out else Path(SCRATCH_ROOT) / (
        "backup-restore-" + dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    )
    out = out.resolve()
    scratch = Path(SCRATCH_ROOT).resolve()
    if out == scratch or scratch not in out.parents:
        print(f"backup-restore-check: refusing --out {args.out}; it must be under {SCRATCH_ROOT}", file=sys.stderr, flush=True)
        return 2

    if args.backup:
        backup = Path(args.backup).resolve()
    else:
        candidates = sorted(
            glob.glob(f"{TEST_HOME}/backups/swap-*.db"), key=os.path.getmtime, reverse=True
        )
        if not candidates:
            print(f"backup-restore-check: no swap backup under {TEST_HOME}/backups", file=sys.stderr, flush=True)
            return 2
        backup = Path(candidates[0]).resolve()
        if backup.parent != Path(TEST_HOME, "backups").resolve():
            print(f"backup-restore-check: refusing {candidates[0]}: it resolves to {backup}", file=sys.stderr, flush=True)
            return 2
    prod = Path(PROD_HOME).resolve()
    if backup == prod or prod in backup.parents:
        print(f"backup-restore-check: refusing a backup inside the production home: {backup}", file=sys.stderr, flush=True)
        return 2
    if not backup.is_file():
        print(f"backup-restore-check: backup not found: {backup}", file=sys.stderr, flush=True)
        return 2
    out.mkdir(parents=True, exist_ok=True)
    print(f"backup={backup}", flush=True)

    tmp = Path(tempfile.mkdtemp(prefix="vfm-backup-restore-", dir="/tmp"))
    try:
        copy = tmp / backup.name
        try:
            copy_sqlite(backup, copy)
        except sqlite3.Error as exc:
            print(f"backup-restore-check: sqlite backup copy failed: {exc}", file=sys.stderr, flush=True)
            return 2
        backup_sha = sha256(copy)
        print(f"copy={copy} sha256={backup_sha}", flush=True)

        wal = Path(str(backup) + "-wal")
        if wal.exists() and wal.stat().st_size > 0:
            fail(f"backup has a nonempty WAL sidecar: {wal}")
        else:
            pass_("backup is self-contained (no nonempty -wal)")

        detail, version, error = inspect_sqlite(copy)
        if detail == "ok":
            pass_("PRAGMA integrity_check: ok")
            pass_(f"schema_migrations {version}")
        else:
            fail(f"PRAGMA integrity_check failed: detail={detail} error={error}")
            version = None

        # Seed the scratch home with a different database so restore has something to replace.
        home = tmp / "home"
        backups = home / "backups"
        backups.mkdir(parents=True)
        seeded = home / "gateway.db"
        seed = sqlite3.connect(seeded)
        try:
            seed.execute("CREATE TABLE vfm_seed (value TEXT NOT NULL)")
            seed.execute("INSERT INTO vfm_seed VALUES ('failed-release-database')")
            seed.commit()
        finally:
            seed.close()
        os.chmod(seeded, 0o600)
        seed_sha = sha256(seeded)

        gateway = Path(TEST_HOME) / "bin/gajaeway-gateway.new"
        if not gateway.is_file():
            gateway = Path(TEST_HOME) / "bin/gajaeway-gateway"
        if not os.access(gateway, os.X_OK):
            print(f"backup-restore-check: no executable gateway binary under {TEST_HOME}/bin", file=sys.stderr, flush=True)
            return 2
        restore_env = env()
        restore_env["GAJAEWAY_HOME"] = str(home)
        restore_env.pop("GAJAEWAY_SOCKET", None)
        proc = subprocess.run(
            [str(gateway), "restore", str(copy)],
            env=restore_env,
            capture_output=True,
            text=True,
            timeout=600,
        )
        (out / "restore.stdout").write_text(proc.stdout)
        (out / "restore.stderr").write_text(proc.stderr)
        if proc.stdout.strip():
            print(proc.stdout.strip(), flush=True)
        if proc.stderr.strip():
            print(proc.stderr.strip(), file=sys.stderr, flush=True)
        if proc.returncode == 0:
            pass_(f"gateway restore exited 0 with gw home {home}")
        else:
            fail(f"gateway restore exited {proc.returncode}")

        lines = proc.stdout.splitlines()
        if "restore_ok" in lines:
            pass_("restore reported restore_ok")
        else:
            fail("restore did not report restore_ok")
        post_line = next((line for line in lines if line.startswith("restore_post_check ")), None)
        if version and post_line and f"{post_line} ".startswith(f"restore_post_check {version} "):
            pass_(f"restore reported {post_line}")
        else:
            fail(f"restore reported {post_line}, expected restore_post_check {version}")

        restored = home / "gateway.db"
        if restored.is_file():
            restored_sha = sha256(restored)
            if restored_sha == backup_sha:
                pass_(f"restored gateway.db is byte-identical to backup sha256={restored_sha}")
            else:
                fail(f"restored gateway.db sha256={restored_sha}, backup sha256={backup_sha}")
            detail_r, version_r, error_r = inspect_sqlite(restored)
            if detail_r == "ok":
                pass_("restored gateway.db integrity_check: ok")
            else:
                fail(f"restored gateway.db integrity_check failed: detail={detail_r} error={error_r}")
            if version and version_r == version:
                pass_(f"restored gateway.db {version_r}")
            else:
                fail(f"restored gateway.db {version_r}, backup {version}")
        else:
            fail(f"restored database missing: {restored}")

        journal = home / "restore.journal.json"
        if not journal.exists():
            pass_("restore journal removed after success")
        else:
            fail(f"restore journal still present: {journal}")

        preserved_dirs = sorted(glob.glob(str(backups / "pre-restore-*")))
        preserved = None
        for directory in preserved_dirs:
            candidate = Path(directory) / "gateway.db"
            if candidate.is_file() and sha256(candidate) == seed_sha:
                preserved = candidate
                break
        if preserved:
            pass_(f"replaced scratch database preserved at {preserved}")
        else:
            fail("replaced scratch database not found preserved under backups/pre-restore-*/gateway.db")

        if failures:
            print(f"backup-restore-check: {failures} check(s) failed; temp={tmp} out={out}")
            return 1
        print(f"backup-restore-check: ok backup={backup} out={out}")
        return 0
    finally:
        if args.keep or failures:
            print(f"backup-restore-check: kept temp directory {tmp}", flush=True)
        else:
            shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
