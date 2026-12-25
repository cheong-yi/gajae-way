#!/usr/bin/env python3
"""Deterministic. No model call. Releases one settled FirstMate lane on the test home
through `work approve --firstmate` and then `work retire --firstmate`, the owner's two
decisions, and checks that the lane's slot is free afterwards.

    release-lane.py --lane NAME --out DIR [test-home]

Run it before cleanup destroys the worktree, and destroy nothing when it exits 1.
A retire held only on an unconsumed lane report is retried for up to 3 minutes. Writes approve-NAME.json, retire-NAME.json
and release-NAME.log to DIR. Reads gateway.db read-only. Prints PASS/FAIL lines.
Exit 0: approval recorded `accept_outcome`, retire returned `retired: true`, and the
lane's `work/task/NAME` session row is unbound. Exit 1: any of those failed. Exit 2: the
test-home guard refused or --out is not under verify-scratch. Exit 64: usage.
"""
import argparse, json, os, sqlite3, subprocess, sys, time

SCRATCH_ROOT = "/home/cheongnet/gajaeway/verify-scratch"

parser = argparse.ArgumentParser(add_help=False)
parser.add_argument("--lane", required=True)
parser.add_argument("--out", required=True)
parser.add_argument("home", nargs="?")
try:
    args = parser.parse_args()
except SystemExit:
    print("usage: release-lane.py --lane NAME --out DIR [test-home]", file=sys.stderr)
    sys.exit(64)
# test-home-guard.sh checks the [test-home] argument, else VERIFY_GAJAEWAY_TEST_HOME, and
# refuses (exit 2) anything but the one test home below.
home = "/home/cheongnet/gajaeway/test-state-firstmate-20261015"
guard = subprocess.run(
    ["bash", os.path.join(os.path.dirname(os.path.realpath(__file__)), "test-home-guard.sh"), args.home or ""],
    stdout=sys.stderr,
)
if guard.returncode != 0:
    sys.exit(2)
name, out = args.lane, os.path.realpath(args.out)
scratch = os.path.realpath(SCRATCH_ROOT)
if out == scratch or not out.startswith(scratch + os.sep):
    print(f"release-lane: refusing --out {args.out}; it must be under {SCRATCH_ROOT}", file=sys.stderr)
    sys.exit(2)
os.makedirs(out, exist_ok=True)
cli = [f"{home}/bin/gajaeway", "--socket", f"{home}/gateway.sock"]
env = {**os.environ, "GAJAEWAY_HOME": home, "GAJAEWAY_SOCKET": f"{home}/gateway.sock"}
env.pop("GJC_SESSION_ID", None)
env.pop("GAJAEWAY_SESSION_TOKEN", None)
log = open(f"{out}/release-{name}.log", "w")


def run(*argv):
    proc = subprocess.run([*cli, *argv], env=env, capture_output=True, text=True, timeout=300)
    print(f"$ gajaeway {' '.join(argv)}\nexit={proc.returncode}\n{proc.stdout.strip()}\n{proc.stderr.strip()}\n", file=log, flush=True)
    return proc.returncode, proc.stdout.strip()


def fail(message):
    print(f"FAIL {message}")
    sys.exit(1)


def bound_session():
    db = sqlite3.connect(f"file:{home}/gateway.db?mode=ro", uri=True)
    row = db.execute("SELECT gjc_session_id FROM sessions WHERE origin_key = ?", (f"work/task/{name}",)).fetchone()
    return row[0] if row else ""


db = sqlite3.connect(f"file:{home}/gateway.db?mode=ro", uri=True)
row = db.execute("SELECT assignment_json FROM firstmate_assignments WHERE lane_name = ?", (name,)).fetchone()
if not row:
    fail(f"no FirstMate assignment for {name}")
assignment = json.loads(row[0])
worktree = assignment["worktree"]["path"]
if not os.path.isdir(worktree):
    fail(f"worktree {worktree} is gone; release before cleanup")
status = subprocess.run(["git", "-C", worktree, "status", "--porcelain", "--untracked-files=all"], capture_output=True, text=True)
print(f"$ git -C {worktree} status --porcelain --untracked-files=all\n{status.stdout}", file=log, flush=True)
before = bound_session()
if not before:
    fail(f"lane {name} holds no bound session before release")
print(f"INFO bound session before release {before}")
code, text = run("work", "status", name)
op = json.loads(text)["attempt"]["opRef"]
code, text = run("work", "inspect", name, "--task", assignment["taskId"], "--op", op)
observed = json.loads(text)
binding = {
    "name": name,
    "identity": {k: v for k, v in observed["identity"].items() if k != "sessionKey"},
    "ownerId": assignment["ownerId"],
    "messageId": f"verify-release-approval-{name}",
    "thread": assignment["thread"],
    "mandateId": assignment["mandate"]["id"],
    "scope": "Accept this verify-firstmate drive's recorded outcome only to release its test-home lane; no publication.",
}
evidence = observed["evidence"]
if evidence["completeness"] == "unavailable":
    fail(f"evidence unavailable for {op}; accept_outcome needs proven output")
approval = {
    **binding,
    "decision": "accept_outcome",
    "evidence": {k: evidence[k] for k in ("completeness", "text", "source", "provenance")} | {"reasons": observed["reasons"]},
}
path = f"{out}/approve-{name}.json"
json.dump(approval, open(path, "w"))
code, text = run("work", "approve", "--firstmate", path)
result = json.loads(text) if text.startswith("{") else {}
if code != 0 or not result.get("recorded") or result["approval"]["decision"] != "accept_outcome":
    fail(f"approval not recorded: {text[:400]}")
print(f"PASS approval recorded {result['approval']['approvalId']} accept_outcome")
retire = {"firstmate": {**binding, "messageId": f"verify-release-closeout-{name}", "approvalId": result["approval"]["approvalId"], "action": "release_session_preserve_work"}}
path = f"{out}/retire-{name}.json"
json.dump(retire, open(path, "w"))
# The pane may not have consumed the lane's outcome report yet; that hold clears on its own.
# Retry only that hold, for up to 3 minutes. Any other hold is a result.
for _ in range(18):
    code, text = run("work", "retire", "--firstmate", path)
    if '"release_obligations_unsettled"' not in text or '"report_unconsumed"' not in text:
        break
    print("WAIT retire held on report_unconsumed; retrying in 10 s", flush=True)
    time.sleep(10)
result = json.loads(text) if text.startswith("{") else {}
if code != 0 or result.get("retired") is not True:
    fail(f"retire held: {text[:400]}")
print(f"PASS retired {name} preserved={result.get('release', {}).get('preserved')}")
after = bound_session()
if after:
    fail(f"lane {name} still bound to {after} after release")
print(f"PASS slot freed: work/task/{name} unbound after release")
if not os.path.isdir(worktree):
    fail(f"release removed worktree {worktree}")
print(f"PASS worktree {worktree} kept")
