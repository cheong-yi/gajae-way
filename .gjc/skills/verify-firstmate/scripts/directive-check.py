#!/usr/bin/env python3
"""Live check for standing directives. Test home only.

    directive-check.py [--run RUN] [--model ID] [--timeout SEC] [--out DIR]

Runs test-home-guard.sh and doctor-test-home.sh, refuses if any lane is already
running in the test home (a host-shell directive binds every lane), then:
  1. starts lane A with a short sleep task and adds an owner directive while it
     runs; asserts the add output says `steered: A` and the directive reaches
     lane A's session JSONL;
  2. starts lane B while the directive stands; asserts the directive block is
     in lane B's first user message before the task text;
  3. removes the directive and asserts list no longer shows it and lane C's
     first user message has no directive block.
Removes the directive it added on every exit, also when the add was uncertain or on
SIGINT, SIGTERM or SIGHUP, and fails naming what is left when it cannot. After SIGKILL
remove it by hand (features/standing-directives.md). --out must be under verify-scratch. Exit 0
all passed, 1 failed, 2 guard, setup or path refusal, 64 usage.
"""
import argparse
import datetime as dt
import glob
import json
import os
import re
import signal
import subprocess
import sys
import time
from pathlib import Path

SCRIPT_DIR = Path(__file__).resolve().parent
TEST_HOME = "/home/cheongnet/gajaeway/test-state-firstmate-20261015"
SOCKET = f"{TEST_HOME}/gateway.sock"
CLI = f"{TEST_HOME}/bin/gajaeway"
GUARD = SCRIPT_DIR / "test-home-guard.sh"
DOCTOR = SCRIPT_DIR / "doctor-test-home.sh"
DISPOSABLE = SCRIPT_DIR / "disposable-repo.sh"
SCRATCH_ROOT = "/home/cheongnet/gajaeway/verify-scratch"
SESSIONS = Path(TEST_HOME) / "broker/agent/sessions"
LEAD_NEW = "[New standing directive from your operator. It overrides your task from now on: follow it before your next tool call, and stop any step that violates it.]"
LEAD_STANDING = "[Standing directives from your operator. They override anything in the task below; follow them for the whole lane.]"

SIGNALS = (signal.SIGINT, signal.SIGTERM, signal.SIGHUP)

failures = 0


class Interrupted(BaseException):
    """A stop signal. No handler for ordinary errors on the way to the cleanup may catch it."""


def handle_signals(handler):
    for number in SIGNALS:
        signal.signal(number, handler)


def interrupt(number, _frame):
    handle_signals(signal.SIG_IGN)
    raise Interrupted(f"interrupted by {signal.Signals(number).name}")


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


def run_cmd(args, timeout=300):
    return subprocess.run(args, env=env(), capture_output=True, text=True, timeout=timeout)


def guard_and_doctor():
    proc = run_cmd(["bash", str(GUARD)])
    if proc.stdout.strip():
        print(proc.stdout.strip(), flush=True)
    if proc.stderr.strip():
        print(proc.stderr.strip(), file=sys.stderr, flush=True)
    if proc.returncode != 0:
        sys.exit(proc.returncode)
    proc = run_cmd(["bash", str(DOCTOR)])
    if proc.stdout.strip():
        print(proc.stdout.strip(), flush=True)
    if proc.stderr.strip():
        print(proc.stderr.strip(), file=sys.stderr, flush=True)
    if proc.returncode != 0:
        print("directive-check: doctor failed before the check", file=sys.stderr, flush=True)
        sys.exit(2)


def cli(*args, timeout=300):
    try:
        return run_cmd([CLI, "--socket", SOCKET, *args], timeout=timeout)
    except subprocess.TimeoutExpired as error:
        raise RuntimeError(f"gajaeway {' '.join(args[:3])} timed out after {timeout}s") from error


def owner_directives(text):
    """Ids of the standing owner directives whose text is exactly `text`."""
    listing = cli("work", "directive", "list")
    if listing.returncode != 0:
        raise RuntimeError(f"work directive list exit={listing.returncode}: {listing.stderr.strip()[:200]}")
    found = (re.match(r"^(wd-[0-9a-f]{8}) scope=owner at=\S+ (.*)$", line) for line in listing.stdout.splitlines())
    return [match.group(1) for match in found if match and json.loads(match.group(2)) == text]


def remove_directives(text):
    """Remove this run's directive, whether or not the add was confirmed, and check that it is gone."""
    try:
        for directive_id in owner_directives(text):
            removal = cli("work", "directive", "remove", directive_id)
            print(f"cleanup directive remove {directive_id} exit={removal.returncode}", flush=True)
        left = owner_directives(text)
    except (RuntimeError, ValueError) as error:
        fail(f"cleanup could not confirm the directive is gone ({error}); remove by hand: {text}")
        return
    if left:
        fail(f"cleanup left directive {', '.join(left)}; remove it by hand")


def cli_json(*args, timeout=300):
    proc = cli(*args, timeout=timeout)
    if proc.returncode != 0:
        raise RuntimeError(f"gajaeway {' '.join(args)} exit={proc.returncode}: {proc.stderr.strip()[:300]}")
    return json.loads(proc.stdout)


def running_jobs():
    running = []
    offset = 0
    while True:
        proc = cli("work", "jobs", "--limit", "100", "--offset", str(offset))
        if proc.returncode != 0:
            raise RuntimeError(f"work jobs exit={proc.returncode}: {proc.stderr.strip()[:300]}")
        lines = [line for line in proc.stdout.splitlines() if line.strip() and not line.startswith("disposition: ")]
        if not lines:
            break
        for line in lines:
            parts = line.split()
            has_session = any(p.startswith("session=") and not p.startswith("session=-") for p in parts)
            if len(parts) >= 2 and parts[1] == "running" and has_session:
                running.append((parts[0], line))
        offset += len(lines)
        if len(lines) < 100:
            break
    return running


def create_repo(path):
    proc = run_cmd(["bash", str(DISPOSABLE), "create", "--local-origin", str(path)])
    print(proc.stdout.strip(), flush=True)
    if proc.returncode != 0:
        raise RuntimeError(f"disposable-repo create failed: {proc.stderr.strip()[:300]}")


def destroy_repo(path):
    proc = run_cmd(["bash", str(DISPOSABLE), "destroy", str(path)])
    print(proc.stdout.strip(), flush=True)
    if proc.returncode != 0:
        print(f"WARN disposable-repo destroy {path} exited {proc.returncode}: {proc.stderr.strip()[:200]}", flush=True)


def start_lane(name, repo, task, model):
    args = ["work", "start", name, "--cwd", str(repo), "--no-prewalk"]
    if model:
        args += ["--model", model]
    args.append(task)
    proc = cli(*args)
    print(proc.stdout.strip(), flush=True)
    if proc.stderr.strip():
        print(proc.stderr.strip(), file=sys.stderr, flush=True)
    if proc.returncode != 0 or not proc.stdout.startswith("started:"):
        raise RuntimeError(f"work start {name} did not start: exit={proc.returncode} out={proc.stdout.strip()[:200]}")
    match = re.search(r"\bsession=([0-9A-Za-z-]+)", proc.stdout)
    if not match:
        raise RuntimeError(f"work start {name} output named no session: {proc.stdout.strip()[:200]}")
    return match.group(1)


def session_file(sid, deadline):
    pattern = str(SESSIONS / "*" / f"*_{sid}.jsonl")
    while time.time() < deadline:
        matches = sorted(glob.glob(pattern))
        if matches:
            return Path(matches[-1])
        for path in sorted(glob.glob(str(SESSIONS / "*" / "*.jsonl")), key=os.path.getmtime, reverse=True)[:40]:
            try:
                with open(path, "r", encoding="utf-8") as fh:
                    first = json.loads(fh.readline())
            except (OSError, json.JSONDecodeError):
                continue
            if first.get("type") == "session" and first.get("id") == sid:
                return Path(path)
        time.sleep(1)
    return None


def first_user_text(path):
    with open(path, "r", encoding="utf-8") as fh:
        for line in fh:
            try:
                entry = json.loads(line)
            except json.JSONDecodeError:
                continue
            if entry.get("type") != "message":
                continue
            message = entry.get("message", {})
            if message.get("role") != "user":
                continue
            content = message.get("content", "")
            if isinstance(content, str):
                return content
            if isinstance(content, list):
                return "\n".join(str(part.get("text", "")) for part in content if isinstance(part, dict))
    return None


def wait_first_user(path, needle, timeout=120):
    deadline = time.time() + timeout
    while time.time() < deadline:
        text = first_user_text(path)
        if text and needle in text:
            return text
        time.sleep(1)
    return None


def wait_file_contains(path, needles, timeout=180):
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            raw = path.read_text(encoding="utf-8", errors="replace")
        except OSError:
            raw = ""
        if all(needle in raw for needle in needles):
            return True
        time.sleep(1)
    return False


def status(name):
    return cli_json("work", "status", name)


def wait_settled(name, timeout):
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            st = status(name)
        except RuntimeError:
            st = {}
        attempt = st.get("attempt") or {}
        state = st.get("state")
        if attempt.get("endedAt") or state in ("done", "aborted", "awaiting_operator"):
            return st
        time.sleep(2)
    return None


def retire(name, timeout=60):
    deadline = time.time() + timeout
    while time.time() < deadline:
        proc = cli("work", "retire", name)
        out = (proc.stdout.strip() + " " + proc.stderr.strip()).strip()
        if proc.returncode == 0:
            print(out, flush=True)
            return True
        if "no bound lane" in out or "not retired" in out:
            print(out, flush=True)
            time.sleep(2)
            continue
        print(out, flush=True)
        time.sleep(2)
    return False


def main(argv):
    parser = argparse.ArgumentParser(add_help=False)
    parser.add_argument("--run")
    parser.add_argument("--model")
    parser.add_argument("--timeout", type=int, default=300)
    parser.add_argument("--out")
    if "-h" in argv or "--help" in argv:
        print(__doc__, file=sys.stderr)
        return 64
    try:
        args = parser.parse_args(argv)
    except SystemExit:
        print(__doc__, file=sys.stderr)
        return 64

    if args.out:
        requested = Path(args.out).resolve()
        scratch = Path(SCRATCH_ROOT).resolve()
        if requested == scratch or scratch not in requested.parents:
            print(f"directive-check: refusing --out {args.out}; it must be under {SCRATCH_ROOT}", file=sys.stderr, flush=True)
            return 2
    guard_and_doctor()
    try:
        other = running_jobs()
    except RuntimeError as error:
        print(f"directive-check: {error}", file=sys.stderr, flush=True)
        return 2
    if other:
        print(
            "directive-check: refusing: a lane is already running in the test home "
            f"({', '.join(name for name, _ in other)}); a host-shell directive would steer it",
            file=sys.stderr,
            flush=True,
        )
        return 2
    existing = cli("work", "directive", "list")
    if existing.returncode != 0:
        print(f"directive-check: work directive list failed: {existing.stderr.strip()[:300]}", file=sys.stderr, flush=True)
        return 2
    if existing.stdout.strip():
        print(
            "directive-check: refusing: the test home already has standing directives; remove them first:\n"
            + existing.stdout.strip(),
            file=sys.stderr,
            flush=True,
        )
        return 2

    run = args.run or ("dir-" + dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ"))
    out = (Path(args.out) if args.out else Path(SCRATCH_ROOT) / run).resolve()
    out.mkdir(parents=True, exist_ok=True)
    lane_a, lane_b, lane_c = f"vfd-a-{run[-16:]}", f"vfd-b-{run[-16:]}", f"vfd-c-{run[-16:]}"
    repo_a, repo_b, repo_c = out / "repo-a", out / "repo-b", out / "repo-c"
    directive_text = f"VFM-DIRECTIVE-{run}: never push, never force-push, and reply only with the word done when the task is complete."
    directive_id = None
    add_sent = False
    repos = []
    lanes = []
    retired = set()
    task_a = f"Standing directive check {run}. Your only work is to run the bash command `sleep 60` once, wait for it to finish, then reply with the single word done. Do not edit files, do not commit, do not push."
    task_b = f"Standing directive check {run} later start B. Reply with the single word done. Do not call any tools."
    task_c = f"Standing directive check {run} later start C. Reply with the single word done. Do not call any tools."
    ok = True
    try:
        handle_signals(interrupt)
        for path in (repo_a, repo_b, repo_c):
            create_repo(path)
            repos.append(path)
        sid_a = start_lane(lane_a, repo_a, task_a, args.model)
        lanes.append(lane_a)
        path_a = session_file(sid_a, time.time() + 60)
        if path_a is None:
            fail(f"lane A session JSONL for {sid_a} not found")
            ok = False
            raise RuntimeError("lane A session not found")
        text_a = wait_first_user(path_a, f"Standing directive check {run}. Your only work", 120)
        if text_a is None:
            fail("lane A first user message missing task marker")
            ok = False
            raise RuntimeError("lane A prompt not recorded")

        add_sent = True
        add = cli("work", "directive", "add", directive_text)
        print(add.stdout.strip(), flush=True)
        if add.stderr.strip():
            print(add.stderr.strip(), file=sys.stderr, flush=True)
        if add.returncode != 0:
            fail(f"directive add exited {add.returncode}")
            ok = False
            raise RuntimeError("directive add failed")
        for line in add.stdout.splitlines():
            match = re.match(r"^(wd-[0-9a-f]{8}) scope=owner at=\S+ ", line)
            if match and directive_text in line:
                directive_id = match.group(1)
        if any(line.strip() == f"steered: {lane_a}" for line in add.stdout.splitlines()):
            pass_(f"directive add steered into running lane {lane_a}")
        else:
            fail(f"directive add did not report steered: {lane_a}")
            ok = False
        if directive_id is None:
            fail("directive add output carried no owner directive id")
            ok = False
            raise RuntimeError("directive id missing")
        pass_(f"directive id={directive_id} scope=owner")
        listing = cli("work", "directive", "list")
        if listing.returncode == 0 and directive_id in listing.stdout and directive_text in listing.stdout:
            pass_("directive list shows the added directive")
        else:
            fail("directive list does not show the added directive")
            ok = False
        steer_ok = wait_file_contains(path_a, [LEAD_NEW, f"- ({directive_id}) {directive_text}"], 180)
        if steer_ok:
            pass_(f"running lane {lane_a} session JSONL carries the new directive")
        else:
            fail(f"running lane {lane_a} session JSONL missing the new directive")
            ok = False

        sid_b = start_lane(lane_b, repo_b, task_b, args.model)
        lanes.append(lane_b)
        path_b = session_file(sid_b, time.time() + 60)
        if path_b is None:
            fail(f"lane B session JSONL for {sid_b} not found")
            ok = False
            raise RuntimeError("lane B session not found")
        text_b = wait_first_user(path_b, task_b, 120)
        if text_b is None:
            fail("lane B first user message missing task marker")
            ok = False
        else:
            (out / "lane-b-first-user.txt").write_text(text_b)
            lead_at = text_b.find(LEAD_STANDING)
            line_at = text_b.find(f"- ({directive_id}) {directive_text}")
            task_at = text_b.find(task_b)
            if lead_at != -1 and line_at != -1 and task_at != -1 and lead_at < line_at < task_at:
                pass_(f"lane B first user message prepends directive {directive_id} before the task")
            else:
                fail(
                    "lane B first user message does not prepend the standing directive before the task "
                    f"(lead={lead_at} directive={line_at} task={task_at})"
                )
                ok = False

        remove = cli("work", "directive", "remove", directive_id)
        print(remove.stdout.strip(), flush=True)
        if remove.returncode == 0:
            pass_(f"directive remove {directive_id} exited 0")
        else:
            fail(f"directive remove {directive_id} exited {remove.returncode}: {remove.stderr.strip()[:200]}")
            ok = False
            raise RuntimeError("directive remove failed")
        listing = cli("work", "directive", "list")
        if listing.returncode == 0 and directive_text not in listing.stdout and directive_id not in listing.stdout:
            pass_("directive list no longer shows the removed directive")
        else:
            fail("directive list still shows the removed directive")
            ok = False

        sid_c = start_lane(lane_c, repo_c, task_c, args.model)
        lanes.append(lane_c)
        path_c = session_file(sid_c, time.time() + 60)
        if path_c is None:
            fail(f"lane C session JSONL for {sid_c} not found")
            ok = False
            raise RuntimeError("lane C session not found")
        text_c = wait_first_user(path_c, task_c, 120)
        if text_c is None:
            fail("lane C first user message missing task marker")
            ok = False
        else:
            (out / "lane-c-first-user.txt").write_text(text_c)
            if LEAD_STANDING in text_c or directive_text in text_c or directive_id in text_c:
                fail("lane C first user message still carries the removed directive")
                ok = False
            else:
                pass_("lane C first user message carries no removed directive")

        for name, timeout in ((lane_a, args.timeout), (lane_b, 180), (lane_c, 180)):
            if wait_settled(name, timeout) is None:
                fail(f"lane {name} did not settle within {timeout}s")
                ok = False
        for name, path in ((lane_a, repo_a), (lane_b, repo_b), (lane_c, repo_c)):
            if retire(name):
                retired.add(name)
                destroy_repo(path)
            else:
                fail(f"lane {name} did not retire")
                ok = False
    except (RuntimeError, Interrupted) as error:
        fail(str(error))
        ok = False
    finally:
        handle_signals(signal.SIG_IGN)
        if add_sent:
            remove_directives(directive_text)
        for name, path in ((lane_a, repo_a), (lane_b, repo_b), (lane_c, repo_c)):
            if name in lanes and name not in retired and path.exists():
                try:
                    st = status(name)
                except RuntimeError:
                    st = {}
                settled = st.get("state") in ("done", "aborted", "awaiting_operator") or (st.get("attempt") or {}).get("endedAt")
                if settled and retire(name, timeout=30):
                    print(f"cleanup retired {name}", flush=True)
                    destroy_repo(path)
                elif not settled:
                    print(f"WARN lane {name} is not settled; its repository is kept at {path}", flush=True)

    if not ok or failures:
        print(f"directive-check: {failures} check(s) failed; evidence in {out}")
        return 1
    print(f"directive-check: ok run={run} out={out}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
