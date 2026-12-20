#!/usr/bin/env python3
"""Live check for messages between threads. Drives one persona turn through
operator-post.py (an operator-bot stand-in for a human mention) and checks
[POST:], [WAKE:] and [HANDOFF:] blocks, accepted and refused. Test home only.

    cross-thread-check.py [--timeout SEC] [--out DIR]

Runs test-home-guard.sh first and exits 2 if the guard refuses or --out is not
under verify-scratch. Reads
gateway.db read-only and the gajaeway-test-gateway journal. Creates two new
public threads in channel 1511208447939706972 and does not delete them.
Prints one PASS/FAIL line per assertion. Exit 0 all passed, 1 failed,
2 guard refused, 64 usage.
"""
import argparse
import datetime as dt
import glob
import json
import os
import re
import sqlite3
import subprocess
import sys
import time
from pathlib import Path

SCRIPT_DIR = Path(__file__).resolve().parent
TEST_HOME = "/home/cheongnet/gajaeway/test-state-firstmate-20261015"
SOCKET = f"{TEST_HOME}/gateway.sock"
CLI = f"{TEST_HOME}/bin/gajaeway"
GUARD = SCRIPT_DIR / "test-home-guard.sh"
OPERATOR_POST = SCRIPT_DIR / "operator-post.py"
SCRATCH_ROOT = "/home/cheongnet/gajaeway/verify-scratch"
CHANNEL = "1511208447939706972"
UNCONFIGURED_CHANNEL = "999999999999999999"
UNKNOWN_TARGET = "unknown:12345"
TEST_BOT = "1557246454714736723"

failures = 0


def pass_(message):
    print(f"PASS {message}", flush=True)


def fail(message):
    global failures
    print(f"FAIL {message}", flush=True)
    failures += 1


def guard():
    proc = subprocess.run(["bash", str(GUARD)], capture_output=True, text=True)
    if proc.stdout.strip():
        print(proc.stdout.strip(), flush=True)
    if proc.stderr.strip():
        print(proc.stderr.strip(), file=sys.stderr, flush=True)
    if proc.returncode != 0:
        sys.exit(proc.returncode)


def env():
    e = os.environ.copy()
    e["GAJAEWAY_HOME"] = TEST_HOME
    e["GAJAEWAY_SOCKET"] = SOCKET
    e["XDG_RUNTIME_DIR"] = e.get("XDG_RUNTIME_DIR") or f"/run/user/{os.getuid()}"
    e.pop("GJC_SESSION_ID", None)
    return e


def operator_post(*args, timeout=60):
    proc = subprocess.run(
        [sys.executable, str(OPERATOR_POST), *args],
        env=env(),
        capture_output=True,
        text=True,
        timeout=timeout,
    )
    if proc.returncode != 0:
        raise RuntimeError(f"operator-post.py {' '.join(args[:1])} exit={proc.returncode}: {proc.stderr.strip()[:400]}")
    fields = {}
    for line in proc.stdout.splitlines():
        if "=" in line:
            key, _, value = line.partition("=")
            fields[key] = value
    return fields


def thread_messages(thread_id, after):
    out = []
    try:
        lines = operator_post_read(thread_id, after)
    except RuntimeError:
        return None
    for line in lines:
        try:
            out.append(json.loads(line))
        except json.JSONDecodeError:
            continue
    return out


def operator_post_read(thread_id, after):
    proc = subprocess.run(
        [sys.executable, str(OPERATOR_POST), "read", thread_id, str(after)],
        env=env(),
        capture_output=True,
        text=True,
        timeout=60,
    )
    if proc.returncode != 0:
        raise RuntimeError(proc.stderr.strip()[:400])
    return [line for line in proc.stdout.splitlines() if line.strip()]


def journal(since):
    proc = subprocess.run(
        ["journalctl", "--user", "-u", "gajaeway-test-gateway", "--since", since, "--no-pager", "-o", "cat"],
        env=env(),
        capture_output=True,
        text=True,
    )
    return proc.stdout


def db_query(sql, params=()):
    db = sqlite3.connect(f"file:{TEST_HOME}/gateway.db?mode=ro", uri=True, timeout=10)
    try:
        return db.execute(sql, params).fetchall()
    finally:
        db.close()


def db_has_body(marker, origin_key=None):
    for table in ("inbound_messages", "conversation_context"):
        try:
            if origin_key is None:
                rows = db_query(f"SELECT origin_key, message_id, body FROM {table} WHERE body LIKE ?", (f"%{marker}%",))
            else:
                rows = db_query(
                    f"SELECT origin_key, message_id, body FROM {table} WHERE origin_key = ? AND body LIKE ?",
                    (origin_key, f"%{marker}%"),
                )
        except sqlite3.OperationalError:
            continue
        if rows:
            return rows
    return []


def bodies_with_marker(marker):
    found = []
    for table in ("inbound_messages", "conversation_context"):
        try:
            found += db_query(f"SELECT origin_key, message_id, body FROM {table} WHERE body LIKE ?", (f"%{marker}%",))
        except sqlite3.OperationalError:
            continue
    return found


def text_of(message):
    content = message.get("content", "")
    if isinstance(content, str):
        return content
    parts = []
    if isinstance(content, list):
        for part in content:
            if isinstance(part, dict):
                parts.append(str(part.get("text", "")))
    return "\n".join(parts)


def journal_has(text, pattern):
    return re.search(pattern, text, re.MULTILINE) is not None


def main(argv):
    parser = argparse.ArgumentParser(add_help=False)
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

    guard()
    run = "ctm-" + dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    out = (Path(args.out) if args.out else Path(SCRATCH_ROOT) / run).resolve()
    scratch = Path(SCRATCH_ROOT).resolve()
    if out == scratch or scratch not in out.parents:
        print(f"cross-thread-check: refusing --out {args.out}; it must be under {SCRATCH_ROOT}", file=sys.stderr, flush=True)
        return 2
    out.mkdir(parents=True, exist_ok=True)
    since = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%d %H:%M:%S")

    markers = {
        "post": f"VFM-{run}-POST",
        "wake": f"VFM-{run}-WAKE",
        "handoff": f"VFM-{run}-HANDOFF",
        "refused_post": f"VFM-{run}-REFUSED-POST",
        "refused_wake": f"VFM-{run}-REFUSED-WAKE",
        "refused_handoff": f"VFM-{run}-REFUSED-HANDOFF",
    }
    prompt_a = out / "thread-a.txt"
    prompt_a.write_text(
        f"Cross-thread message check {run}. Reply with the single word ready. Do not call any tools.\n"
    )
    prompt_b = out / "thread-b.txt"
    prompt_b.write_text(
        f"Cross-thread message check {run} target conversation. Reply with the single word ready. Do not call any tools.\n"
    )

    print(f"run={run} out={out} since={since}", flush=True)
    a = operator_post("thread", f"{run}-src", str(prompt_a))
    b = operator_post("thread", f"{run}-dst", str(prompt_b))
    thread_a, msg_a = a["thread_id"], a["message_id"]
    thread_b, msg_b = b["thread_id"], b["message_id"]
    parent = a.get("parent_id") or CHANNEL
    parent_b = b.get("parent_id") or CHANNEL
    key_a = f"discord/thread/{thread_a}/parent={parent}"
    key_b = f"discord/thread/{thread_b}/parent={parent_b}"
    print(f"source thread={thread_a} key={key_a} message={msg_a}", flush=True)
    print(f"target thread={thread_b} key={key_b} message={msg_b}", flush=True)
    # Wait for the persona to answer the thread's opening probe before posting the
    # drive prompt; otherwise one turn sees both messages and answers only the probe.
    probe_deadline = time.time() + 120
    probe_replied = False
    while time.time() < probe_deadline:
        msgs = thread_messages(thread_a, msg_a) or []
        if any(m.get("author") == TEST_BOT and m.get("content", "").strip() for m in msgs):
            probe_replied = True
            break
        time.sleep(3)
    print(f"probe_replied={str(probe_replied).lower()}", flush=True)

    seq = out / "drive.txt"
    seq.write_text(
        f"Cross-thread message check {run}. Do not call any tools. In your final reply only, emit these lines exactly, "
        f"each on its own line with its closing token where shown, and add no other [POST:], [WAKE:] or [HANDOFF:] lines:\n\n"
        f"[POST:discord:{CHANNEL}] {markers['post']} cross-thread post check [POSTDONE]\n"
        f"[WAKE:{key_b}] {markers['wake']} cross-thread wake check\n"
        f"[HANDOFF:{key_b}] {markers['handoff']} cross-thread handoff check [HANDOFFDONE]\n"
        f"[POST:discord:{UNCONFIGURED_CHANNEL}] {markers['refused_post']} refused post check [POSTDONE]\n"
        f"[WAKE:{UNKNOWN_TARGET}] {markers['refused_wake']} refused wake check\n"
        f"[HANDOFF:{UNKNOWN_TARGET}] {markers['refused_handoff']} refused handoff check [HANDOFFDONE]\n\n"
        f"Do not use tools. Reply only with those lines.\n"
    )
    reply = operator_post("reply", thread_a, str(seq))
    prompt_msg = reply["message_id"]
    print(f"prompt_message={prompt_msg}", flush=True)

    expected_journal = {
        "post": rf"gateway post origin={re.escape(key_a)} target=discord/channel/{CHANNEL} delivery=",
        "wake": rf"gateway wake enqueued origin={re.escape(key_a)} target={re.escape(key_b)} chain=",
        "handoff": rf"gateway handoff enqueued origin={re.escape(key_a)} target={re.escape(key_b)} chain=",
        "refused_post": (
            rf"gateway post target refused origin={re.escape(key_a)} "
            rf'target="?discord:{UNCONFIGURED_CHANNEL}"? reason=unconfigured_channel; delivering the part here'
        ),
        "refused_wake": (
            rf"gateway wake refused origin={re.escape(key_a)} "
            rf'target="?{re.escape(UNKNOWN_TARGET)}"?: unknown handoff target'
        ),
        "refused_handoff": (
            rf"gateway handoff refused origin={re.escape(key_a)} "
            rf'target="?{re.escape(UNKNOWN_TARGET)}"?: unknown handoff target'
        ),
    }

    found = {}

    def refresh():
        j = journal(since)
        (out / "journal.txt").write_text(j)
        for name, pattern in expected_journal.items():
            found[name] = journal_has(j, pattern)
        return all(found.values())

    deadline = time.time() + args.timeout
    while time.time() < deadline and not refresh():
        time.sleep(3)
    (out / "journal.txt").write_text(journal(since))
    for name in expected_journal:
        if found.get(name):
            pass_(f"journal {name} matches")
        else:
            fail(f"journal missing {name}: expected /{expected_journal[name]}/")

    # Durable rows in the target conversation and refusal checks.
    def collections_ready():
        db_ok = bool(db_has_body(markers["wake"], key_b)) and bool(db_has_body(markers["handoff"], key_b))
        return db_ok and not db_has_body(markers["refused_post"], key_b) and not db_has_body(
            markers["refused_wake"], key_b
        ) and not db_has_body(markers["refused_handoff"], key_b)

    db_deadline = time.time() + 60
    while time.time() < db_deadline and not collections_ready():
        time.sleep(2)

    wake_rows = db_has_body(markers["wake"], key_b)
    if wake_rows:
        pass_(f"wake row in target conversation {key_b} message_id={wake_rows[0][1]}")
    else:
        fail(f"no wake row for {markers['wake']} on origin {key_b}")
    handoff_rows = db_has_body(markers["handoff"], key_b)
    if handoff_rows:
        pass_(f"handoff row in target conversation {key_b} message_id={handoff_rows[0][1]}")
    else:
        fail(f"no handoff row for {markers['handoff']} on origin {key_b}")
    for name in ("refused_post", "refused_wake", "refused_handoff"):
        rows = bodies_with_marker(markers[name])
        bad = [r for r in rows if r[0] == key_b]
        if bad:
            fail(f"refused {name} marker reached target conversation {key_b}: {bad[0][1]}")
        else:
            pass_(f"refused {name} marker absent from target conversation {key_b}")

    # Source conversation report: handoff pointer, refused wake/handoff failure lines,
    # and a refused post kept in the source conversation.
    source_conditions = {
        "handoff-pointer": lambda text: f"Moved to {key_b}" in text,
        "refused-wake": lambda text: f"Wake for {UNKNOWN_TARGET} failed:" in text,
        "refused-handoff": lambda text: f"Handoff to {UNKNOWN_TARGET} failed:" in text,
        "refused-post": lambda text: markers["refused_post"] in text,
    }
    source_found = {}

    def source_ready():
        msgs = thread_messages(thread_a, prompt_msg)
        if msgs is None:
            return False
        text = "\n".join(text_of(m) for m in msgs)
        (out / "source-reply.txt").write_text(text)
        for name, check in source_conditions.items():
            source_found[name] = check(text)
        return all(source_found.values())

    src_deadline = time.time() + 60
    while time.time() < src_deadline and not source_ready():
        time.sleep(3)
    if not source_found:
        source_ready()
    for name in source_conditions:
        if source_found.get(name):
            pass_(f"source conversation reports {name}")
        else:
            fail(f"source conversation missing {name}")

    # Accepted POST is visible in the target channel; the refused POST is not.
    channel_conditions = {
        "posted": lambda text: markers["post"] in text,
        "refused-post-absent": lambda text: markers["refused_post"] not in text,
    }
    channel_found = {}

    def channel_ready():
        try:
            lines = operator_post_read(CHANNEL, max(int(msg_a), int(msg_b)))
        except RuntimeError:
            return False
        text = "\n".join(lines)
        (out / "channel-after.txt").write_text(text)
        for name, check in channel_conditions.items():
            channel_found[name] = check(text)
        return all(channel_found.values())

    chan_deadline = time.time() + 60
    while time.time() < chan_deadline and not channel_ready():
        time.sleep(3)
    if not channel_found:
        channel_ready()
    if channel_found.get("posted"):
        pass_(f"target channel {CHANNEL} has posted message {markers['post']}")
    else:
        fail(f"target channel {CHANNEL} missing posted marker {markers['post']}")
    if channel_found.get("refused-post-absent"):
        pass_(f"target channel {CHANNEL} has no refused-post marker")
    else:
        fail(f"refused-post marker {markers['refused_post']} appeared in channel {CHANNEL}")

    if failures:
        print(f"cross-thread-check: {failures} check(s) failed; evidence in {out}")
        return 1
    print(f"cross-thread-check: ok source={thread_a} target={thread_b} out={out}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
