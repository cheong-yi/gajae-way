#!/usr/bin/env python3
"""Quiet pull request watch for a gateway script monitor.

Writes a new line only when the review signal changes and saves it with the state it reports. Every run prints
the saved line and exits with code 78. The gateway stores each line once, so a line it missed arrives on the next
run and a quiet tick calls no model. The time in a line keeps two lines from being the same.

Writes a line on: the first run, a new change request, a new inline review comment, a check or commit status that
newly failed or failed again on a new head, and the close or merge. A head change alone, a dismissal, an
approval or an issue comment only updates the state file. There is no age limit: the watch ends only when
the PR merges or closes, or when its monitor is removed. The close or merge prints the final line and exits
with code 79, and the gateway then disables the monitor. Until it does, each run prints that line again. A
GitHub error is one line per distinct error, and again only after a success. It does not replace the saved line.

Usage:
  pr-watch.py --repo OWNER/NAME --pr N --state /path/to/state.json
"""

import argparse
import json
import os
import re
import subprocess
import sys
import time
from pathlib import Path

sys.dont_write_bytecode = True

# The gateway kills a monitor script after 30 seconds, so all GitHub reads of one run share this deadline.
DEADLINE = time.monotonic() + 20
# Tells the gateway that the watch is over: FINISHED_EXIT_CODE in packages/gateway/src/monitors/triggers/script.ts.
FINISHED = 79
# Tells the gateway that the line may be a repeat: REPEATED_EXIT_CODE in the same file.
REPEATED = 78
REPO_NAME = re.compile(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+")
# One rule with packages/gateway/src/orchestrator/gh-checks.ts. ERROR is a commit status, the rest are check runs.
FAILED = ("FAILURE", "ERROR", "TIMED_OUT", "CANCELLED", "ACTION_REQUIRED", "STARTUP_FAILURE")


class WatchError(Exception):
    pass


def run_gh(args):
    left = max(DEADLINE - time.monotonic(), 0)
    try:
        result = subprocess.run(["gh", *args], capture_output=True, text=True, timeout=left, check=False)
    except (OSError, subprocess.TimeoutExpired) as error:
        raise WatchError(error.__class__.__name__) from None
    if result.returncode != 0:
        raise WatchError("gh_failed")
    return result.stdout


def gh_json(args):
    try:
        return json.loads(run_gh(args))
    except ValueError:
        raise WatchError("github_invalid") from None


def gh_api_items(endpoint, jq):
    stdout = run_gh(["api", "--paginate", endpoint, "--jq", jq])
    decoder = json.JSONDecoder()
    items = []
    index = 0
    try:
        while True:
            while index < len(stdout) and stdout[index].isspace():
                index += 1
            if index >= len(stdout):
                return items
            item, index = decoder.raw_decode(stdout, index)
            if not isinstance(item, dict):
                raise WatchError("github_invalid")
            items.append(item)
    except ValueError:
        raise WatchError("github_invalid") from None


def failed_checks(rollup):
    """The [type, workflow, name] of each check and commit status whose latest run failed."""
    latest = {}
    for item in rollup:
        name = str(item.get("name") or item.get("context") or "unknown")
        started = item.get("startedAt") or ""
        # gh prints year 1 for a run that has not started; without a time the later entry is the newer run.
        started = "" if started.startswith("0001") else started
        key = (item.get("__typename") or "", item.get("workflowName") or "", name)
        if key not in latest or not started or started >= latest[key][0]:
            latest[key] = (started, item.get("conclusion") or item.get("state"))
    return sorted(list(key) for key, (_, result) in latest.items() if result in FAILED)


def snapshot(repo, pr):
    view = gh_json([
        "pr", "view", pr, "--repo", repo,
        "--json", "state,isDraft,headRefOid,reviewDecision,statusCheckRollup,url",
    ])
    reviews = gh_api_items(f"repos/{repo}/pulls/{pr}/reviews", ".[] | {id, user: .user.login, state}")
    comments = gh_api_items(f"repos/{repo}/pulls/{pr}/comments", ".[] | {id, user: .user.login, path}")
    if not isinstance(view, dict):
        raise WatchError("github_invalid")
    body = {
        "state": view.get("state"),
        "draft": bool(view.get("isDraft")),
        "head": view.get("headRefOid"),
        "review": view.get("reviewDecision") or "",
        "failed_checks": failed_checks(view.get("statusCheckRollup") or []),
        "reviews": reviews,
        "review_comments": comments,
        "url": view.get("url") or f"https://github.com/{repo}/pull/{pr}",
    }
    if body["state"] not in ("OPEN", "CLOSED", "MERGED") or not isinstance(body["head"], str):
        raise WatchError("github_invalid")
    return body


def needs_note(previous, body):
    """A note costs one persona turn, so print only when the change can require a code edit."""
    old_reviews = {item.get("id"): item.get("state") for item in previous.get("reviews") or []}
    for item in body["reviews"]:
        if item.get("state") == "CHANGES_REQUESTED" and old_reviews.get(item.get("id")) != "CHANGES_REQUESTED":
            return True
    old_comments = {item.get("id") for item in previous.get("review_comments") or []}
    if any(item.get("id") not in old_comments for item in body["review_comments"]):
        return True
    # A failure on a new head is a new failure. A state file without a head predates this rule.
    if previous.get("head", body["head"]) != body["head"]:
        return bool(body["failed_checks"])
    # After the earlier script these are names cut to 120 characters.
    known = previous.get("failed_checks") or []
    return any(check not in known and check[2][:120] not in known for check in body["failed_checks"])


def listed(items):
    """The count and the first items, so a note stays short. The note's link has the rest."""
    more = ", ..." if len(items) > 8 else ""
    return f"{len(items)} ({', '.join(item[:120] for item in items[:8])}{more})" if items else "none"


def note(kind, body, previous):
    failed = listed([name for _, _, name in body["failed_checks"]])
    if kind == "closed":
        return (
            f"PR {body['url']} is {body['state'].lower()}. "
            "The watch stops here; remove the watch with `gajaeway monitors remove <id>`."
        )
    if kind == "started":
        return (
            f"Watching PR {body['url']}. Head {body['head']}. State {body['state']}, draft {body['draft']}. "
            f"Review decision {body['review'] or 'none'}. Failed checks: {failed}. "
            f"Reviews: {len(body['reviews'])}. Review comments: {len(body['review_comments'])}."
        )
    old_reviews = {item.get("id") for item in previous.get("reviews") or []}
    old_comments = {item.get("id") for item in previous.get("review_comments") or []}
    new_reviews = listed([
        f"{item.get('user')} {item.get('state')}" for item in body["reviews"] if item.get("id") not in old_reviews
    ])
    new_comments = listed([
        f"{item.get('user')} {item.get('path')}" for item in body["review_comments"] if item.get("id") not in old_comments
    ])
    return (
        f"PR {body['url']} changed. Head {body['head']}. State {body['state']}, draft {body['draft']}. "
        f"Failed checks: {failed}. New reviews: {new_reviews}. New review comments: {new_comments}."
    )


def decide(state, body):
    if body["state"] in ("CLOSED", "MERGED"):
        return "closed"
    if "reviews" not in state:
        return "started"
    return "changed" if needs_note(state, body) else "quiet"


def main(argv):
    parser = argparse.ArgumentParser(description="Print a line only when a pull request's review signal changes.")
    parser.add_argument("--repo", required=True)
    parser.add_argument("--pr", required=True)
    parser.add_argument("--state", required=True)
    args = parser.parse_args(argv)
    if not REPO_NAME.fullmatch(args.repo) or not args.pr.isdigit():
        parser.error("--repo must be OWNER/NAME and --pr a number")
    path = Path(args.state)
    state = json.loads(path.read_text(encoding="utf-8")) if path.exists() else {"repo": args.repo, "pr": int(args.pr)}
    if state.get("repo") != args.repo or state.get("pr") != int(args.pr):
        sys.exit(f"{path} belongs to {state.get('repo')}#{state.get('pr')}")
    if state.get("stopped"):
        # An earlier version printed the final line and left the monitor running.
        sys.exit(FINISHED)
    if "failed" in state:
        # The earlier script saved last. What this one saved before that is out of date.
        state["failed_checks"] = state.pop("failed")
        state.pop("line", None)
        state.pop("error_line", None)
    try:
        body = snapshot(args.repo, args.pr)
    except WatchError as error:
        if state.get("error") != str(error):
            state["error"] = str(error)
            state["error_line"] = stamped(f"PR {args.repo}#{args.pr} watch cannot read GitHub: {error}.")
            save(path, state)
        return repeat(state.get("error_line"))
    state.pop("error", None)
    state.pop("error_line", None)
    kind = decide(state, body)
    if kind == "closed":
        print(note(kind, body, state))
        sys.exit(FINISHED)
    if kind != "quiet":
        state["line"] = stamped(note(kind, body, state))
    state.update(
        reviews=body["reviews"],
        review_comments=body["review_comments"],
        failed_checks=body["failed_checks"],
        head=body["head"],
    )
    save(path, state)
    repeat(state.get("line"))


def stamped(line):
    return f"{line} Noted {time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime())}."


def repeat(line):
    """Prints a saved line. A state file from an earlier version has none."""
    if line:
        print(line)
        sys.exit(REPEATED)


def save(path, state):
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    temporary = path.with_suffix(".tmp")
    temporary.write_text(json.dumps(state, indent=2) + "\n", encoding="utf-8")
    os.replace(temporary, path)


if __name__ == "__main__":
    main(sys.argv[1:])
