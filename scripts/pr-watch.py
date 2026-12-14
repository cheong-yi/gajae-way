#!/usr/bin/env python3
"""Quiet pull request watch for a gateway script monitor.

Prints only when the review signal changes, so the script trigger submits an event only then and the
persona delivers it. A quiet tick prints nothing and calls no model.

Prints on: the first run, a new change request, a new inline review comment, a check that newly failed,
the close or merge, and the age limit. A head change, a dismissal, an approval or an issue comment only
updates the state file. After the close or the age limit it prints nothing and calls no GitHub API.
A GitHub error prints once per distinct error, and again only after a success.

Usage:
  pr-watch.py --repo OWNER/NAME --pr N --state /path/to/state.json [--max-age-seconds N]
"""

import argparse
import hashlib
import json
import os
import re
import subprocess
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.dont_write_bytecode = True

REPO_NAME = re.compile(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+")
FAILED = ("FAILURE", "TIMED_OUT", "ACTION_REQUIRED")
MAX_AGE_SECONDS = 86400


class WatchError(Exception):
    pass


def gh_json(args):
    try:
        result = subprocess.run(["gh", *args], capture_output=True, text=True, timeout=25, check=False)
    except (OSError, subprocess.TimeoutExpired) as error:
        raise WatchError(error.__class__.__name__) from None
    if result.returncode != 0:
        raise WatchError("gh_failed")
    try:
        return json.loads(result.stdout)
    except ValueError:
        raise WatchError("github_invalid") from None


def failed_names(checks):
    return sorted(item["name"] for item in checks if item["conclusion"] in FAILED)


def fingerprint(body):
    signal = {
        "state": body["state"],
        "draft": body["draft"],
        "head": body["head"],
        "review": body["review"],
        "failed": failed_names(body["checks"]),
        "reviews": sorted((item.get("id"), item.get("state")) for item in body["reviews"]),
        "review_comments": sorted(item.get("id") for item in body["review_comments"]),
        "issue_comments": sorted(item.get("id") for item in body["issue_comments"]),
    }
    return hashlib.sha256(json.dumps(signal, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def snapshot(repo, pr):
    view = gh_json([
        "pr", "view", pr, "--repo", repo,
        "--json", "state,isDraft,headRefOid,reviewDecision,statusCheckRollup,url",
    ])
    reviews = gh_json(["api", f"repos/{repo}/pulls/{pr}/reviews", "--jq", "[.[] | {id, user: .user.login, state}]"])
    comments = gh_json(["api", f"repos/{repo}/pulls/{pr}/comments", "--jq", "[.[] | {id, user: .user.login, path}]"])
    issue_comments = gh_json(["api", f"repos/{repo}/issues/{pr}/comments", "--jq", "[.[] | {id, user: .user.login}]"])
    if not isinstance(view, dict) or not all(isinstance(item, list) for item in (reviews, comments, issue_comments)):
        raise WatchError("github_invalid")
    checks = []
    for item in view.get("statusCheckRollup") or []:
        name = str(item.get("name") or "")[:120]
        # Skipped matrix rows report their unevaluated condition as the name.
        if name and not name.startswith("(") and "github.event" not in name:
            checks.append({"name": name, "conclusion": item.get("conclusion") or ""})
    body = {
        "state": view.get("state"),
        "draft": bool(view.get("isDraft")),
        "head": view.get("headRefOid"),
        "review": view.get("reviewDecision") or "",
        "checks": checks,
        "reviews": reviews,
        "review_comments": comments,
        "issue_comments": issue_comments,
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
    return bool(set(failed_names(body["checks"])) - set(previous.get("failed") or []))


def note(kind, body, previous, max_age):
    failed = ", ".join(failed_names(body["checks"])[:8]) or "none"
    if kind == "closed":
        return f"PR {body['url']} is {body['state'].lower()}. The watch stops here."
    if kind == "timeout":
        return (
            f"PR {body['url']} is still open after {max_age} seconds and has not merged. Head {body['head']}. "
            f"Review decision {body['review'] or 'none'}. Failed checks: {failed}. The watch stops here."
        )
    if kind == "started":
        return (
            f"Watching PR {body['url']}. Head {body['head']}. State {body['state']}, draft {body['draft']}. "
            f"Review decision {body['review'] or 'none'}. Failed checks: {failed}. "
            f"Reviews: {len(body['reviews'])}. Review comments: {len(body['review_comments'])}."
        )
    old_reviews = {item.get("id") for item in previous.get("reviews") or []}
    old_comments = {item.get("id") for item in previous.get("review_comments") or []}
    new_reviews = ", ".join(
        f"{item.get('user')} {item.get('state')}" for item in body["reviews"] if item.get("id") not in old_reviews
    ) or "none"
    new_comments = ", ".join(
        f"{item.get('user')} {item.get('path')}" for item in body["review_comments"] if item.get("id") not in old_comments
    ) or "none"
    return (
        f"PR {body['url']} changed. Head {body['head']}. State {body['state']}, draft {body['draft']}. "
        f"Failed checks: {failed}. New reviews: {new_reviews}. New review comments: {new_comments}."
    )


def decide(state, body, now, max_age):
    if body["state"] in ("CLOSED", "MERGED"):
        return "closed"
    if now >= datetime.fromisoformat(state["started_at"]) + timedelta(seconds=max_age):
        return "timeout"
    if "fingerprint" not in state:
        return "started"
    if state["fingerprint"] == fingerprint(body) or not needs_note(state, body):
        return "quiet"
    return "changed"


def main(argv):
    parser = argparse.ArgumentParser(description="Print a line only when a pull request's review signal changes.")
    parser.add_argument("--repo", required=True)
    parser.add_argument("--pr", required=True)
    parser.add_argument("--state", required=True)
    parser.add_argument("--max-age-seconds", type=int, default=MAX_AGE_SECONDS)
    args = parser.parse_args(argv)
    if not REPO_NAME.fullmatch(args.repo) or not args.pr.isdigit():
        parser.error("--repo must be OWNER/NAME and --pr a number")
    if not 60 <= args.max_age_seconds <= MAX_AGE_SECONDS:
        parser.error(f"--max-age-seconds must be from 60 to {MAX_AGE_SECONDS}")
    path = Path(args.state)
    state = json.loads(path.read_text(encoding="utf-8")) if path.exists() else {"repo": args.repo, "pr": int(args.pr)}
    if state.get("repo") != args.repo or state.get("pr") != int(args.pr):
        sys.exit(f"{path} belongs to {state.get('repo')}#{state.get('pr')}")
    if state.get("stopped"):
        return
    now = datetime.now(timezone.utc)
    state.setdefault("started_at", now.isoformat())
    try:
        body = snapshot(args.repo, args.pr)
    except WatchError as error:
        if state.get("error") != str(error):
            print(f"PR {args.repo}#{args.pr} watch cannot read GitHub: {error}.")
            state["error"] = str(error)
            save(path, state)
        return
    state.pop("error", None)
    kind = decide(state, body, now, args.max_age_seconds)
    if kind != "quiet":
        print(note(kind, body, state, args.max_age_seconds))
    if kind in ("closed", "timeout"):
        state["stopped"] = kind
    state.update(
        fingerprint=fingerprint(body),
        reviews=body["reviews"],
        review_comments=body["review_comments"],
        failed=failed_names(body["checks"]),
    )
    save(path, state)


def save(path, state):
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    temporary = path.with_suffix(".tmp")
    temporary.write_text(json.dumps(state, indent=2) + "\n", encoding="utf-8")
    os.replace(temporary, path)


if __name__ == "__main__":
    main(sys.argv[1:])
