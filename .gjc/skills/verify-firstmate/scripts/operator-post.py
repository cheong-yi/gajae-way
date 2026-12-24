#!/usr/bin/env python3
"""Operator-bot stand-in for a human mention in the verify-firstmate live drives.

Reads the operator bot token from the Discord adapter's RAM copy, never prints it,
and hands it to curl on stdin. Prints ids and message text only.

  operator-post.py thread <thread-name> <text-file>
      Mention the test bot with the file's text in channel 1511208447939706972,
      then open a public thread on that message. Prints message_id, thread_id, parent_id.
  operator-post.py reply <thread-id> <text-file>
      Mention the test bot with the file's text inside an existing thread.
  operator-post.py read <thread-id> [after-message-id]
      Print all the thread's messages after that id, oldest first, as JSON lines.
      The test channel's own id is accepted too.
  operator-post.py channel <thread-id>
      Print the thread's parent_id, the live check for pane-parent-channel.

reply refuses with exit 2 unless the thread's parent_id is the test channel
1511208447939706972, checked through the API first. read and channel also
accept the pane repo channel 1570682840037728449 and the cross-thread target
parent 1511099521902575627. thread posts only in the test channel.

The text is read from a file so the shell never expands it. Exit 0 on success,
2 on an HTTP error or a thread outside the test channel, 64 on usage.
"""
import json
import subprocess
import sys

TOKEN_FILE = "/run/user/1000/gajaeway-discord/token"
API = "https://discord.com/api/v10"
CHANNEL = "1511208447939706972"
# Known non-test parents whose threads read and channel may inspect.
READ_PARENTS = (CHANNEL, "1570682840037728449", "1511099521902575627")
TEST_BOT = "1557246454714736723"


def api(method: str, path: str, body: dict | None = None, allow: tuple[int, ...] = ()):
    token = open(TOKEN_FILE).read().strip()
    config = f'header = "Authorization: Bot {token}"\n'
    args = ["/usr/bin/curl", "-sS", "--max-time", "20", "-K", "-", "-X", method, "-H", "Content-Type: application/json"]
    if body is not None:
        args += ["-d", json.dumps(body)]
    args += ["-w", "\n%{http_code}", API + path]
    out = subprocess.run(args, input=config, capture_output=True, text=True, check=False)
    payload, _, code = out.stdout.rpartition("\n")
    if code not in ("200", "201"):
        if code == "400" and allow and json.loads(payload or "{}").get("code") in allow:
            return None
        print(f"operator-post: HTTP {code or 'error'}: {payload[:300] or out.stderr.strip()[:300]}", file=sys.stderr)
        sys.exit(2)
    return json.loads(payload)


def mention(path: str) -> str:
    text = open(path).read().strip()
    # The drive file holds the text without a mention; add it only when it is missing.
    return text if text.startswith(f"<@{TEST_BOT}>") else f"<@{TEST_BOT}> {text}"


def require_test_thread(thread_id: str, allowed: tuple[str, ...] = (CHANNEL,)) -> dict:
    if not thread_id.isdigit():
        print(f"operator-post: refusing thread {thread_id!r}: not a numeric Discord id", file=sys.stderr)
        sys.exit(2)
    thread = api("GET", f"/channels/{thread_id}")
    if thread.get("parent_id") not in allowed:
        print(
            f"operator-post: refusing thread {thread_id}: parent_id={thread.get('parent_id')!r}; only {', '.join(allowed)} is allowed",
            file=sys.stderr,
        )
        sys.exit(2)
    return thread


def main(argv: list[str]) -> int:
    if len(argv) == 3 and argv[0] == "thread":
        msg = api("POST", f"/channels/{CHANNEL}/messages", {"content": mention(argv[2])})
        # The test gateway may open the thread on the mention first (code 160004).
        # A message's thread has the message's id, so read that thread instead.
        thread = api("POST", f"/channels/{CHANNEL}/messages/{msg['id']}/threads", {"name": argv[1]}, (160004,))
        if thread is None:
            thread = api("GET", f"/channels/{msg['id']}")
        print(f"message_id={msg['id']}")
        print(f"thread_id={thread['id']}")
        print(f"parent_id={thread.get('parent_id')}")
        print("stand_in=operator-bot")
        return 0
    if len(argv) == 3 and argv[0] == "reply":
        require_test_thread(argv[1])
        msg = api("POST", f"/channels/{argv[1]}/messages", {"content": mention(argv[2])})
        print(f"message_id={msg['id']}")
        print("stand_in=operator-bot")
        return 0
    if len(argv) in (2, 3) and argv[0] == "read":
        if argv[1] != CHANNEL:
            require_test_thread(argv[1], READ_PARENTS)
        after = argv[2] if len(argv) == 3 else "0"
        while page := sorted(api("GET", f"/channels/{argv[1]}/messages?limit=100&after={after}"), key=lambda m: int(m["id"])):
            for message in page:
                print(json.dumps({"id": message["id"], "at": message["timestamp"], "author": message["author"]["id"], "content": message["content"]}))
            after = page[-1]["id"]
        return 0
    if len(argv) == 2 and argv[0] == "channel":
        thread = require_test_thread(argv[1], READ_PARENTS)
        print(f"thread_id={thread['id']}")
        print(f"parent_id={thread.get('parent_id')}")
        return 0
    print(__doc__, file=sys.stderr)
    return 64


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
