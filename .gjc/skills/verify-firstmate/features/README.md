# FirstMate verification map

Read this index, then drive one feature file. A pass on one file does not cover the others.

## Baseline preconditions

- The test gateway is already running with `GAJAEWAY_HOME=/home/cheongnet/gajaeway/test-state-firstmate-20261015`.
- `.gjc/skills/verify-firstmate/scripts/doctor-test-home.sh` exits 0.
- Channel `1511208447939706972` is `mention-open` with audience `all` in that home.
- Do not drive `/home/cheongnet/gajaeway/state`.

## Driving conventions

- Deterministic steps make no model call and do not post to Discord.
- Start each live run with a new disposable repository and a new `SINCE` timestamp.
- Do not restart a service, open a database, or delete gateway lane state from a recipe.
- An operator-bot post is a stand-in for a human mention. Post it with `scripts/operator-post.py`. Say so in the evidence. Do not print the credential.
- Release a FirstMate lane with `scripts/release-lane.py` before destroying its repository. Never destroy a repository while its lane runs.

## Proof and skip reporting

- Proof is the worker JSONL plus the public work status, not the chat reply.
- Record the helper command, its stdout, and its exit code.
- An uncovered feature stays uncovered. Do not report it as verified through `plan-and-switch`.

## Feature entry contract

Each feature file has an H1, one paragraph, then `Sub-features`, `How to get to it (user POV)`, `Driving it with verify-firstmate`, and `Gotchas`.

## Features

- [Plan and switch](./plan-and-switch.md) passed both runs on 2026-12-09 on the build of `6812fb21e`, runs `plan-switch-20261209T200907Z` and `plan-switch-20261209T200907Z-noplan`. It passed both runs again on 2026-12-10 on the build of `a2f752ab6` (gateway sha256 `83e082e0`), runs `plan-switch-20261210T013047Z` and `plan-switch-20261210T013047Z-noplan`: each exit `0` before and after cleanup, one switch to `opencode-go/deepseek-v4.1-flash` with `thinkingLevel` `high`, first edits on the planning model after `todo_write`, public end `awaiting_checks` after the switch. The text-only run printed `order=plan<continue<todo_write<switch`; the planning run printed `continue=none`. It passed both runs again on 2026-11-28 on the build of the uncertain-receipt and pane-claim fixes, runs `plan-switch-20261128T174821Z` and `plan-switch-20261128T175248Z-noplan`. It passed both runs on 2026-11-28 on the build of `79054b971`, GJC 0.22.0. Evidence is `/home/cheongnet/gajaeway/verify-scratch/plan-switch-20261128T120215Z/evidence.txt` and `/home/cheongnet/gajaeway/verify-scratch/plan-switch-20261128T120215Z-noplan/evidence.txt`. Each made one switch to `opencode-go/deepseek-v4.1-flash` with `thinkingLevel` `high` after a `todo_write` and its first edit batch, then ended in `awaiting_checks`. In the text-only run the first two replies were text only, and the plan nudge, the continue nudge, `todo_write` and the switch came in that order. The mentions were operator-bot stand-ins. The repositories had no remote, so that wait is not a checks pass. This pass does not cover the other files.
- [Secondmate correction](./secondmate-correction.md) passed on 2026-12-09 on the build of `6812fb21e`, run `fm-correction-20261209T200103Z`, with the first mate relaying by `[WAKE:lane:<lane>]`. It passed again on 2026-12-10 on the build of `a2f752ab6` (gateway sha256 `83e082e0`), run `fm-correction-20261210T012245Z`: the first mate relayed by `[WAKE:lane:fm-correction-20261210T012245Z]` and ran no correction, the pane ran it, the lane held `done` 156 s in one session, `correction-evidence.sh` exited `0` before and after cleanup, `release-lane.py` exited `0`, and the pane's shell printed the test-home `gajaeway` path with `GAJAEWAY_HOME`. It passed again on 2026-11-28, run `fm-correction-20261128T175504Z`, on the build of the uncertain-receipt and pane-claim fixes. It has the first mate relay an owner addition to the pane, and the secondmate correct its own lane after that lane reached `done` and stayed held past at least two sweeps. The pane's correction is admitted only behind the first mate's recorded wake. Passed on 2026-11-28, runs `fm-correction-20261128T143351Z` on `b363a1cb5` and `fm-correction-20261128T145942Z` on `cc097ef0f`: held `done` for 156 s in one session, same session id after the correction, one appended attempt, no replacement session, result reported in the pane. Evidence is under `/home/cheongnet/gajaeway/verify-scratch/` in each run's directory. The earlier passes on `attempt_ended` lanes, `fm-correction-20261128T114915Z` and `fm-correction-20261128T120617Z`, predate the done hold and the wake check.
- [Same-lane follow-up](./same-lane-follow-up.md) asks a settled lane for a second change. Driven on `smoke-live-20261111T083049Z` while `awaiting_checks`. The correction was refused, and a start is held for that wait. Not a cheap-model pass.
- [New session starts strong](./new-session-starts-strong.md) starts a fresh lane after a switched one. Observed on `smoke-live-20261111T085741Z`. Operator-bot stand-in.
- [Failed-attempt correction](./failed-attempt-correction.md) is the old name. The gateway corrects an accepted completed attempt that is not awaiting checks. A failed attempt is not the predecessor. The refusal on `smoke-live-20261111T083049Z` is recorded. The accept path is uncovered.
- [Pane](./pane.md) is the secondmate view: `--firstmate` opens the pane and creates no lane, the opening line is the bot's notice, and the pane's ordinary work start creates the lane. The gateway claims the pane before the create request, so a concurrent submission, or a replay before the open is confirmed, opens no second thread. The local check is `scripts/pane-order-check.sh`. No passing live run behind this order.
- [Uncertain receipt](./uncertain-receipt.md) keeps a FirstMate attempt open, re-read once every 60 seconds and never resent, until its receipt settles. No approval hold opens before then. The local check is `scripts/uncertain-receipt-check.sh`. The test home cannot produce an uncertain receipt on demand, so there is no live run.
- [Pane parent channel](./pane-parent-channel.md) records the matched `repo-<slug>` channel as the pane's child parent. The local adapter match is in the same check. Passed live on 2026-12-10 on the build of `a2f752ab6`, run `pane-parent-20261210T013411Z`: pane thread `1580397284280238153` has `parent_id` `1570682840037728449`, `release-lane.py` exit `0` before cleanup. It passed on 2026-12-09, run `pane-parent-20261209T201240Z`: the pane opened under `repo-gajae-way`, channel `1570682840037728449`.
- [Scoped closeout](./scoped-closeout.md) retires a FirstMate lane with a closeout file. Uncovered. No real closeout file, and plain retire was not rerun.
- [Awaiting checks](./awaiting-checks.md) is the pull-request checks cycle. Uncovered. A missing `origin` still starts that wait in this checkout and in upstream `dev`. That is a confirmed bug, not a passing checks cycle. GJC 0.22.0 does not have this state.
- [Red report correction](./red-report-correction.md) reports a FirstMate lane's red checks to the secondmate, which may spend one checks correction under the report's `messageId`. Passed on 2026-12-10 on the build of `a2f752ab6`, run `red-report-20261210T012751Z`: the report carried `pr=1`, the head sha, `verify-notes-check` and the log tail with the marker's line, the pane's correction used that `messageId` and `priorOpRef`, the bound went to `1`, the correction appended one attempt in the same session, commit `00e8062` fixed the line and settled `done`, and `release-lane.py` exited `0`.
