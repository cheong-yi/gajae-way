---
name: verify-firstmate
description: "Drive a FirstMate lane on the Gajaeway test home and prove the prewalk path. Use after changing the lane-switch patch or the lane policy extension, work.prewalk, or the test home deployment, before claiming that path works."
---

# Verify FirstMate

This skill drives the running FirstMate test home the way a mention does. It does not launch a gateway. The path it verifies is prewalk, the `work.prewalk` setting. It verifies the order where the secondmate pane opens first and its ordinary work start creates the lane. The plan and the switch are one path, and that path is the feature `plan-and-switch`.

Two speeds. Never mix them.

- Deterministic. No model call and no Discord. Run it first.
- Live. One mention starts one lane. It is never part of the deterministic command.

Paths:

- `SKILL=.gjc/skills/verify-firstmate` in this checkout, the Gajaeway lane checkout.
- `TEST_HOME=/home/cheongnet/gajaeway/test-state-firstmate-20261015`.
- `SCRATCH=/home/cheongnet/gajaeway/verify-scratch/<run-id>`.

## Launch

There is nothing to start. The test gateway is the user unit `gajaeway-test-gateway.service`, with `GAJAEWAY_HOME=$TEST_HOME`. Ready means the doctor passes. A live PID alone is not ready. If the doctor fails, stop. A drive does not restart a service. Two things do: installing a build, and a change to a `work.*` setting, which takes effect only on restart. Both restart `gajaeway-test-broker` and `gajaeway-test-gateway` and no other unit.

Do not drive the home at `/home/cheongnet/gajaeway/state`. Do not start a second gateway for the same test home.

## Doctor

```sh
.gjc/skills/verify-firstmate/scripts/doctor-test-home.sh
```

Exit 0 and a final line `doctor: ok` are the only pass. It checks `work.prewalk`, the patch receipt, the installed system prompt has no `<soul>` block, the daemon binary, and that the daemon started after `config.json`.

## Deterministic command

```sh
RUN=det-$(date -u +%Y%m%dT%H%M%SZ)
.gjc/skills/verify-firstmate/scripts/doctor-test-home.sh &&
.gjc/skills/verify-firstmate/scripts/disposable-repo.sh create /home/cheongnet/gajaeway/verify-scratch/$RUN/repo &&
.gjc/skills/verify-firstmate/scripts/disposable-repo.sh destroy /home/cheongnet/gajaeway/verify-scratch/$RUN/repo
```

This proves the doctor and the disposable repository. It does not prove a lane.

## Drive

The map is `features/README.md`. Drive one feature file at a time. A pass on one file does not cover the others.

### Installed build

The installed build is the `dev` tree at `a5b07e6d0` (gateway sha256 `316741fd65077be323967d233a02c83ebffe3f7c629b5db821910c5fc0a6ca81`, CLI sha256 `0a1c8713fbc1e291902d386bee1062871499f9180f2f1361689b619579c6aa8e`, built from the clean checkout at `/home/cheongnet/gajaeway/verify-scratch/rel-a5b07e6d0-20261217/src` and installed by `scripts/swap.sh --release src/dist --gjc /home/cheongnet/gajaeway/verify-scratch/rel-a5b07e6d0-20261217/gjc-home-2/gjc/0.23.0 --test --wait 60` at 2026-12-17T13:51Z with `RESULT OK`, schemaVersion 48, forkSchemaVersion 1005, backup `backups/swap-20261217T135050Z.db`). The gjc 0.23.0 prefix carries the lane-switch and no-soul patches then the policy module, receipt `3c5e324ecace734434ac1e7874f38aab3e6a9249667fec79decf6c60d8a06ccc`. The installed system prompt has no `<soul>` block (sha256 `996bdcaaaa7b4c3a420649456a7c173ce3cb7ddf9ee9f5e56b46eb529ff9b544`). The legacy schema 51 database was relabeled to 1001 through 1005 with the original `applied_at` values preserved, base row 1000 was added, and upstream 47 and 48 were fresh. The doctor passed, the deterministic command passed in run `det-20261217T135137Z`, and the full live sweep is recorded below. The test home's `config.json` (sha256 `e173476500940aaedb7f72541fee3d928b6f0ebdee663d180b597709be80c8e9`) and `broker/agent/config.yml` (sha256 `67698e017a6e16aab0c426013b13459005584a62fdf973ebd90fa8a73c536307`) were restored byte-identical after the drives, the test units were restarted, and the doctor returned `doctor: ok`. No product code was changed in this sweep.

The current order: `gajaeway work start --firstmate FILE` records the assignment and opens the task's secondmate pane. It creates no lane and no session. That secondmate's ordinary `gajaeway work start NAME --cwd WORKTREE "<mandate text>"` creates the lane, with the pane as parent. A pane that does not open is a held result. Do not treat the submission as a started lane.
The explicit local check for that order is `.gjc/skills/verify-firstmate/scripts/pane-order-check.sh`. Exit 0 means the named unit tests passed. Exit 1 means one failed. That command does not post to Discord, and it does not prove the live thread `parent_id`.

The mention in that file can be posted by an operator bot into channel `1511208447939706972`. That post is a stand-in for a human mention. Do not print the bot credential. A human mention remains unverified until a person posts one.

### Full sweep on the installed build (2026-12-17 a5b07e6d0)

The installed build is the `dev` tree at `a5b07e6d0`, as described under Installed build. The pre-install database was legacy schema 51. A forced health-failure drill (`swap-20261217T134902Z`) rolled back with `RESULT ROLLED_BACK`, `restore_post_check schema=51`, `restore_ok`, byte-identical old binaries and gjc prefix, and healthy units; the clean swap (`swap-20261217T135050Z`) installed `a5b07e6d0` with `RESULT OK`, schemaVersion 48, forkSchemaVersion 1005, preserved the `applied_at` values of relabeled rows 1001 through 1005 (`2026-12-11T07:50:51.980Z`, `2026-12-13T07:18:09.303Z`, `2026-12-13T07:18:09.315Z`, `2026-12-13T07:18:10.075Z`, `2026-12-16T21:35:38.302Z`), and added base row 1000 and fresh upstream 47 and 48. The doctor and deterministic checks passed in run `det-20261217T135137Z`: `doctor: ok`, disposable repo create and destroy exit 0, `pane-order-check.sh` exit 0, and `uncertain-receipt-check.sh` exit 0. The new checks also passed: `cross-thread-check.py` (`ctm-20261217T141754Z`, out `xt3-20261217T141754Z`), `directive-check.py` (`dir-20261217T141847Z`), `swap-rollback-check.sh` (`swaprb-20261217T135231Z`), and `backup-restore-check.py` (`backup-restore-20261217T135217Z`). The full sweep used the worktree feature files, with operator-bot stand-ins for mentions and test-only `gh` stubs where the feature files ask for them:

- `plan-and-switch`: `ps-20261217T142116Z` (session `8fd260ed-612f-4199-b0a4-ff0a3378444a`) and `ps-20261217T142249Z-noplan` (session `b923b95a-733b-4dc4-8e3f-653e4a2f20f8`); both `live-evidence.sh` exit 0, one switch each to `opencode-go/deepseek-v4.1-flash` with `thinkingLevel` `high` at 14:22:14.697Z and 14:23:54.808Z, public end after the switch, and the text-only run printed `order=plan<continue<todo_write<switch`.
- `new-session-starts-strong`: `ps-20261217T142249Z-noplan`, session `b923b95a-733b-4dc4-8e3f-653e4a2f20f8`; startup default `anthropic/claude-3-haiku-20240307` replaced by `anthropic/claude-opus-5-5` at entries 5 and 7 before the first user message at entry 10 and the first edit.
- `per-lane-prewalk`: runs `ploff-20261217T142519Z`, `plskip-20261217T142551Z`, `plon-20261217T142644Z`, and `plenv-20261217T142728Z`; off and env lanes ended `attempt_ended` with `prewalk:false` and row `prewalk=off`, no prewalk plan, checklist, switch, or notice, and host `GAJAEWAY_LANE_POLICY=1` with no `GAJAEWAY_LANE_SWITCH`; skip lane had `modelSwitchSkip` `same_model_and_level` for `opencode-go/deepseek-v4.1-flash:high` with one `prewalk-plan` and one `prewalk-notice`, no switch, and row `prewalk=on`; on lane had one switch with level and first-edit PASS lines, row `prewalk=on`, and only the `--cwd` public-end line failing.
- `prewalk-summary-readd`: `psr-20261217T142836Z`, session `d44d7d15-0246-4b68-abaa-bd42231d0161`, automatic compaction path with threshold `50000`; initial `prewalk-plan` at entry 14 and checklist at entry 21, switch at 18, then compactions at entries 49, 73, and 90 each followed by one `prewalk-checklist` at 50, 74, and 91, with no duplicates. `config.yml` was restored byte-identical and the test units restarted; doctor ok. The gateway log did not expose the re-add line; the session JSONL is the proof.
- `awaiting-checks`: `acgg-20261217T143236Z` settled `done` at attempt end with the green stub already present; `acgg-20261217T143631Z` entered `awaiting_checks` before the stub was installed, then logged `awaiting_checks_settled ... pr=1 outcome=passed` and settled `done`; `ored-20261217T143752Z` ordinary red re-steered twice and logged `awaiting_checks_settled ... outcome=failed reason=checks=red(verify-notes-check) after 2 re-steers`, ending `awaiting_operator` after three attempts.
- `red-report-correction`: `rr220261217T144125Z` and `rrb20261217T144318Z`; pane reports carried `pr=1`, full head, `verify-notes-check`, marker log line, `messageId`, and `priorOpRef`; in `rr220261217T144125Z` the correction ran in the same session `56013640-4a08-4cd9-8057-efbfd636d140`, settled `done`, and `correction-evidence.sh` exited 0; `rrb20261217T144318Z` reached two corrections and the third was refused `checks_correction_bound`. `refused-send-refund` stayed unit-tested only.
- `failed-attempt-correction`: `rr220261217T144125Z` refusal while `awaiting_checks` (`correction_predecessor_not_settled`) and `fmc-20261217T145430Z` accepted correction in the same task, thread, and session `f03a9cf2-aa57-41fe-8e1d-f2499dc02f76`.
- `same-lane-follow-up`: `slf2-20261217T145109Z`; same session `be7b84ef-ae26-46bc-92af-03dba0194d0b`, new completed attempt `gw-work-slf2-20261217t145109z-01ma27vkc74gcpthwgphmv4224`, one switch line at 14:52:03.793Z, follow-up commit `746d696`, and `live-evidence.sh` exit 0.
- `first-mate-wake`: `ps-20261217T142249Z-noplan`, `slf2-20261217T145109Z`, `fmc-20261217T145430Z`, `rr220261217T144125Z`, `rrb20261217T144318Z`, and `pp-20261217T150406Z`; pane and `:firstmate` rows with equal bodies for attempt outcomes, red checks copies without `messageId=` or `priorOpRef=`, the first mate turn opened from the copy, and every copy count stayed one per report after the later gateway restarts; `wake-fallback` stayed unit-tested only and the installed binary carries the gate guidance.
- `pane`: `pp-20261217T150406Z`; pane open at 15:06:04.194Z before attempt start at 15:06:20.721Z; pane made only start and read-only inspect calls; no edit; worktree commit `dd932f4` unchanged.
- `pane-parent-channel`: `pp-20261217T150406Z`; pane thread `1583138217534693398` has `parent_id=1570682840037728449`; `release-lane.py` exit 0.
- `secondmate-correction`: `fmc-20261217T145430Z`; done hold 156 seconds, at least two 60-second sweeps; first mate woke the pane with a `[WAKE:lane:fmc-20261217T145430Z]` reply and no `work start --firstmate-correction` bash call; wake row `wake:d86f6c4a34caf93bfc61cd80b1b61657` came from thread `1583135311528198247` to pane thread `1583135414384984215`; correction ran in the same session as attempt `gw-work-fmc-20261217t145430z-01ma2801vfn1atg07xahccx4z1` with commit `47a634a`, the pane shell showed the test-home `bin/gajaeway` and `GAJAEWAY_HOME`, and release exited 0.
- `scoped-closeout`: `slf2-20261217T145109Z`, `fmc-20261217T145430Z`, and `pp-20261217T150406Z`; plain retire refused `firstmate_scoped_release_required`; `release-lane.py` exited 0 for all three, including only gjc runtime state untracked in `fmc`; session JSONL kept. `release-held-by-abandonment` and `release-after-child-report` stayed unit-tested only.
- `no-progress`: `nop-20261217T150206Z`, session `f63f9ac0-3e24-430b-9aa2-f9c4a54fb892`, eight identical `read README.md` calls at entries 10 through 24, `prewalk-notice` `no_progress read repeated 8 times` at entry 26 and `work_no_progress ... source=lane_policy`; attempt `errorCode: no_progress`, one attempt, no successor.
- `pr-watch-monitor`: monitor `3e1132f4-cd99-4e15-9dab-2f885d57f48c`, PR 966, one delivered event `aab131c2-c7a4-4412-a280-e32891475f8e` with stage `delivered`, one note `1583137467840598026` mentioning `1557246454714736723` only, quiet re-read count 1; removed cleanly and the state file deleted; the merge and close line stays script-tested only.
- `cross-thread-messages`: `ctm-20261217T141754Z`, out `xt3-20261217T141754Z`, source thread `1583126098089222308`, target thread `1583126103827157065`; `probe_replied=true`; PASS for journal post, wake, handoff, refused post, refused wake, refused handoff; target origin has `wake:0804abb0d7a8552176714067b40f940e` and `handoff:abeb6fcb4da129a47585b8bfc7642d91` and no refused markers; source reports all refusals; target channel has the post marker; `cross-thread-check: ok`.
- `standing-directives`: `dir-20261217T141847Z`; add steered into lane `vfd-a-20261217T141847Z` with `wd-4aaa77cd scope=owner`, lane session carried the new-directive block; lane `vfd-b-20261217T141847Z` first user message prepended the standing block before the task; remove dropped it from `work directive list`; lane `vfd-c-20261217T141847Z` carried none; `directive-check: ok`, all three lanes retired, repos destroyed; `work directive list` empty.
- `uncertain-receipt`: `uncertain-receipt-check.sh` exited 0 in `det-20261217T135137Z`; no live receipt was produced.
- `operator-wait-retire`: run `ow-20261217T150820Z`; timed sweep `opw1-ow-20261217T150820Z` retired at 15:10:50.085Z with one report carrying `worktree=`, `branch=`, and match `head=`, worktree kept; live force refused on `opw2b-ow-20261217T150820Z` while the session was live, then forced retire after the dead host logged `reason=operator_force` and `cause=session_dead`; `opw3-ow-20261217T150820Z` retired by `work retire --all-dead`; stranded `opw4b-ow-20261217T150820Z` refused plain retire, dry-run and real `work dispose` with `opw4b-dispose-1` recorded `priorState: awaiting_operator` and actor `local-operator`, repeat returned identical bytes, a different key returned `conflicting disposition`, and `work start` held; nested `opparent-ow-20261217T150820Z` / `opchild-ow-20261217T150820Z` had two consumed reports both carrying the child attempt as `source_op_ref`. `config.json` was restored byte-identical (sha256 `e173476500940aaedb7f72541fee3d928b6f0ebdee663d180b597709be80c8e9`) and doctor returned `doctor: ok`.
- `swap-rollback`: `swaprb-20261217T135231Z`, backup `backups/swap-20261217T135518Z.db`; forced health failure logged `rolling back reason=health-failed` and `RESULT ROLLED_BACK` (exit 1); `restore_ok` and `restore_post_check schema=48 fork=1005 history=current`; binaries and gjc prefix restored byte-identical, staged copy parked, `gjc/current` unchanged, units active, ready true, database and backup integrity ok, doctor ok; `swap-rollback-check: ok`.
- `swap-backup-restore`: `backup-restore-20261217T135217Z`, backup `backups/swap-20261217T135050Z.db` sha256 `46766f9a54141ad18d5ef80f308a7ad45b625a9e5dbba65989d99d29a0e567be`; self-contained with no nonempty `-wal`, `PRAGMA integrity_check` ok, max migration 51; scratch restore reported `restore_ok` and `restore_post_check schema=51 fork=0 history=legacy`, restored file byte-identical with integrity ok and schema 51, journal removed, replaced scratch database preserved under `pre-restore-*`; `backup-restore-check: ok`.

## Evidence

Proof is the worker session JSONL and the public work status, not the Discord reply.

```sh
.gjc/skills/verify-firstmate/scripts/live-evidence.sh --since "$SINCE"
```

Exit codes: `0` pass, `1` the attempt ended with a missing or extra switch line, `2` warn line, `3` no worker session, `4` the attempt ended and the public end is missing or before the switch, `5` the attempt is still open, `6` an edit-type result came from the wrong model or before a successful `todo_write`, `7` the switch's `model_change` has no `thinkingLevel` or one that differs from the level the switch applied, `8` with `--expect-continue` only, no continue nudge before the first successful `todo_write` or no switch after it, `64` usage. Every worker with one switch prints a `NUDGES` line with the session-log index and time of the plan nudge, the continue nudge, the first successful `todo_write` and the switch. Exit `5` is not a result. A maintain pass waits, and does not record it as a failure.

Save the stdout at `$SCRATCH/evidence.txt`. The JSONL stays under `$TEST_HOME/broker/agent/sessions/` after cleanup.

## Cleanup

```sh
.gjc/skills/verify-firstmate/scripts/disposable-repo.sh destroy "$SCRATCH/repo"
```

Cleanup removes the disposable repository and the worktrees it registered. It does not delete session JSONL, `$SCRATCH/evidence.txt`, or `$TEST_HOME/lanes/`. After cleanup, rerun `live-evidence.sh --since "$SINCE"`. The same JSONL path must still print. A later status may drop `op`. The saved `evidence.txt` is the receipt proof. The rerun still passes when the attempt record ended after the switch.

## Helpers

All are executable and live in `.gjc/skills/verify-firstmate/scripts/`.

- `doctor-test-home.sh [test-home]` reads the deployment and writes nothing.
- `disposable-repo.sh create [--local-origin] <absolute-path>` creates a repository with no remotes and one setup commit. `--local-origin` adds an empty bare `origin` at `<path>.origin/<basename>.git`, so the origin's repository name, and the pane's repo slug, is the path's basename. The correction drive and the pane-parent drive use it. `destroy` removes only a repository this helper created, and its local origin.
- `correction-evidence.sh --lane NAME --session ID --prior OP_REF --since <UTC ISO>` checks that a correction kept the session id, appended a new attempt to the same JSONL, and created no replacement session. Exit codes are in the script header.
- `live-evidence.sh --since <UTC ISO> [test-home]` reads session logs and work status.
- `done-hold-watch.sh --lane NAME [--hold-seconds 150]` proves a FirstMate lane in `done` stays bound in one session past at least two sweeps. Exit codes are in the script header.
- `release-lane.py --lane NAME --out DIR [test-home]` releases one settled FirstMate lane the owner's way: `work approve --firstmate` with `accept_outcome`, then `work retire --firstmate`. It writes the request files and `release-NAME.log` to `DIR`, reads `gateway.db` read-only, and checks that the lane's `work/task/NAME` session row is unbound afterwards. Run it before cleanup destroys the worktree. Exit codes are in the script header.
- `fake-green-checks-gh.sh` is a test-only `gh` for the correction drive. Installed as `$TEST_HOME/bin/gh`, it answers check lookups green only in a repository marked `verify-gajaeway-fake-green-checks`, so a lane reaches `done`. Remove it after that drive.
- `fake-red-checks-gh.sh` is a test-only `gh` for the red-report drive. Installed as `$TEST_HOME/bin/gh`, it answers the first head it sees red in a repository marked `verify-gajaeway-fake-red-checks`, with a log that names the marker's line, and every later head green, so the pane's correction can settle `done`. Remove it after that drive.
- `operator-post.py thread <name> <file>|reply <thread-id> <file>|read <thread-id> [after-id]|channel <thread-id>` is the operator-bot stand-in for a human mention. It reads the text from a file, so the shell never expands the mandate, and it never prints the bot credential. Drive files hold the text without a mention: the script adds `<@TEST_BOT>` only when the text does not already start with it. `thread` handles the test gateway opening the mention's thread first. `channel` prints a thread's `parent_id`.
- `pane-order-check.sh` runs the local pane-order, pane-claim and pane-parent unit tests. Exit 0 is those tests. It does not prove a live Discord `parent_id`.
- `uncertain-receipt-check.sh` runs the local unit tests for a FirstMate attempt with an uncertain receipt: it stays open, is re-read slowly, is never resent, and opens no approval hold until a late receipt settles it. Exit 0 is those tests. It does not prove a live uncertain receipt.

`VERIFY_GAJAEWAY_TEST_HOME` and `VERIFY_GAJAEWAY_GJC_LOG_DIR` override the test home and the log directory. The marker inside a created repository is `verify-gajaeway-disposable`, so destroy still recognizes repositories the older helper created.

## Upstream renewal

GJC pin on an upstream merge: the rule is stated once, in `AGENTS.md` under `GJC pin on an upstream merge`; this skill does not repeat it. The patches and the lane policy this skill verifies live in `packages/cli/src/patches/gajae-code/`, and each patch must apply to the pin with `patch --fuzz=0`.

## Maintenance

Use `/maintain-verification-skill` to keep this map honest. That pass may fix this skill. It may not edit the product to make a failed drive look passed.
