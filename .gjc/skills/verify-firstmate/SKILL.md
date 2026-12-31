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

Before a drive changes the test home's `config.json` or `broker/agent/config.yml`, run `.gjc/skills/verify-firstmate/scripts/config-guard.sh save` and install `trap '.gjc/skills/verify-firstmate/scripts/config-guard.sh restore' EXIT` in the shell that makes the change. Restart the test units after the change and again after the restore. The doctor fails when either file differs from the saved copy.

Unit checks (`bunx tsc -b --noEmit`, `bun test`, `pane-order-check.sh`, `uncertain-receipt-check.sh`) run from this checkout. In a fresh worktree run `bun install --frozen-lockfile` in that worktree before them; never copy `node_modules` from another checkout.

### Host-shell CLI calls

In the host tool shell, call the CLI only through `.gjc/skills/verify-firstmate/scripts/gw.sh`:

```sh
.gjc/skills/verify-firstmate/scripts/gw.sh work status NAME
```

The host shell inherits `GAJAEWAY_HOME=/home/cheongnet/gajaeway/state`, so a bare `gajaeway` reaches the production gateway. `gw.sh` sources `test-home-guard.sh`, which accepts only Promy's test home, exports `GAJAEWAY_HOME` and `GAJAEWAY_SOCKET` for that home, and unsets `GJC_SESSION_ID` and `GAJAEWAY_SESSION_TOKEN`, then runs the test home's `bin/gajaeway --socket <test home>/gateway.sock` with the given arguments. It refuses a `--socket` argument (exit 2) and any subcommand outside its allowlist (exit 2). A first mate, secondmate pane or lane session already runs in the test home environment; its own `gajaeway` calls need no wrapper. Bare `gajaeway` commands in feature steps that run inside the first mate, secondmate pane or lane session are pane commands, not host-shell commands. Run-record lines quote commands from test-home shells as history; they are not host-shell instructions.

For a host-shell command that touches a file under the test home, take the path from the guard:

```sh
$(.gjc/skills/verify-firstmate/scripts/test-home-guard.sh --path RELATIVE_PATH)
```

The guard prints the path only when it accepts the test home and exits 2 otherwise; an unset or inherited `TEST_HOME` is never used.

## Doctor

```sh
.gjc/skills/verify-firstmate/scripts/doctor-test-home.sh
```

Exit 0 and a final line `doctor: ok` are the only pass. It checks `work.prewalk`, the patch receipt, that the live await tests passed on this gjc copy, the installed system prompt has no `<soul>` block, the OpenSnitch rule `100-app-gajaeway-gjc.json` (when this host has it) accepts the session-host command of the gjc folder in use, the daemon binary, that the daemon started after `config.json`, and that `config.json` and `broker/agent/config.yml` match the saved copy from `config-guard.sh save`. On a test home without a saved copy, run `.gjc/skills/verify-firstmate/scripts/config-guard.sh save` once first.

## Network

Never judge the network with `curl` on this host. The firewall decides per program and command line, so `curl` may fail where gjc works, and the reverse. Read `/var/log/opensnitchd.log` for the denied connection and the process command it names.

## Repaired copy, on every release

A release is not verified until `.gjc/skills/verify-firstmate/scripts/fresh-reply-check.sh RUN_ID` exits 0 while the test home runs a repaired copy, `gjc/X.Y.Z+<8 hex>`. The steps are in `features/repaired-copy.md`. A reused session, a ready gateway or a `curl` answer does not replace it.

## Deterministic command

```sh
RUN=det-$(date -u +%Y%m%dT%H%M%SZ)
.gjc/skills/verify-firstmate/scripts/await-hold-check.sh &&
.gjc/skills/verify-firstmate/scripts/doctor-test-home.sh &&
.gjc/skills/verify-firstmate/scripts/disposable-repo.sh create /home/cheongnet/gajaeway/verify-scratch/$RUN/repo &&
.gjc/skills/verify-firstmate/scripts/disposable-repo.sh destroy /home/cheongnet/gajaeway/verify-scratch/$RUN/repo
```

This proves that a turn stays open for its awaited helpers on the installed gjc, the doctor, and the disposable repository. It does not prove a lane.

`await-hold-check.sh` takes about 11 minutes. It is needed once for each gjc version, patch set and version of its test file, and the doctor fails until it has passed.

## Drive

The map is `features/README.md`. Drive one feature file at a time, except for the waits below. A pass on one file does not cover the others.

### Order in a full sweep

1. Start the drives that wait a fixed time first, through `run-drive.sh`, and drive the other files while they wait: the operator-wait idle sweep, the done hold (`done-hold-watch.sh`) and the PR watcher.
2. Make their `config.json` changes before the first of them starts, with one restart. Restore the file only after every drive that is running has ended, because the restore needs a restart too.
3. Do not run the done hold while `work.idleRetireMs` is `60000`. The sweep retires a `done` lane past that limit, and the hold lasts 150 s.
4. Run swap-rollback last and alone, after every other drive has its exit code. It restarts the gateway twice and refuses to start while a lane runs.

### Installed build

The installed build is the `dev` tree at `0e5260dfe` (gateway sha256 `a6ee01f298c20452b3e8e1c2f3e7652971a046e764bf8b176a6311596c03dbee`, CLI sha256 `6e856bdf4cb69d869968480be190141fbe6f6eaed84ea974de7d38342e930604`, built from the clean checkout at `/home/cheongnet/gajaeway/verify-scratch/rel-0e5260dfe-20261219/src` and installed by `scripts/swap.sh --release /home/cheongnet/gajaeway/verify-scratch/rel-0e5260dfe-20261219/src/dist --gjc /home/cheongnet/gajaeway/verify-scratch/rel-0e5260dfe-20261219/gjc-home/gjc/0.23.0 --test --wait 60` at 2026-12-19T03:57Z with `RESULT OK`, schemaVersion 56, forkSchemaVersion 1006, backup `backups/swap-20261219T035703Z.db`). The gjc 0.23.0 prefix carries the lane-switch and no-soul patches then the policy module, receipt `3c5e324ecace734434ac1e7874f38aab3e6a9249667fec79decf6c60d8a06ccc`. The installed system prompt has no `<soul>` block (sha256 `996bdcaaaa7b4c3a420649456a7c173ce3cb7ddf9ee9f5e56b46eb529ff9b544`). The test home already held schema 56 and fork 1006 from a 2026-12-18T23:52Z trial install, so this install applied no new migration row; schema rows 55 and 56 kept `applied_at` 2026-12-18T23:52:12Z. The doctor passed, the deterministic command passed in run `det-20261219T035741Z`, and the full live sweep is recorded below. The test home's `config.json` (sha256 `e173476500940aaedb7f72541fee3d928b6f0ebdee663d180b597709be80c8e9`) and `broker/agent/config.yml` (sha256 `67698e017a6e16aab0c426013b13459005584a62fdf973ebd90fa8a73c536307`) were restored byte-identical after the drives, the test units were restarted, and the doctor returned `doctor: ok`. No product code was changed in this sweep.

The current order: `gajaeway work start --firstmate FILE` records the assignment and opens the task's secondmate pane. It creates no lane and no session. That secondmate's ordinary `gajaeway work start NAME --cwd WORKTREE "<mandate text>"` creates the lane, with the pane as parent. A pane that does not open is a held result. Do not treat the submission as a started lane.
The explicit local check for that order is `.gjc/skills/verify-firstmate/scripts/pane-order-check.sh`. Exit 0 means the named unit tests passed. Exit 1 means one failed. That command does not post to Discord, and it does not prove the live thread `parent_id`.

The mention in that file can be posted by an operator bot into channel `1511208447939706972`. That post is a stand-in for a human mention. Do not print the bot credential. A human mention remains unverified until a person posts one.

### Full sweep on the installed build (2026-12-19 0e5260dfe)

The installed build is the `dev` tree at `0e5260dfe`, as described under Installed build. The pre-install test database was schema 56, fork 1006 from a 2026-12-18T23:52Z trial install. A forced health-failure drill (`swaprb-20261219T035753Z`, backup `backups/swap-20261219T040035Z.db`) logged `rolling back reason=health-failed`, `RESULT ROLLED_BACK`, `restore_ok`, and `restore_post_check schema=56 fork=1006 history=current`, restoring byte-identical binaries and prefix; the rollback check printed `swap-rollback-check: ok`. `backup-restore-check.py` (`backup-restore-20261219T035752Z`) reported the backup self-contained with no nonempty `-wal`, integrity ok, max version 1006, `restore_ok`, `restore_post_check schema=56 fork=1006 history=current`, byte-identical restore, and `backup-restore-check: ok`. The doctor and deterministic checks passed in run `det-20261219T035741Z`: `doctor: ok`, disposable repo create and destroy exit 0, `pane-order-check.sh` exit 0 (77+1+3 pass), `uncertain-receipt-check.sh` exit 0 (3 pass), and `work-lane.test.ts` plus `work-lane-completion-check.e2e.test.ts -t completion` 35 pass, 0 fail. `gajaeway monitors` host-shell commands MUST go through `.gjc/skills/verify-firstmate/scripts/gw.sh`: the shell environment's `GAJAEWAY_HOME` points at the production state home. During this run one accidental disabled production monitor (`2ae5c302-ce64-4c00-8925-1d4359084317`, no events, no state file) was added that way and removed at once; the production DB then held 0 rows in `monitors`, `monitor_events`, `monitor_delivered_facts` and `monitor_fact_reservations` for it, and production units kept their 2026-12-18 08:06:47 UTC start timestamps. The full sweep used the worktree feature files, with operator-bot stand-ins for mentions and test-only `gh` stubs where the feature files ask for them:

- `plan-and-switch`: `ps-20261219T040541Z` (session `f4c14d5b`) and `ps-20261219T040802Z-noplan` (session `a8c15e87`); both `live-evidence.sh` exit 0 before and after cleanup, one switch each to `opencode-go/deepseek-v4.1-flash:high` at 04:06:38.917Z and 04:09:06.540Z, public ends after the switches, and the text-only run printed `order=plan<continue<todo_write<switch`.
- `new-session-starts-strong`: `ps-20261219T040802Z-noplan`, session `a8c15e87`; `anthropic/claude-opus-5-5` configured and applied at entries 5 through 7 before the first user message at entry 10.
- `per-lane-prewalk`: `ploff-20261219T043436Z` (session `85a87f7b`), `plon-20261219T043611Z` (session `15d90701`), and `plskip-20261219T043707Z` (session `eaadca07`); off had `prewalk:false`, row `prewalk=off`, zero prewalk/switch entries; on had one `prewalk-plan` and one `lane_model_switch` at 04:36:25.104Z with `thinkingLevel` `high`, first edit on `anthropic/claude-opus-5-5` after `todo_write`, row `prewalk=on`, `live-evidence.sh` rc 4 only for the `--cwd` public-end shape; skip had one `prewalk-plan`, one `prewalk-notice` `lane_model_switch skip same_model_and_level: opencode-go/deepseek-v4.1-flash:high`, no switch, `modelSwitchSkip` in status, and `work_lane_switch_skip ... reason=same_model_and_level`.
- `prewalk-summary-readd`: `psr-20261219T050629Z` / lane `psr-20261219T050653Z` (session `d52cf389`), `broker/agent/config.yml` temporarily `compaction.thresholdTokens: 50000`; initial `prewalk-plan` at entry 14, switch at 18, checklist at 21 (24283 bytes); compactions at entries 58 and 78 each followed by one `prewalk-checklist` at 59 and 79, no duplicates. `config.yml` restored byte-identical `67698e01...`, gateway restarted, doctor ok; the JSONL is the proof, the log did not expose the re-add line.
- `awaiting-checks`: `acgg-20261219T045333Z` entered `awaiting_checks` before the green stub was installed and then logged `awaiting_checks_settled ... pr=1 outcome=passed` at 04:54:29.093Z and settled `done`; `ored-20261219T045442Z` re-steered twice (`retry=1` 04:55:31.187Z, `retry=2` 04:56:31.330Z) and logged `awaiting_checks_settled ... outcome=failed reason=checks=red(verify-notes-check) after 2 re-steers` at 04:57:29.093Z, ending `awaiting_operator`. `checks-correction-bound` stayed unit-tested only.
- `red-report-correction`: `rr-20261219T044803Z`; red settlement 04:49:29.091Z (`outcome=ended ... no automatic re-steer`); pane report `lane-report-5793f7d2...` carried `pr=1`, full head, `verify-notes-check`, sanitized log tail, `messageId` and `priorOpRef`; its `:firstmate` copy omitted that identity; correction ran in same session `14c8d73f`, settled `done`, commit `8da4d47`, cause record `kind: correction` with the report `messageId` and prior opRef, `firstmate-checks-corrections` = 1, `correction-evidence.sh` rc 0 before and after cleanup. `refused-send-refund` and the wrong-`messageId` conflict path stayed unit-tested only.
- `failed-attempt-correction`: `rr-20261219T044803Z`: correction while `awaiting_checks` refused `correction_predecessor_not_settled`; after the red cycle settled, correction accepted in the same task, thread `1583707467613872250`, and session `14c8d73f`.
- `same-lane-follow-up`: `slf-20261219T041021Z`; same session `ef400b9a`, follow-up commit `6508b78` at 04:12:19Z, one `lane_model_switch`, no `task` call, `live-evidence.sh` rc 0 after the follow-up.
- `first-mate-wake`: `pp-20261219T043916Z` pane row and `lane-report-94d24b47...:firstmate` copy both 473 bytes with equal bodies, copy origin assignment thread `1583705262861197324`; first mate session `4d27b3bc` opened its user turn from the copy at 04:40:18.513Z with no thread post. `fmc-20261219T044129Z` and `cc-20261219T051049Z` each wrote one `:firstmate` copy; the completion-check copy carried the findings. `wake-fallback` stayed unit-tested only.
- `pane`: `pp-20261219T043916Z`; `firstmate_pane_open_sent` at 04:39:39.587Z before attempt start 04:39:58.145Z; pane session `77b6d594` made only the ordinary `gajaeway work start` and one read-only inspect call, no edit; worktree commit `5e35c98` was the lane's only commit. `pane-order-check.sh` exit 0.
- `pane-parent-channel`: `pp-20261219T043916Z`; pane thread `1583705352191480031` has `parent_id=1570682840037728449`, the matched `repo-gajae-way` channel.
- `secondmate-correction`: `fmc-20261219T044129Z`; done hold 156s from 04:43:05Z to 04:45:41Z over two 60s sweeps; first mate session `7b807272` relayed the owner addition `1583706892813734050` and made no `work start --firstmate-correction` call; wake `wake:9fc804a5...` on the pane origin held `handoff.sourceOriginKey` the assignment thread and `sourceMessageId` the owner message; pane session `f3d83360` ran the shell check and printed the test-home `bin/gajaeway` and `GAJAEWAY_HOME`, then submitted the correction in the same session `13413859` with commit `dc6e541`; `correction-evidence.sh` rc 0 before and after cleanup.
- `scoped-closeout`: `pp-20261219T043916Z` and `fmc-20261219T044129Z`; plain retire refused `firstmate_scoped_release_required`; `release-lane.py` exited 0 for both, worktree and session JSONL kept. `release-held-by-abandonment` and `release-after-child-report` stayed unit-tested only.
- `no-progress`: `nop-20261219T042325Z`, session `ba360e0a`, started with `--no-prewalk`; eight identical `read README.md` calls, one hidden `prewalk-notice` `no_progress read repeated 8 times` at entry 26 (04:23:40.225Z), `work_no_progress ... source=lane_policy`, attempt `errorCode: no_progress`, one attempt, no successor. A run without `--no-prewalk` (`nop-20261219T042246Z`) was invalid because prewalk nudges stopped the repeat.
- `pr-watch-monitor`: `prw-20261219T042837Z`, monitor `fc5ff4d8-22b7-4fef-a888-c407b07ec9a8`, PR 992, spec `"reportTo": null` (confirmed in `monitors inspect`); one delivered event `480b3d45-507d-4c3a-a5fc-237404cf3ae2` at 04:28:39.816Z; exactly one channel message `1583702623511380028` at 04:28:49.217Z mentioning `1557246454714736723` only; quiet tick stayed at one event with no new message; no `monitor-report:` inbounds; `monitors remove` returned `{"removed":true}`. The merge/close final line stayed script-tested only; the script state file remained.
- `cross-thread-messages`: `ctm-20261219T043005Z`; all journal, wake, handoff, refused-target, source-reply and channel checks PASS; `cross-thread-check: ok`.
- `standing-directives`: `dir-20261219T043224Z`; add steered into the running lane, lane B's first user message carried the standing-directive block exactly once before the task, lane C carried none, remove dropped it; `directive-check: ok` and the directive list stayed empty.
- `uncertain-receipt`: `uncertain-receipt-check.sh` exit 0 in `det-20261219T035741Z`; no live uncertain receipt was produced.
- `operator-wait-retire`: `ow-20261219T045810Z` with `work.idleRetireMs` temporarily 60000; `opw1-ow-20261219T045810Z` retired with `reason=operator_wait_expired` at 05:01:28.921Z, job `aborted` with the expected escalation, one report naming `worktree=`, `branch=` and `head=3c8ea0a50dfa8c2b59c436ca25b137fc81d483df` (worktree kept), and still one report after later restarts; live force refused on `opw2-ow-20261219T050212Z` (`session is still live`), host pid killed, `work retire --force` once returned `closed=true (forced)` with `lane_retired ... reason=operator_force ... job=aborted cause=session_dead`, plain retire afterward refused; `opw3-ow-20261219T050352Z` host killed and `work retire --all-dead` retired it with `cause=session_dead`; stranded `opw4-ow-20261219T050425Z` refused plain retire, dry-run and real `work dispose` with key `opw4-dispose-1` recorded `priorState: awaiting_operator` and `actor: local-operator`, repeat returned identical bytes, another key answered `conflicting disposition`, `work start` answered `HELD: the obligation was explicitly disposed...`; worktree kept. `config.json` restored byte-identical `e1734765...`, units restarted, doctor ok. The nested report-source sub-feature was not driven.
- `completion-check failure routing (focus)`: `cc-20261219T051049Z`; `work.completionCheck` temporarily run `/bin/sh -c "echo 'completion check failed: missing firstmate acceptance evidence'; exit 1"` with `trustedWorktrees` the lane worktree; gateway logged `completion_check_failed name=cc-20261219T051049Z opRef=gw-work-cc-20261219t051049z-01ma6bd6ddksh1ejtja4tns220 firstmate=owner_correction` at 05:12:11.120Z; `firstmate_attempts` had one row (ordinal 0), no `completion_check_resteered` line; the pane copy and `:firstmate` copy were both 642 bytes, equal, with `completion=completion_check_failed` and the check findings reaching the first mate copy. Config restored byte-identical `e1734765...`, units restarted, doctor ok; lane released and repo destroyed.
- `swap-rollback`: `swaprb-20261219T035753Z`; see above.
- `swap-backup-restore`: `backup-restore-20261219T035752Z`; see above.

## Evidence

Proof is the worker session JSONL and the public work status, not the Discord reply.

```sh
.gjc/skills/verify-firstmate/scripts/live-evidence.sh --since "$SINCE"
```

Exit codes: `0` pass, `1` the attempt ended with a missing or extra switch line, `2` warn line, `3` no worker session, `4` the attempt ended and the public end is missing, before the switch or from another session, `5` the attempt is still open, `6` an edit-type result came from another model than the recorded planning or switch model, or before a successful `todo_write`, `7` the switch's `model_change` has no `thinkingLevel` or one that differs from the level the switch applied, or the switch applied another model, `8` with `--expect-continue` only, no continue nudge before the first successful `todo_write` or no switch after it, `9` a session file, the gjc logs or a warn line in them could not be read, `64` usage. Every worker with one switch prints a `NUDGES` line with the session-log index and time of the plan nudge, the continue nudge, the first successful `todo_write` and the switch. Exit `5` is not a result. A maintain pass waits, and does not record it as a failure.

Save the stdout at `$SCRATCH/evidence.txt`. The JSONL stays under the test home's `broker/agent/sessions/` after cleanup.

## Cleanup

```sh
.gjc/skills/verify-firstmate/scripts/disposable-repo.sh destroy "$SCRATCH/repo"
```

Cleanup removes the disposable repository and the worktrees it registered. It does not delete session JSONL, `$SCRATCH/evidence.txt`, or the test home's `lanes/`. After cleanup, rerun `live-evidence.sh --since "$SINCE"`. The same JSONL path must still print. A later status may drop `op`. The saved `evidence.txt` is the receipt proof. The rerun still passes when the attempt record ended after the switch.

## Helpers

All are executable and live in `.gjc/skills/verify-firstmate/scripts/`.

- `gw.sh ARGS...` is the host-shell CLI entry point: it runs the test home's `bin/gajaeway --socket <test home>/gateway.sock ARGS...` after `test-home-guard.sh`. Use it for every host-shell CLI call in a drive. It refuses `--socket` (exit 2) because it owns the destination, and refuses any subcommand outside its allowlist (exit 2): `status`, `work start|status|jobs|inspect|directive|approve|retire|dispose`, `monitors add|inspect|list|remove`, and `--help` or `--version`.

- `run-drive.sh DIR NAME CMD [ARGS...]` runs one drive in its own transient user unit, so the tool's command limit cannot cut it off. It saves the output in `DIR/NAME.log` and the exit code in `DIR/NAME.log.exit`, and refuses a used name (exit 2). Run every drive script through it, and judge the drive from the saved exit code instead of running it again.
- `doctor-test-home.sh [test-home]` reads the deployment and writes nothing.
- `await-hold-check.sh` runs `packages/gateway/test/work-lane-await-live.e2e.test.ts` on the gjc copy that the test home uses, with a scripted model and its own broker. It makes no model call and does not touch the test gateway. A pass is recorded under the test home's `await-hold-checks/`. A skipped test is a failure.
- `fresh-reply-check.sh RUN_ID [--wait SECONDS]` starts one new lane on a repaired gjc copy and makes one model call. It passes when a model answers in that new session and the session host's command line names the folder that `gjc/current` resolves to. It refuses the normal folder (exit 2).
- `disposable-repo.sh create [--local-origin] <absolute-path>` creates a repository with no remotes and one setup commit. `--local-origin` adds an empty bare `origin` at `<path>.origin/<basename>.git`, so the origin's repository name, and the pane's repo slug, is the path's basename. The correction drive and the pane-parent drive use it. `destroy` removes only a repository this helper created, and its local origin.
- `correction-evidence.sh --lane NAME --session ID --prior OP_REF --since <UTC ISO>` checks that a correction kept the session id, appended a new attempt to the same JSONL, and created no replacement session. Exit codes are in the script header.
- `live-evidence.sh --since <UTC ISO> [test-home]` reads session logs and work status.
- `done-hold-watch.sh --lane NAME [--hold-seconds 150]` proves a FirstMate lane in `done` stays bound in one session past at least two sweeps. Exit codes are in the script header.
- `release-lane.py --lane NAME --out DIR [test-home]` releases one settled FirstMate lane the owner's way: `work approve --firstmate` with `accept_outcome`, then `work retire --firstmate`. It writes the request files and `release-NAME.log` to `DIR`, reads `gateway.db` read-only, and checks that the lane's `work/task/NAME` session row is unbound afterwards. Run it before cleanup destroys the worktree. Exit codes are in the script header.
- `gh-stub.sh install green|red RUN` puts one of the two test-only checkers below at the test home's `bin/gh`, and `gh-stub.sh remove RUN` takes it away. Install refuses an occupied path, a link included (exit 2). Remove refuses a file that `RUN` did not install (exit 2). Set the removal as an `EXIT` trap only when one shell process runs the whole drive. When each step runs in its own shell, remove the stub as the cleanup step instead.
- `fake-green-checks-gh.sh` is a test-only `gh` for the correction drive. It answers check lookups green only in a repository marked `verify-gajaeway-fake-green-checks`, so a lane reaches `done`.
- `fake-red-checks-gh.sh` is a test-only `gh` for the red-report drive. It answers the first head it sees red in a repository marked `verify-gajaeway-fake-red-checks`, with a log that names the marker's line, and every later head green, so the pane's correction can settle `done`.
- `operator-post.py thread <name> <file>|reply <thread-id> <file>|read <thread-id> [after-id]|channel <thread-id>` is the operator-bot stand-in for a human mention. It reads the text from a file, so the shell never expands the mandate, and it never prints the bot credential. Drive files hold the text without a mention: the script adds `<@TEST_BOT>` only when the text does not already start with it. `thread` handles the test gateway opening the mention's thread first. `channel` prints a thread's `parent_id`. The operator identity is the production bot; it may post only in the test channel.
- `config-guard.sh save|restore|check` snapshots, restores or compares the test home's `config.json` and `broker/agent/config.yml` against `/home/cheongnet/gajaeway/verify-scratch/verify-firstmate-config-baseline` (override with `VERIFY_FIRSTMATE_CONFIG_BASELINE`). `save` refuses when the current file differs from an existing saved copy.
- `gjc-pristine.sh <version> [dest]` installs the unpatched `@gajae-code/coding-agent`, `@gajae-code/agent-core` and `@gajae-code/ai` at that version in a temporary directory and copies the files the embedded patches touch to `dest`, default `/home/cheongnet/gajaeway/verify-scratch/gjc-lane-switch-<version>-pristine`. `packages/cli/test/gjc-install.test.ts` applies the patches to that copy.
- `pane-order-check.sh` runs the local pane-order, pane-claim and pane-parent unit tests. Exit 0 is those tests. It does not prove a live Discord `parent_id`.
- `uncertain-receipt-check.sh` runs the local unit tests for a FirstMate attempt with an uncertain receipt: it stays open, is re-read slowly, is never resent, settles on a late receipt, and goes to the operator after 10 minutes. Exit 0 is those tests. It does not prove a live uncertain receipt.

`VERIFY_GAJAEWAY_GJC_LOG_DIR` overrides the log directory. `VERIFY_GAJAEWAY_TEST_HOME` is accepted only when it resolves to the test home; any other home is refused (exit 2). The marker inside a created repository is `verify-gajaeway-disposable`, so destroy still recognizes repositories the older helper created.

## Upstream renewal

GJC pin on an upstream merge: the rule is stated once, in `AGENTS.md` under `GJC pin on an upstream merge`; this skill does not repeat it. The patches and the lane policy this skill verifies live in `packages/cli/src/patches/gajae-code/`, and each patch must apply to the pin with `patch --fuzz=0`.

Before running `bun test packages/cli/test/gjc-install.test.ts` on a renewal, create the pristine source fixture from the unpatched package:

```sh
.gjc/skills/verify-firstmate/scripts/gjc-pristine.sh <version>
```

It writes `/home/cheongnet/gajaeway/verify-scratch/gjc-lane-switch-<version>-pristine`; the test names that path (or `GAJAEWAY_GJC_0_24_3_PRISTINE`) in its missing-fixture error.

## Maintenance

Use `/maintain-verification-skill` to keep this map honest. That pass may fix this skill. It may not edit the product to make a failed drive look passed.
