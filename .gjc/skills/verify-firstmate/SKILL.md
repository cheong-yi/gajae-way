---
name: verify-firstmate
description: "Drive a FirstMate lane on the Gajaeway test home and prove the prewalk path. Use after changing a lane-switch patch, work.prewalk, or the test home deployment, before claiming that path works."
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

There is nothing to start. The test gateway is the user unit `gajaeway-test-gateway.service`, with `GAJAEWAY_HOME=$TEST_HOME`. Ready means the doctor passes. A live PID alone is not ready. If the doctor fails, stop. Do not restart a service from this skill.

Do not drive the home at `/home/cheongnet/gajaeway/state`. Do not start a second gateway for the same test home.

## Doctor

```sh
.gjc/skills/verify-firstmate/scripts/doctor-test-home.sh
```

Exit 0 and a final line `doctor: ok` are the only pass. It checks `work.prewalk`, the patch receipt, the daemon binary, and that the daemon started after `config.json`.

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

The installed build of `053d19f9f` (gateway sha256 `1371646c`) passed `secondmate-correction` (`fm-correction-20261210T015636Z`), `red-report-correction` (`red-report-20261210T021047Z`) and `pane-parent-channel` (`pane-parent-20261210T021337Z`) again after the worktree-root fix. The installed build of `53416efd6` (gateway sha256 `704ad044`, backup `bin/gajaeway-gateway.new.prev-053d19f9f-20261210T025427Z`) passed the doctor, `pane-order-check.sh` and `uncertain-receipt-check.sh`, and `secondmate-correction` (`fm-correction-20261210T025811Z`), `red-report-correction` (`red-report-20261210T030437Z`) and `pane-parent-channel` (`pane-parent-20261210T025618Z`) again after the pre-send correction-slot, no-progress and worktree-root fixes. The installed build of `0f99b8fec` (gateway sha256 `2b2ea945`, backups `bin/gajaeway-gateway.new.prev-53416efd6-20261210T034420Z`, `bin/gajaeway.prev-53416efd6-20261210T034420Z` and `bin/package.json.prev-53416efd6-20261210T034420Z`) passed the doctor, `pane-order-check.sh` and `uncertain-receipt-check.sh`, and `secondmate-correction` (`fm-correction-20261210T035857Z`), `red-report-correction` (`red-report-20261210T034530Z`) and `pane-parent-channel` (`pane-parent-20261210T040513Z`) after the checkout-absence hold and correction-bound fixes. On 2026-12-10 the build of `a2f752ab6` (gateway sha256 `83e082e0`) passed `plan-and-switch` both runs (`plan-switch-20261210T013047Z` and `plan-switch-20261210T013047Z-noplan`), `secondmate-correction` (`fm-correction-20261210T012245Z`), `pane-parent-channel` (`pane-parent-20261210T013411Z`) and `red-report-correction` (`red-report-20261210T012751Z`, the first live run of that file). `pane-order-check.sh` and `uncertain-receipt-check.sh` exited `0` on that build; `pane-order-check.sh` had exited `1` on `50cfcbada` at 20:44 UTC on 2026-12-09 in the wire test. `plan-and-switch` passed both runs on 2026-11-28 on GJC 0.22.0, whose patch activates `todo_write` at session start, and the text-only run showed the continue nudge before `todo_write`. `secondmate-correction` passed again on 2026-11-28 on the builds of `b363a1cb5` and `cc097ef0f`, correcting a lane held in `done`. `plan-and-switch` passed both runs on `cc097ef0f` too. Both files passed again on the build of `e4b7b3ab4`, and again on the build of the uncertain-receipt and pane-claim fixes on top of `189b5c73d`. Both passed again on the build of the gjc runtime-state release fix on top of `fd843ede4`, and that `secondmate-correction` run ended with a real `work retire --firstmate` release before cleanup. Both passed again on 2026-11-30 on the build of the dead-pane release fix (gateway sha256 `26ba42f8`) with GJC 0.22.0: `plan-switch-20261130T054610Z`, `plan-switch-20261130T054610Z-noplan` and `fm-correction-20261130T055242Z`, that last one ending with a real release before cleanup. A `gajaeway-test-broker` and `gajaeway-test-gateway` restart preceded them; the install-time hash, unit times, and the sweep's 24 released lanes are recorded in `/home/cheongnet/gajaeway/verify-scratch/fm-pane-close-20261130T0520Z/deploy.txt`. Every other file stays uncovered until a run follows that file and its own evidence command passes. Do not report one file as verified from another file's run.
The installed build of `a7d2823d7` (gateway sha256 `34754bff`, backups `bin/gajaeway-gateway.new.prev-0f99b8fec-20261210T044925Z` and `bin/gajaeway.prev-0f99b8fec-20261210T044925Z`) passed the doctor, `pane-order-check.sh` and `uncertain-receipt-check.sh`, and `secondmate-correction` (`fm-correction-20261210T045523Z`), `red-report-correction` (`red-report-20261210T045039Z`) and `pane-parent-channel` (`pane-parent-20261210T050213Z`) on 2026-12-10 after the worktree-root and durable-correction fixes. Only `gajaeway-test-broker` and `gajaeway-test-gateway` were restarted; the adapters kept running their previous build.
The installed build of `c50291d11` (gateway sha256 `17f2d429`, backups `bin/gajaeway-gateway.new.prev-a7d2823d7-20261210T055321Z` and `bin/gajaeway.prev-a7d2823d7-20261210T055321Z`) passed the doctor, `pane-order-check.sh` and `uncertain-receipt-check.sh`, and `secondmate-correction` (`fm-correction-20261210T055450Z`), `red-report-correction` (`red-report-20261210T060649Z`) and `pane-parent-channel` (`pane-parent-20261210T061114Z`) on 2026-12-10 after the dirty-checkout proof inversion and the pending-correction epoch fix. Only `gajaeway-test-broker` and `gajaeway-test-gateway` were restarted; the adapters kept running their previous build.
The backup stamp in that line, `20261210T1945Z`, is earlier than the commit `338ad1688` landed at 19:47:38Z, so it names the time the install ran, not the build. Each later line stamps the backup after the commit it installs.
The installed build of `680da914c` (gateway sha256 `8cd7fa49`, backups `bin/gajaeway-gateway.new.prev-a2578f953-20261210T2145Z` and `bin/package.json.prev-a2578f953-20261210T2145Z`, taken after commit `680da914c` at 21:29:29Z) was compiled from that commit with `bun build --compile packages/gateway/src/main.ts --outfile <path>`; the built file and both running processes' `/proc/<pid>/exe` hashed `8cd7fa49`. It passed the doctor and the deterministic command (run `det-20261210T214604Z`), `pane-order-check.sh`, `uncertain-receipt-check.sh`, `plan-and-switch` both runs (`plan-switch-20261210T215704Z` and `plan-switch-20261210T215704Z-noplan`), `secondmate-correction` (`fm-correction-20261210T214622Z`), `red-report-correction` (`red-report-20261210T215209Z`) and `pane-parent-channel` (`pane-parent-20261210T215512Z`) on 2026-12-10. Only `gajaeway-test-broker` and `gajaeway-test-gateway` were restarted; the adapters kept running their previous build. This head is the one delivered: it adds the wake-report settle to the same proven-non-delivery predicate.
The installed build of `4dde264f0` (gateway sha256 `a09f5ce9452b5b26b78a1ca6296e71e4a8ac533cd07d9c08d928e5f721bc82fa`, backup `bin/gajaeway-gateway.new.prev-8aaf6764e-20261211T0007Z`) was compiled from that commit on a clean tree with `bun build --compile packages/gateway/src/main.ts --outfile <path>` into `/home/cheongnet/gajaeway/verify-scratch/build-4dde264f0-20261211T0007Z`. `bin/package.json` was not reinstalled because it already matched `packages/gateway/package.json`. The built file and both running processes' `/proc/<pid>/exe` hashed `a09f5ce9`. Only `gajaeway-test-broker` and `gajaeway-test-gateway` were restarted, at 00:07 UTC, and the test adapter and token units followed the gateway through `PartOf`. It passed the doctor and the deterministic command (run `det-20261211T000750Z`: `doctor-test-home.sh`, then `disposable-repo.sh create` and `destroy` under that run's `repo`, exit 0), `pane-order-check.sh`, `uncertain-receipt-check.sh`, `plan-and-switch` both runs (`plan-switch-20261211T000837Z` and `plan-switch-20261211T000837Z-noplan`, the second printing `order=plan<continue<todo_write<switch`), `secondmate-correction` (`fm-correction-20261211T001247Z`: held `done` 155 s, the first mate relayed the wake, the pane's correction appended ordinal 1 in the same session and ended completed), `pane-parent-channel` (`pane-parent-20261211T001911Z`: pane thread `1580740820183556147` has `parent_id` `1570682840037728449`) and `red-report-correction` (`red-report-20261211T002119Z`: report `lane-report-0234d1b4` with `pr=1`, the head sha, `verify-notes-check` and the marker's log line; the pane's correction took the bound to `1` and appended ordinal 1 in the same session). `release-lane.py` exited `0` for the correction, pane-parent and red-report lanes; the two plan lanes stayed `awaiting_checks` and were not released. No drive produces a coded refusal, so the refusal-provenance change has unit-test proof only: a real port marks a `turn.prompt` answer and leaves a resumed `turn.result` answer unmarked.

The installed build of `d33e9d402` (gateway sha256 `1e39b00f2fcc57e468a7f0009fc52119b6ee8585a2242eaf77c769cfef83770f`, backups `bin/gajaeway-gateway.new.prev-680da914c-20261210T2226Z` and `bin/package.json.prev-680da914c-20261210T2226Z`) was compiled from that commit on a clean tree with `bun build --compile packages/gateway/src/main.ts --outfile <path>`. The built file and both running processes' `/proc/<pid>/exe` hashed `1e39b00f`. Only `gajaeway-test-broker` and `gajaeway-test-gateway` were restarted, at 22:26 UTC, and the test adapter and token units followed the gateway through `PartOf`. It passed the doctor and the deterministic command (run `det-20261210T222623Z`), `pane-order-check.sh`, `uncertain-receipt-check.sh`, `plan-and-switch` both runs (`plan-switch-20261210T224731Z` and `plan-switch-20261210T224931Z-noplan`), `secondmate-correction` (`fm-correction-20261210T222836Z`), `red-report-correction` (`red-report-20261210T223459Z`) and `pane-parent-channel` (`pane-parent-20261210T224052Z`). No drive refuses a wake or a correction with a coded answer, so the refusal classification that commit changed has unit-test proof only.
The installed build of `a2578f953` (gateway sha256 `258c4933`, backups `bin/gajaeway-gateway.new.prev-338ad1688-20261210T2059Z` and `bin/package.json.prev-338ad1688-20261210T2059Z`, taken after commit `a2578f953` at 20:58:11Z) was compiled from that commit with `bun build --compile packages/gateway/src/main.ts --outfile <path>`; the built file and both running processes' `/proc/<pid>/exe` hashed `258c4933`. It passed the doctor and the deterministic command (run `det-20261210T210018Z`: `doctor-test-home.sh`, then `disposable-repo.sh create` and `destroy` under `/home/cheongnet/gajaeway/verify-scratch/det-20261210T210018Z/repo`, exit 0), `pane-order-check.sh`, `uncertain-receipt-check.sh`, `plan-and-switch` both runs (`plan-switch-20261210T212206Z` and `plan-switch-20261210T212206Z-noplan`), `secondmate-correction` (`fm-correction-20261210T210118Z`), `red-report-correction` (`red-report-20261210T210904Z`) and `pane-parent-channel` (`pane-parent-20261210T211228Z`) on 2026-12-10. Only `gajaeway-test-broker` and `gajaeway-test-gateway` were restarted; the adapters kept running their previous build. passed the doctor, `pane-order-check.sh` and `uncertain-receipt-check.sh`, `plan-and-switch` both runs (`plan-switch-20261210T202204Z` and `plan-switch-20261210T202204Z-noplan`), `secondmate-correction` (`fm-correction-20261210T201128Z`), `red-report-correction` (`red-report-20261210T195054Z`) and `pane-parent-channel` (`pane-parent-20261210T201709Z`) on 2026-12-10 after the refused-send correction-slot fix. Only `gajaeway-test-broker` and `gajaeway-test-gateway` were restarted; the adapters kept running their previous build.

The installed build of `1a6e35ce0` (gateway sha256 `24c1f8b920baf5ab198e92c3a04506a7b0d149f91620588e6507646617110a09`, backup `bin/gajaeway-gateway.new.prev-4dde264f0-20261211T0240Z`) was compiled from that commit on a clean tree with `bun build --compile packages/gateway/src/main.ts --outfile <path>`. The built file and both running processes' `/proc/<pid>/exe` hashed `24c1f8b9`. Only `gajaeway-test-broker` and `gajaeway-test-gateway` were restarted, at 02:40 UTC. It passed the doctor, the deterministic command (run `det-20261211T024106Z`), `pane-order-check.sh` and `uncertain-receipt-check.sh`. It changed prompt wording only: the installed binary has the new conversation and captain lines and neither old line, and the new conversation notice appeared twice in a live pane session log. `red-report-correction` is not covered by this build: two drives (`red-report-20261211T024212Z` and `red-report-20261211T024604Z`) ended without a red settlement, because each lane read the stub's failing check itself and added the marker's `red:` line before the first attempt ended, so the pane got no report.

The installed build of `9b49c7791` (gateway sha256 `8b6292e6f59f3b3105c6580683654554b5c23c6ee10b962c22b2a27b0d41297e`, backup `bin/gajaeway-gateway.new.prev-c462ff805-20261211T0443Z`) was compiled from that commit on a clean tree with `bun build --compile packages/gateway/src/main.ts --outfile <path>`. It holds a release once an abandonment recorded the lane: the locked release check re-proves that no abandonment exists. The built file and both running processes' `/proc/<pid>/exe` hashed `8b6292e6`. Only `gajaeway-test-broker` and `gajaeway-test-gateway` were restarted, at 04:43 UTC. It passed the doctor, the deterministic command (run `det-20261211T044358Z`), `pane-order-check.sh` and `uncertain-receipt-check.sh`. No feature file drives a release racing an abandonment; that path is covered by `work-lane.test.ts` and the full suite.

The installed build of `432b3574e` (gateway sha256 `ebaab40f45fedb39bc9ab772b3160c3320d08c1ee409d08b4256dec14e6d343a`, backups `bin/gajaeway-gateway.new.prev-432b3574e-20261211T0559Z` and `bin/gajaeway.prev-432b3574e-20261211T0559Z`) was compiled from that commit on a clean tree with `bun run build`. The built file and both running processes' `/proc/<pid>/exe` hashed `ebaab40f`. Only `gajaeway-test-broker` and `gajaeway-test-gateway` were restarted, at 06:00 UTC; the production units kept their previous start times. It passed the doctor, the deterministic command (run `det-20261211T060008Z`), `pane-order-check.sh` and `uncertain-receipt-check.sh`. `operator-wait-retire` was not verified live on it: with `work.idleRetireMs` set to `60000` for the run and restored afterwards, the test home produced no bound parked lane. The new answer for an unbound terminal job and plain retires were observed live.

The installed build of `961b898eb` (gateway sha256 `aab0e96853b8a754397e20f847cfd262293a662a817b8459c4a358684d6d9b60`, backup `bin/gajaeway-gateway.new.prev-1a6e35ce0-20261211T0307Z`) was compiled from that commit on a clean tree with `bun build --compile packages/gateway/src/main.ts --outfile <path>`. It carries the review fix to the captain notice. The built file and both running processes' `/proc/<pid>/exe` hashed `aab0e968`. Only `gajaeway-test-broker` and `gajaeway-test-gateway` were restarted, at 03:07 UTC. It passed the doctor, the deterministic command, `pane-order-check.sh` and `uncertain-receipt-check.sh`. The installed binary has the final captain lines and no old line. `red-report-correction` is not covered by this build either; it is the same timing miss recorded above, and this build changes only the captain notice text.

The current order: `gajaeway work start --firstmate FILE` records the assignment and opens the task's secondmate pane. It creates no lane and no session. That secondmate's ordinary `gajaeway work start NAME --cwd WORKTREE "<mandate text>"` creates the lane, with the pane as parent. A pane that does not open is a held result. Do not treat the submission as a started lane.
The explicit local check for that order is `.gjc/skills/verify-firstmate/scripts/pane-order-check.sh`. Exit 0 means the named unit tests passed. Exit 1 means one failed. That command does not post to Discord, and it does not prove the live thread `parent_id`.

The mention in that file can be posted by an operator bot into channel `1511208447939706972`. That post is a stand-in for a human mention. Do not print the bot credential. A human mention remains unverified until a person posts one.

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
- `operator-post.py thread <name> <file>|reply <thread-id> <file>|read <thread-id> [after-id]|channel <thread-id>` is the operator-bot stand-in for a human mention. It reads the text from a file, so the shell never expands the mandate, and it never prints the bot credential. `thread` handles the test gateway opening the mention's thread first. `channel` prints a thread's `parent_id`.
- `pane-order-check.sh` runs the local pane-order, pane-claim and pane-parent unit tests. Exit 0 is those tests. It does not prove a live Discord `parent_id`.
- `uncertain-receipt-check.sh` runs the local unit tests for a FirstMate attempt with an uncertain receipt: it stays open, is re-read slowly, is never resent, and opens no approval hold until a late receipt settles it. Exit 0 is those tests. It does not prove a live uncertain receipt.

`VERIFY_GAJAEWAY_TEST_HOME` and `VERIFY_GAJAEWAY_GJC_LOG_DIR` override the test home and the log directory. The marker inside a created repository is `verify-gajaeway-disposable`, so destroy still recognizes repositories the older helper created.

## Upstream renewal

GJC pin on an upstream merge: the merged pin in `packages/gateway/package.json` (`gjc.version`) is the newer of the fork's pin and upstream's pin by semver. Never keep the older one from either side. When upstream's pin is newer, the renewal is not done until three things hold. The lane-switch patch exists as `packages/cli/src/patches/gajae-code/<pin>-lane-switch.patch` and applies to that release with `patch --fuzz=0`, or it is dropped because that release ships the same lane switch. No doc, test, or skill still names the old pin as current. `/verify-firstmate` passes again on the test home with the new pin installed. A renewal that moved the pin and skipped that rerun has not verified this path.

## Maintenance

Use `/maintain-verification-skill` to keep this map honest. That pass may fix this skill. It may not edit the product to make a failed drive look passed.
