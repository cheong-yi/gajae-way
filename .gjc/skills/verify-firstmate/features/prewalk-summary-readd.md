# Prewalk summary re-add

## What it is (user POV)

A prewalk lane plans first, then switches to the executor model. At the switch the gateway hands the lane a checklist plus the executor's own rendered guidance: the rules that say to run the full test module, to check every call site, and to keep the diff minimal. A compaction later in the run can drop that text. After the extension's compact event, the lane puts the checklist and the same guidance back, once, as a hidden prewalk-checklist message, so the executor still verifies against it before it claims the task complete.

## Sub-features

- `summary-readd` puts the checklist and guidance back after a compaction that dropped them.
- `summary-once` does not add a second copy when the checklist is already present.
- `summary-no-switch` does nothing on a lane that never switched and on a persona session.
- `summary-render-fallback` uses the checklist alone when the guidance render is empty or fails, and never blocks the turn.

## How to get to it (user POV)

- Start a prewalk lane on a task long enough to compact. After the compaction the lane still knows the verification checklist without being asked.

## Driving it with verify-firstmate

Preconditions:

- `doctor-test-home.sh` exits 0.
- A model whose providers have credentials on the test home; pass `--model <provider/model[:level]>` when the default profile cannot create a session.
- A low compaction threshold for the drive, for example `"compaction": {"thresholdTokens": 12000}` in the test home's `broker/agent/config.yml`. Before the edit, run `.gjc/skills/verify-firstmate/scripts/config-guard.sh save` and install `trap '.gjc/skills/verify-firstmate/scripts/config-guard.sh restore' EXIT` in the shell that makes the change; run the edit, restart and drive in that shell. Restart `gajaeway-test-gateway` after the change and again after the trap restores the file. The doctor fails if either config file still differs from the saved copy.

Steps:

- `scripts/gw.sh work start NAME --cwd REPO "<a task with several edit and test steps>"`, prewalk on.
- Wait for the plan nudge, the `todo_write`, and the switch to the executor model. That is the first injection.
- Keep the lane working until the session log records a compaction. Then read the worker session JSONL: a `custom` message with `customType` `prewalk-checklist` appears after the compaction, and the gateway log has `lane_model_switch re-added the checklist after compaction` once for it.
- Let one more compaction, if any, pass: the message must not appear twice.
- A run with no compaction proves nothing for this feature. Record the lane, the session id, the compaction index, the re-add index and the log line.

## Gotchas

- The re-add is once per compaction, and it is skipped when any checklist message is already in context. Two consecutive compactions therefore show one re-add each, not a growing pile.
- The guidance comes from the executor role's rendered appendix. When that render fails, the lane still adds the checklist and logs the fallback.
- A persona session never carries the lane policy, so it never re-adds this checklist.
- A compaction that happens before the switch has nothing to put back.

## Observed on 2026-12-15

- The re-add itself is unit-tested in `lane-extension.test.ts` (`compaction` block). It was not proven live on this build.
- Attempts: threshold `12000` (lane `cp-20261215T1031Z`) and `15000` (lane `cp4-20261215T1045Z`) failed at submission with the gjc busy reason `Cannot submit queued input while a session state transition is in progress.`, which is also the wedge the patched gjc now names. Threshold `40000` (lane `cp3-20261215T1050Z`) switched and injected the checklist at session-log index 32, then stalled mid-turn with no compaction and ended. Threshold `35000` (lane `cp5-20261215T1048Z`) completed without a compaction event; the read tool's output does not push the context to the threshold.
- The threshold was restored to its previous value and the test units restarted.

## Observed in the full sweep 2026-12-17

- The first attempt `psr-20261217T052752Z` did not compact because the PAD files were one long line and the `read` tool truncated each line to 768 chars, leaving about 32,680 chars total from 40 files; it was retired without a pass.
- Run `psr-20261217T053021Z`, session `bc5ef005-99f7-49a4-a4c7-8fd58c3af382`, appended `compaction: {thresholdTokens: 50000}` to the test home's `broker/agent/config.yml`. The session log held `prewalk-plan` at index 13 at 05:30:29.660Z and the initial 24,283-byte `prewalk-checklist` at index 20 at 05:30:37.019Z. Compactions occurred at index 47 at 05:31:05.615Z and index 71 at 05:31:22.034Z; each was followed at the next index by one 24,283-byte `prewalk-checklist`, at indexes 48 and 72, with no duplicates. The gateway log did not expose the re-add line; the session JSONL is the proof. `summary-no-switch` and `summary-render-fallback` stayed unit-tested only in `lane-extension.test.ts`.
- The test home's `broker/agent/config.yml` was restored from `psr-20261217T052752Z/config.yml.before` after a first copy from a missing backup path failed; the restored file matched the original sha256 `67698e017a6e16aab0c426013b13459005584a62fdf973ebd90fa8a73c536307`, no compaction line remained, the test units were restarted, and the doctor returned `doctor: ok`. The lane was retired and its repository destroyed.
