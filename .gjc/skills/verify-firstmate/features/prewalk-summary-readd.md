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
- A low compaction threshold for the drive, for example `"compaction": {"thresholdTokens": 12000}` in the test home's `config.json`. Restart `gajaeway-test-gateway` after the change. Restore the previous value afterwards.

Steps:

- `gajaeway work start NAME --cwd REPO "<a task with several edit and test steps>"`, prewalk on.
- Wait for the plan nudge, the `todo_write`, and the switch to the executor model. That is the first injection.
- Keep the lane working until the session log records a compaction. Then read the worker session JSONL: a `custom` message with `customType` `prewalk-checklist` appears after the compaction, and the gateway log has `lane_model_switch re-added the checklist after compaction` once for it.
- Let one more compaction, if any, pass: the message must not appear twice.
- A run with no compaction proves nothing for this feature. Record the lane, the session id, the compaction index, the re-add index and the log line.

## Gotchas

- The re-add is once per compaction, and it is skipped when any checklist message is already in context. Two consecutive compactions therefore show one re-add each, not a growing pile.
- The guidance comes from the executor role's rendered appendix. When that render fails, the lane still adds the checklist and logs the fallback.
- A persona session never carries the lane policy, so it never re-adds this checklist.
- A compaction that happens before the switch has nothing to put back.
