# No progress stop

## What it is (user POV)

A lane that calls the same tool with the same arguments and gets the same result eight times in a row has stopped making progress. The lane policy stops the run, and `work status` reports the attempt ended with reason `no_progress`. There is no gateway close first: the extension aborts the run, and the gateway records the terminal when it sees the extension's notice.

Every lane carries this, with or without prewalk; a persona session never does. The count is per attempt. A call whose start or result is missing cannot be compared and breaks the streak, and a result that differs in any field, including details the text does not print, is different work. A late different result does not clear a streak that already stopped.

## How to get to it (user POV)

- Start one lane on a disposable repository whose mandate asks it to repeat one read that always returns the same bytes, for example reading the same unchanged file in a loop until told to stop.

## Driving it with verify-firstmate

Preconditions:

- `doctor-test-home.sh` exits 0.
- The lane start needs a model whose providers have credentials on the test home; pass `--model <provider/model[:level]>` when the default profile cannot create a session.

Steps:

- `scripts/gw.sh work start NAME --cwd REPO "<repeat mandate>"`.
- Poll `scripts/gw.sh work status NAME` until the attempt has an end. It must report a terminal with reason `no_progress`, and the lane must not show a successor attempt.
- Read the worker session JSONL: exactly one hidden `prewalk-notice` whose text starts `no_progress `, then the run's aborted end. The host must still answer a status read after the stop, because the gateway did not close it.
- A lane that stops for another reason, or that never repeats, is not a pass. Record the run id, the session id, the repeat count and the end.

## Known limits

- The notice reaches the gateway through the turn's frame stream. A tail attached after the stop cannot replay it; the run's aborted end then settles the attempt without `no_progress`.
- The streak is eight. A lane that repeats seven times and then does other work is not stopped.

## Observed in the full sweep 2026-12-17

- Run `nop-20261217T043433Z`, session `015bc6f2-b033-4bb4-89a9-eb63a62439f2`, started with `--no-prewalk` and `prewalk:false` on a README.md repository. The session JSONL recorded eight `read` calls for `README.md` at indexes 9 through 23, then one hidden `prewalk-notice` at index 25 at 04:34:52.632Z with `no_progress read repeated 8 times`. The gateway log recorded `work_no_progress opRef=gw-work-nop-20261217t043433z-01ma14fr04rsra17cen2y15scv session=015bc6f2-b033-4bb4-89a9-eb63a62439f2 source=lane_policy` at 04:34:52.657Z. The lane job record held `terminal {kind: local, reasonCode: no_progress}` at 04:34:52.656Z and ended `attempt_ended` at 04:34:52.741Z with one attempt and no successor. No gateway session close was logged and `work status` kept answering after the stop.
