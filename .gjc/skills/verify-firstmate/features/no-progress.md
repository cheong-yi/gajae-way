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

- `gajaeway work start NAME --cwd REPO "<repeat mandate>"`.
- Poll `gajaeway work status NAME` until the attempt has an end. It must report a terminal with reason `no_progress`, and the lane must not show a successor attempt.
- Read the worker session JSONL: exactly one hidden `prewalk-notice` whose text starts `no_progress `, then the run's aborted end. The host must still answer a status read after the stop, because the gateway did not close it.
- A lane that stops for another reason, or that never repeats, is not a pass. Record the run id, the session id, the repeat count and the end.

## Observed on the lane-policy build (2026-12-14)

- Lane `r2-20261214T074814Z`, started `--no-prewalk` on a disposable repository (run `r2-20261214T074814Z`, session `d6e9aca7-ca28-4463-8fe6-51083426693a`). Its JSONL holds one `prewalk-notice` `no_progress read repeated 8 times` at index 25 and no plan nudge. The runtime recorded `terminal {kind: local, reasonCode: no_progress}` at 07:52:40.431Z and settled at 07:52:40.510Z. `work status` reported `prewalk: false` and the ended attempt; the gateway log printed `work_no_progress ... source=lane_policy`, and it closed nothing: no `session.close` line for that session. The pane's report repeated the `no_progress` reason.
- The extension's abort, not a gateway close, ended the run: `work status` kept answering for the session afterwards.

## Known limits

- The notice reaches the gateway through the turn's frame stream. A tail attached after the stop cannot replay it; the run's aborted end then settles the attempt without `no_progress`.
- The streak is eight. A lane that repeats seven times and then does other work is not stopped.

## Observed on the build installed at 2026-12-15T11:05Z

- Lane `nop2-20261215T1107Z`, session `e832315e-5464-497a-bfe1-0fbc32294b0c`, `--no-prewalk`, on a repository with `README.md`: one hidden `prewalk-notice` `no_progress read repeated 8 times` at session-log index 25, gateway log `work_no_progress ... source=lane_policy` at 11:06:43Z, attempt ended `attempt_ended`, no successor. An earlier run of the same shape on the 10:03Z build (`nop-20261215T1016Z`, session `5f022089-7700-4bf2-8989-e98e785e95bb`) gave the same notice at index 25 and `work_no_progress` at 10:06:03Z.

## Observed in the full sweep 2026-12-15

- The run on this installed build is recorded above: `nop2-20261215T1107Z`, session `e832315e-5464-497a-bfe1-0fbc32294b0c`, with `no_progress read repeated 8 times` at index 25, `work_no_progress` at 11:06:43Z, and no successor. The full sweep reused that evidence without a new run.

## Observed in the full sweep 2026-12-16

- Run `nop-20261216T222656Z`, session `100edc3d-44da-4132-8654-a97d062bae7e`, started with `--no-prewalk` and `prewalk:false`. The session JSONL held one hidden `prewalk-notice` at index 25 at 22:27:14.271Z with `no_progress read repeated 8 times`. The gateway log recorded `work_no_progress opRef=gw-work-nop-20261216t222656z-01ma0fembcgq21117zygpjvrc7 session=100edc3d-44da-4132-8654-a97d062bae7e source=lane_policy` at 22:27:14.296Z. The job ended `attempt_ended` at 22:27:14.385Z with one attempt and no successor.

## Observed in the full sweep 2026-12-17

- Run `nop-20261217T043433Z`, session `015bc6f2-b033-4bb4-89a9-eb63a62439f2`, started with `--no-prewalk` and `prewalk:false` on a README.md repository. The session JSONL recorded eight `read` calls for `README.md` at indexes 9 through 23, then one hidden `prewalk-notice` at index 25 at 04:34:52.632Z with `no_progress read repeated 8 times`. The gateway log recorded `work_no_progress opRef=gw-work-nop-20261217t043433z-01ma14fr04rsra17cen2y15scv session=015bc6f2-b033-4bb4-89a9-eb63a62439f2 source=lane_policy` at 04:34:52.657Z. The lane job record held `terminal {kind: local, reasonCode: no_progress}` at 04:34:52.656Z and ended `attempt_ended` at 04:34:52.741Z with one attempt and no successor. No gateway session close was logged and `work status` kept answering after the stop.
