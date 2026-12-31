# Accepted-attempt correction

A correction continues one task only after the gateway accepts the predecessor. An accepted attempt that stopped as `no_progress` or `sdk_failed` is also a valid predecessor once the end of its execution is proven. Any other failed attempt is not.

## Sub-features

- `wrong-predecessor-refused` refuses a correction while the job is `awaiting_checks`, or when acceptance evidence is missing.
- `correction-accepted` accepts a correction of a completed attempt only when the job is `done` or `attempt_ended`, the tail `endState` is `completed`, the terminal reason is `end_turn`, acceptance evidence exists, and `awaitingChecks` is absent.
- `stopped-attempt-corrected` accepts a correction when the job is `awaiting_operator`, the tail attempt stopped as `no_progress` or `sdk_failed`, and the gateway proved its execution end. Mandate, attempt and approval limits still apply.
- `identity-kept` keeps the same task and thread on an accepted correction.

## How to get to it (user POV)

- After a lane is accepted and is no longer awaiting checks, ask for a correction of that same task.

## Driving it with verify-firstmate

Preconditions:

- The lane name, task, thread, and prior op ref are known.
- `correction-accepted` has no passing evidence. Do not invent an acceptance or a closeout file.

- **Show the state.** Run `work status <name>` on the test socket. If the state is `awaiting_checks`, or the last attempt is neither a completed `end_turn` with acceptance evidence nor a proven `no_progress` or `sdk_failed` stop, do not expect an accepted correction.
- **Refusal.** A submitted `work start --firstmate-correction` that exits 1 with `correction_predecessor_not_settled` is the refusal result. Record it. It is not a pass of `correction-accepted`.
- **Acceptance.** Submit the test home's correction command only when the predecessor meets the gateway gate above. The new attempt must keep the task and thread.
- **Evidence.** A refused correction is not a pass. An accepted correction is a pass only when the new attempt keeps the task and thread.

## Gotchas

- Do not use an attempt that failed for another reason than `no_progress` or `sdk_failed`, an attempt whose end is unproven, or a completed `end_turn` that is still `awaiting_checks`, as the accepted predecessor.
- Observed refusal: `smoke-live-20261111T083049Z` at 08:59:11 UTC, exit 1, `correction_predecessor_not_settled`. The job was `awaiting_checks`.

## Observed in the full sweep 2026-12-17

- Refusal: `rr220261217T051432Z` submitted a correction while the job was `awaiting_checks` with prior op `gw-work-rr220261217t051432z-01ma16sxtggrzqs7xsywsv7ggv`; it exited 1 with `FirstMate admission refused: correction_predecessor_not_settled` and started no attempt.
- Acceptance: `fmc-20261217T045724Z` held `done` after attempt `gw-work-fmc-20261217t045724z-01ma15tftjmxwgrtes8h2c1xdd` ended completed at 04:58:20.369Z, then accepted a correction in the same task, thread `1582985043444244491`, and session `308e203c-7bad-4994-8419-031d31830c6a`. The new attempt `gw-work-fmc-20261217t045724z-01ma161casfkk3pw7k7ah99fhs` started at 05:01:44.665Z and ended completed at 05:01:50.362Z. `correction-evidence.sh` exited 0, including after cleanup.
