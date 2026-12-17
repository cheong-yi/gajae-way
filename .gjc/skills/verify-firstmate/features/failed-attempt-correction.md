# Accepted-attempt correction

A correction continues one task only after the gateway accepts the predecessor. A failed attempt is not that predecessor. The filename keeps the old name so existing links still resolve.

## Sub-features

- `wrong-predecessor-refused` refuses a correction while the job is `awaiting_checks`, or when acceptance evidence is missing.
- `correction-accepted` accepts a correction only when the job is `done` or `attempt_ended`, the tail `endState` is `completed`, the terminal reason is `end_turn`, acceptance evidence exists, and `awaitingChecks` is absent.
- `identity-kept` keeps the same task and thread on an accepted correction.

## How to get to it (user POV)

- After a lane is accepted and is no longer awaiting checks, ask for a correction of that same task.

## Driving it with verify-firstmate

Preconditions:

- The lane name, task, thread, and prior op ref are known.
- `correction-accepted` has no passing evidence. Do not invent an acceptance or a closeout file.

- **Show the state.** Run `work status <name>` on the test socket. If the state is `awaiting_checks`, or the last attempt is not a completed `end_turn` with acceptance evidence, do not expect an accepted correction.
- **Refusal.** A submitted `work start --firstmate-correction` that exits 1 with `correction_predecessor_not_settled` is the refusal result. Record it. It is not a pass of `correction-accepted`.
- **Acceptance.** Submit the test home's correction command only when the predecessor meets the gateway gate above. The new attempt must keep the task and thread.
- **Evidence.** A refused correction is not a pass. An accepted correction is a pass only when the new attempt keeps the task and thread.

## Gotchas

- Do not use a failed attempt, or a completed `end_turn` that is still `awaiting_checks`, as the accepted predecessor.
- Observed refusal: `smoke-live-20261111T083049Z` at 08:59:11 UTC, exit 1, `correction_predecessor_not_settled`. The job was `awaiting_checks`.

## Observed in the full sweep 2026-12-15

- Refusal: run `psw1-20261215T131933Z` submitted a correction with prior op `gw-work-psw1-20261215t131933z-01m9wxs9pjyanzk8d4fe0kv9fc` while the job was `awaiting_checks`; `work start --firstmate-correction` exited 1 with `FirstMate admission refused: correction_predecessor_not_settled`.
- Acceptance: run `fmc2-20261215T134058Z` submitted a correction after predecessor `gw-work-fmc2-20261215t134058z-01m9wz00mvv5reqe2py87dtcz0` ended completed with state `done`. The new attempt `gw-work-fmc2-20261215t134058z-01m9wz76h8wna9b2dqrc0x2smq` kept task `fmc2-20261215T134058Z` and assignment thread `1582392031508955258`; it ended completed at 13:45:44.070Z.

## Observed in the full sweep 2026-12-16

- Refusal: run `rr220261216T222208Z` submitted a correction with prior op `gw-work-rr220261216t222208z-01ma0f763m969pgy24k5yfeh5f` while the job was `awaiting_checks`; `work start --firstmate-correction` exited 1 at 22:23:22.933Z with `FirstMate admission refused: correction_predecessor_not_settled` and the job stayed `awaiting_checks`.
- Acceptance: run `fmc-20261216T214636Z` submitted a correction after predecessor `gw-work-fmc-20261216t214636z-01ma0d5qk7qme0qzhsndxa65fn` ended completed with state `done` at 21:47:35.814Z. The new attempt `gw-work-fmc-20261216t214636z-01ma0dcdbjcq08r0x6dr44d8bn` kept task `fmc-20261216T214636Z`, thread `1582876631922643035`, and session `fa6d06aa-3283-497e-8892-5d1c546fdcbb`; it ended completed at 21:50:57.651Z, and `correction-evidence.sh` exited 0.

## Observed in the full sweep 2026-12-17

- Refusal: `rr220261217T051432Z` submitted a correction while the job was `awaiting_checks` with prior op `gw-work-rr220261217t051432z-01ma16sxtggrzqs7xsywsv7ggv`; it exited 1 with `FirstMate admission refused: correction_predecessor_not_settled` and started no attempt.
- Acceptance: `fmc-20261217T045724Z` held `done` after attempt `gw-work-fmc-20261217t045724z-01ma15tftjmxwgrtes8h2c1xdd` ended completed at 04:58:20.369Z, then accepted a correction in the same task, thread `1582985043444244491`, and session `308e203c-7bad-4994-8419-031d31830c6a`. The new attempt `gw-work-fmc-20261217t045724z-01ma161casfkk3pw7k7ah99fhs` started at 05:01:44.665Z and ended completed at 05:01:50.362Z. `correction-evidence.sh` exited 0, including after cleanup.
