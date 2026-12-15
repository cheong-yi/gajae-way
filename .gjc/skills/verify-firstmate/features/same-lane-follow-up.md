# Same-lane follow-up

After a plan-and-switch attempt has ended, a second change on that same lane stays on the cheap model and does not switch again.

## Sub-features

- `reopen-cheap` uses the recorded cheap model for the second change.
- `no-second-switch` records no new `lane_model_switch` line.

## How to get to it (user POV)

- In the same thread as a finished plan-and-switch lane, ask for one more committed line on that same lane.

## Driving it with verify-firstmate

Preconditions:

- A plan-and-switch attempt has ended after its switch, and its session id is known.
- This file has no passing evidence. Do not report it from the first journey.

- **Confirm the first end.** Run `.gjc/skills/verify-firstmate/scripts/live-evidence.sh --since "$SINCE"`. Exit code must be `0` before the follow-up is posted.
- **Follow-up.** Post in the same thread: continue the same lane, add one line `follow-up: <run>` to README.md, commit it, do not push, and do not start another lane.
- **Evidence.** The same session id makes the commit. Its later model calls stay on the cheap model. `live-evidence.sh` still finds one switch line, not two. A new session id fails this feature and belongs to `new-session-starts-strong`.

## Gotchas

- A continuation while the job is `awaiting_checks` may be held instead of started. Record that hold. Do not call it a cheap-model pass.
- Driven once. Message `1569999562418954303` asked the same lane to add `follow-up: live-20261111T083049Z`. At 08:59:11 UTC `work start --firstmate-correction` exited 1 with `correction_predecessor_not_settled`. No second attempt, and the head stayed `0a52564`. That is a hold, not a pass.
- A steer only reaches an open attempt, and that is intended. `work start`, including resume, is held while the job is `awaiting_checks`, so a follow-up is blocked for up to an hour. That hold comes from the missing-origin checks wait. Do not invent a cheap-reopen command, and do not call the hold a cheap-model pass.

## Observed in the full sweep 2026-12-15

- Run `slf2-20261215T133235Z` used a local origin and `fake-green-checks-gh.sh`. The first attempt `gw-work-slf2-20261215t133235z-01m9wyhkdh7atss0e2r78rpttw` ended completed at 13:34:26.814Z in session `4a34ff66-30fd-4caa-8160-348063f3ed51`, state `done`. The first follow-up post suffered a curl/DNS timeout and created a duplicate thread; the first mate refused the duplicate and pointed at the first thread `1582389918318198795`.
- The follow-up in thread `1582389918318198795` was message `1582390490462953524`; attempt `gw-work-slf2-20261215t133235z-01m9wykw7mqfn5xhqhr51q3qex` started at 13:35:04.437Z and ended completed at 13:35:29.273Z. `correction-evidence.sh` exited 0 for the same session and new attempt; `live-evidence.sh` still found one switch, state `done`, `late_model_changes=[]`, and one late edit. The worktree status showed only `.gjc/_session-...` and `.gjc/state/sdk/...` runtime state.
