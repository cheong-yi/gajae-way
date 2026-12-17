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

## Observed in the full sweep 2026-12-16

- Run `slf-20261216T214342Z` continued lane `ps-20261216T213648Z-noplan` in thread `1582875390009938163`. The first attempt `gw-work-ps-20261216t213648z-noplan-01ma0cx1vp3xy7keyq06d5j586` had ended completed at 21:43:09.563Z in session `fa343a3c-d1b0-4928-a861-2d9229973897`; the follow-up attempt `gw-work-ps-20261216t213648z-noplan-01ma0czqvc88x9m6cj4r46p99a` started at 21:43:56.524Z and ended completed at 21:44:09.551Z in the same session.
- `live-evidence.sh --since 2026-12-16T21:41:41Z` exited 0 with one worker. It found exactly one switch line at 21:42:54.078Z, passed the thinking-level and first-edit checks, and passed a public end at 21:44:09.551Z after the switch. The session tail entries 34 to 42 show the user follow-up at index 35 and every assistant call on `deepseek-v4.1-flash`; no second switch line appeared.

## Observed in the full sweep 2026-12-17

- Run `slf2-20261217T044612Z`, session `7c8a95c5-9782-44f8-abd7-7c562483dde2`. `live-evidence.sh --since 2026-12-17T04:46:12Z` exited 0 before the follow-up with one worker, one switch at 04:46:58.995Z to `opencode-go/deepseek-v4.1-flash` with `thinkingLevel` `high`, and public end `attempt_ended` at 04:47:22.927Z.
- The follow-up message `1582983633101135935` in assignment thread `1582982223307481163` asked the same lane to add `follow-up: slf2-20261217T044612Z` to `README.md` and commit it. Attempt `gw-work-slf2-20261217t044612z-01ma15fmr19a49t67xxk5rfa4x` started at 04:52:03.457Z and ended completed at 04:52:15.919Z in the same session; the worker committed the line as `f5afc33` and did not push or start another lane. Session entries 36 to 42 show every follow-up assistant call on `opencode-go/deepseek-v4.1-flash`; `live-evidence.sh` still found one switch line and no second `lane_model_switch`.
