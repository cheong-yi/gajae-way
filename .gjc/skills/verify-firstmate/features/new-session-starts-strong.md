# New session starts strong

A new lane session starts on the strong model even after another lane has switched.

## Sub-features

- `fresh-strong` records a strong model on the new session before any edit.
- `not-the-old-session` uses a new session id.

## How to get to it (user POV)

- Mention the test bot in a new thread and ask for a new lane on a new repository.

## Driving it with verify-firstmate

Preconditions:

- A previous lane has already switched. Its session id is known.
- This file has no passing evidence.

- **New repository.** Run `disposable-repo.sh create` on a new absolute path. Record a new `SINCE`.
- **New thread.** Post a plan-and-switch mention against that new repository.
- **Evidence.** The worker session id differs from the earlier lane. Its first model is the strong model, not `opencode-go/deepseek-v4.1-flash:high`.

## Gotchas

- Reusing the old thread can reopen the old session. That is the follow-up feature, not this one.
- Observed on `live-20261111T085741Z`, an operator-bot stand-in. Worker `3ff9854b-1121-4d72-adec-42935fc8bca8` is not `a376f240-3f63-42ad-af24-fd831bee5542`. The first model change at 08:59:10 UTC was `anthropic/claude-opus-5-5`, before any edit. The cheap switch at 09:00:28 UTC came after the edit.

## Observed in the full sweep 2026-12-15

- Run `psw1-20261215T131933Z-noplan` started session `52424062-f199-433a-92a9-624d6de247e2`, different from the switched lane `7dae3fa9-87a1-4348-93fc-c43a561dc8cf`, on a new repository and thread.
- The session header wrote `anthropic/claude-3-haiku-20240307` at index 1, then replaced it with `anthropic/claude-opus-5-5` at indexes 4 and 6 at 13:24:01.771Z and 13:24:01.774Z. The first edit was the `write` at index 17 at 13:24:26.492Z on `claude-opus-5-5`; the switch to `opencode-go/deepseek-v4.1-flash` came at index 20 at 13:24:26.624Z.

## Observed in the full sweep 2026-12-16

- Run `ps-20261216T213648Z-noplan` started session `fa343a3c-d1b0-4928-a861-2d9229973897`, different from the switched lane `8033a124-1d6f-46a3-858e-c97a30633a3b`, on a new repository and thread.
- The session log wrote `anthropic/claude-3-haiku-20240307` at index 1 at 21:42:25.938Z, then replaced it with `anthropic/claude-opus-5-5` at indexes 4 and 6 at 21:42:26.040Z and 21:42:26.274Z, before the first user message at index 9 at 21:42:30.042Z. `live-evidence.sh` recorded the first edit on `anthropic/claude-opus-5-5` after `todo_write`, then the switch to `opencode-go/deepseek-v4.1-flash` at index 21 at 21:42:54.078Z.

## Observed in the full sweep 2026-12-17

- Run `ps-20261217T042548Z-noplan`, session `f16e9d51-a2f3-4c2c-9bf8-63708d098481`, differs from the previous switched session `b41dc748-7d6c-424f-b12c-3c07dd0ebd4d`. The session log wrote `anthropic/claude-3-haiku-20240307` at index 1 at 04:28:17.515Z, then replaced it with `anthropic/claude-opus-5-5` at indexes 4 and 6 at 04:28:17.590Z and 04:28:17.776Z, before the first user message at index 9 at 04:28:20.850Z. The first edit followed a successful `todo_write` and stayed on `anthropic/claude-opus-5-5`; the switch to `opencode-go/deepseek-v4.1-flash` was at index 21 at 04:28:46.613Z.
