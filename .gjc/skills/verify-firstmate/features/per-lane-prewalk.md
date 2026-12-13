# Per-lane prewalk choice

## What it is (user POV)

`gajaeway work start --prewalk` or `--no-prewalk` chooses prewalk for that one lane and overrides `work.prewalk`. A lane started with neither follows the config for that start. The choice is fixed when the lane is created and stored in the durable `work-lane-prewalk/<origin>` meta key, because a previous binary rewrites the lane record from the fields it knows. A resume, a `--firstmate-correction`, a gateway restart, a later config edit, and a binary rollback followed by this release all keep it. `work jobs` prints `prewalk=on`, `prewalk=off`, or `prewalk=-` for a lane that predates the choice, and `work status` returns `prewalk`.

## How to get to it (user POV)

- Start three lanes on disposable repositories: one with `--no-prewalk`, one with no flag while `work.prewalk` is true, and one whose startup model equals the executor model and level.

## Driving it with verify-firstmate

Preconditions:

- `doctor-test-home.sh` exits 0 with `work.prewalk=true`.
- The lane start needs a model whose providers have credentials on the test home. On 2026-12-13 the anthropic OAuth credential was expired there (`oauth refresh failed`), so the default profile `gajaeway` could not create a session; pass `--model <provider/model[:level]>` and note it.

Steps:

- **Off lane.** `work start NAME --cwd REPO --no-prewalk "<text>"`. The session JSONL must contain zero `prewalk-plan`, `prewalk-continue` and `prewalk-checklist` messages, zero `lane_model_switch` markers and zero `lane_model_switch_skip` entries, and no `GAJAEWAY_LANE_SWITCH`. `work status` must return `"prewalk": false`, and the lane's own row in `work jobs` must print `prewalk=off` (search the listing for the lane name; the newest row is usually another lane).
- **On lane.** Start with no prewalk flag and a planning model that differs from the executor. The session JSONL must show one `prewalk-plan` and one `model_change` whose reason is `lane_model_switch <provider>/<id>:<level>`. The transcript's first edit after a successful `todo_write` stays on the planning model; the switch is recorded after that edit, so a lane that stops there has no executor edit at all. `work status` returns `"prewalk": true` and the lane's row prints `prewalk=on`.
- **Skip record.** Start a lane whose startup model equals the executor model and level (`--model <executor>:<level>`). The first edit after a successful `todo_write` writes one custom entry `{"customType":"lane_model_switch_skip","data":{"reason":"same_model_and_level",...}}` and no `model_change`.
- **Evidence.** `live-evidence.sh --since SINCE` checks the switch shape for the on lane. It exits 4 when the lane was started with `--cwd` instead of `--repo`, because it expects a `wt-` public end, and the four-part NUDGES order needs a continue nudge the model may never need. Read those two lines by hand.

## Observed on the build of `96453a942` (2026-12-13)

- Off lane `off2-off2-20261213T061903Z`, run `off2-20261213T061903Z`: zero nudges, zero switch markers, zero skip entries, `prewalk: false`, and its own row in `work jobs` printed `prewalk=off`.
- On lane `on2-on2-20261213T061927Z`, run `on2-20261213T061927Z`: one `prewalk-plan`, one `model_change` reason `lane_model_switch opencode-go/deepseek-v4.1-flash:high` with `thinkingLevel "high"`. `live-evidence.sh` printed PASS model_change, PASS thinking level, PASS first edit on the planning model (zero edits on the executor afterwards), then exit 4 on the public end only.
- Skip lane `skip3-skip3-20261213T062128Z`, run `skip3-20261213T062128Z`: `lane_model_switch_skip` with reason `same_model_and_level`, detail `opencode-go/deepseek-v4.1-flash:high`, no checklist and no `model_change`; `work jobs` printed `prewalk=on`.
- The installed CLI exited 2 on `--prewalk --no-prewalk` and on `work run --prewalk`.
- The rollback rewrite, the pre-job crash and the jobs projection are unit-level: `work-lane.test.ts` (`a rolled-back binary's lane rewrite keeps the stored prewalk choice`, `a crash after the stored prewalk choice but before the job keeps it on retry`) and `server.test.ts` (`work.jobs pages newest-first ...`, which seeds every choice in the durable key and expects each row to report it).
- The anthropic OAuth credential on this home is expired, so every lane started with an explicit `--model`. The 05:10 UTC attempt on the previous build (`nopw-nopw-20261213T051033Z`) never admitted for that reason and proves nothing about prewalk.

## Observed on the build of `4522be2f1` (2026-12-13)

- The upstream/dev merge kept the per-lane prewalk choice. The chat-driven `plan-and-switch` run (`chat-20261213T072027Z`) started through the pane's ordinary `work start` with `work.prewalk` true: `work status` reported `prewalk: true` and `work jobs` a `prewalk=on` row for lane `smoke-chat-20261213T072027Z`, and the lane took the plan and the switch.
- The off and skip lanes were not re-driven on this build. Their coverage is the run recorded above on `96453a942`.

## Observed on the build of `1da5db862` (2026-12-13)

- Storage is the durable key only; the lane record field is gone. Lanes created on `96453a942` and earlier still carry it in `record_json`, and `work jobs` parsed all 201 rows with none flagged corrupt, reading their choices from the key.
- Chat-driven `plan-and-switch` run `chat-20261213T082843Z` (lane `smoke-chat-20261213T082843Z`): `prewalk=on`, one `prewalk-plan`, one `model_change` reason `lane_model_switch opencode-go/deepseek-v4.1-flash:high` with `thinkingLevel "high"`, first edit on `anthropic/claude-opus-5-5`, public end `awaiting_checks` after the switch. `live-evidence.sh` passed the model change, level, first-edit and public-end checks; the continue nudge was not needed by this run (`order=incomplete`, as before).
- Off lane `off-bl-20261213T083228Z` (run `bl-20261213T083228Z`): zero nudges, zero switch markers, zero skip entries, no `GAJAEWAY_LANE_SWITCH`, `prewalk: false`, row printed `prewalk=off`, commit present.
- On lane `on-bl-20261213T083228Z`: one `prewalk-checklist`, one `model_change` reason `lane_model_switch opencode-go/deepseek-v4.1-flash:high` at `thinkingLevel high`, no plan nudge because the first turn already carried `todo_write` and its edit, `prewalk: true`, row printed `prewalk=on`, commit present.
- Skip lane `skip-bl-20261213T083228Z`: one `custom` entry `{"customType":"lane_model_switch_skip","reason":"same_model_and_level","detail":"opencode-go/deepseek-v4.1-flash:high"}`, no checklist, no switch `model_change`, row printed `prewalk=on`, commit present.
- The three lanes were retired and their disposable repositories destroyed. The chat lane `smoke-chat-20261213T082843Z` was left at its public `awaiting_checks` end: its worktree was destroyed before its FirstMate release, so `work retire --force` refused a live session and `release-lane.py` refused a missing worktree.
- The installed CLI exited 2 on `--prewalk --no-prewalk` and on `work run --prewalk`.
