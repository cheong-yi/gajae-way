# Per-lane prewalk choice

## What it is (user POV)

`gajaeway work start --prewalk` or `--no-prewalk` chooses prewalk for that one lane and overrides `work.prewalk`. A lane started with neither follows the config. The choice is stored with the lane, so a resume, a `--firstmate-correction`, a gateway restart and a later config edit keep it. `work jobs` prints `prewalk=on`, `prewalk=off`, or `prewalk=-` for a record written before the choice was stored, and `work status` returns `prewalk`.

## How to get to it (user POV)

- Start two lanes on disposable repositories: one with `--no-prewalk`, one with no flag while `work.prewalk` is true.

## Driving it with verify-firstmate

Preconditions:

- `doctor-test-home.sh` exits 0 with `work.prewalk=true`.
- The lane start needs a model whose providers have credentials on the test home. On 2026-12-13 the anthropic OAuth credential was disabled there (`oauth refresh failed`), so the default profile `gajaeway` could not create a session; pass `--model <provider/model[:level]>` and note it.

Steps:

- **Off lane.** `work start NAME --cwd REPO --no-prewalk "<text>"`. The session JSONL must contain zero `prewalk-plan`, `prewalk-continue` and `prewalk-checklist` messages, zero `lane_model_switch` markers and zero `lane_model_switch_skip` entries, and no `GAJAEWAY_LANE_SWITCH`. `work status` must return `"prewalk": false` and `work jobs` must print `prewalk=off`.
- **On lane.** Start with no prewalk flag and a planning model that differs from the executor. The session JSONL must show one `prewalk-plan`, and the first edit after a successful `todo_write` lands on the executor model with one `model_change` whose reason is `lane_model_switch <provider>/<id>:<level>`. `work status` returns `"prewalk": true`, `work jobs` prints `prewalk=on`.
- **Skip record.** Start a lane whose startup model equals the executor model and level (`--model <executor>:<level>`). The first edit after a successful `todo_write` writes one custom entry `{"customType":"lane_model_switch_skip","data":{"reason":"same_model_and_level",...}}` and no `model_change`.
- **Evidence.** `live-evidence.sh --since SINCE` checks the switch shape for the on lane. It exits 4 when the lane was started with `--cwd` instead of `--repo`, because it expects a `wt-` public end, and the four-part NUDGES order needs a continue nudge the model may never need. Read those two lines by hand.

## Observed on the build of `bed828101` (2026-12-13)

- Off lane `nopw-nopw-20261213T051624Z`, run `nopw-20261213T051624Z`: zero nudges, zero switch markers, zero skip entries, `prewalk: false`, jobs line `prewalk=off`.
- On lane `pw2-pw2-20261213T052752Z`, run `pw2-20261213T052752Z`: one `prewalk-plan`, one `model_change` reason `lane_model_switch opencode-go/deepseek-v4.1-flash:high` with `thinkingLevel "high"`. `live-evidence.sh` printed PASS model_change, PASS thinking level, PASS first edit on the planning model, then exit 4 on the public end only.
- Skip lane `skip2-skip2-20261213T052252Z`, run `skip2-20261213T052252Z`: `lane_model_switch_skip` with reason `same_model_and_level`, detail `opencode-go/deepseek-v4.1-flash:high`, no checklist and no `model_change`.
- The earlier off-lane attempt at 05:10 UTC (`nopw-nopw-20261213T051033Z`) never admitted: `session.create` failed with `Model profile "gajaeway" requires credentials for: anthropic`, so it proves nothing about prewalk.
