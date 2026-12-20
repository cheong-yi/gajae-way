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

- **Off lane.** `scripts/gw.sh work start NAME --cwd REPO --no-prewalk "<text>"`. The session JSONL must contain zero `prewalk-plan`, `prewalk-continue` and `prewalk-checklist` messages, zero `lane_model_switch` markers and zero `prewalk-notice` skips, `GAJAEWAY_LANE_POLICY=1` in the host environment, and no `GAJAEWAY_LANE_SWITCH`. `scripts/gw.sh work status` must return `"prewalk": false`, and the lane's own row in `scripts/gw.sh work jobs` must print `prewalk=off` (search the listing for the lane name; the newest row is usually another lane).
- **On lane.** Start with no prewalk flag and a planning model that differs from the executor. The session JSONL must show one `prewalk-plan` and one `model_change` whose reason is `lane_model_switch <provider>/<id>:<level>`. The transcript's first edit after a successful `todo_write` stays on the planning model; the switch is recorded after that edit, so a lane that stops there has no executor edit at all. `scripts/gw.sh work status` returns `"prewalk": true` and the lane's row in `scripts/gw.sh work jobs` prints `prewalk=on`.
- **Skip record.** Start a lane whose startup model equals the executor model and level (`--model <executor>:<level>`). The first edit after a successful `todo_write` steers one hidden `prewalk-notice` carrying `lane_model_switch skip same_model_and_level: <provider>/<id>:<level>`, writes no `model_change`, and `scripts/gw.sh work status` returns it as `modelSwitchSkip` with that reason and detail.
- **Evidence.** `live-evidence.sh --since SINCE` checks the switch shape for the on lane. It exits 4 when the lane was started with `--cwd` instead of `--repo`, because it expects a `wt-` public end, and the four-part NUDGES order needs a continue nudge the model may never need. Read those two lines by hand.

## Observed in the full sweep 2026-12-17

- Off lane `ploff-20261217T043047Z`, session `d459dcc3-ab34-4d62-bfc1-4bce32459705`: the job ended `attempt_ended` with `prewalk: false`, and its `work jobs` row printed `prewalk=off`. The session JSONL had zero `prewalk-plan`, `prewalk-continue`, `prewalk-checklist`, `lane_model_switch`, and `prewalk-notice` entries. Host pid `3409011` showed `GAJAEWAY_LANE_POLICY=1` and no `GAJAEWAY_LANE_SWITCH`.
- Skip lane `plskip-20261217T043136Z`, session `b26b7be4-8d09-472d-b57d-991448642a1e`: the job ended `attempt_ended` with `prewalk: true`, and its row printed `prewalk=on`. `work status` returned `modelSwitchSkip {reason: same_model_and_level, detail: opencode-go/deepseek-v4.1-flash:high, at: 04:32:22.659Z}`. The session log held one `prewalk-plan` at index 12 and one hidden `prewalk-notice` at index 17 at 04:32:22.625Z with `lane_model_switch skip same_model_and_level: opencode-go/deepseek-v4.1-flash:high`, with no `lane_model_switch` `model_change`; the gateway logged `work_lane_switch_skip ... reason=same_model_and_level` at 04:32:22.659Z.
- On lane `plon-20261217T043301Z`, session `757122cb-9c45-400c-9771-9253c45702b5`: the job ended `attempt_ended` with `prewalk: true`, and its row printed `prewalk=on`. `evidence.txt` passed one `model_change` at 04:33:15.039Z to `opencode-go/deepseek-v4.1-flash` with reason `lane_model_switch opencode-go/deepseek-v4.1-flash:high` and `thinkingLevel` `high`, printed `NUDGES plan=12@04:33:08.644Z continue=none todo_write=11@04:33:08.626Z switch=16@04:33:15.039Z order=incomplete`, and passed the thinking-level and first-edit checks. Only the public-end check failed with `cwd has no wt- job name` because the lane was started with `--cwd`, as the feature warns.
- Env lane `plenv-20261217T043356Z`, session `ae0dab94-a5e8-4ac6-a14a-f9bbcc279445`: the job ended `attempt_ended` with `prewalk: false`, and its row printed `prewalk=off`. The session log had no plan, checklist, switch, or notice; host pid `3440473` showed `GAJAEWAY_LANE_POLICY=1` and no `GAJAEWAY_LANE_SWITCH`.
- Swap rehearsal: a locked swap printed `RESULT REFUSED reason=swap-locked` at 04:20:50Z; a bad gjc receipt printed `RESULT REFUSED reason=gjc-receipt-mismatch 0.23.0` at 04:21:19Z; a health-failed swap rolled back at 04:22:48Z and printed `RESULT ROLLED_BACK backup=/home/cheongnet/gajaeway/test-state-firstmate-20261015/backups/swap-20261217T042200Z.db` at 04:23:01Z; the clean swap printed `RESULT OK status={"ready":true,"schemaVersion":51,"clients":["adapter-discord","@gajae-gateway/sdk"]}` at 04:24:35Z with backup `backups/swap-20261217T042408Z.db`, and the doctor returned `doctor: ok`.
