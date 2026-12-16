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

- **Off lane.** `work start NAME --cwd REPO --no-prewalk "<text>"`. The session JSONL must contain zero `prewalk-plan`, `prewalk-continue` and `prewalk-checklist` messages, zero `lane_model_switch` markers and zero `prewalk-notice` skips, `GAJAEWAY_LANE_POLICY=1` in the host environment, and no `GAJAEWAY_LANE_SWITCH`. `work status` must return `"prewalk": false`, and the lane's own row in `work jobs` must print `prewalk=off` (search the listing for the lane name; the newest row is usually another lane).
- **On lane.** Start with no prewalk flag and a planning model that differs from the executor. The session JSONL must show one `prewalk-plan` and one `model_change` whose reason is `lane_model_switch <provider>/<id>:<level>`. The transcript's first edit after a successful `todo_write` stays on the planning model; the switch is recorded after that edit, so a lane that stops there has no executor edit at all. `work status` returns `"prewalk": true` and the lane's row prints `prewalk=on`.
- **Skip record.** Start a lane whose startup model equals the executor model and level (`--model <executor>:<level>`). The first edit after a successful `todo_write` steers one hidden `prewalk-notice` carrying `lane_model_switch skip same_model_and_level: <provider>/<id>:<level>`, writes no `model_change`, and `work status` returns it as `modelSwitchSkip` with that reason and detail.
- **Evidence.** `live-evidence.sh --since SINCE` checks the switch shape for the on lane. It exits 4 when the lane was started with `--cwd` instead of `--repo`, because it expects a `wt-` public end, and the four-part NUDGES order needs a continue nudge the model may never need. Read those two lines by hand.

## Observed on the lane-policy build (2026-12-14)

- Off lane `r2-20261214T074814Z` (run of the same name): `work status` reported `prewalk: false`, the row printed `prewalk=off`, the session log has no plan nudge, no switch marker and no skip notice, and the lane carried `GAJAEWAY_LANE_POLICY=1` with no `GAJAEWAY_LANE_SWITCH`.
- Skip lane `skip2-20261214T075933Z`: `work status` returned `modelSwitchSkip {reason: same_model_and_level, detail: opencode-go/deepseek-v4.1-flash:high, at: 08:01:26.386Z}`, the session log holds the hidden `prewalk-notice` with that text and no switch `model_change`, and the gateway logged `work_lane_switch_skip reason=same_model_and_level`.
- Skip lane `skip4-20261214T081051Z`: the executor role was pointed at `openrouter/poolside/laguna-s-2.1:free:high`, a provider with no credential on this home, and restored right after. `work status` returned `modelSwitchSkip {reason: no_executor_model, detail: the executor role resolved no model}`, and the gateway logged `work_lane_switch_skip reason=no_executor_model`. The first skip lane `skip-20261214T075400Z` proved nothing: it created its file with `bash`, so the edit gate never opened.
- The forced-low-threshold compaction drive (`compaction.thresholdTokens: 12000`) never started a lane: from 08:20 UTC every new persona turn failed with `submission_wedged`, including after a gateway restart. The extension's re-add is unit-tested (`compaction` block in `lane-extension.test.ts`); it is not live-proven on this build.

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

## Observed on the build of `5d4106a88` (2026-12-13)

- Chat-driven `plan-and-switch` run `chat2-20261213T092212Z` (lane `smoke-chat2-20261213T092212Z`): one `prewalk-plan`, one `model_change` reason `lane_model_switch opencode-go/deepseek-v4.1-flash:high` with `thinkingLevel "high"`, first edit on `anthropic/claude-opus-5-5`, commit `b476c61` on the lane branch, public end `awaiting_checks`. `live-evidence.sh` passed the model change, level, first-edit and public-end checks; the plan+continue order stayed `incomplete` because that model never stopped.
- Off, on and skip lanes `off-`, `on-` and `skip-bl2-20261213T092418Z` (run `bl2-20261213T092418Z`): off had zero nudges, markers and skips with `prewalk: false` and row `prewalk=off`; on had one checklist and one switch marker with `prewalk: true` and row `prewalk=on`; skip had one `lane_model_switch_skip` `same_model_and_level` with detail `opencode-go/deepseek-v4.1-flash:high`, no switch, row `prewalk=on`. All committed, all retired, repositories destroyed.
- The lane `smoke-chat2-20261213T092212Z` could not be retired: its session is still live, and `release-lane.py` held on `decision_execution_unsettled`. Its repository is kept.
- Successor receipts: an unflagged replay matches both the released two-element receipt and the short-lived three-element unflagged one; an opposite explicit flag is still refused (`work-successor.test.ts`).
- A crash after the key and before the job refuses an explicit opposite flag, then a same-choice retry succeeds (`work-lane.test.ts`, `a crash after the stored prewalk choice but before the job keeps it on retry`).
- A restored job with no key follows the current config (`work-lane.test.ts`, `a resumed job restored without a meta key follows the current config`).
- One key row per origin lives for the life of the home. Retire does not prune it, because a crash retry depends on it, and a job row always outlives retirement, so an explicit opposite choice on a reused name is refused with `lane_prewalk_already_bound`.
- Swap rollback rehearsal: a schema-47 database with the `96453a942` binary was backed up quiesced, the `5d4106a88` build migrated it to 50, a files-only rollback was refused (`database schema 50 is newer than supported schema 47`), and `scripts/prod-swap-rollback.sh` restored the snapshot and the previous binary to `ready: true`, schema 47. The test home was then restored to its schema-50 database and the new build.
- Swap script rehearsal (`swap-20261213T210821Z` forced failure, `swap-20261213T211207Z` clean): a release whose gateway exits 1 was refused nothing, installed, failed the health gate and rolled back with exit 1 and `RESULT ROLLED_BACK`; the four binaries came back byte-identical, the previous `gjc/0.22.0` prefix returned with the staged copy parked as `gjc/failed-0.22.0-20261213T210821Z`, `restore_ok` restored the backup database (schema 50, integrity ok) and the units came back active and ready. The clean swap then exited 0 with `RESULT OK`, installed HEAD byte-identical to `dist/`, and `doctor-test-home.sh` reported ok; a second clean swap after the force-retire reader landed (`swap-20261213T224448Z`) left `eaa95d94c` running, schema 50, 211 job rows, and `work status skip-bl-20261213T083228Z` still reporting its skip. A swap attempted while lanes pc1/pc2/pc3 were running was refused with `RESULT REFUSED reason=lanes-running`, and the settled lane `skip-bl-20261213T083228Z` then reported its `lane_model_switch_skip` through `work status` on the new build.

## Observed in the full sweep 2026-12-15

- Run `pl-20261215T132721Z`: off lane `off-pl-20261215T132721Z`, session `c3f49e1c-f445-4474-b64f-cd8693b7784a`, ended `attempt_ended` with `prewalk: false`; its JSONL had zero custom entries, plans, switches, skip entries, and notices; its `work jobs` row printed `prewalk=off`.
- The same run's skip lane `skip-pl-20261215T132721Z`, session `95805ed7-aa9b-4208-82d1-29a1730fc61e`, recorded one `prewalk-plan` at 13:28:14.574 and one `prewalk-notice` at 13:28:45.314 carrying `lane_model_switch skip same_model_and_level: opencode-go/deepseek-v4.1-flash:high`, with no `lane_model_switch`. `work status` returned `modelSwitchSkip {reason: same_model_and_level, detail: opencode-go/deepseek-v4.1-flash:high, at: 13:28:45.321Z}`; its job row printed `prewalk=on`.
- The on lane passed as `psw1-20261215T131933Z` and `psw1-20261215T131933Z-noplan` with `prewalk: true` and the one-switch shape. Run `envchk-20261215T140731Z`, started `--no-prewalk`, showed host process `2632714` with `GAJAEWAY_LANE_POLICY=1` and no `GAJAEWAY_LANE_SWITCH`.

## Observed in the full sweep 2026-12-16

- Off lane `ploff-20261216T222749Z`, session `97d0a771-c0d6-4f0b-9423-96be5bc22eaf`: the job ended `attempt_ended` with `prewalk: false`; the session JSONL had zero `prewalk-plan`, `prewalk-continue`, `prewalk-checklist`, `lane_model_switch`, and `prewalk-notice` entries.
- Skip lane `plskip-20261216T222827Z`, session `6cecbfe1-0706-4ddb-b196-1b39da540edb`: the job ended `attempt_ended` with `prewalk: true` and `modelSwitchSkip` reason `same_model_and_level`, detail `opencode-go/deepseek-v4.1-flash:high`, at 22:29:27.208Z. The session log held one `prewalk-plan` and one skip notice with no switch `model_change`.
- On lane `plon-20261216T223006Z`, session `101db548-5edf-4d2a-ac05-8e9a7f44a7df`: the job ended `attempt_ended` with `prewalk: true`. `evidence.txt` passed one `model_change` at 22:30:22.993Z to `opencode-go/deepseek-v4.1-flash` with reason `lane_model_switch opencode-go/deepseek-v4.1-flash:high` and `thinkingLevel` `high`, printed `NUDGES plan=13@22:30:15.012Z continue=none todo_write=11@22:30:14.592Z switch=17@22:30:22.993Z order=incomplete`, passed the thinking-level check, and passed the first-edit-on-planning-model check. Only the public-end check failed with `cwd has no wt- job name` because the lane was started with `--cwd`, as the feature warns.
- Env lane `plenv-20261216T223059Z`, session `e1600698-a5ef-41e7-a9d5-8932a5d1a5cb`, started `--no-prewalk`: the host environment showed `GAJAEWAY_LANE_POLICY=1` and no `GAJAEWAY_LANE_SWITCH`.
