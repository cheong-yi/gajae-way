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

## Observed on the build of `5d4106a88` (2026-12-13)

- Chat-driven `plan-and-switch` run `chat2-20261213T092212Z` (lane `smoke-chat2-20261213T092212Z`): one `prewalk-plan`, one `model_change` reason `lane_model_switch opencode-go/deepseek-v4.1-flash:high` with `thinkingLevel "high"`, first edit on `anthropic/claude-opus-5-5`, commit `b476c61` on the lane branch, public end `awaiting_checks`. `live-evidence.sh` passed the model change, level, first-edit and public-end checks; the plan+continue order stayed `incomplete` because that model never stopped.
- Off, on and skip lanes `off-`, `on-` and `skip-bl2-20261213T092418Z` (run `bl2-20261213T092418Z`): off had zero nudges, markers and skips with `prewalk: false` and row `prewalk=off`; on had one checklist and one switch marker with `prewalk: true` and row `prewalk=on`; skip had one `lane_model_switch_skip` `same_model_and_level` with detail `opencode-go/deepseek-v4.1-flash:high`, no switch, row `prewalk=on`. All committed, all retired, repositories destroyed.
- The lane `smoke-chat2-20261213T092212Z` could not be retired: its session is still live, and `release-lane.py` held on `decision_execution_unsettled`. Its repository is kept.
- Successor receipts: an unflagged replay matches both the released two-element receipt and the short-lived three-element unflagged one; an opposite explicit flag is still refused (`work-successor.test.ts`).
- A crash after the key and before the job refuses an explicit opposite flag, then a same-choice retry succeeds (`work-lane.test.ts`, `a crash after the stored prewalk choice but before the job keeps it on retry`).
- A restored job with no key follows the current config (`work-lane.test.ts`, `a resumed job restored without a meta key follows the current config`).
- One key row per origin lives for the life of the home. Retire does not prune it, because a crash retry depends on it, and a job row always outlives retirement, so an explicit opposite choice on a reused name is refused with `lane_prewalk_already_bound`.
- Swap rollback rehearsal: a schema-47 database with the `96453a942` binary was backed up quiesced, the `5d4106a88` build migrated it to 50, a files-only rollback was refused (`database schema 50 is newer than supported schema 47`), and `scripts/prod-swap-rollback.sh` restored the snapshot and the previous binary to `ready: true`, schema 47. The test home was then restored to its schema-50 database and the new build.
- Proof-of-no-writer swap rehearsal (`swap5-20261213T112244Z`): the forced-failure swap stopped both units, proved `MainPID=0`, a gone cgroup and a free database and broker lock through real `fuser`, snapshotted schema 47, migrated to 50, then failed the health gate and rolled back in the swap's own shell to the exact snapshot, exiting 4 with `RESULT ROLLED_BACK` and restoring `gajaeway-gateway.new` to `d5f9b454`; the clean swap then exited 0 with `RESULT OK`, schema 50 and the HEAD build active.
- Hardened swap rehearsal (`swap4-20261213T105242Z`): `scripts/prod-swap.sh` refused nothing on the clean run, installed the HEAD gateway under the unit's own name (`gajaeway-gateway.new`), migrated schema 47 to 50, and exited 0 with `RESULT OK`; the forced-failure run with an unready CLI migrated the same database to 50, failed the polled health gate, and the rollback restored the exact `BACKUP_TS` snapshot and every manifest backup, exiting 4 with `RESULT ROLLED_BACK`. The migrated copy stayed at schema 50 under `backup/failed-db-*`, and the test home returned to its 208-lane schema-50 database.
- Tracked swap rehearsal (`swap3-20261213T101607Z`): `scripts/prod-swap.sh` stopped and verified both units before the snapshot, installed a HEAD gateway with a deliberately unready CLI, migrated the schema 47 to 50, failed the health gate, and logged `RESULT ROLLED_BACK helper=0`. The rollback restored the schema-47 snapshot and the `96453a942` files; the migrated copy stayed at schema 50 under `backup/failed-db-*`. A second, clean swap with the real CLI took the same database to schema 50 and logged `RESULT OK`, and the units stayed active. The test home then returned to its 208-lane schema-50 database on the same build.
- Swap tooling was replaced after those rehearsals: `scripts/prod-swap.sh`, `prod-swap-lib.sh` and `prod-swap-rollback.sh` are gone, and `scripts/swap.sh` takes the restore point with `gajaeway ops backup` from the running gateway and restores it with `gajaeway-gateway restore`.
- Swap script rehearsal (`swap-20261213T210821Z` forced failure, `swap-20261213T211207Z` clean): a release whose gateway exits 1 was refused nothing, installed, failed the health gate and rolled back with exit 1 and `RESULT ROLLED_BACK`; the four binaries came back byte-identical, the previous `gjc/0.22.0` prefix returned with the staged copy parked as `gjc/failed-0.22.0-20261213T210821Z`, `restore_ok` restored the backup database (schema 50, integrity ok) and the units came back active and ready. The clean swap then exited 0 with `RESULT OK`, installed HEAD byte-identical to `dist/`, and `doctor-test-home.sh` reported ok; a second clean swap after the force-retire reader landed (`swap-20261213T224448Z`) left `eaa95d94c` running, schema 50, 211 job rows, and `work status skip-bl-20261213T083228Z` still reporting its skip. A swap attempted while lanes pc1/pc2/pc3 were running was refused with `RESULT REFUSED reason=lanes-running`, and the settled lane `skip-bl-20261213T083228Z` then reported its `lane_model_switch_skip` through `work status` on the new build.
