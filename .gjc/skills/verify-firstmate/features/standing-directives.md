# Standing directives

`scripts/gw.sh work directive add "<text>"` records an operator constraint durably. Added from a host shell, the directive has owner scope and binds every lane. The gateway steers it into matching running lanes at once, printing `steered: <lane>` per lane, and prepends it to every later attempt of a matching lane. `work directive remove <id>` ends one, and `work directive list` shows the active directives.

## Sub-features

- `steer-running-lane` adds an owner directive while one lane is running. `directive add` names the lane under `steered:` and the lane's session JSONL receives the `[New standing directive from your operator.` block with `- (<id>) <text>`.
- `prepend-later-start` starts a second lane while the directive stands. Its first user message carries `[Standing directives from your operator.` and `- (<id>) <text>` before the task text.
- `remove-directive` removes the directive. `directive list` drops it, and a third lane started after the removal carries no directive block.
- `owner-scope` is the host-shell scope used by all three steps. A conversation's own session gets that conversation's scope instead. A work lane cannot add or remove operator directives.

## How to get to it (user POV)

- An operator wants a rule to reach work already running and work started later, for example "never force-push". They add it with `work directive add`, see which running lanes were steered, and end it with `work directive remove`.

## Driving it with verify-firstmate

Preconditions:

- `test-home-guard.sh` passes and `doctor-test-home.sh` exits 0.
- No other lane is running in the test home. An owner-scope directive would steer every open lane in the test home, so the script refuses with exit 2 when `work jobs` shows a running lane.
- `work directive list` is empty. A leftover standing directive would also be prepended to lane C, so the script refuses with exit 2 when one exists.
- There is a free lane slot, and the default model works on the test home. Pass `--model ID` to override the model for all three lanes.
- Disposable repositories are created with `disposable-repo.sh create --local-origin` under `/home/cheongnet/gajaeway/verify-scratch/`.

Steps:

- Run the check:
  `.gjc/skills/verify-firstmate/scripts/directive-check.py [--model ID] [--timeout 300]`
  Exit 0 is the pass. Exit 1 is a failed check, exit 2 a guard or setup refusal, exit 64 usage.
- Lane A is started with `work start <lane> --cwd <repo> --no-prewalk` and a task that runs `sleep 60` once. After its first user message is recorded, the script runs `work directive add "<text>"`. It asserts the add output has `steered: <lane A>` and an owner-scope id, `work directive list` shows it, and lane A's session JSONL contains the new-directive block with that id and text.
- Lane B is started while the directive stands. The script parses lane B's first user message from its session JSONL and asserts the standing-directive block and the `- (<id>) <text>` line come before the task marker.
- The script runs `work directive remove <id>`, asserts `work directive list` no longer shows it, then starts lane C and asserts its first user message has no standing-directive lead, id or text.
- On every exit after the add was sent, also on SIGINT, SIGTERM or SIGHUP, the script lists the directives, removes the owner directive with its exact run text, and lists again. If it cannot confirm that the directive is gone it prints a `FAIL cleanup` line and exits 1. It waits for the three lanes to settle, retires them, and destroys their disposable repositories. Evidence is under `/home/cheongnet/gajaeway/verify-scratch/<run>/`.

## Gotchas

- A host-shell directive has scope `owner` and binds every lane in the test home. The script refuses to start when another lane is already running. Check `work directive list` before running the sweep and after a failed run.
- The directive reaches the running lane through `work steer`. A lane in a blocking bash call may show the block only after that tool returns. The script waits up to 180 seconds for the session JSONL.
- `work start` with `--no-prewalk` keeps the lane on one model. If the default provider refuses, rerun with `--model opencode-go/deepseek-v4.1-flash` or another model listed by the test home.
- Lane names are `vfd-a-<run>`, `vfd-b-<run>` and `vfd-c-<run>`. The run tag is the UTC timestamp. A reused run tag for a name that still has a durable prewalk or lane key is a fresh-start refusal, so use a new run.
- A lane that does not settle is not force-retired and its repository is left in place. Remove the directive by hand after a `FAIL cleanup` line.
- SIGKILL or a host stop skips the cleanup, and the directive keeps steering every later lane. Run `scripts/gw.sh work directive list`, find the line whose text starts with `VFM-DIRECTIVE-<run>`, run `scripts/gw.sh work directive remove <id>`, and list again.
- The script never opens `/home/cheongnet/gajaeway/state` or its socket.

## Observed on Promy

- Run by hand on 2026-12-16 and passed. The script was saved on 2026-12-17 and has not been run in a release sweep yet.
