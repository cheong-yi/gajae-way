# Scoped closeout

A FirstMate lane is retired with a closeout file. A plain retire is refused.

## Sub-features

- `plain-retire-refused` refuses `work retire <name>` for a FirstMate lane.
- `scoped-retire` retires only through `work retire --firstmate <closeout-file>`.
- `dirty-check-ignores-runtime-state` releases a checkout whose only untracked files are gjc runtime state under `.gjc/_session-<id>/` and `.gjc/state/sdk/`.
- `release-held-by-abandonment` holds a release once an abandonment recorded the lane.
- `release-after-child-report` releases a parent that consumed a nested child's report, validating the child attempt the report recorded.

## How to get to it (user POV)

- After a lane has settled, an operator retires it with the FirstMate closeout.

## Driving it with verify-firstmate

Preconditions:

- The lane name and a real closeout file are known. Do not invent the closeout. `scripts/release-lane.py` writes the real one for a settled lane.
- `scoped-retire` and `dirty-check-ignores-runtime-state` have live evidence only through the Release step of `secondmate-correction`, `red-report-correction` and `pane-parent-channel`. The last runs are on the build of `4dde264f0`. The other sub-features have unit tests only.

- **Plain retire.** Run `work retire <name>` on the test socket. The result says `firstmate_scoped_release_required`.
- **Scoped retire.** Run `work retire --firstmate <closeout-file>` only when that file is the lane's real closeout. The status then shows the lane retired.
- **Evidence.** Keep the session JSONL. Retire does not delete it.
- **Unit tests for what is not driven.** In `packages/gateway/test/`: `lane-governor.test.ts` has `a mapped FirstMate lane past the limit keeps its owner path instead of the sweep's terminal write` for the plain-retire refusal, and `a worktree whose repository is gone is released when only gjc runtime state is left` with `a worktree whose repository is gone is held over anything in .gjc that is not runtime state` for the dirty check. `work-lane.test.ts` has `a release that waited for the pane is held once an abandonment recorded the same done lane`, `a FirstMate parent that consumed a child's checks conclusion can still be released`, `a FirstMate parent that consumed a child's retirement report can still be released`, and `a consumed lane report recording no source attempt holds the FirstMate release`.

## Gotchas

- An `operator_force` log line is not this closeout.
- A scoped retire holds with `dirty checkout` while the worktree has a tracked change or an untracked file. Untracked gjc session runtime state under `.gjc/_session-<id>/` and `.gjc/state/sdk/` does not count; the rest of `.gjc/` does. `secondmate-correction` drives this release live.
- `reason=operator_force` in the gateway log is also what `forceRetire` prints for a dead-session sweep. It is not this closeout.
- The abandonment hold is a race: the abandonment must land while the release waits for the pane. The test home cannot time that, so it is not driven live.
- A release after a child report needs a FirstMate worker that starts a nested child. No recipe drives that. `operator-wait-retire` drives only the stored `source_op_ref` under a plain parent lane.
- A plain retire of a FirstMate lane was not rerun live.

## Observed in the full sweep 2026-12-15

- On `slf2-20261215T133235Z` and `pp2-20261215T133701Z`, plain `work retire` exited 1 with `not retired: firstmate_scoped_release_required`. `release-lane.py` exited 0 for each lane: approval recorded, lane retired with `preserved=True`, slot freed, worktree kept, and the runtime-state dirty check passed.

## Observed in the full sweep 2026-12-16

- On `pp-20261216T214440Z`, plain `work retire` exited 1 with `not retired: firstmate_scoped_release_required`. `release-lane.py` exited 0 for `pp-20261216T214440Z` and `fmc-20261216T214636Z`: approval recorded with `accept_outcome`, lane retired with `preserved=True`, slot freed, worktree kept, and the runtime-state dirty check passed.
- `release-held-by-abandonment` and `release-after-child-report` were not driven live; their unit tests are named in the feature file.

## Observed in the full sweep 2026-12-17

- On `slf2-20261217T044612Z`, plain `work retire` exited 1 with `not retired: firstmate_scoped_release_required`. `release-lane.py` exited 0: approval recorded with `accept_outcome`, lane retired with `preserved=True`, slot freed, worktree kept.
- `release-lane.py` exited 0 for `fmc-20261217T045724Z` and `pp-20261217T043944Z` with the same preserved release. On `fmc`, `git status --short` showed only `.gjc/_session-308e203c-7bad-4994-8419-031d31830c6a/runtime/...` and `.gjc/state/sdk/...` untracked runtime state. The session JSONL for `slf2-20261217T044612Z`, `fmc-20261217T045724Z`, and `pp-20261217T043944Z` was still present after release.
- `release-held-by-abandonment` and `release-after-child-report` stayed unit-tested only; their unit tests are named in the feature file.
