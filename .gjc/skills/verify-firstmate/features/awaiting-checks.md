# Awaiting checks

After a pushed branch has an open pull request, the lane waits for checks. Green settles it. On an ordinary lane red re-steers it, up to the bound. On a FirstMate lane red starts no attempt: the lane reports the evidence to its secondmate, and the secondmate decides whether one correction is worth it. The correction path admits a task whose checks cycle ended red.

## Sub-features

- `checks-hold` stays in `awaiting_checks` while checks are pending.
- `checks-green` settles done when the open pull request is green.
- `checks-red` re-steers an ordinary lane on red, then stops at the bound.
- `checks-red-firstmate` reports the PR number, head sha, failing check names and sanitized log tail to the secondmate, settles the attempt, and starts nothing.
- `checks-correction-bound` admits a correction answering a red cycle only while the task's hard bound has room, then refuses with `checks_correction_bound`.

## How to get to it (user POV)

- A lane pushes a branch and opens a pull request. The operator waits for the checks.
- A FirstMate task's checks go red. The secondmate pane receives one report and decides on one correction.

## Driving it with verify-firstmate

Preconditions:

- `doctor-test-home.sh` exits 0.
- A disposable repository created with `--local-origin`, so it has an `origin` and can push. Create it with `scripts/disposable-repo.sh create --local-origin <path>`.
- The stubbed check client, installed as `$TEST_HOME/bin/gh`: `cp scripts/fake-green-checks-gh.sh "$TEST_HOME/bin/gh" && chmod 0755 "$TEST_HOME/bin/gh"`. Put the marker in the repository's common git dir: `: > "$(git -C <repo> rev-parse --absolute-git-dir)/verify-gajaeway-fake-green-checks"`, and the same for `verify-gajaeway-fake-red-checks` when a red cycle is wanted. The fake answers one open pull request #1 at the worktree's HEAD, so no real pull request is needed. Remove both the file and the marker afterwards.
- A model whose providers have credentials on the test home; pass `--model` when the default cannot create a session.

Steps:

- Start one lane on that repository with a mandate that edits, commits and pushes. It reaches public `awaiting_checks` with a PR number from the stub.
- `checks-green`: the stub answers green; poll `gajaeway work status NAME` until the job is `done`. The log has `awaiting_checks_settled ... outcome=passed`.
- `checks-red-firstmate`: with the red marker, the report to the pane carries `pr=1`, the full head sha, the failing check name and the sanitized log tail; the attempt settles `attempt_ended` and no successor attempt is started.
- `checks-red` ordinary lane: without a FirstMate pane, red re-steers the same lane once and then stops at the bound.
- `checks-correction-bound`: spend the two corrections a task allows from the red report's `messageId`, then the next one is refused with `checks_correction_bound`.
- **Do not weaken.** Do not treat `awaiting_checks` on a no-remote repository as a passing checks cycle. Do not treat the red report as an approval or a pass.

## Gotchas

- The plan-and-switch run can sit in `awaiting_checks` with no pull request. That state is not this feature.
- A missing `origin` is still a confirmed bug, not this feature. Rechecked on 2026-11-19 in this checkout and in upstream `dev` at `abfa7d07c`. `git remote get-url --push --all origin` fails when origin is absent, the lookup sets `pushed` to null, and null is not `pushed=false`, so a completed attempt with a check client still enters `awaiting_checks` with no pull request. It can sit until the 60-minute timeout. `work start`, including resume, is held while that wait is open. Issue https://github.com/Yeachan-Heo/gajae-way/issues/794 is still open. GJC 0.22.0 has no `awaiting_checks` state, so this is not a GJC fix. Observed again on `plan-switch-20261119T0353Z`: no remotes, public state `awaiting_checks`.
- A later dead-session sweep can end that wait. The log line `reason=operator_force` is the sweep label in `forceRetire`, not a checks result and not a scoped closeout. Observed on `smoke-live-20261111T085741Z` at 09:31:42 UTC, with `awaiting_checks_settled` reason `lane force-retired before checks settled`.
- A FirstMate red settlement is `attempt_ended`, and its report says `checks=failed`. That state is not success and not approval. The report carries the PR number, the full head sha, the failing check names and the sanitized log tail.
- The check-driven correction bound is per task, not per cycle, and it survives a settled cycle. Two corrections are the cap (`AWAITING_CHECKS_RETRY_LIMIT`). After that the next correction is refused with `checks_correction_bound`; the secondmate reports the red cycle instead.
- `mandate.checkRetries` was removed. An old assignment JSON in the database still loads, and so does a stored checks-cause attempt; neither new input nor a new prepare can create one.
- A correction while the job is `awaiting_checks` is still refused with `correction_predecessor_not_settled`. Answer a red cycle only after its report, when the job is `attempt_ended`.

## Observed on 2026-12-15

- The missing-origin bug again: lane `wake-20261215` completed on a repository with no remote and sat in `awaiting_checks` with no pull request. That state is not a passing checks cycle.

## Observed in the full sweep 2026-12-15

- Run `acg3-20261215T114208Z` used a local origin and the test-only green `gh`. Lane `acg3-20261215T114208Z` reached `awaiting_checks` with `pr=1`, held about 35 seconds while checks were pending, then logged `awaiting_checks_settled ... pr=1 outcome=passed` and settled `done`. The pane and firstmate copies read `state=awaiting_checks` and then `state=done checks=passed`; neither carried `messageId=`.
- Run `ordred-20261215T115901Z` used an ordinary lane with always-red checks. The gateway re-steered twice, then logged `awaiting_checks_settled ... outcome=failed reason=checks=red(verify-notes-check) after 2 re-steers`; the job ended `awaiting_operator`.
- Firstmate red settlement and the correction bound passed in `rfr-20261215T114543Z` and `rfbound-20261215T115229Z` under `red-report-correction`.

## Observed in the full sweep 2026-12-16

- Run `acgc-20261216T221029Z`, a local-origin lane with the green stub already installed, fast-settled `done` at attempt end; the poll showed `admitting` at 22:11:23Z and `done` at 22:11:50Z with no visible `awaiting_checks` pause and no `awaiting_checks_settled` log line. That is recorded as the fast path, not as the pending-hold pass.
- Run `acgg-20261216T223537Z`, session `27e24cad-ab10-4f84-baa0-e0960f7da928`, started without `$TEST_HOME/bin/gh`. The attempt ended completed at 22:36:42.054Z in public `awaiting_checks`; the green stub was installed at 22:36:44.635Z, and the log recorded `awaiting_checks_settled ... pr=1 outcome=passed` at 22:36:50.871Z. The job then settled `done`, and the pane and firstmate copies read `state=done checks=passed` without `messageId=`.
- Run `ored-20261216T225700Z` was an ordinary lane with an always-red stub. The gateway re-steered at 22:57:37.087Z and 22:58:37.093Z; three attempts ran, and the log recorded `awaiting_checks_settled ... pr=1 outcome=failed reason=checks=red(verify-notes-check) after 2 re-steers` at 23:02:34.765Z. The job ended `awaiting_operator`.
- FirstMate red settlement and the correction bound were driven in `rr220261216T222208Z` and `rrb20261216T230306Z` under `red-report-correction`.

## Observed in the full sweep 2026-12-17

- Run `acgg-20261217T050737Z`, session `672a3ed9-d694-4e90-b6e0-e1686da122e7`, entered `awaiting_checks` at 05:08:05Z after attempt `gw-work-acgg-20261217t050737z-01ma16c9kpcks7fa0tw2b4ppdr` ended at 05:07:49.523Z. The green checks stub was installed at 05:08:12Z; the gateway logged `awaiting_checks_settled ... pr=1 outcome=passed` at 05:08:19.365Z and the job settled `done`.
- Run `ored-20261217T051009Z`, session `ce3ec585-214b-4772-b6ea-448d751380d9`, an ordinary red lane, logged `awaiting_checks_resteered ... pr=1 retry=1` at 05:11:21.400Z and `retry=2` at 05:12:21.699Z, then `awaiting_checks_settled ... pr=1 outcome=failed reason=checks=red(verify-notes-check) after 2 re-steers` at 05:13:19.335Z. The job ended `awaiting_operator` with attempt `gw-work-ored-20261217t051009z-01ma16mschgy1pje0bsr17ckdk` ended at 05:12:26.458Z.
- The FirstMate red report carried `pr=1`, the full head, `verify-notes-check`, the sanitized log tail, `messageId`, and `priorOpRef`; the lane logged `awaiting_checks_settled ... outcome=ended reason=checks=red(verify-notes-check); no automatic re-steer` at 05:16:19.340Z, 05:23:19.378Z, 05:24:19.340Z, and 05:25:19.357Z. Run `rrb20261217T052219Z` spent two corrections in session `a21bc8a8-43d8-4074-bb46-7fc9c74624d9`; the third correction exited 1 with `FirstMate admission refused: checks_correction_bound`, while `firstmate-checks-corrections/rrb20261217T052219Z` stayed `2` and the job held 3 attempts.
