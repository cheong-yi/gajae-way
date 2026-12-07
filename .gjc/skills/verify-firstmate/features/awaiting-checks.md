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

- The lane repository has a remote and an open pull request. The disposable repository from `plan-and-switch` has no remote, so this precondition is unmet.
- This file has no passing evidence.

- **Show the miss.** Run `git -C <repo> remote`. Empty output means stop. Report `awaiting-checks` uncovered because there is no remote and no pull request.
- **Do not weaken.** Do not treat `awaiting_checks` on a no-remote repository as a passing checks cycle. Do not treat the red report as an approval or a pass.

## Gotchas

- The plan-and-switch run can sit in `awaiting_checks` with no pull request. That state is not this feature.
- A missing `origin` is still a confirmed bug, not this feature. Rechecked on 2026-11-19 in this checkout and in upstream `dev` at `abfa7d07c`. `git remote get-url --push --all origin` fails when origin is absent, the lookup sets `pushed` to null, and null is not `pushed=false`, so a completed attempt with a check client still enters `awaiting_checks` with no pull request. It can sit until the 60-minute timeout. `work start`, including resume, is held while that wait is open. Issue https://github.com/Yeachan-Heo/gajae-way/issues/794 is still open. GJC 0.22.0 has no `awaiting_checks` state, so this is not a GJC fix. Observed again on `plan-switch-20261119T0353Z`: no remotes, public state `awaiting_checks`.
- A later dead-session sweep can end that wait. The log line `reason=operator_force` is the sweep label in `forceRetire`, not a checks result and not a scoped closeout. Observed on `smoke-live-20261111T085741Z` at 09:31:42 UTC, with `awaiting_checks_settled` reason `lane force-retired before checks settled`.
- A FirstMate red settlement is `attempt_ended`, and its report says `checks=failed`. That state is not success and not approval. The report carries the PR number, the full head sha, the failing check names and the sanitized log tail.
- The check-driven correction bound is per task, not per cycle, and it survives a settled cycle. Two corrections are the cap (`AWAITING_CHECKS_RETRY_LIMIT`). After that the next correction is refused with `checks_correction_bound`; the secondmate reports the red cycle instead.
- `mandate.checkRetries` was removed. An old assignment JSON in the database still loads, and so does a stored checks-cause attempt; neither new input nor a new prepare can create one.
- A correction while the job is `awaiting_checks` is still refused with `correction_predecessor_not_settled`. Answer a red cycle only after its report, when the job is `attempt_ended`.
