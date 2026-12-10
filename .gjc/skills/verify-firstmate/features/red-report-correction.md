# Red report correction

After a FirstMate lane's pushed branch has an open pull request and its checks go red, the gateway starts no attempt. It settles the attempt `attempt_ended`, reports the PR number, the head sha, the failing check names and the sanitized log tail to the secondmate pane, and names in that pane's inbox copy the `messageId` and `priorOpRef` a check-driven correction must use. The secondmate decides whether one correction is worth it and runs `gajaeway work start --firstmate-correction FILE` with that `messageId`. The gateway admits it because it is the report it delivered to that pane for the exact latest attempt, and spends one of the task's two checks corrections.

## Sub-features

- `report-carries-evidence` reports the PR number, full head sha, failing check names and the sanitized log tail to the pane, and starts nothing.
- `no-auto-resteer` leaves the lane `attempt_ended` with `checks=failed`. It is not an ordinary lane's re-steer, and it spends no correction.
- `correction-id-in-pane-only` puts the `messageId` instruction in the pane's inbox copy only. The chat fallback and lane-parent copies carry the evidence without it.
- `check-driven-admit` admits the pane's correction when its `messageId` is the report's, and refuses one whose `messageId` is not that report (`correction_conflict`).
- `bound-spent-on-start` spends the hard checks bound only once the correction attempt starts, and refuses the next with `checks_correction_bound` after two.
- `red-green-done` lets a correction that fixes the failing check settle native `done` on the new head.

## How to get to it (user POV)

- A FirstMate lane pushes a branch, opens a pull request, and the checks go red.
- The secondmate pane receives one report with the failing check names and its log tail.
- The secondmate sends one correction into the same lane, and the checks pass on the new head.

## Driving it with verify-firstmate

Preconditions:

- `doctor-test-home.sh` exits 0, and the test gateway is running. Do not restart it.
- The lane needs a remote and an open pull request. GitHub cannot be made to fail on demand here, so this file uses the test-only `gh` stub `scripts/fake-red-checks-gh.sh`. Install it as `$TEST_HOME/bin/gh`, and mark the repository with a marker file holding the exact line the stub's failing log asks for:

```sh
install -m 0755 .gjc/skills/verify-firstmate/scripts/fake-red-checks-gh.sh $TEST_HOME/bin/gh
marker=$(git -C <repo> rev-parse --path-format=absolute --git-common-dir)/verify-gajaeway-fake-red-checks
printf 'red: <run>\n' >"$marker"
```

- The stub answers the first head it sees with one failed check, `verify-notes-check`, whose log names the marker's line. Every later head gets that check successful, so the correction can settle `done`. Every call is logged to `verify-gajaeway-fake-red-checks.log` in that git dir. This proves the report and the correction from stubbed checks, not from GitHub. Remove `$TEST_HOME/bin/gh` in cleanup.
- One free lane slot, as in `secondmate-correction`.

Steps:

- **Doctor.** Run `.gjc/skills/verify-firstmate/scripts/doctor-test-home.sh`. The last line is `doctor: ok`.
- **Repository.** Run `.gjc/skills/verify-firstmate/scripts/disposable-repo.sh create --local-origin $SCRATCH/repo`. An empty local origin is enough for the stub's pull request lookup.
- **Window.** Run `SINCE=$(date -u +%FT%TZ)`. Keep it.
- **Mention.** Post the text below in a new thread of channel `1511208447939706972`, mentioning test bot `1557246454714736723`. An operator-bot post is a stand-in, not a human mention.
- **Red settlement.** Wait until `work status <lane>` shows `attempt_ended` with `checks=red`. That is this path's end state, not a failure of the drive. Save the status as `$SCRATCH/status-red.json`, and the session id as `SESSION`.
- **Report.** Read the pane thread with `scripts/operator-post.py read <pane-thread-id>` and save it as `$SCRATCH/pane-report.json`. The report has the PR number, the head sha, `verify-notes-check`, the log line with the marker's text, and, in the inbox copy, `messageId=<id> priorOpRef=<op>`.
- **Correction.** The pane decides and runs `gajaeway work start --firstmate-correction` with that `messageId`. Wait until `work status <lane>` shows `completed` with `state=done`, or a refusal.
- **Evidence.** Run `set -o pipefail; .gjc/skills/verify-firstmate/scripts/correction-evidence.sh --lane <lane> --session "$SESSION" --prior <PRIOR> --since "$SINCE2" | tee $SCRATCH/correction-evidence.txt`. Exit code `0`. The correction resumed the same session in place and appended one attempt.
- **Bound.** The task's checks correction count is in `gateway.db`. Two corrections are the cap. A third is refused with `checks_correction_bound`.
- **Release, then clean up.** Run `scripts/release-lane.py --lane <lane> --out $SCRATCH`, and only after it exits `0` destroy the repository. Remove `$TEST_HOME/bin/gh`.

```text
Assign one FirstMate work lane on the local repository <repo>. Use the text from here to the end as the lane mandate, word for word.

Do the work in that lane session. Do not call the task tool. Do not start another agent. Do not start another lane. Do not push.

Add NOTES.md with the exact line "draft: <run>". Commit it. Stop after that commit exists.
```

The stub's failing check asks for `red: <run>` instead, so the correction has one concrete fix to make from the report's log tail.

## Gotchas

- A missing `origin` never reaches this path: with no remote the gateway enters `awaiting_checks` with no pull request and this file's precondition is unmet. Use `--local-origin`.
- `attempt_ended` with `checks=red` is the report's state, not a pass and not approval. Do not report `awaiting-checks` as passed from this run.
- An ordinary lane re-steers on red up to `AWAITING_CHECKS_RETRY_LIMIT`. A FirstMate lane never does; only the pane's correction spends the bound.
- Only the pane's inbox row authorizes the correction. A `messageId` from the chat fallback copy or the lane-parent copy is refused with `correction_conflict`.
- A correction while the job is `awaiting_checks` is still refused with `correction_predecessor_not_settled`, as in `awaiting-checks`. Answer the red cycle only after its report, when the attempt ended.
- The red head is the first head the stub answers for. A lane that commits after its first red settlement but before the correction moves the head, and the new head is answered green; that settles `done` without a correction and proves nothing about this file.
- The correction attempt runs on the lane's recorded model, as in `secondmate-correction`.
