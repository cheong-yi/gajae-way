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
- **Report.** The report is the pane's inbox row, not a chat message: `operator-post.py read <pane-thread-id>` showed no `checks=red` line on 2026-12-10. Read it with a read-only query and save it as `$SCRATCH/report.txt`:

```sh
sqlite3 -readonly "$TEST_HOME/gateway.db" \
  "select message_id, body from inbound_messages where body like '%<run>%' and body like '%checks=red%' order by received_at desc limit 1"
```

  The body has `state=attempt_ended checks=failed`, `pr=<n>`, the head sha, `verify-notes-check`, the log line with the marker's text, and, in the pane's copy, `messageId=<id> priorOpRef=<op>`. Record `$SINCE2` as that row's `received_at`: the pane can correct within seconds, and `correction-evidence.sh` needs a window that starts before the correction attempt.
- **Correction.** The pane decides and runs `gajaeway work start --firstmate-correction` with that `messageId`. Wait until `work status <lane>` shows `completed` with `state=done`, or a refusal. Confirm the attempt's cause: `firstmate_attempts.record_json` has `"kind":"correction"` with `messageId` and `priorOpRef` equal to the report's.
- **Evidence.** Run `set -o pipefail; .gjc/skills/verify-firstmate/scripts/correction-evidence.sh --lane <lane> --session "$SESSION" --prior <PRIOR> --since "$SINCE2" | tee $SCRATCH/correction-evidence.txt`, with `SESSION` and `PRIOR` from the *red* attempt (`work status` right after the red settlement, before the correction starts). Exit code `0`. The correction resumed the same session in place and appended one attempt.
- **Bound.** The task's checks correction count is `meta['firstmate-checks-corrections/<task>']` in `gateway.db`. Two corrections are the cap. A third is refused with `checks_correction_bound`.
- **Release, then clean up.** Run `scripts/release-lane.py --lane <lane> --out $SCRATCH`, and only after it exits `0` destroy the repository. Remove `$TEST_HOME/bin/gh`.

```text
Assign one FirstMate work lane on the local repository <repo>. Use the text from here to the end as the lane mandate, word for word.

Do the work in that lane session. Do not call the task tool. Do not start another agent. Do not start another lane. Do not push.

Add NOTES.md with the exact line "draft: <run>". Commit it. Stop after that commit exists.
```

The stub's failing check asks for `red: <run>` instead, so the correction has one concrete fix to make from the report's log tail.

## Gotchas
- Passed again on 2026-12-10 on the installed build of `338ad1688` (gateway sha256 `b75d00c5`), run `red-report-20261210T195054Z`: the first attempt ended `attempt_ended` with `checks=failed` at 19:51:56 UTC in session `ae1761ee-0a33-4041-ba7f-d3f772986a86` on head `fd915d4eed39f51874377e32b37d10f1550bc1c9`; report `lane-report-2d337cc088191bc0bcc5ac25c13a397cbdf458e32ad7b48a185ae17c48e2b693` arrived at 19:52:29.003Z with `pr=1`, the head sha, `Failing: verify-notes-check`, the marker's log line and `messageId`/`priorOpRef`. The pane corrected at 19:52:46 UTC; the checks-correction count went to `1`; the correction appended one attempt in the same session, ended completed at 19:52:59.075Z, and the lane settled `done`. `correction-evidence.sh` exited `0` before and after cleanup with `--since` set to the report's `received_at`; `release-lane.py` exited `0`. Operator-bot stand-in; the test-only red `gh` stub was removed only after the release.
- Passed again on 2026-12-10 on the installed build of `a2578f953` (gateway sha256 `258c4933`), run `red-report-20261210T210904Z`: the first attempt settled `attempt_ended` with `checks=failed` in session `390bb742-aff4-4bfc-9cd3-48115f292e35` on head `67461e7759a8705ea1d5f693a2f3132c06442c68`; the pane's inbox report `lane-report-aada0055d0f4bf705f1ce2f19b33a9d61d2a7691c3875846d85692871b14ec77` arrived at 21:11:07.160Z carrying `pr=1`, the head sha, `Failing: verify-notes-check`, the stub log line naming `red: red-report-20261210T210904Z`, and `messageId`/`priorOpRef`. The pane corrected at 21:11:26 UTC with that `messageId` and `priorOpRef`; `firstmate-checks-corrections/red-report-20261210T210904Z` went to `1`; the correction appended ordinal 1 in the same session and ended completed at 21:11:37 UTC with commit `b39ff8d`. `correction-evidence.sh` exited `0` before and after cleanup, and `release-lane.py` exited `0`.
- Passed again on 2026-12-10 on the installed build of `680da914c` (gateway sha256 `8cd7fa49`), run `red-report-20261210T215209Z`: the first attempt settled `attempt_ended` with `checks=failed` in session `1736e48f-a122-4eec-b8ce-68018f6680ea` on head `b6c0982bc439df0f0ba351509612eac23d8cf4c3`; report `lane-report-36e3378a5267c5062de4cc5ed3c6d79b6cd8199381dff3735875a1466ba8e40d` arrived at 21:53:39.049Z with `pr=1`, the head sha, `Failing: verify-notes-check`, the log line naming `red: red-report-20261210T215209Z`, and `messageId`/`priorOpRef`. The pane corrected at 21:53:59 UTC; `firstmate-checks-corrections/red-report-20261210T215209Z` went to `1`; the correction appended ordinal 1 in the same session, ended completed at 21:54:23 UTC with commit `fd492d3`, and the lane settled `done`. `correction-evidence.sh` exited `0` before and after cleanup, and `release-lane.py` exited `0`.
- Passed again on 2026-12-10 on the installed build of `d33e9d402` (gateway sha256 `1e39b00f`), run `red-report-20261210T223459Z`: the first attempt settled `attempt_ended` with `checks=failed` at 22:36:18 UTC in session `f871ba60-c8d2-4303-bd44-12756918d3cb` on head `f7454ecfe3731718e1c59efc8370a06136dc88e9`; report `lane-report-28289b6b90ee875dbfffb0f1d6dc58379f17feb28f5c2686a8d9440ba0d77146` arrived at 22:37:05.667Z with `pr=1`, the head sha, `Failing: verify-notes-check`, the log line naming `red: red-report-20261210T223459Z`, and `messageId`/`priorOpRef`. The pane corrected at 22:37:24 UTC; `firstmate-checks-corrections/red-report-20261210T223459Z` went to `1`; the correction appended one attempt in the same session, ended completed at 22:40:02 UTC with commit `aa1bae6` and settled `done`. `correction-evidence.sh` exited `0` before and after cleanup and `release-lane.py` exited `0`. The report row was read with python `sqlite3` in read-only mode because the host has no `sqlite3` command. Operator-bot stand-in; the checks came from the test-only `gh`.
- Passed on 2026-12-10 on the installed build of `c50291d11` (gateway sha256 `17f2d429`), run `red-report-20261210T060649Z`: the first attempt ended `attempt_ended` with `checks=failed` at 06:08:17 UTC in session `67532819-eb29-4d31-98bf-987e87cde2bf` on head `dbdf95a9a5d7f955fc686557260a91e729d8f8c0`; report `lane-report-5143f4b5bbd6ad3c0d6a0806b6f97da3f2e363b81d18a0dd1e3734af6a7f70c5` at 06:08:49 UTC carried `pr=1`, the head sha, `Failing: verify-notes-check` and the log line naming `red: red-report-20261210T060649Z`. The pane corrected with that `messageId` and `priorOpRef` at 06:09:09 UTC; the checks-correction count went to `1`; the correction appended one attempt in the same session, ended completed at 06:10:18 UTC, and the lane settled `done`. `correction-evidence.sh` exit `0` before and after cleanup, `release-lane.py` exit `0`. Operator-bot stand-in; the test-only red `gh` stub was removed only after the release.
- Passed again on 2026-12-10 on the installed build of `a7d2823d7` (gateway sha256 `34754bff`), run `red-report-20261210T045039Z`: the first attempt ended `attempt_ended` with `checks=failed` in session `0bac6a22-6691-4368-ad80-5da138b8fdc7` at 04:52:37.047Z on head `cfb68b9ecf17b6a1eaffde80926842130bc624f6`; report `lane-report-664c996bfef52125194b0bc035dfed85e960a5aa44337973a41ad9c4fb3808e5` carried `pr=1`, the head sha, `Failing: verify-notes-check` and the log line naming `red: red-report-20261210T045039Z`. The pane corrected 18 s later with that `messageId` and `priorOpRef`; the checks-correction count went to `1`; the correction appended one attempt in the same session, ended completed at 04:54:11.530Z with commit `25facd7`, and the lane settled `done`. `correction-evidence.sh` exit `0` before and after cleanup, `release-lane.py` exit `0`. Operator-bot stand-in, test-only `gh`.

- Passed again on 2026-12-10 on the installed build of `0f99b8fec` (gateway sha256 `2b2ea945`), run `red-report-20261210T034530Z`: the first attempt settled `attempt_ended` with `checks=failed` at 03:47:37 UTC in session `315c3a9a-3051-4243-a550-119498550f37` on head `f2e24e6`; report `lane-report-f08b6998cfae96bb9fae61b8bd4cb37c493e8718ce0bcdc0a5774e33996b3ac2` carried `pr=1 head=f2e24e627fe95ff45d3ca5956e15d19d3919d0c9`, `Failing: verify-notes-check`, and the log line naming the marker's `red:` line. The pane corrected with that `messageId` and `priorOpRef` at 03:47:56 UTC; the bound went to `1`; the correction appended one attempt in the same session, ended completed at 03:48:20 UTC with commit `044962f`, and the lane settled `done`. `correction-evidence.sh` exit `0` before and after cleanup, `release-lane.py` exit `0`, operator-bot stand-in, test-only `gh`.
- Passed again on 2026-12-10 on the installed build of `53416efd6`, run `red-report-20261210T030437Z`: the first attempt ended `attempt_ended` at 03:05:52 UTC in session `708242e2-b3a0-476d-ab47-46f45914d44e` with `checks=failed`; report `lane-report-bcbd1b8e6278a8663a4adb056517f5e01bccefbb8aa73adaf410992e4a35e23e` carried `pr=1 head=3e376cf30935cebc1a4ac4647603bd34b89bc55a`, `Failing: verify-notes-check`, and the log line naming the marker's `red:` line. The pane corrected with that `messageId` and `priorOpRef` at 03:06:57 UTC; the bound went to `1`; the correction appended one attempt in the same session, ended completed at 03:07:25 UTC with commit `a09abf8`, and the lane settled `done`. `correction-evidence.sh` exit `0` before and after cleanup, `release-lane.py` exit `0`.
- Passed on 2026-12-10, run `red-report-20261210T012751Z`, on the build of `a2f752ab6` (gateway sha256 `83e082e0`). Operator-bot stand-in, test-only `gh`. The first attempt ended `attempt_ended` at 01:29:20 UTC in session `b39c9ea6-977e-45c0-83bc-44d1e6f0e114` with `checks=failed`; report `lane-report-b3ac5f457da13ba99678850f2a183129762413e6e223d426b7d47fbfc64ff243` carried `pr=1 head=c99112cc1f986caa9d781158e596c3f8afd9dc34`, `Failing: verify-notes-check`, and the log line naming the marker's `red:` line. The pane corrected 15 s later with that `messageId` and `priorOpRef`; the bound went to `1`; the correction appended one attempt in the same session at 01:29:35 UTC, ended completed at 01:30:18 UTC with commit `00e8062`, and the lane settled `done` on the new head. `correction-evidence.sh` exit `0` before and after cleanup with `--since` set to the report's `received_at`, and `release-lane.py` exit `0`.
- Passed again on 2026-12-10, run `red-report-20261210T021047Z`, on the installed build of `053d19f9f`: red at 02:12:21 UTC, report `lane-report-2da12454...` with `Failing: verify-notes-check` and the `messageId` instruction, correction at 02:12:42 UTC on head `b226a39b`, `done` at 02:13:10 UTC, `correction-evidence.sh` exit `0` before and after cleanup, `release-lane.py` exit `0`.
- Do not remove `$TEST_HOME/bin/gh` before the correction's own check poll. With the stub gone the poll returns no status, the correction attempt ends `attempt_ended` with no checks verdict, and the run is a held result. The first post-fix drive, `red-report-20261210T020137Z`, lost the stub when its early release was refused (`decision_not_current`, because the pane had already started the correction) and ended that way. Keep the stub until the release exits `0`.
- Read `SESSION` and `PRIOR` from a `work status` taken right after the red settlement. A status read later can already show the correction attempt, and `correction-evidence.sh` then fails "latest attempt ... before <since>" for the wrong reason, as it did on the first attempt of the run above.

- A missing `origin` never reaches this path: with no remote the gateway enters `awaiting_checks` with no pull request and this file's precondition is unmet. Use `--local-origin`.
- `attempt_ended` with `checks=red` is the report's state, not a pass and not approval. Do not report `awaiting-checks` as passed from this run.
- An ordinary lane re-steers on red up to `AWAITING_CHECKS_RETRY_LIMIT`. A FirstMate lane never does; only the pane's correction spends the bound.
- Only the pane's inbox row authorizes the correction. A `messageId` from the chat fallback copy or the lane-parent copy is refused with `correction_conflict`.
- A correction while the job is `awaiting_checks` is still refused with `correction_predecessor_not_settled`, as in `awaiting-checks`. Answer the red cycle only after its report, when the attempt ended.
- The red head is the first head the stub answers for. A lane that commits after its first red settlement but before the correction moves the head, and the new head is answered green; that settles `done` without a correction and proves nothing about this file.
- The correction attempt runs on the lane's recorded model, as in `secondmate-correction`.
