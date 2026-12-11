# Operator wait retire

A lane parked for its operator has its job ended by whatever retires it: the idle sweep past `work.idleRetireMs`, `work retire NAME`, `work retire NAME --force` on a dead session, or the dead-session sweep. The job ends terminal with the cause, the conversation that started it gets one report naming the worktree, branch and head, and the worktree is kept. `work retire NAME` finishes a job an older build left parked.

The operator wait is a job in `awaiting_operator` or `stalled`. It is not terminal, so a retirement that only closes the session and rotates the epoch leaves an unbound row with a live park: `ops.cycle` gates it as `stale_session_identity` and `work retire` answers "no bound lane for that name".

## Sub-features

- `sweep-retires-parked` retires the bound lane through the ordinary retire path once the idle limit passes.
- `terminal-job-with-reason` leaves the job `aborted` with an escalation naming the expired operator wait, and closes the session.
- `one-parent-report` admits exactly one report to the parent naming the worktree, branch and head.
- `worktree-kept` keeps the worktree, branch and assignment; nothing is deleted.
- `forced-retire-ends-park` makes `work retire NAME --force` on a parked lane whose session is dead or disowned end the job on that first call, with the cause `session_dead` or `session_disowned`. A live session is refused and the park stays.
- `dead-sweep-ends-park` ends a parked job the same way when the dead-session sweep retires the lane. Unit tests only.
- `report-source-attempt` stores the child attempt a nested report came from in `lane_reports.source_op_ref`, beside the report's own identity in `child_op_ref`.
- `manual-stranded-retire` makes `work retire NAME` finish an unbound job that is still parked, and answer with the job's real state on a repeat.

## How to get to it (user POV)

- A conversation starts a lane and its attempt ends while the lane waits for the operator's answer. Left alone past `work.idleRetireMs`, the sweep retires it and the conversation is told where the work is.
- An operator who finds a lane whose job is still parked and whose session binding is already gone runs `gajaeway work retire <name>`.

## Driving it with verify-firstmate

Preconditions:

- `GAJAEWAY_HOME` is the test home. Do not drive `/home/cheongnet/gajaeway/state`.
- Lower `work.idleRetireMs` in the test home's `config.json` to `60000` (the config minimum) for this run only. Record the value that was there before and restore it afterwards, then restart the test gateway.
- A disposable repository and a new `SINCE` stamp. Release any FirstMate lane before destroying its repository.

Steps:

- **Park a lane.** Start one lane on the test home and let its attempt end in a park. A turn that fails at the provider parks the job with its session still bound: `gajaeway work start <name> --repo "$SCRATCH/repo" --model anthropic/claude-3-haiku-20240307 "<task>"` binds, because the registry lists the model, and the turn ends `failed`. A model the registry does not list fails at bind instead and leaves a `running` job with no attempt, which is not a park. Record `gajaeway work status <name>` and its `state`. Commit once in the lane's worktree so the report's head differs from the baseline.
- **Sweep.** Leave the lane past the limit, or run the sweep by restarting the test gateway. Read the log for `lane_retired name=<name> … reason=operator_wait_expired`.
- **Job.** `gajaeway work status <name>` reports `aborted`, and the job JSON shows the escalation `lane retired while awaiting_operator: operator wait expired after the idle limit (60000ms)`.
- **Report.** The conversation that started the lane receives one message beginning `[lane <name>] retired: operator wait expired after the idle limit (job was awaiting_operator)` with `worktree=`, `branch=` and `head=` lines. `head=` equals `git -C <worktree> rev-parse HEAD`. A second sweep adds no second report.
- **Worktree.** The worktree directory and its branch still exist, and no cleanup ran.
- **Stranded retire.** On a lane whose binding is gone but whose job is still parked, run `gajaeway work retire <name>`. It reports `retired: true` with `sessionId: ""`, the job is `aborted` with `operator retired the lane`, and one report is admitted. A second call answers `no bound lane for that name; its job is already aborted`, not the old bare message.
- **Forced retire.** Park a second lane and commit once in its worktree. Find the lane's session host: the child of the test broker whose environment holds the session id. Kill it, then run `gajaeway work retire <name> --force` once. It answers `retired: … closed=true (forced)`, the log has `lane_retired … reason=operator_force … job=aborted cause=session_dead`, the job is `aborted` with `the lane was retired because its session was dead`, one report with that cause and the worktree's HEAD is admitted, and the worktree is kept. A plain `work retire <name>` afterwards answers `no bound lane for that name; its job is already aborted`. If the forced call answers `session is still live; cannot force retire`, the host was not killed. Do not run a plain retire to finish: that proves the plain path, not this one.
- **Report source.** From an open parent lane's session, start a child with the retired model so it parks, then run `gajaeway work retire <child>`. Read `lane_reports` read-only for that parent: the child's own outcome row and its `retired-<hash>` row both hold the child's attempt op-ref in `source_op_ref`.
- **Evidence.** Save the status output, the gateway log lines and the parent's report. The worker JSONL stays under `$TEST_HOME/broker/agent/sessions/`.

## Run record

Build `86b8191d6` (gateway sha256 `a5c9a4e666ff3ba9d173670b4d0a006e8dfa9999a51f227c222a97e9f749b621`, both `gajaeway-test-broker` and `gajaeway-test-gateway` running it), `work.idleRetireMs` left unset, run `operator-force-20261211T075153Z`, 2026-12-11: passed for `forced-retire-ends-park` on a dead session and for `report-source-attempt`. The idle sweep, the plain retire of a bound parked lane and the stranded retire were not rerun on this build. `dead-sweep-ends-park` and a forced retire of a disowned session were not driven live.

- `opwait7`, started with the retired model, parked `awaiting_operator` at 07:53:22 UTC, session `99ef6267`. A commit was made in its worktree and its session host was killed. `gajaeway work retire opwait7 --force` at 07:53:35 UTC answered `retired: work/task/opwait7 … closed=true (forced)` and logged `lane_retired name=opwait7 … reason=operator_force closed=true job=aborted cause=session_dead`. The job is `aborted` with `lane retired while awaiting_operator: the lane was retired because its session was dead; the job was awaiting_operator`. One report reached the DM persona: `[lane opwait7] retired: the lane was retired because its session was dead (job was awaiting_operator)` with `head=1ae5f75f29058fee344486a348241a2966abe15d`, the worktree's HEAD. The worktree was kept. A plain `work retire opwait7` answered `no bound lane for that name; its job is already aborted`, and `work start opwait7` answered `the job was aborted and is not resumed` with that escalation.
- `opwait6` is not evidence for the forced path. Its host was not found and not killed, `work retire opwait6 --force` answered `session is still live; cannot force retire` and left the park untouched, and the plain `work retire opwait6` that followed ended the job `aborted` with `operator retired the lane`. That is the live-session refusal and the plain path.
- `opparent2` started `opchild2` from its own session with the retired model, so `opchild2` parked `awaiting_operator` under an open parent lane. `gajaeway work retire opchild2` at 07:54:30 UTC admitted the `retired-19cf6861…` row. Both `lane_reports` rows for `opparent2` hold `gw-work-opchild2-01m9j1gyyshwjwjwcr1493bt1p` in `source_op_ref`, and both were `consumed` by steer.
- The start migrated the test home to schema 47. The one older row, `opchild`'s `retired-ccf38534…` report from the build of `46122eb4a`, has no `source_op_ref`. Its parent `opparent` is not a FirstMate task, so nothing reads it.
- `config.json` was sha256 `2dacfb2a513c2a0f9b128edca4a25d0662da1851fafabd0f73574aecf09d68d6` before and after; this run did not edit it. Evidence is under `/home/cheongnet/gajaeway/verify-scratch/operator-force-20261211T075153Z/`.
- Not driven live: the dead-session sweep, a forced retire of a disowned session, a mapped FirstMate lane on the forced path, and a FirstMate release after a consumed child report. `packages/gateway/test/lane-governor.test.ts` covers the first three in `a %s lane with liveness %j retired by %s ends its job once as %s` and `a forced retire of a mapped FirstMate parked lane leaves its job to the owner`. `packages/gateway/test/work-lane.test.ts` covers the release in `a FirstMate parent that consumed a child's checks conclusion can still be released` and `a FirstMate parent that consumed a child's retirement report can still be released`.

The records below are earlier builds.

Build `432b3574e` (gateway sha256 `ebaab40f45fedb39bc9ab772b3160c3320d08c1ee409d08b4256dec14e6d343a`, both `gajaeway-test-broker` and `gajaeway-test-gateway` running it), test home with `work.idleRetireMs` `60000`, run `operator-wait-20261211T055931Z`, 2026-12-11: not verified live for the two retirement halves. The test home had no bound lane in `awaiting_operator` or `stalled`, and the shapes this run could produce settled `completed` or `attempt_ended`; stopping the broker mid-turn made the caller time out and the dead-session sweep retire the lane `reason=operator_force`, leaving `attempt_ended`. A parked job with a live session needs the receipt-missing incident. What did pass live on that build is the new answer for an unbound terminal job, `no bound lane for that name; its job is already attempt_ended`, and two plain retires. The sweep, the terminal job, the parent report and the stranded retire are covered by `packages/gateway/test/lane-governor.test.ts` and `packages/gateway/test/work-lane.test.ts` only.

Build `46122eb4a` (gateway sha256 `fd7ab92a31852c8b4559d32c8328e9e1908259b85a111ce0833d45c3c7b66810`, both `gajaeway-test-broker` and `gajaeway-test-gateway` running it), test home with `work.idleRetireMs` `60000`, run `operator-wait-20261211T064812Z`, 2026-12-11: passed for `sweep-retires-parked`, `terminal-job-with-reason`, `one-parent-report` and `worktree-kept`. `manual-stranded-retire` passed in the follow-up run `operator-wait-strand-20261211T070014Z` on the same build, recorded below.

- `opwait2`, started with the retired model, parked `awaiting_operator` at 06:52:15 UTC, session `ac2fefc3`. The sweep logged `lane_retired name=opwait2 … reason=operator_wait_expired closed=true` at 06:53:29 UTC. The job is `aborted` with `lane retired while awaiting_operator: operator wait expired after the idle limit (60000ms)`. One report reached `discord/dm/1569966793173368933`, with `head=8fab534b3f06fc7b1d0c6e3a20afbaac3c09887f`, the commit made in the worktree after the baseline `094faaf8`. The worktree still held that head. Four minutes later the count was still one report.
- `work retire opwait2` answered `no bound lane for that name; its job is already aborted`. `work start opwait2` answered `HELD: the job was aborted and is not resumed (…operator wait expired after the idle limit (60000ms); the job was awaiting_operator)`.
- `opwait3`, bound and parked, was retired with `work retire` three seconds after it parked. The worktree was kept, and the one report said `operator retired the lane (job was awaiting_operator)` with `head=bb8f752c58ad7d7f3999a26279023b1df705bece`, the worktree's HEAD.
- `opwait4` finished its start attempt, then parked on `work run … --model anthropic/claude-3-haiku-20240307`, a continuation logged `work_report decision=no_target parent=none`. The sweep retired it at 06:57:29 UTC and its report reached the DM persona that started the lane.
- `opwait1` used a model the registry does not list. Its bind failed and left a `running` job with no session and no attempt. `work retire opwait1` answers `no bound lane for that name; its job is already running`. That row is not a park and this feature does not finish it.
- `config.json` was sha256 `2dacfb2a513c2a0f9b128edca4a25d0662da1851fafabd0f73574aecf09d68d6` before and after. Evidence is under `/home/cheongnet/gajaeway/verify-scratch/operator-wait-20261211T064812Z/`.
- Run `operator-wait-strand-20261211T070014Z`, same build, `work.idleRetireMs` left unset: `opwait5` parked `awaiting_operator` with session `b1eec9b9`. Its session host process was killed, and `gajaeway work retire opwait5 --force` at 07:06:17 UTC logged `reason=operator_force` and left the row unbound with the job still `awaiting_operator`. That is the stranded shape. The build of `46122eb4a` still produced it on the forced path; the build of `86b8191d6` does not. `gajaeway work retire opwait5` at 07:06:26 UTC answered `retired: work/task/opwait5 session= closed=false` and logged `lane_retired name=opwait5 session=none reason=operator closed=false job=aborted`. The job is `aborted` with `operator retired the lane`, one report reached the DM persona with `head=03be45f19fd4b3303a9bae20e08c64af33c54f80`, the worktree's HEAD, and the worktree was kept. A second call answered `no bound lane for that name; its job is already aborted`. The dead-session sweep did not retire the lane in the five minutes after the kill.
- Run `operator-wait-nested-20261211T070709Z`, same build, `work.idleRetireMs` left unset: lane `opparent` ran `gajaeway work start opchild … --model anthropic/claude-3-haiku-20240307` from its own session and then slept, so `opchild` parked `awaiting_operator` under an open parent lane. `gajaeway work retire opchild` at 07:07:49 UTC admitted one `lane_reports` row for `opparent` whose `child_op_ref` is `retired-ccf38534…`, 72 characters, beside the attempt's own row. The row went `pending`, `claimed` by steer and `consumed` at 07:07:50 UTC. No persona inbox row names `opchild`, and the child's worktree was kept.
- Not driven live: a 64-character lane name, the undeliverable report, and a FirstMate release after a consumed retirement report. `packages/gateway/test/work-lane.test.ts` covers them.

## Gotchas

- A FirstMate-mapped lane is never retired by this sweep. Its owner path (abandon or release) still owns it, and `work retire` answers `firstmate_scoped_release_required`. Approval rules are unchanged.
- An attempt that is still open is never nominated, and a close refused while the session is busy leaves the lane bound for a later sweep. There is no forced fallback.
- A plain `work retire` of a bound lane whose job is parked keeps the worktree and branch, the same as the sweep. A plain `work retire` of a bound lane whose job is not parked still deletes a runtime-created worktree, and sends no retirement report.
- The parent is the one recorded by the latest attempt that named a parent. A lane parked on a continuation or a wake still reports to the conversation or lane that started it.
- `head=` is the checkout's HEAD read at retirement. When the checkout cannot be read the line is `head=unreadable (last recorded <sha>)`.
- A parent lane that cannot take the report, with no root conversation behind it, gets none. The job's escalation then ends `parent report undeliverable: work lane <parent>` and the log has `lane_retire_report_undeliverable`.
- `work start` on the retired name answers `the job was aborted and is not resumed (<the job's last escalation>)`.
- The retired row keeps `work/task/<name>` unbound. That shape is healthy only because the job is now `aborted`; a crash-left unbound row with a parked job still gates as `stale_session_identity`.
- A lane stranded by a build older than this rule is not picked up by the sweep, because it has no bound lane. Use `work retire` for it.
- A forced retirement (`work retire <name> --force`, or the dead-session sweep) ends a parked job only after the session is closed or proven gone. A close that fails on a session not proven gone leaves the lane bound and the park untouched.
- A forced retirement of a FirstMate-mapped lane unbinds it and leaves the job to the owner's abandon or release.
- A lane the forced path stranded on the build of `46122eb4a` or older stays stranded until a plain `work retire <name>`.
- A checks or retirement report written before schema 47 has no `source_op_ref`. If its parent is a FirstMate task, that task's release holds with `lane_report_attribution_unavailable`.
