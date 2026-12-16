# First mate wake

## What it is (user POV)

A FirstMate lane's outcome reaches the first mate without anyone waking it. When the attempt settles, and again when its pull-request checks settle, the gateway writes the pane's state-and-pointer line and, in the same transaction, a copy of that line into the assignment thread: the first mate's own conversation. The copy's message id is the report id plus `:firstmate`, so a replay or a restart adds nothing. The first mate opens the next gate (review, install, production) itself. A secondmate may run a checklist inside one gate but never crosses into the next gate, and it no longer wakes the first mate when the lane finishes.

## Sub-features

- `wake-attempt` copies the attempt outcome once, beside the pane's pointer.
- `wake-checks` copies the checks outcome once, and the copy does not name the pane's correction `messageId`/`priorOpRef`.
- `wake-replay` adds no second copy after a gateway restart or a replayed settlement.
- `wake-fallback` still copies the outcome when the pane is gone and its pointer takes the fallback delivery.
- `wake-gates` tells the reader, in the runtime guidance, that the first mate opens each gate and the secondmate does not.

## How to get to it (user POV)

- A first mate assigns a task and its secondmate runs it. When the lane's attempt ends, the first mate sees the outcome in its own thread without being told to look.
- When the checks finish, the first mate sees that outcome too.

## Driving it with verify-firstmate

Preconditions:

- `doctor-test-home.sh` exits 0.
- The installed build contains this feature.
- One FirstMate assignment in a fresh thread, driven as in `plan-and-switch`.

Steps:

- Note the assignment thread id and the pane thread id.
- Let the lane finish, or force a cheap end. Read the gateway database read-only (a `.backup` copy under `/tmp`): `inbound_messages` must hold one row with `message_id = <report id>:firstmate`, `origin_key` the assignment thread, `source = lane_report`, whose `body` equals the pane's row for the same report id.
- Post nothing into the assignment thread. Watch the thread: the first mate's turn starts from that copy, and its answer opens the next gate or reports to the captain.
- Restart `gajaeway-test-gateway` only, then count the rows again. The count stays one.
- For a checks outcome, drive `awaiting-checks`; its `:firstmate` copy must exist once and must not contain `messageId=` correction identity.
- A copy with a different id, a second copy after the restart, or a pane-only outcome is not a pass. Record the lane, the report id, the copy id and the count.

## Gotchas

- The copy is text, not a chat message from the owner. It is an internal report; the persona must not treat it as an instruction from a human.
- Only the pane's copy of a red checks report admits a correction. The first mate's copy names the outcome without that identity.
- The nudge is in-memory after the commit. A crash between commit and nudge is covered by the persona's pending-inbox sweep; the row is durable either way.
- The TLA+ model and TLC result are under `docs/models/firstmate-wake/`. They are the design proof; this file is the live proof, and they are not interchangeable.

## Observed on the build installed at 2026-12-15T10:03Z

- Lane `wake-20261215` (thread `1582340654686535691`) and lane `wake2-20261215` (thread `1582343214726389832`, `done` through the green stub checks) each wrote one pane pointer row and one copy row, `lane-report-<hash>:firstmate` with `source=lane_report` and `origin_key` the assignment thread. `wake-20261215` completed with no origin remote and sat in `awaiting_checks`; its copy was still written at attempt settle.
- The first mate's own session `e81bbdec-489e-4a6e-9cf5-48256c35d448` in thread `1582343214726389832` ran a turn from that copy and answered in its thread at 10:28:15 UTC. No wake was posted to it.
- After restarting `gajaeway-test-gateway` at 10:29 UTC the count stayed: two `:firstmate` rows in the whole database, one per lane. The second start attempt in the same thread was refused with `immutable_assignment_conflict` while the first assignment was unsettled.
- The lane was started by the pane's own persona; the operator only posted the thread mention and recorded the assignment.

## Observed in the full sweep 2026-12-15

- Run `psw1-20261215T131933Z`: assignment thread `1582386637974016031`, pane thread `1582386800708558971`, report `lane-report-5d83b7cb943cc5672648c5b32641e706519df58af46307c6ab9f03c15cf5cc81`. The database held the pane row on origin `discord/thread/1582386800708558971/parent=1511673764574793798` and one copy on origin `discord/thread/1582386637974016031/parent=1511208447939706972`, both `source=lane_report`, body length 491, equal bodies. Nothing was posted into the assignment thread; the first mate replied there from the copy.
- After restarting only `gajaeway-test-gateway`, the count stayed one. The unit was active and the doctor returned `doctor: ok`. Evidence is in `/home/cheongnet/gajaeway/verify-scratch/psw1-20261215T131933Z/wake-copy-after-restart.txt`.

## Observed in the full sweep 2026-12-16

- Run `fmc-20261216T214636Z` wrote two pane rows and two `:firstmate` copies into assignment thread `1582876631922643035`: `lane-report-9eebff0aa01e7b6a3025728355aeea0e77cc427d5e73b31e241dd9664916c416:firstmate` and `lane-report-cdb40b60e49e102032b55328edc7ef9de0c52e6e4b30be72897b732bea4cae72:firstmate`. Each pair had equal bodies and `hasMessageId=false`. The first mate session `933b0709-ff61-4902-a2da-5222fb78c8eb` started a turn from the first copy at 21:47:37.071Z with no operator post, and later woke from the correction copy at 21:50:58.901Z and answered at 21:51:06.638Z.
- Run `rr220261216T222208Z` produced three `:firstmate` copies for its awaiting-checks, red checks, and done outcomes: `lane-report-068f2588c79fd9db080b19359656558fbb0460a580bb842719bb94ff5823f60b:firstmate`, `lane-report-d8947c41b8c9506a0ed3e5526f77b56d587a3e649fcc1bef2cc53791af7c2b88:firstmate`, and `lane-report-3b1fb3cebdd484796711bf261d80595400c4c28c94ac57c327c86c9485ee8e45:firstmate`; all had `source=lane_report` and `hasMessageId=false`. The red checks copy omitted the pane copy's correction identity, which is why that pair's bodies differ.
- After restarting only `gajaeway-test-gateway` at 22:25:50Z, broker unchanged, the count for every copy was still 1. Evidence is in `/home/cheongnet/gajaeway/verify-scratch/fmc-20261216T214636Z/wake-copy-after-restart.txt` and `/home/cheongnet/gajaeway/verify-scratch/rr220261216T222208Z/`.
