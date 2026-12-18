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

## Observed in the full sweep 2026-12-17

- Run `slf2-20261217T044612Z` wrote two pane rows and two `:firstmate` copies into assignment thread `1582982223307481163`: `lane-report-b0907d8a4d4dd52048f6a0b589811e11f5a20b826f1b396d245ebe23dbc4f8c4:firstmate` and `lane-report-6c6f4b3e4edce060114fb57e5205b55e2faeca603850ba9d2058ec895e062519:firstmate`. Each pair had equal 489-byte bodies, `source=lane_report`, and `hasMessageId=false`; the first mate session `f915354d-3a9b-45f8-a367-e47aa9928638` opened at 04:47:24 from the first copy before any follow-up post.
- Run `fmc-20261217T045724Z` wrote two pane rows and two `:firstmate` copies into assignment thread `1582985043444244491`: `lane-report-56b3b2286d7d96c0e615b70652cf30819ccb1d0a867b740f17d4e836427dff95:firstmate` and `lane-report-da268c06bbdbdd3e81bda93c80a2774df9c66a83c7b0659e5bab12e70d898e11:firstmate`, each pair with equal 472-byte bodies.
- Run `rr220261217T051432Z` wrote three `:firstmate` copies into assignment thread `1582989355142619168`; the red checks report `lane-report-e054bd39c6dc7bc0486871ea0bb7e3a29f61b40948a591a6bedacf222b817f00` is 775 bytes on the pane origin with `messageId=`, while its `:firstmate` copy is 601 bytes and omits it.
- After the later gateway restarts, a read-only query of `inbound_messages` found no duplicate `message_id` in `slf2-20261217T044612Z`, `fmc-20261217T045724Z`, `rr220261217T051432Z`, or `rrb20261217T052219Z`; every copy count stayed one. `wake-fallback` stayed unit-tested only; its test is `work-lane.test.ts:4317` `a FirstMate copy still reaches the first mate when the pane is gone and its pointer falls back`. The installed gateway binary contains the runtime guidance `never cross into the next gate (review, install, production); FirstMate opens each gate itself.` from `server.ts:3156`.
