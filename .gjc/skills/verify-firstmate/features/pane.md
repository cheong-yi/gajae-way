# Pane

The pane is the secondmate persona that starts and then watches one running lane. `gajaeway work start --firstmate FILE` opens it and creates no lane. Its own ordinary `gajaeway work start NAME --cwd WORKTREE "<mandate text>"` creates the lane, with the pane as parent. It can then steer an open attempt, inspect and report, and send a same-task correction that the first mate relays to it. That correction path is the feature `secondmate-correction`. It does not edit the worktree, and it does not approve or decide the lane outcome.

## Sub-features

- `pane-opens` opens from the assignment, before the lane exists.
- `pane-claimed-once` claims the pane before the create request. A concurrent submission, or a replay while the claim is unconfirmed, is held with `pane_open_requested_not_retried` and opens no second thread. A replay after a confirmed open reuses the pane. A claimed create that Discord never confirms stays held and is not retried.
- `pane-starts-lane` starts the lane with one ordinary work start, not with `--firstmate`.
- `pane-close-dead-session` closes the pane with the idle-fenced `session.close` (`ifIdle: true`). A refusal for a session the broker reports not live or disowned releases the pane and logs `persona_close_session_gone`; a refusal for a live session, or one whose liveness probe cannot answer, stays held. A probe that fails with an authority error keeps the binding and can change the hold's reason.
- `pane-does-not-edit` leaves the worktree commit unchanged by the pane session.

## How to get to it (user POV)

- Have the first mate submit the assignment. The secondmate pane opens first, then its ordinary work start creates the lane.

## Driving it with verify-firstmate

Preconditions:

- This file has no passing live evidence.
- The local check does not post to Discord and does not restart a service.

- **Local check.** Run `.gjc/skills/verify-firstmate/scripts/pane-order-check.sh`. Exit 0 is the explicit check that `--firstmate` creates no lane, the opening line is a bot notice with no author, the pane's ordinary start creates the lane, two concurrent submissions send one create request, the recorded child parent is the channel the adapter reports, and a refused idle-fenced pane close releases only a session proven gone. Exit 1 means one of those tests failed. This command does not prove a live Discord `parent_id`.
- **Live order.** A later drive still has to follow this file. Proof remains the worker JSONL plus public work status. A pass on `plan-and-switch` does not cover this file.

## Gotchas

- Ending the lane and then reading the pane does not prove the pane during the run.
- A `pane_open_requested_not_retried` hold after a timed-out create is not cleared by resubmitting. Find the thread in Discord, or ask the owner; the gateway does not retry it.
- A refused idle-fenced close of a dead pane releases the pane without a forced close, and the next sweep's retry clears the release or abandonment hold. It does not by itself retire the lane: the worker session close and an open checks cycle can still hold it. The gateway's recorded pending `session.close_if_idle` intent is not released early; it becomes eligible for the pending-intent prune after 24 hours.
- Observed while `smoke-live-20261111T085741Z` was `in_flight`. Pane session `17637edb-5373-4dda-a269-5f509f0a888e`, thread `1569999950589206611`, cwd the test workspace. Tools were `read` and `gajaeway work status` only. The worktree commit was still `098839f`. Snapshot: `/home/cheongnet/gajaeway/verify-scratch/live-20261111T085741Z/pane-while-running.json`. Operator-bot stand-in.

## Observed in the full sweep 2026-12-15

- The `pp2-20261215T133701Z` run recorded `firstmate_pane_open_sent name=pp2` at 13:37:43.848Z, before the lane start at 13:37:56.710Z. The pane session (thread `1582391210868478034`, session `99800bc3-bd42-450b-a2eb-7364e65f665f`) made two tool calls: `gajaeway work start pp2-...` at 13:37:52.323Z and a read-only inspect plus git log at 13:38:25.192Z. It made no edit; the worktree commit `c580914` stayed as committed by the lane.
- `pane-order-check.sh` exited 0.

## Observed in the full sweep 2026-12-16

- Run `pp-20261216T214440Z`: the gateway log recorded `firstmate_pane_open_sent name=pp-20261216T214440Z` at 21:45:08.087Z, before the lane attempt started at 21:45:21.820Z. The assignment thread `1582876145102360737` got the first mate's reply at 21:45:18.573Z saying the pane was open and no lane existed yet.
- The pane thread `1582876257916559492` made two tool calls: `gajaeway work start pp-20261216T214440Z --cwd ...` at 21:45:16.977Z, then a read-only `gajaeway work inspect ...` at 21:45:49.113Z. It made no edit. The lane session `8a08d9a4-a27d-42fa-9cc2-63f428b9a76f` ended `attempt_ended` at 21:45:45.030Z. `pane-order-check.sh` exited 0 in run `det-20261216T230940Z`.

## Observed in the full sweep 2026-12-17

- Run `pp-20261217T043944Z`: the gateway logged `firstmate_pane_open_sent name=pp-20261217T043944Z` at 04:40:06.680Z, before `work_parent_resolved verb=start name=pp-20261217T043944Z` at 04:40:17.440Z and the lane attempt start at 04:40:22.100Z. The pane session `d9dc94c9-cd4e-4d5a-b404-082785ec5463` made two tool calls: `gajaeway work start pp-20261217T043944Z --cwd ...` at 04:40:15.952Z, then a read-only `gajaeway work inspect ... --task ... --op ...; git log --oneline` at 04:40:49.757Z. It made no edit. The worktree top commit remained `b899197 Add NOTES.md with pane-parent marker`, and the lane session `3ff3d7d4-9205-4a21-a209-e4d125d4d6ee` ended `attempt_ended` at 04:40:45.944Z.
- `pane-order-check.sh` exited 0 in `det-20261217T042504Z`; the pane claim, replay, and close-dead-session paths stayed unit-tested only.
