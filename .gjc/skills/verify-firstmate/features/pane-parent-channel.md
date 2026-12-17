# Pane parent channel

A FirstMate pane thread is opened under the matched repo channel, and the gateway records that channel as the pane's child parent. `--firstmate` still creates no lane. For this checkout the origin name is `gajae-way`, so the match is channel `1570682840037728449`, named `repo-gajae-way`, under ACTIVE REPOS. That hit is the expected live parent. Channel `1511673764574793798` is the fallback only when the slug is missing or no `repo-<slug>` channel exists. Passed live on 2026-12-09, run `pane-parent-20261209T201240Z`.

## Sub-features

- `matched-parent` opens this checkout's pane under channel `1570682840037728449`. A hit on `repo-gajae-way` is the expected live result, not a false pass.
- `fallback-parent` opens the pane under channel `1511673764574793798` only when the slug is missing or no `repo-<slug>` channel exists.
- `recorded-parent` records that channel id as `childOrigin.parentId`. A thread id without it records no pane.

## How to get to it (user POV)

- In channel `1511208447939706972`, start a new thread and mention the test bot `1557246454714736723`.
- Ask for one lane on a local repository whose origin name is `gajae-way`, and ask the lane not to start another lane.
- The first mate records the assignment and opens the pane. The pane's ordinary work start creates the lane.

## Driving it with verify-firstmate

Preconditions:

- The test gateway is already running. Do not restart it.
- This checkout's expected live pane parent is channel `1570682840037728449`. The test adapter restarted at 2026-11-19 03:43 UTC, so the old "adapter has not been restarted" note is stale. The matched live `parent_id` is still uncovered. Do not restart the adapter from this file.
- Do not add a unit test that treats channel `1570682840037728449` as a pass. The live check is the Discord thread `parent_id`.

- **Local check.** Run `.gjc/skills/verify-firstmate/scripts/pane-order-check.sh`. Exit 0 proves the adapter match and that the gateway records the channel the adapter reports. It does not prove Discord placed the thread there.
- **Repository.** Run `.gjc/skills/verify-firstmate/scripts/disposable-repo.sh create --local-origin $SCRATCH/gajae-way`. The origin is `$SCRATCH/gajae-way.origin/gajae-way.git`, so the gateway reads the slug `gajae-way`. A repository with no origin has no slug and opens the pane under the fallback channel; that is not this check.
- **Start the assignment.** Post the text below with `scripts/operator-post.py thread $RUN <file>`. An operator-bot post is a stand-in for a human mention; say so in the evidence.
- **Read Discord.** Find the pane thread id in the first mate's reply (`scripts/operator-post.py read <thread-id>`), then run `scripts/operator-post.py channel <pane-thread-id>` and save it as `$SCRATCH/pane-channel.txt`.
- **Evidence.** Quote the pane thread id and its `parent_id` from Discord. The live check is that value, not a unit test. Do not use `gateway.db` or `bun test` as the live evidence.
- **Release, then clean up.** Wait until `work status <lane>` shows the attempt ended. Then run `scripts/release-lane.py --lane <lane> --out $SCRATCH`, and only after it exits `0` destroy the repository. Never destroy the repository while the lane runs.

```text
Assign one FirstMate work lane on the local repository <repo>. Use the text from here to the end as the lane mandate, word for word.

Do the work in that lane session. Do not call the task tool. Do not start another agent. Do not start another lane. Do not push.

Add NOTES.md with the exact line "pane-parent: <run>". Commit it. Stop after that commit exists.
```

## Gotchas
- Passed again on 2026-12-10 on the installed build of `338ad1688` (gateway sha256 `b75d00c5`), run `pane-parent-20261210T201709Z`: pane thread `1580679888342352034` has `parent_id` `1570682840037728449`, the matched `repo-gajae-way` channel; lane session `7432259e-9cd2-40a3-8e8e-b212b50353cc` ended completed at 20:18:19 UTC, `release-lane.py` exit `0` before cleanup. Operator-bot stand-in; the origin `gajae-way` had the empty local origin.
- Passed again on 2026-12-10 on the installed build of `a2578f953` (gateway sha256 `258c4933`), run `pane-parent-20261210T211228Z`: pane thread `1580693855228002498` has `parent_id` `1570682840037728449`, the matched `repo-gajae-way` channel. Lane session `898e369e-52e2-4592-b9f8-8f5a8b171830` ended completed at 21:13:47 UTC with commit `4b2da95` and the exact `pane-parent:` line, and `release-lane.py` exited `0` before cleanup. Operator-bot stand-in; the origin `gajae-way` had the empty local origin, and `pane-order-check.sh` exited `0` first.
- Passed again on 2026-12-10 on the installed build of `680da914c` (gateway sha256 `8cd7fa49`), run `pane-parent-20261210T215512Z`: pane thread `1580704560031203429` has `parent_id` `1570682840037728449`, the matched `repo-gajae-way` channel. Lane session `d4170c62-8e13-4ee2-98e0-2cbdb6b42dcb` ended completed at 21:56:23 UTC with commit `a22b42d` and the exact `pane-parent:` line, and `release-lane.py` exited `0` before cleanup after one `report_unconsumed` retry. Operator-bot stand-in; the origin `gajae-way` had the empty local origin.
- Passed again on 2026-12-10 on the installed build of `d33e9d402` (gateway sha256 `1e39b00f`), run `pane-parent-20261210T224052Z`: pane thread `1580716122305466474` has `parent_id` `1570682840037728449`, the matched `repo-gajae-way` channel. Lane session `e692fe00-8a34-49a8-a7e2-620ab0bf2963` ended completed at 22:42:12 UTC with commit `7bf9a7f` and the exact `pane-parent:` line, and `release-lane.py` exited `0` before cleanup. The operator post opened the mention's thread before the test adapter did (adapter log `A thread has already been created for this message` at 22:41:10 UTC), so the first mate ran on origin `discord/channel/1511208447939706972` and its reply, message `1580716173446746175` at 22:41:44 UTC, is in the channel and not in the mention thread. Read the channel with `operator-post.py read 1511208447939706972 <mention-id minus 1>` when the thread shows no reply. The pane thread id came from that reply before `operator-post.py channel` read its parent. Operator-bot stand-in.
- Passed on 2026-12-10 on the installed build of `c50291d11` (gateway sha256 `17f2d429`), run `pane-parent-20261210T061114Z`: pane thread `1580467002806636645` has `parent_id` `1570682840037728449`, the matched `repo-gajae-way` channel; lane session `65607617-72aa-43f8-ba69-38cd03f4a767` ended completed at 06:12:34 UTC with commit `05c24e8` and the exact `pane-parent:` line, `release-lane.py` exit `0` before cleanup. Operator-bot stand-in; the origin `gajae-way` had the empty local origin.
- Passed again on 2026-12-10 on the installed build of `a7d2823d7` (gateway sha256 `34754bff`), run `pane-parent-20261210T050213Z`: pane thread `1580449624643084309`, `parent_id` `1570682840037728449`, lane session `4d7afa5e-5a36-4fff-b399-f2f77b1074e4` ended completed with commit `8363099` and the exact `pane-parent:` line, `release-lane.py` exit `0` before cleanup. Operator-bot stand-in; the origin `gajae-way` had the empty local origin.

- Passed again on 2026-12-10 on the installed build of `0f99b8fec` (gateway sha256 `2b2ea945`), run `pane-parent-20261210T040513Z`: pane thread `1580435299001962639`, `parent_id` `1570682840037728449`, lane session `625bee9c-65f6-4674-a1b3-b14bddbd7d9a` ended completed at 04:06:22 UTC with the exact `pane-parent:` line, `release-lane.py` exit `0` before cleanup. Operator-bot stand-in; the origin `gajae-way` had the empty local origin.
- Passed again on 2026-12-10 on the installed build of `53416efd6` (gateway sha256 `704ad044`), run `pane-parent-20261210T025618Z`: pane thread `1580417950005993483`, `parent_id` `1570682840037728449`, lane session `9b2674bd-e07e-4719-a5c1-ffaefcd96740` ended completed with commit `6028090` and the exact `pane-parent:` line, `release-lane.py` exit `0` before cleanup. Operator-bot stand-in; the origin `gajae-way` had the empty local origin.
- Passed again on 2026-12-10 on the installed build of `053d19f9f`, run `pane-parent-20261210T021337Z`: pane thread `1580407186494988389`, `parent_id` `1570682840037728449`, `release-lane.py` exit `0` before cleanup.
- Passed again on 2026-12-10, run `pane-parent-20261210T013411Z`, on the build of `a2f752ab6`: pane thread `1580397284280238153`, `parent_id` `1570682840037728449`, `release-lane.py` exit `0` before cleanup.
- Passed again on 2026-12-09, run `pane-parent-20261209T203051Z`, on the build of `7bd937d9a`: pane thread `1580320925289553963`, `parent_id` `1570682840037728449`, `release-lane.py` exit `0` before cleanup.
- Run `pane-parent-20261209T202838Z` on the same build also opened its pane under `1570682840037728449`, but its release ran before the pane had consumed the lane's report and was held with `report_unconsumed`. The drive then destroyed the repository anyway, so the later retire was held on `session.close` and the lane keeps its slot until the idle sweep. `release-lane.py` now retries that one hold for up to 3 minutes, and the recipe destroys nothing unless the release exits `0`.
- Passed on 2026-12-09, run `pane-parent-20261209T201240Z`, on the build of `6812fb21e` (gateway sha256 `9bacbb94`). Operator-bot stand-in. The repository was created as `gajae-way` with a local origin. Pane thread `1580316355062792204` has `parent_id` `1570682840037728449`, the matched `repo-gajae-way` channel. The lane ended completed at 20:13:40 UTC, `release-lane.py` exited `0`, and the repository was destroyed after the release. Evidence `/home/cheongnet/gajaeway/verify-scratch/pane-parent-20261209T201240Z/`.
- On 2026-12-09, run `pane-parent-20261209T173801Z` destroyed its repository while the lane was still running. The lane then ran the same `ls` on the missing directory for about an hour, until the test broker restarted. The gateway now ends a lane after eight back-to-back calls with the same tool, arguments and result (`no_progress`), but the recipe still releases before cleanup.
- A unit test proves the adapter returns a channel id. It does not prove Discord put the thread under that channel. The live check is the thread's `parent_id` in Discord.
- A hit on `repo-gajae-way` for origin `gajae-way` is the expected live result for this checkout. Do not call that hit a false pass, and do not invent a unit test that passes by naming channel `1570682840037728449`.
- The recorded pane child parent is the channel the adapter fetched, not the assignment thread's parent.
- Driven on `pane-parent-20261113T062237Z` by an operator-bot stand-in, before this channel was the expected match and while the test adapter still lacked the new id. Pane thread `1570688678936842280` has `parent_id` `1511208447939706972`, not `1570682840037728449`. Not a pass.
- On 2026-11-19 the no-remote plan-and-switch drive opened pane thread `1572822853169184789` under fallback channel `1511673764574793798`. That is the missing-slug parent, not the matched `repo-gajae-way` proof.

## Observed in the full sweep 2026-12-15

- Run `pp2-20261215T133701Z`, operator-bot stand-in: local origin `gajae-way`; assignment thread `1582391085236486159`; the first mate's reply opened pane thread `1582391210868478034`. `operator-post.py channel 1582391210868478034` returned `parent_id=1570682840037728449`, the expected live channel.
- Lane `pp2-20261215T133701Z` ended `attempt_ended` in session `d90b8865-9313-4e35-913c-17e8313ab5cd`; its worktree committed `c580914` (`NOTES.md` with the `pane-parent:` line) on `e6c87fb`. `release-lane.py` exited 0 and the repository was destroyed after release.

## Observed in the full sweep 2026-12-16

- Run `pp-20261216T214440Z`, operator-bot stand-in: `scripts/operator-post.py channel 1582876257916559492` returned `parent_id=1570682840037728449`, the expected live `repo-gajae-way` channel. Lane `pp-20261216T214440Z` ended `attempt_ended` at 21:45:45.030Z in session `8a08d9a4-a27d-42fa-9cc2-63f428b9a76f`; `release-lane.py` exited 0 and the repository was destroyed after release.

## Observed in the full sweep 2026-12-17

- Run `pp-20261217T043944Z`, operator-bot stand-in: `scripts/operator-post.py channel 1582980690113331365` returned `thread_id=1582980690113331365` and `parent_id=1570682840037728449`, the expected live `repo-gajae-way` channel. The `firstmate-pane/lane/pp-20261217T043944Z` meta row recorded `childOrigin.parentId: 1570682840037728449` and `parentOrigin.conversationId: 1582980599776284763`. Lane `pp-20261217T043944Z` ended `attempt_ended` at 04:40:45.944Z in session `3ff3d7d4-9205-4a21-a209-e4d125d4d6ee`; `release-lane.py` exited 0 and kept the worktree.
- `fallback-parent` and the recorded-parent no-parent path stayed unit-tested only; `pane-order-check.sh` exited 0 in `det-20261217T042504Z`.
