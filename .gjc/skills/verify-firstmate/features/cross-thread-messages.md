# Messages between threads

One persona turn in a source thread can carry `[POST:<target>]`, `[WAKE:<target>]` and `[HANDOFF:<target>]` blocks that reach another conversation. A `[POST:]` block goes to the target channel and is recorded there as its posted context. A `[WAKE:]` line enqueues one information-only inbound turn in the target conversation and is removed from the source reply. A `[HANDOFF:]` block enqueues one durable relayed inbound turn in the target conversation and leaves a pointer in the source reply. A target the gateway refuses is reported in the source conversation, or kept there for a refused post, and nothing reaches the target.

## Sub-features

- `post-reaches-target-channel` sends `[POST:discord:<configured channel>]` to that channel, logs `gateway post ... delivery=`, and shows the marker in the channel.
- `wake-reaches-target-thread` enqueues a `wake:` row in the target thread's origin and logs `gateway wake enqueued`.
- `handoff-reaches-target-thread` enqueues a `handoff:` row in the target thread's origin, logs `gateway handoff enqueued`, and delivers a `Moved to <target>` pointer in the source thread.
- `refused-post-stays-and-is-reported` logs `gateway post target refused ... reason=unconfigured_channel; delivering the part here`, keeps the part in the source conversation, and sends nothing to the target channel.
- `refused-wake-is-reported` logs `gateway wake refused` and delivers `Wake for <target> failed:` in the source conversation.
- `refused-handoff-is-reported` logs `gateway handoff refused` and delivers `Handoff to <target> failed:` in the source conversation.

## How to get to it (user POV)

- A conversation's persona needs to tell, wake or hand work to another conversation. It writes the block in its reply. Accepted messages appear in the target conversation, and a typo or unconfigured target is answered in the conversation that wrote the block.

## Driving it with verify-firstmate

Preconditions:

- `doctor-test-home.sh` exits 0.
- The test gateway is running with `GAJAEWAY_HOME=/home/cheongnet/gajaeway/test-state-firstmate-20261015`.
- Channel `1511208447939706972` is configured in `config.json`, and `999999999999999999` is not.
- An operator-bot mention is a stand-in for a human mention. The script says so in its output and keeps the Discord account out of its output.

Steps:

- Run the check:
  `.gjc/skills/verify-firstmate/scripts/cross-thread-check.py --timeout 300`
  Exit 0 is the pass. The script runs `test-home-guard.sh` first and exits 2 if the guard refuses.
- The script creates two new public threads in channel `1511208447939706972` with `scripts/operator-post.py thread`. The source thread sends one mention whose reply must contain six blocks: accepted POST to channel `1511208447939706972`, accepted WAKE and HANDOFF to the target thread, and one refused POST, WAKE and HANDOFF with target `discord:999999999999999999` and `unknown:12345`. Each line carries a unique `VFM-<run>-...` marker.
- For every journal line, database row, source reply and target channel check, the script prints one `PASS` or `FAIL` line and keeps the outputs under `/home/cheongnet/gajaeway/verify-scratch/<run>/`.
- Read evidence: `journal.txt`, `source-reply.txt`, `channel-after.txt`. The target thread is the thread the source sent to; no row with a refused marker may exist on its origin.

## Gotchas

- This is a live model turn. The persona has to copy the exact block syntax and markers. A reply that omits or paraphrases a block is a failed setup, not a pass, and the script prints which journal line was missing.
- A wake is an information-only turn in the target conversation. Do not expect a visible reply in the target thread. The proof is the journal line and the durable `wake:` inbound/context row on the target origin.
- A handoff is relayed to the target conversation and the source gets a pointer. The proof is the journal line, the durable `handoff:` row on the target origin, and the `Moved to` pointer in the source thread.
- A refused post does not produce a failure sentence. The gateway reports it in the journal and keeps the content in the source conversation. The check asserts both the refusal line and the marker kept in the source thread, and that the marker is absent from the target channel.
- The two threads stay in Discord. The check creates new threads each run and does not delete them.
- The script never opens `/home/cheongnet/gajaeway/state` or its socket. It reads `gateway.db` read-only through a `mode=ro` connection and reads the `gajaeway-test-gateway` journal.

## Observed on Promy

- Run by hand on 2026-12-16 and passed. The script was saved on 2026-12-17 and has not been run in a release sweep yet.
