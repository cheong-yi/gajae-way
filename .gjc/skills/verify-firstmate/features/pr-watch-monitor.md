# PR watcher monitor

## What it is (user POV)

A script monitor watches one pull request and prints a line only when the review signal changes. The gateway turns that line into one event, and the persona writes one short note. Every note pings the review bot only, never the owner and never a human. A quiet tick prints nothing, submits no event and calls no model. The watch has no age limit: it ends when the pull request merges or closes, when the owner says to give up, or when someone takes the pull request over. On the merge or close the script prints its final line once, then goes silent with no GitHub call, and the persona removes the monitor.

## Sub-features

- `watch-first-note` posts the first note through the persona, mentioning the review bot only.
- `watch-quiet` prints nothing on an unchanged tick and submits no event.
- `watch-final` prints one final line on merge or close, then nothing.
- `watch-remove` removes the monitor after that final line, or when the owner gives up or someone takes over.
- `watch-no-age` keeps watching an old open pull request; no one-day limit ends it.

## How to get to it (user POV)

- The owner asks for a watch on one pull request. The first note says what is being watched.
- When the pull request merges or closes, one last note says so and the watch disappears.

## Driving it with verify-firstmate

Preconditions:

- `scriptRoot` is set in the test home's `config.json` and the gateway was restarted after it was added. Without it a script monitor is skipped with `scriptRoot must be configured`.
- The watcher script and its state file live under that `scriptRoot`.
- A real pull request in `Yeachan-Heo/gajae-way` that stays open for the drive, and `gh` authenticated for the gateway's user.

Steps:

- Add the monitor with `gajaeway monitors add --json '<MonitorSpec>'`: trigger `{"kind":"script","command":[...pr-watch.py ...]}` and `channelTarget.mentionUserIds` set to `["1557246454714736723"]` only. Set the `instruction` to post the line and to remove the monitor after the final line, or when the owner gives up or someone takes over.
- The first tick prints the first note. Read the Discord message: one mention, the review bot's id, and no other mention. `gajaeway monitors inspect <id>` shows the event authored once.
- Wait one more interval with no change. The state file's mtime may move, but no event is admitted and no new message appears.
- Close or merge the pull request (a throwaway pull request is fine). One final line arrives and the next tick makes no GitHub call.
- Remove the monitor with `gajaeway monitors remove <id>`.
- A note with an owner mention, a second final line, or an event on a quiet tick is not a pass. Record the monitor id, the pull request, the event count and the final line.

## Gotchas

- One `mentionUserIds` list applies to every note of one monitor. The review bot's id is the only entry; the owner is not pinged, including on the final line.
- A stopped script is not removed automatically. The monitor record stays until the persona or the operator removes it.
- The monitor instruction is the only place that tells the persona to remove the monitor. Keep it in the `instruction`, not in the script.
- The old timer units `gajaeway-pr-*-watch.{service,timer}` call flags this script no longer has. They are host configuration outside the repository; leave them disabled and do not re-enable them.

## Observed on the build installed at 2026-12-15T10:03Z and 11:05Z

- Monitor `09454e7c-4898-44ee-b80f-0cd3366650e8` watched PR 966 on 2026-12-15. The first two notes restated the watcher line and were suppressed: events `69989e21` (10:06:48Z) and `9c3c9988` (10:12:06Z) ended `contract_unmet`. After the instruction asked for a sentence in the persona's own words, event `58997c84` delivered at 10:13:44Z and the message appeared at 10:13:49Z with one mention, the review bot. A quiet tick left the event count at three. The monitor is removed.
- On the final build `38dac789` (installed 11:05Z) monitor `ad892240-5bf6-4e1c-8c62-8580dc5e0400` watched PR 966 with a fresh state file: one delivered event, Discord message `1582353319492452383` at 11:07:10Z, one mention. A quiet tick left the event count at one. Removed after the drive; the fake `gh`, the marker and the state file were removed afterwards.
- The merge/close final line and the removal after it are covered by `scripts/test/pr-watch.test.ts` and the monitor instruction; no owned pull request was closed live.

## Observed in the full sweep 2026-12-15

- The run on this installed build is recorded above: monitor `ad892240-5bf6-4e1c-8c62-8580dc5e0400`, PR 966, Discord message `1582353319492452383` at 11:07:10Z with one mention, one delivered event; a quiet tick left the count at one; the monitor was removed. The merge/close final line and removal stay script-tested only; no owned pull request was closed live.

## Observed in the full sweep 2026-12-16

- Monitor `5cd95fc9-2356-48af-afb8-52b5aeee38ac`, name `pr-966-watch-prw-20261216T223214Z`, watched PR 966 (created 2026-12-14T03:55:01Z and still watched on 2026-12-16, showing no age limit). `gajaeway monitors inspect` before removal showed one delivered `pr.changed` event `afc020f1-4ecf-4caa-b90c-c362ce839f0f` at 22:32:17.004Z and no further event on later quiet ticks. The Discord note appeared at 22:32:27.620Z and mentioned only `<@1557246454714736723>`, with no owner or human mention.
- `gajaeway monitors remove 5cd95fc9-2356-48af-afb8-52b5aeee38ac` returned `{"removed":true}`, the monitor list count became 0, and the state file was removed. The merge/close final line and the removal after it stay script-tested only; no owned pull request was closed live.

## Observed in the full sweep 2026-12-17

- Monitor `8fbde01a-c83a-4f79-8e0f-4c6b325b5b23`, name `pr-966-watch-prw-20261217T043600Z`, watched PR 966 (opened 2026-12-14 and still open on 2026-12-17). `gajaeway monitors inspect` showed one delivered `pr.changed` event `b32b35de-1bfb-400c-a8ef-dd86ee8d4b02` at 04:36:03.531Z with head `9f9bcc8`. The persona authored the note at 04:36:12.825Z and the gateway confirmed one delivery at 04:36:12.836Z to channel `1511208447939706972` with text `<@1557246454714736723> Monitor pr-966-watch-prw-20261217T043600Z: PR #966 ...`, mentioning only the review bot. A later quiet tick left `recentEvents` at one event.
- `gajaeway monitors remove 8fbde01a-c83a-4f79-8e0f-4c6b325b5b23` returned `{"removed":true}`, the script monitor was absent from `gajaeway monitors list`, and the state file was removed. The merge/close final line and the removal after it stay script-tested only; no owned pull request was closed live.
