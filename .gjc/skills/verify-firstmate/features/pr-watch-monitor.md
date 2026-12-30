# PR watcher monitor

## What it is (user POV)

A script monitor watches one pull request and writes a new line only when the review signal changes. The gateway turns that line into one event, and the persona writes one short note. Every note pings the review bot only, never the owner and never a human. A quiet tick prints the last line again with exit code 78, submits no event and calls no model. The watch has no age limit: it ends when the pull request merges or closes, when the owner says to give up, or when someone takes the pull request over. On the merge or close the script prints its final line, the gateway disables the monitor, and the persona removes it.

## Sub-features

- `watch-first-note` posts the first note through the persona, mentioning the review bot only.
- `watch-quiet` submits no event on an unchanged tick.
- `watch-final` prints one final line on merge or close, and the gateway disables the monitor even when nobody answers.
- `watch-remove` removes the monitor after that final line, or when the owner gives up or someone takes over.
- `watch-no-age` keeps watching an old open pull request; no one-day limit ends it.

## How to get to it (user POV)

- The owner asks for a watch on one pull request. The first note says what is being watched.
- When the pull request merges or closes, one last note says so and the watch disappears.

## Driving it with verify-firstmate

Preconditions:

- `scriptRoot` is set in the test home's `config.json` and the gateway was restarted after it was added. Without it a script monitor is skipped with `scriptRoot must be configured`. Before the edit, run `.gjc/skills/verify-firstmate/scripts/config-guard.sh save` and install `trap '.gjc/skills/verify-firstmate/scripts/config-guard.sh restore' EXIT` in the shell that makes the change; run the edit, restart and drive in that shell. Restart the gateway after the change and again after the trap restores the file. The doctor fails if `config.json` still differs from the saved copy.
- The watcher script and its state file live under that `scriptRoot`.
- A real pull request that stays open for the drive, in a repository the gateway's `gh` user can read. For a throwaway one, use the private repo `cheong-yi/gajaeway-pr-check`.

Steps:

- Add the monitor with `scripts/gw.sh monitors add --json '<MonitorSpec>'`: trigger `{"kind":"script","command":[...pr-watch.py ...]}` `channelTarget.mentionUserIds` set to `["1557246454714736723"]` only, and `"reportTo": null`. Set the `instruction` to post the line and to remove the monitor after the final line, or when the owner gives up or someone takes over.
- The first tick prints the first note. Read the Discord message: one mention, the review bot's id, and no other mention. `scripts/gw.sh monitors inspect <id>` shows the event authored once.
- Wait one more interval with no change. The state file's mtime may move, but no event is admitted and no new message appears.
- Close or merge the pull request (a throwaway pull request is fine). One final line arrives, `scripts/gw.sh monitors inspect <id>` shows the monitor disabled, and no later tick runs.
- Remove the monitor with `scripts/gw.sh monitors remove <id>`. The gateway deletes the `--state` file with it when that file is directly inside a `pr-watch` folder, its saved repository and pull request match the command, and no other script monitor uses it.
- A note with an owner mention, a second final line, or an event on a quiet tick is not a pass. Record the monitor id, the pull request, the event count and the final line.

## Gotchas

- The note is one-way, so the spec sets `"reportTo": null`. Since upstream #815 an omitted `reportTo` follows the delivery channel: the channel's persona then answers its own watcher's note and the check double-posts. Confirm `reportTo` is null in the `monitors add` result.
- One `mentionUserIds` list applies to every note of one monitor. The review bot's id is the only entry; the owner is not pinged, including on the final line.
- A finished watch is disabled, not removed. The monitor record and its state file stay until the persona or the operator removes the monitor.
- The monitor instruction is the only place that tells the persona to remove the monitor. Keep it in the `instruction`, not in the script.
- The old timer units `gajaeway-pr-*-watch.{service,timer}` call flags this script no longer has. They are host configuration outside the repository; leave them disabled and do not re-enable them.

## Observed in the full sweep 2026-12-17

- Monitor `8fbde01a-c83a-4f79-8e0f-4c6b325b5b23`, name `pr-966-watch-prw-20261217T043600Z`, watched PR 966 (opened 2026-12-14 and still open on 2026-12-17). `gajaeway monitors inspect` showed one delivered `pr.changed` event `b32b35de-1bfb-400c-a8ef-dd86ee8d4b02` at 04:36:03.531Z with head `9f9bcc8`. The persona authored the note at 04:36:12.825Z and the gateway confirmed one delivery at 04:36:12.836Z to channel `1511208447939706972` with text `<@1557246454714736723> Monitor pr-966-watch-prw-20261217T043600Z: PR #966 ...`, mentioning only the review bot. A later quiet tick left `recentEvents` at one event.
- `gajaeway monitors remove 8fbde01a-c83a-4f79-8e0f-4c6b325b5b23` returned `{"removed":true}`, the script monitor was absent from `gajaeway monitors list`, and the state file was removed. The merge/close final line and the removal after it stay script-tested only; no owned pull request was closed live.
