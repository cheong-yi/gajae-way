# Repaired gjc copy

A release must work when `gjc/current` names a repaired copy, `gjc/X.Y.Z+<8 hex>`, and not only the normal `gjc/X.Y.Z`. A firewall rule that knew only the normal name once blocked every model call from a repaired copy.

## Sub-features

- `fresh-reply` gets a new model reply from a new session whose host runs from the repaired folder.
- `firewall-rule` is the doctor's check that the command pattern in the OpenSnitch rule accepts that host's command line. It does not check the rule's user, executable or destination conditions.
- `owner-notice` sends the owner one line on the changed copy, and `gajaeway status` shows it.

## How to get to it (user POV)

- An update or a service repair finds that `gjc/X.Y.Z` does not match the release. It installs a second copy beside it and moves `gjc/current`.

## Driving it with verify-firstmate

Run this for every release.

Preconditions:

- The doctor passes. No other drive is running.
- `PIN` is `.gjc.version` in the test home's `bin/package.json`.

Steps:

- **Make a repaired copy.** Keep the receipt, spoil it, and let the installer add a copy beside the folder it now rejects:

  ```sh
  TEST_HOME=$(.gjc/skills/verify-firstmate/scripts/test-home-guard.sh --path .) || exit 2
  cp -p "$TEST_HOME/gjc/$PIN/.lane-switch-patch.sha256" "/home/cheongnet/gajaeway/verify-scratch/receipt-$PIN"
  echo stale >"$TEST_HOME/gjc/$PIN/.lane-switch-patch.sha256"
  H=$TEST_HOME V=$PIN bun -e 'const { installPinnedGjc } = await import("./packages/cli/src/gjc-install"); await installPinnedGjc({ home: process.env.H, version: process.env.V });'
  systemctl --user restart gajaeway-test-broker gajaeway-test-gateway
  ```

- **Doctor.** Run `doctor-test-home.sh`. Its `firewall` line must pass for the repaired folder.
- **Fresh reply.** Run `.gjc/skills/verify-firstmate/scripts/fresh-reply-check.sh RUN_ID`. Only exit 0 and the final line `fresh-reply-check: ok copy=...` pass.
- **Owner notice.** `gw.sh status` shows `gjcCopy` with `repaired folder`. The owner's conversation has one new line with the same text. Restart the gateway once more. No second line arrives.
- **Go back.** Point `gjc/current` at the normal folder, restore the receipt, restart the units, and run the doctor:

  ```sh
  cp -p "/home/cheongnet/gajaeway/verify-scratch/receipt-$PIN" "$TEST_HOME/gjc/$PIN/.lane-switch-patch.sha256"
  ln -sfn "$PIN" "$TEST_HOME/gjc/.current.back" && mv -T "$TEST_HOME/gjc/.current.back" "$TEST_HOME/gjc/current"
  systemctl --user restart gajaeway-test-broker gajaeway-test-gateway
  ```

## Gotchas

- This file has no passing live evidence yet. The scripts are unit-tested in `scripts/test/verify-firstmate-prefix.test.ts` against stand-ins.
- An open session keeps the host it started with. A reply from an older session says nothing about the new copy, so the check starts its own lane.
- A ready gateway proves nothing here. Readiness makes no model call.
- Do not judge the network with `curl`. See `Network` in `SKILL.md`.
