# Fix: plain retire on an abandoned or released FirstMate lane

## Root cause

`LaneGovernor.#mapped` returned true whenever a `firstmate_assignments` row existed, ignoring that an abandonment or preserving release settles the assignment and keeps its records only for history. A plain `work retire` therefore returned `firstmate_scoped_release_required` for settled lanes, even though the binding was already cleared and no owner decision remained.

## Change

- `packages/gateway/src/orchestrator/lane-governor.ts`: `#mapped` now requires the assignment to exist and not be abandoned or released, using a new `#firstmateSettled` helper that checks `released` before `abandoned`, matching the order in `work-lane.ts`. A plain retire that finds no bound lane for a settled assignment returns `firstmate_already_released` or `firstmate_already_abandoned` instead of `no bound lane for that name`.
- Callers of `#mapped` checked: `assertAdmission` remedy wording counts only live FirstMate lanes; `retire` and `#retire` keep `firstmate_scoped_release_required` for live mapped lanes; the sweep skip, parked-job settlement and `#doneHeld` now treat settled lanes as ordinary lanes whose records already exist, which is correct because the reservation is gone.

## Tests

Added in `packages/gateway/test/work-lane.test.ts`: `a plain retire of an abandoned or released FirstMate lane says it is already settled; a live one is still refused`. It asserts a live mapped lane returns `firstmate_scoped_release_required`, an abandoned lane (after the sweep deadline) returns `firstmate_already_abandoned`, and a released lane returns `firstmate_already_released` without a close.

Verification with a temporary `GAJAEWAY_HOME`, fresh `TMPDIR`, and the lane `git`/`gh` shim removed from `PATH`: the new test failed before the fix with `firstmate_scoped_release_required` and passes after; `lane-governor.test.ts` and `work-lane.test.ts` pass (789 tests); every `packages/gateway/test/*.test.ts` file passes (223 files); `bunx tsc --noEmit -p tsconfig.json` exits 0; `bunx biome check` on both changed files exits 0 (existing warnings unchanged).
