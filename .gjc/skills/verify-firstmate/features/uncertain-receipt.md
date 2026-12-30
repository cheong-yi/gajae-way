# Uncertain receipt

A FirstMate attempt whose receipt is uncertain stays open until the receipt settles, for at most 10 minutes after the recorded end of its turn. A provider error recorded for that same turn can end the wait after the fast reads, see `receipt-provider-error`. Uncertain means the reply record is still missing or the `turn.result` read timed out. The gateway reads it three times in about 6 seconds, then once every 60 seconds, across restarts. It never resends the prompt. While the attempt is open, the first mate cannot approve or acknowledge an outcome nobody saw. A late receipt settles the attempt with its original result, and only then can the first mate approve it. When the 10 minutes run out, the attempt settles without being completed, normally as `terminal_missing_receipt`. The lane goes to `awaiting_operator` and is reported once, and nothing is approved. Force retirement of a still-pending attempt settles it as `output_unavailable`.

## Sub-features

- `receipt-stays-open` keeps the attempt unsettled after the three fast reads.
- `receipt-slow-recheck` re-reads once every 60 seconds, on a durable clock that survives a restart.
- `receipt-no-resend` sends the prompt once.
- `receipt-late-settles` settles on the late receipt with its original result.
- `receipt-hold-limit` ends the hold after 10 minutes, counted from recorded time across a restart. A turn that waits for a live helper has not ended and is not cut.
- `receipt-provider-error` ends the hold after the fast reads when the transcript ends that same turn on a provider error no helper is running, and the last read answers that this operation failed with a missing receipt. Any other answer, or a timeout, keeps the hold. The attempt settles as failed, normally `sdk_failed`, and nothing is approved.
- `receipt-force-retire` settles a pending receipt as `output_unavailable` when force retirement closes it.

## How to get to it (user POV)

- The first mate's lane finishes its turn, but the gateway cannot read the reply yet. `work status` still shows the attempt open, and `work inspect` shows a recorded `terminal`, `settledAt: null` and the reason `retained_output_pending`. The pane gets no outcome report until the reply is read.

## Driving it with verify-firstmate

Preconditions:

- This file has no passing live evidence. The test home cannot produce an uncertain receipt on demand. It would need the broker to lose or delay a `turn.result` reply for a finished turn, and nothing in the deployment does that without editing the product.
- The local check makes no model call, does not post to Discord, and does not restart a service.

- **Local check.** Run `.gjc/skills/verify-firstmate/scripts/uncertain-receipt-check.sh`. Exit 0 is the explicit check of every sub-feature above, for both a missing reply record (`output_pending`) and a read timeout (`transport_error`). Exit 1 means one of those tests failed.
- **Live.** If a live drive ever shows a FirstMate attempt with a recorded `terminal`, `settledAt: null` and `retained_output_pending`, save `work inspect` every minute until it settles. The proof is one attempt, one prompt send in the worker JSONL, no outcome report before the settle, and one after it. It must settle within about 10 minutes.

## Gotchas

- An open attempt holds its lane slot. With `work.maxLanes` 4 on the test home, an attempt stuck on an uncertain receipt counts against capacity until it settles, for at most about 10 minutes, or is force-retired.
- Ordinary lanes keep the three-read limit and settle `completed: output_unavailable`. This file covers FirstMate attempts only.
- A host the gateway saw die, or an identity-checked unavailable answer, still settles the attempt. Those are definitive, not uncertain.

## Observed in the full sweep 2026-12-17

- `doctor-test-home.sh` returned `doctor: ok`, and `uncertain-receipt-check.sh` exited 0 in run `det-20261217T042504Z` with `3 pass`, `0 fail`. No live uncertain receipt was created; the test home cannot produce one on demand, as the feature file states.
