/**
 * Wraps a periodic task so a run that is still in flight is not started again.
 * A call made while the previous run is unsettled calls `onSkip` and resolves
 * without running. A run that rejects or throws releases the guard and the
 * rejection reaches the caller.
 */
export function skipWhileInFlight(run: () => Promise<unknown>, onSkip: () => void): () => Promise<void> {
	let inFlight = false;
	return async () => {
		if (inFlight) {
			onSkip();
			return;
		}
		inFlight = true;
		try {
			await run();
		} finally {
			inFlight = false;
		}
	};
}
