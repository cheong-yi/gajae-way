/** The sweeps one reconcile tick runs, and the order they run in. */
export interface ReconcileSweeps {
	/** Persona recovery and its idle sweeps. It probes every bound persona session. */
	readonly persona: () => Promise<void>;
	/** Work recovery, the idle lane sweep and the FirstMate sweep. */
	readonly lanes: () => Promise<void>;
	/** Retires lanes whose session a liveness probe proves gone. */
	readonly retireDead: () => Promise<unknown>;
	readonly log: (line: string) => void;
}

/**
 * The persona sweep and the lane sweeps start together. The dead-session sweep
 * waits for both. Its liveness probe goes through the same bounded gjc command
 * pool as the persona sweep's one probe per bound session; started alongside
 * them it queues past its own timeout, reads the session as unanswered, and
 * retires nothing on any tick.
 */
export async function runReconcileSweeps(sweeps: ReconcileSweeps, describe: (error: unknown) => string): Promise<void> {
	const persona = (async () => await sweeps.persona())().catch((error: unknown) =>
		sweeps.log(`persona recovery sweep failed: ${describe(error)}`),
	);
	try {
		await sweeps.lanes();
		await persona;
		await sweeps.retireDead();
	} catch (error) {
		sweeps.log(`lane recovery/sweep failed: ${describe(error)}`);
	}
}
