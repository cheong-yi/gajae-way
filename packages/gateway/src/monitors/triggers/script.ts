import { realpath } from "node:fs/promises";
import { sep } from "node:path";
import { ActionGuard } from "../../guard/action-guard";

const OUTPUT_LIMIT = 64 * 1024;
/** A successful run exits with this code when its watch is over: the output is the last line. */
const FINISHED_EXIT_CODE = 79;
/** A successful run exits with this code when it may be printing a line again: the gateway keeps each line once. */
const REPEATED_EXIT_CODE = 78;

/**
 * Runs a script on an interval. `fire` gets the output of a successful run (`complete`), or one line that
 * says how a run failed, never that run's output. A quiet success fires nothing. A failure fires again only
 * after a success or when the reason changes, so a broken script is visible without an event on every tick.
 * A finished run fires even when quiet, on every tick until its monitor is stopped. `fire` returns false when
 * the line was not stored.
 * The returned stop waits for a running script. It delivers that run's result unless told to discard it.
 */
export async function startScript(
	command: readonly string[],
	intervalMs: number,
	scriptRoot: string,
	fire: (output: string, complete: boolean, exit?: "finished" | "repeated") => unknown,
	timeoutMs = 30_000,
): Promise<(discard?: boolean) => Promise<void>> {
	if (!command.length) throw new Error("script command is required");
	const root = await realpath(scriptRoot);
	const executable = await realpath(command[0]!);
	if (!(executable === root || executable.startsWith(`${root}${sep}`)))
		throw new Error("script executable is outside allowlist");
	const guard = new ActionGuard();
	const cmd = [executable, ...command.slice(1)];
	const verdict = guard.checkCommand(cmd);
	if ("refused" in verdict) throw new Error(verdict.reason);
	let running = false;
	let discarded = false;
	let child: Bun.Subprocess<"ignore", "pipe", "ignore"> | undefined;
	let current = Promise.resolve();
	let lastFailure: string | undefined;
	const poll = async (): Promise<{ output: string; exit?: "finished" | "repeated" } | { failure: string }> => {
		const spawned = Bun.spawn({
			cmd,
			stdout: "pipe",
			stderr: "ignore",
			env: { PATH: process.env.PATH ?? "", HOME: process.env.HOME ?? "" },
		});
		child = spawned;
		// A descendant can hold stdout open after the kill, so the limit does not wait for the pipe.
		const expired = Promise.withResolvers<undefined>();
		const timer = setTimeout(() => {
			spawned.kill("SIGKILL");
			expired.resolve(undefined);
		}, timeoutMs);
		try {
			const result = await Promise.race([
				Promise.all([new Response(spawned.stdout).text(), spawned.exited]),
				expired.promise,
			]);
			if (!result) return { failure: `no result after ${timeoutMs / 1000} seconds` };
			const [output, code] = result;
			const exit = code === FINISHED_EXIT_CODE ? "finished" : code === REPEATED_EXIT_CODE ? "repeated" : undefined;
			if (code !== 0 && !exit) return { failure: `exit code ${code}` };
			return output.length > OUTPUT_LIMIT
				? { failure: `output of more than ${OUTPUT_LIMIT} characters` }
				: { output, exit };
		} finally {
			clearTimeout(timer);
		}
	};
	const run = async () => {
		running = true;
		try {
			const result = await poll().catch((error: unknown) => ({ failure: `could not run (${String(error)})` }));
			if (discarded) return;
			if ("output" in result) {
				lastFailure = undefined;
				if (result.exit === "finished" || result.output.trim()) fire(result.output, true, result.exit);
			} else if (result.failure !== lastFailure) {
				const stored = fire(
					`The monitor script failed: ${result.failure}. Its output was dropped. This failure is not repeated until a run succeeds.`,
					false,
				);
				// Known only once stored: a throw above or a skipped event leaves it news for the next run.
				if (stored !== false) lastFailure = result.failure;
			}
		} finally {
			running = false;
		}
	};
	const tick = () => {
		if (running) return;
		current = run().catch((error: unknown) =>
			console.error(`monitor script result was not admitted: ${String(error)}`),
		);
	};
	tick();
	const timer = setInterval(tick, intervalMs);
	return async (discard = false) => {
		clearInterval(timer);
		if (!discard) return await current;
		discarded = true;
		// The result is dropped, so a script that ignores SIGTERM has nothing worth waiting for.
		child?.kill("SIGKILL");
		await child?.exited;
	};
}
