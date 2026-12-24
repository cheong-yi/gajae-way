import { realpath } from "node:fs/promises";
import { sep } from "node:path";
import { ActionGuard } from "../../guard/action-guard";

const OUTPUT_LIMIT = 64 * 1024;

/**
 * Runs a script on an interval. `fire` gets the output of a successful run (`complete`), or one line that
 * says how a run failed, never that run's output. A quiet success fires nothing. A failure fires again only
 * after a success or when the reason changes, so a broken script is visible without an event on every tick.
 */
export async function startScript(
	command: readonly string[],
	intervalMs: number,
	scriptRoot: string,
	fire: (output: string, complete: boolean) => void,
	timeoutMs = 30_000,
): Promise<() => void> {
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
	let stopped = false;
	let lastFailure: string | undefined;
	const poll = async (): Promise<{ output: string } | { failure: string }> => {
		const child = Bun.spawn({
			cmd,
			stdout: "pipe",
			stderr: "ignore",
			env: { PATH: process.env.PATH ?? "", HOME: process.env.HOME ?? "" },
		});
		// A descendant can hold stdout open after the kill, so the limit does not wait for the pipe.
		const expired = Promise.withResolvers<undefined>();
		const timer = setTimeout(() => {
			child.kill("SIGKILL");
			expired.resolve(undefined);
		}, timeoutMs);
		try {
			const result = await Promise.race([
				Promise.all([new Response(child.stdout).text(), child.exited]),
				expired.promise,
			]);
			if (!result) return { failure: `no result after ${timeoutMs / 1000} seconds` };
			const [output, code] = result;
			if (code !== 0) return { failure: `exit code ${code}` };
			return output.length > OUTPUT_LIMIT ? { failure: `output of more than ${OUTPUT_LIMIT} characters` } : { output };
		} finally {
			clearTimeout(timer);
		}
	};
	const run = async () => {
		if (running) return;
		running = true;
		try {
			const result = await poll().catch((error: unknown) => ({ failure: `could not run (${String(error)})` }));
			if (stopped) return;
			if ("output" in result) {
				lastFailure = undefined;
				if (result.output.trim()) fire(result.output, true);
			} else if (result.failure !== lastFailure) {
				lastFailure = result.failure;
				fire(
					`The monitor script failed: ${result.failure}. Its output was dropped. This failure is not repeated until a run succeeds.`,
					false,
				);
			}
		} finally {
			running = false;
		}
	};
	void run();
	const timer = setInterval(() => void run(), intervalMs);
	return () => {
		stopped = true;
		clearInterval(timer);
	};
}
