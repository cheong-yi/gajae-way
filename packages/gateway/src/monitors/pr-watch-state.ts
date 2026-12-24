import { lstatSync, readFileSync, realpathSync, unlinkSync } from "node:fs";
import { basename, dirname } from "node:path";
import type { TriggerSpec } from "@gajae-gateway/protocol";

/** The value of an option given exactly once, as `--name value` or `--name=value`. */
function option(command: readonly string[], name: string): string | undefined {
	const values = command.flatMap((arg, index) =>
		arg === name ? [command[index + 1]] : arg.startsWith(`${name}=`) ? [arg.slice(name.length + 1)] : [],
	);
	return values.length === 1 ? values[0] : undefined;
}

function realPath(path: string): string | undefined {
	try {
		return realpathSync(path);
	} catch {
		return undefined;
	}
}

/**
 * Removes the state file of a removed pr-watch monitor, only inside a real pr-watch directory. The file goes
 * only when it is not a symlink, its saved repo and PR are the ones in the monitor's command, and no script
 * in `remaining` names it, directly or through a symlink.
 */
export function removePrWatchStateFile(
	monitorId: string,
	trigger: TriggerSpec | undefined,
	remaining: readonly (TriggerSpec | undefined)[],
): void {
	if (trigger?.kind !== "script" || basename(trigger.command[0] ?? "") !== "pr-watch.py") return;
	const [state, repo, pr] = ["--state", "--repo", "--pr"].map((name) => option(trigger.command, name));
	if (!state || !repo || !pr) return;
	const file = realPath(state);
	if (!file || !lstatSync(state).isFile() || basename(dirname(file)) !== "pr-watch") return;
	const names = (other: TriggerSpec | undefined) =>
		other?.kind === "script" && other.command.some((arg) => realPath(arg.replace(/^--[^=]*=/, "")) === file);
	if (remaining.some(names)) return;
	try {
		const saved = JSON.parse(readFileSync(file, "utf8")) as { repo?: unknown; pr?: unknown } | null;
		if (saved?.repo === repo && saved.pr === Number(pr)) unlinkSync(file);
	} catch {
		console.error(`monitor state file kept for ${monitorId}: it could not be read or removed`);
	}
}
