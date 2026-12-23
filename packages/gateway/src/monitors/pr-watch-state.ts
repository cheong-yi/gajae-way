import { lstatSync, realpathSync, unlinkSync } from "node:fs";
import { basename, dirname } from "node:path";
import type { TriggerSpec } from "@gajae-gateway/protocol";

/** The pr-watch state file a script monitor owns, only inside a real pr-watch directory. */
export function prWatchStateFile(trigger: TriggerSpec | undefined): string | undefined {
	if (trigger?.kind !== "script" || basename(trigger.command[0] ?? "") !== "pr-watch.py") return undefined;
	const index = trigger.command.indexOf("--state");
	const state = index >= 0 ? trigger.command[index + 1] : undefined;
	if (!state) return undefined;
	try {
		if (!lstatSync(state).isFile()) return undefined;
		const parent = dirname(state);
		if (basename(parent) !== "pr-watch" || basename(realpathSync(parent)) !== "pr-watch") return undefined;
		return state;
	} catch {
		return undefined;
	}
}

/** Removes only the state file of a pr-watch script monitor, and only inside its own folder. */
export function removePrWatchStateFile(monitorId: string, trigger: TriggerSpec | undefined): void {
	const stateFile = prWatchStateFile(trigger);
	if (!stateFile) return;
	try {
		unlinkSync(stateFile);
	} catch (error) {
		if ((error as NodeJS.ErrnoException).code !== "ENOENT")
			console.error(`monitor state file removal failed for ${monitorId}`);
	}
}
