import { constants } from "node:fs";
import { open } from "node:fs/promises";

/** A `/prewalk` lane model switch that was skipped, as the session recorded it. */
export interface LaneSwitchSkip {
	readonly reason: string;
	readonly detail?: string;
	readonly at?: string;
}

/** gjc saves transcripts of paid work; a larger file is not a lane session this reads. */
const MAX_BYTES = 16 * 1024 * 1024;
const CUSTOM_TYPE = "lane_model_switch_skip";

/**
 * The last skipped `/prewalk` switch in one saved session transcript, read from
 * the `lane_model_switch_skip` custom entry gjc already writes. The transcript
 * is the store; this only surfaces it, so an absent or unreadable file reads as
 * no skip rather than failing a report.
 */
export async function readLaneSwitchSkip(path: string): Promise<LaneSwitchSkip | undefined> {
	let handle: Awaited<ReturnType<typeof open>>;
	try {
		handle = await open(path, constants.O_RDONLY | constants.O_NOFOLLOW);
	} catch {
		return undefined;
	}
	try {
		const info = await handle.stat();
		if (!info.isFile() || info.size === 0 || info.size > MAX_BYTES) return undefined;
		const buffer = Buffer.alloc(info.size + 1);
		let length = 0;
		while (length < buffer.length) {
			const read = await handle.read(buffer, length, buffer.length - length, length);
			if (!read.bytesRead) break;
			length += read.bytesRead;
		}
		let found: LaneSwitchSkip | undefined;
		for (const line of buffer.subarray(0, length).toString("utf8").split("\n")) {
			if (!line.includes(CUSTOM_TYPE)) continue;
			let row: unknown;
			try {
				row = JSON.parse(line);
			} catch {
				continue;
			}
			if (row === null || typeof row !== "object") continue;
			const entry = row as { type?: unknown; customType?: unknown; data?: unknown; timestamp?: unknown };
			if (entry.type !== "custom" || entry.customType !== CUSTOM_TYPE) continue;
			if (entry.data === null || typeof entry.data !== "object") continue;
			const { reason, detail } = entry.data as { reason?: unknown; detail?: unknown };
			if (typeof reason !== "string" || reason.length === 0) continue;
			found = {
				reason,
				...(typeof detail === "string" && detail.length > 0 ? { detail } : {}),
				...(typeof entry.timestamp === "string" ? { at: entry.timestamp } : {}),
			};
		}
		return found;
	} catch {
		return undefined;
	} finally {
		await handle.close();
	}
}
