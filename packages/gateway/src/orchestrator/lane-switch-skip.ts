import { closeSync, constants, fstatSync, openSync, readSync } from "node:fs";
import { open } from "node:fs/promises";

/** The attempt whose turn a skip may be attributed to. */
export interface LaneSwitchWindow {
	readonly startedAt: string;
	readonly endedAt?: string;
}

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
/**
 * Parses every line and keeps the last skip. With a window, only an entry whose
 * own timestamp falls inside that attempt's turn counts: a correction resumes
 * its predecessor's session, so an older skip is not this attempt's evidence.
 * An entry without a usable timestamp is ambiguous and omitted.
 */
function parseSkip(text: string, window?: LaneSwitchWindow): LaneSwitchSkip | undefined {
	let found: LaneSwitchSkip | undefined;
	for (const line of text.split("\n")) {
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
		if (window !== undefined) {
			const at = typeof entry.timestamp === "string" ? Date.parse(entry.timestamp) : Number.NaN;
			const from = Date.parse(window.startedAt);
			const to = window.endedAt === undefined ? Number.NaN : Date.parse(window.endedAt);
			if (!Number.isFinite(at) || !Number.isFinite(from) || at < from) continue;
			if (Number.isFinite(to) && at > to) continue;
		}
		found = {
			reason,
			...(typeof detail === "string" && detail.length > 0 ? { detail } : {}),
			...(typeof entry.timestamp === "string" ? { at: entry.timestamp } : {}),
		};
	}
	return found;
}

/** Synchronous reader for the report a force-retired attempt builds inside a synchronous callback. */
export function readLaneSwitchSkipSync(path: string, window?: LaneSwitchWindow): LaneSwitchSkip | undefined {
	let fd: number;
	try {
		fd = openSync(path, constants.O_RDONLY | constants.O_NOFOLLOW);
	} catch {
		return undefined;
	}
	try {
		const info = fstatSync(fd);
		if (!info.isFile() || info.size === 0 || info.size > MAX_BYTES) return undefined;
		const buffer = Buffer.alloc(info.size + 1);
		let length = 0;
		while (length < buffer.length) {
			const read = readSync(fd, buffer, length, buffer.length - length, length);
			if (!read) break;
			length += read;
		}
		return parseSkip(buffer.subarray(0, length).toString("utf8"), window);
	} catch {
		return undefined;
	} finally {
		closeSync(fd);
	}
}

export async function readLaneSwitchSkip(path: string, window?: LaneSwitchWindow): Promise<LaneSwitchSkip | undefined> {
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
		return parseSkip(buffer.subarray(0, length).toString("utf8"), window);
	} catch {
		return undefined;
	} finally {
		await handle.close();
	}
}
