import { readFileSync, realpathSync } from "node:fs";
import { basename, join } from "node:path";
import { homeLayout } from "./layout";

/** Written into an installed gjc folder by `gajaeway update` and by `scripts/swap.sh`. */
export const GJC_INSTALL_RECORD = ".gajaeway-install.json";

/** The facts of one installed gjc folder, recorded when it was installed. */
export interface GjcInstallRecord {
	/** The folder this record was written for. A record copied into another folder proves nothing there. */
	readonly folder: string;
	readonly version: string;
	readonly patches: readonly string[];
	/** The patch receipt, or null when this version has no patches. */
	readonly digest: string | null;
	/** True when the folder was installed beside an existing one of the same version. */
	readonly repaired: boolean;
}

function parseRecord(value: unknown, folder: string): GjcInstallRecord | undefined {
	const record = value as Partial<GjcInstallRecord> | null;
	if (
		typeof record !== "object" ||
		record === null ||
		record.folder !== folder ||
		typeof record.version !== "string" ||
		typeof record.repaired !== "boolean" ||
		!Array.isArray(record.patches) ||
		!record.patches.every((name) => typeof name === "string") ||
		(record.patches.length === 0 ? record.digest !== null : typeof record.digest !== "string")
	)
		return undefined;
	return record as GjcInstallRecord;
}

/** One line for the owner on the gjc copy that `gjc/current` names. Missing facts are unknown, never official. */
export function describeGjcCopy(home: string): string {
	const prefix = `gjc copy in use for ${home}:`;
	let folder: string;
	let record: GjcInstallRecord | undefined;
	try {
		const dir = realpathSync(homeLayout(home).gjcCurrent);
		folder = basename(dir);
		try {
			record = parseRecord(JSON.parse(readFileSync(join(dir, GJC_INSTALL_RECORD), "utf8")), folder);
		} catch {
			record = undefined;
		}
	} catch {
		return `${prefix} unknown. gjc/current does not name a folder.`;
	}
	if (record === undefined)
		return `${prefix} unknown. gjc/${folder} has no valid install record, so its version and patches are not confirmed.`;
	const patches =
		record.patches.length === 0
			? "without patches"
			: `with our patches ${record.patches.join(", ")} (set ${record.digest?.slice(0, 8)})`;
	return `${prefix} official version ${record.version} ${patches}, in the ${record.repaired ? "repaired" : "normal"} folder gjc/${folder}.`;
}
