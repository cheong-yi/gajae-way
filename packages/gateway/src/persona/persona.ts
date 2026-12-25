import { mkdir, realpath, stat, symlink, writeFile } from "node:fs/promises";
import { join } from "node:path";
import firstmateSkill from "./firstmate/SKILL.md" with { type: "text" };
import selfOpsConfig from "./self-ops/config-and-restarts.md" with { type: "text" };
import selfOpsSkill from "./self-ops/SKILL.md" with { type: "text" };
import selfOpsService from "./self-ops/service-control.md" with { type: "text" };
import selfOpsState from "./self-ops/state-inspection.md" with { type: "text" };

const PERSONA_FILES = ["SOUL.md", "USER.md"] as const;

const SELF_OPS_FILES = {
	"SKILL.md": selfOpsSkill,
	"service-control.md": selfOpsService,
	"config-and-restarts.md": selfOpsConfig,
	"state-inspection.md": selfOpsState,
} as const;

const FIRSTMATE_FILES = {
	"SKILL.md": firstmateSkill,
} as const;

async function seedBundledSkill(directory: string, files: Readonly<Record<string, string>>): Promise<void> {
	await mkdir(directory, { recursive: true, mode: 0o700 });
	await Promise.all(
		Object.entries(files).map(async ([name, body]) => {
			try {
				await writeFile(join(directory, name), body, { encoding: "utf8", flag: "wx", mode: 0o600 });
			} catch (error) {
				if ((error as NodeJS.ErrnoException).code !== "EEXIST") throw error;
			}
		}),
	);
}

export const SELF_OPS_PREAMBLE_POINTER = [
	"## Runtime operations",
	"Use `/skill:self-ops` before restarting a service, before editing channel config, or when a reply appears lost.",
	"The full procedures are on demand and are not part of this preamble.",
].join("\n");

export const FIRSTMATE_NOTICE_POINTER =
	"FirstMate assignments use `gajaeway work start --firstmate`, never the ordinary start; `/skill:firstmate` has the rest.";

interface CachedSection {
	mtimeMs: number | null;
	text: string;
}

/** Loads workspace persona documents once per turn, re-reading only changed files. */
export class PersonaLoader {
	readonly #workspace: string;
	readonly #memory: string;
	readonly #sections = new Map<string, CachedSection>();

	constructor(home: string) {
		this.#workspace = join(home, "workspace");
		this.#memory = join(home, "memory");
	}

	async ensureWorkspace(): Promise<void> {
		await Promise.all([
			mkdir(this.#workspace, { recursive: true, mode: 0o700 }),
			mkdir(this.#memory, { recursive: true, mode: 0o700 }),
		]);
		const workspaceMemory = join(this.#workspace, "memory");
		try {
			await symlink("../memory", workspaceMemory, "dir");
		} catch (error) {
			if ((error as NodeJS.ErrnoException).code !== "EEXIST") throw error;
		}
		// The invariant is that the persona's workspace/memory IS the canonical
		// corpus - one tree, one git history - not that it is spelled as a symlink.
		// A deployment where `workspace` itself links to the corpus's parent (live:
		// jip, workspace -> ~/clawd, memory -> ~/clawd/memory) has a real
		// `workspace/memory` directory that resolves to exactly the same place;
		// refusing it as "not a symlink" bricked the box on the 2026-09-06 rollout.
		const [actual, expected] = await Promise.all([realpath(workspaceMemory), realpath(this.#memory)]);
		if (actual !== expected)
			throw new Error(
				`workspace_memory_path_conflict: ${workspaceMemory} resolves to ${actual}, not the canonical memory corpus ${expected}`,
			);
		await Promise.all([
			seedBundledSkill(join(this.#workspace, ".gjc", "skills", "self-ops"), SELF_OPS_FILES),
			seedBundledSkill(join(this.#workspace, ".gjc", "skills", "firstmate"), FIRSTMATE_FILES),
		]);
	}

	async systemPreamble(): Promise<string> {
		const sections = await Promise.all(PERSONA_FILES.map((name) => this.#read(name)));
		return [
			...PERSONA_FILES.map((name, index) => `## ${name}\n${sections[index] ?? ""}`),
			SELF_OPS_PREAMBLE_POINTER,
		].join("\n\n");
	}

	async #read(name: string): Promise<string> {
		const path = join(this.#workspace, name);
		let mtimeMs: number | null = null;
		try {
			mtimeMs = (await stat(path)).mtimeMs;
		} catch (error) {
			if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error;
		}
		const cached = this.#sections.get(name);
		if (cached?.mtimeMs === mtimeMs) return cached.text;
		const text = mtimeMs === null ? "" : await Bun.file(path).text();
		this.#sections.set(name, { mtimeMs, text });
		return text;
	}
}
