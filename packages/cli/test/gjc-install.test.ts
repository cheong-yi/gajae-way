import { expect, test } from "bun:test";
import { createHash } from "node:crypto";
import { existsSync } from "node:fs";
import { access, mkdir, mkdtemp, readdir, readFile, readlink, rename, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { pathToFileURL } from "node:url";
import { homeLayout } from "@gajae-gateway/home";
import {
	flipGjcPin,
	type GjcInstallRunner,
	installPinnedGjc,
	installPinnedGjcWithoutFlip,
	LANE_POLICY_PATH,
} from "../src/gjc-install";

async function combinedDigest(): Promise<string> {
	const laneSwitch = await readFile(
		join(import.meta.dir, "../src/patches/gajae-code/0.23.3-lane-switch.patch"),
		"utf8",
	);
	const noSoul = await readFile(join(import.meta.dir, "../src/patches/gajae-code/0.23.3-no-soul.patch"), "utf8");
	const policy = await readFile(join(import.meta.dir, "../src/patches/gajae-code/gajaeway-lane.ts"), "utf8");
	return createHash("sha256").update(`${laneSwitch}\0${noSoul}\0${policy}`).digest("hex");
}

async function home(): Promise<string> {
	return await mkdtemp(join(tmpdir(), "gajaeway-gjc-install-"));
}

function installRunner(): { runner: GjcInstallRunner; commands: string[][]; cwds: string[] } {
	const commands: string[][] = [];
	const cwds: string[] = [];
	const runner: GjcInstallRunner = async (command, cwd) => {
		commands.push([...command]);
		cwds.push(cwd);
		if (command[0] === "bun") {
			const binDir = join(cwd, "node_modules", ".bin");
			await mkdir(binDir, { recursive: true });
			await writeFile(join(binDir, "gjc"), "gjc shim");
			return { exitCode: 0, stdout: "", stderr: "" };
		}
		if (command[0] === "patch") {
			// The install stages the embedded patch as a real file before applying it.
			await access(command[command.length - 1] ?? "");
			return { exitCode: 0, stdout: "", stderr: "" };
		}
		const packageJson = JSON.parse(await readFile(join(cwd, "package.json"), "utf8")) as {
			dependencies: { "gajae-code": string };
		};
		return { exitCode: 0, stdout: `gjc/${packageJson.dependencies["gajae-code"]}`, stderr: "" };
	};
	return { runner, commands, cwds };
}

test("installPinnedGjc installs in a versioned prefix, verifies it, and flips current", async () => {
	const directory = await home();
	const { runner, commands } = installRunner();
	try {
		const executable = await installPinnedGjc({ home: directory, version: "0.18.8", runner });
		const layout = homeLayout(directory);
		expect(executable).toBe(layout.gjcExecutable());
		expect(await readlink(layout.gjcCurrent)).toBe("0.18.8");
		expect(await readlink(layout.gjcExecutable("0.18.8"))).toBe("../node_modules/.bin/gjc");
		expect(commands[0]).toEqual(["bun", "install", "--production"]);
		expect(commands[1]?.[0]).toMatch(/\/\.staging-[^/]+\/bin\/gjc$/);
		expect(commands[1]?.[1]).toBe("--version");
		expect(commands.every((command) => command[0] !== "patch")).toBe(true);
		expect(await readdir(layout.gjcPrefix)).toContain("0.18.8");
		expect((await readdir(layout.gjcPrefix)).some((entry) => entry.startsWith(".staging-"))).toBe(false);
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("installPinnedGjc applies the 0.23.3 patches after bun install and before verification", async () => {
	const directory = await home();
	const { runner, commands, cwds } = installRunner();
	try {
		await installPinnedGjc({ home: directory, version: "0.23.3", runner });
		const installIndex = commands.findIndex((command) => command[0] === "bun");
		const patchIndexes = commands.flatMap((command, index) => (command[0] === "patch" ? [index] : []));
		const verifyIndex = commands.findIndex((command) => command[1] === "--version");
		expect(installIndex).toBe(0);
		expect(patchIndexes).toHaveLength(2);
		expect(patchIndexes[0]).toBeGreaterThan(installIndex);
		expect(patchIndexes[1]).toBeGreaterThan(patchIndexes[0]);
		expect(verifyIndex).toBeGreaterThan(patchIndexes[1]);
		for (const [position, name] of ["lane-switch", "no-soul"].entries()) {
			const patchIndex = patchIndexes[position];
			expect(commands[patchIndex]).toEqual([
				"patch",
				"--batch",
				"--forward",
				"--fuzz=0",
				"--strip=1",
				"--directory=node_modules/@gajae-code",
				"--input",
				expect.stringMatching(new RegExp(`/\\.gjc-${name}\\.patch$`)),
			]);
			expect(cwds[patchIndex]).toMatch(/\/\.staging-[^/]+$/);
		}
		const layout = homeLayout(directory);
		const installedRoot = await readdir(join(layout.gjcPrefix, "0.23.3"));
		expect(installedRoot).not.toContain(".gjc-lane-switch.patch");
		expect(installedRoot).not.toContain(".gjc-no-soul.patch");
		// The policy module the patched host loads sits beside the session host it was
		// installed for, and the receipt covers every patch and the module together.
		const policyPath = join(
			layout.gjcPrefix,
			"0.23.3",
			"node_modules",
			"@gajae-code",
			"coding-agent",
			"src",
			"sdk",
			"gajaeway-lane.ts",
		);
		const installedPolicy = await readFile(policyPath, "utf8");
		// The policy carries no installed path: the host reports the adapters module
		// relative to its own package at bind time, so the prefix stays relocatable.
		expect(installedPolicy).toBe(
			await readFile(join(import.meta.dir, "../src/patches/gajae-code/gajaeway-lane.ts"), "utf8"),
		);
		expect(installedPolicy).not.toContain(layout.gjcPrefix);
		expect(installedPolicy).not.toContain("__GAJAEWAY_RUNTIME_ADAPTERS__");
		const receipt = await readFile(join(layout.gjcPrefix, "0.23.3", ".lane-switch-patch.sha256"), "utf8");
		expect(receipt).toBe(await combinedDigest());
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("installing into one home and moving it still loads the executor guidance", async () => {
	const first = await home();
	const moved = `${first}-moved`;
	const { runner } = installRunner();
	const saved = {
		policy: process.env.GAJAEWAY_LANE_POLICY,
		switch: process.env.GAJAEWAY_LANE_SWITCH,
	};
	try {
		await installPinnedGjc({ home: first, version: "0.23.3", runner });
		const firstLayout = homeLayout(first);
		const firstAdapters = join(
			firstLayout.gjcPrefix,
			"0.23.3",
			"node_modules",
			"@gajae-code",
			"coding-agent",
			"src",
			"extensibility",
			"gjc-plugins",
			"runtime-adapters.ts",
		);
		await mkdir(dirname(firstAdapters), { recursive: true });
		await writeFile(
			firstAdapters,
			'export async function renderAgentPromptAdditions(input: { cwd: string; agentName: string }) {\n\treturn { appendix: `<gjc-plugin-agent-appendix agent="${input.agentName}">guidance for ${input.cwd}</gjc-plugin-agent-appendix>` };\n}\n',
		);
		await rename(first, moved);
		const layout = homeLayout(moved);
		const policyPath = join(
			layout.gjcPrefix,
			"0.23.3",
			"node_modules",
			"@gajae-code",
			"coding-agent",
			"src",
			"sdk",
			"gajaeway-lane.ts",
		);
		const hostPath = join(
			layout.gjcPrefix,
			"0.23.3",
			"node_modules",
			"@gajae-code",
			"coding-agent",
			"src",
			"session",
			"agent-session.ts",
		);
		// The patched host derives the adapters URL from its own module at bind time.
		const runtimeAdapters = new URL("../extensibility/gjc-plugins/runtime-adapters.ts", pathToFileURL(hostPath)).href;
		process.env.GAJAEWAY_LANE_POLICY = "1";
		process.env.GAJAEWAY_LANE_SWITCH = "1";
		const handlers = new Map<string, Array<(event: any) => unknown>>();
		const steers: any[] = [];
		const pi = {
			on(event: string, handler: (event: any) => unknown) {
				handlers.set(event, [...(handlers.get(event) ?? []), handler]);
			},
			sendMessage() {},
			getActiveTools: () => ["edit", "write", "apply_patch", "ast_edit", "todo_write"],
		};
		const policy = (await import(pathToFileURL(policyPath).href)) as {
			default(pi: unknown): Promise<void>;
		};
		await policy.default(pi);
		const state = { messages: [] as any[] };
		const agent = {
			state,
			onCompletedTurn: undefined as ((turn: any) => Promise<void>) | undefined,
			steer(message: any) {
				steers.push(message);
				return { admitted: true };
			},
			replaceMessages(messages: any[]) {
				state.messages = messages;
			},
			removeQueuedMessages() {},
		};
		const session = {
			agent,
			taskDepth: 0,
			model: { provider: "planner", id: "strong" },
			thinkingLevel: "high",
			credentialSessionId: "cred",
			modelRegistry: {
				async getApiKey() {
					return "key";
				},
			},
			sessionManager: { async flush() {}, getCwd: () => "/workspace" },
			resolveRoleModelWithThinking: () => ({
				model: { provider: "executor", id: "cheap" },
				thinkingLevel: "high",
			}),
			async activateDiscoveredTools(names: string[]) {
				return names;
			},
			isExplicitEmptyToolSelection: () => false,
			async setModelTemporary() {},
			async abort() {},
		};
		let bound = false;
		for (const handler of handlers.get("gajaeway_lane_bind") ?? [])
			await handler({
				session,
				runtimeAdapters,
				bound: () => {
					bound = true;
				},
			});
		expect(bound).toBe(true);
		if (!agent.onCompletedTurn) throw new Error("the moved lane installed no completed-turn hook");
		await agent.onCompletedTurn({
			message: { role: "assistant" },
			toolResults: [{ toolName: "todo_write", isError: false }],
			messages: [],
		});
		await agent.onCompletedTurn({
			message: { role: "assistant" },
			toolResults: [{ toolName: "edit", isError: false }],
			messages: [],
		});
		const checklist = steers.find((message) => message.customType === "prewalk-checklist");
		expect(checklist?.content).toContain("guidance for /workspace");
	} finally {
		if (saved.policy === undefined) delete process.env.GAJAEWAY_LANE_POLICY;
		else process.env.GAJAEWAY_LANE_POLICY = saved.policy;
		if (saved.switch === undefined) delete process.env.GAJAEWAY_LANE_SWITCH;
		else process.env.GAJAEWAY_LANE_SWITCH = saved.switch;
		await rm(first, { recursive: true, force: true });
		await rm(moved, { recursive: true, force: true });
	}
});

test("the embedded 0.23.3 patches apply to pristine sources with GNU patch --fuzz=0", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-lane-switch-"));
	const source =
		process.env.GAJAEWAY_GJC_0_23_3_PRISTINE ??
		"/home/cheongnet/gajaeway/verify-scratch/gjc-lane-switch-0.23.3-pristine";
	try {
		const version = Bun.spawnSync(["patch", "--version"], { stdout: "pipe", stderr: "pipe" });
		expect(version.stdout.toString()).toContain("GNU patch");
		const installed = [
			"agent-core/src/agent-loop.ts",
			"agent-core/src/agent.ts",
			"agent-core/src/types.ts",
			"coding-agent/src/extensibility/extensions/types.ts",
			"coding-agent/src/session/agent-session.ts",
			"coding-agent/src/sdk/session.ts",
			"coding-agent/src/prompts/system/system-prompt.md",
		];
		if (!existsSync(join(source, installed[0]!))) {
			throw new Error(
				`missing pristine GJC 0.23.3 sources at ${source}; create them with .gjc/skills/verify-firstmate/scripts/gjc-pristine.sh 0.23.3 ${source} or set GAJAEWAY_GJC_0_23_3_PRISTINE`,
			);
		}
		for (const relative of installed) {
			const destination = join(directory, "node_modules", "@gajae-code", relative);
			await mkdir(dirname(destination), { recursive: true });
			await writeFile(destination, await readFile(join(source, relative)));
		}
		for (const name of ["lane-switch", "no-soul"]) {
			const patchPath = join(directory, `0.23.3-${name}.patch`);
			await writeFile(
				patchPath,
				await readFile(join(import.meta.dir, `../src/patches/gajae-code/0.23.3-${name}.patch`), "utf8"),
			);
			const child = Bun.spawn(
				[
					"patch",
					"--batch",
					"--forward",
					"--fuzz=0",
					"--strip=1",
					"--directory=node_modules/@gajae-code",
					"--input",
					patchPath,
				],
				{ cwd: directory, stdin: "ignore", stdout: "pipe", stderr: "pipe" },
			);
			const [stdout, stderr, exitCode] = await Promise.all([
				new Response(child.stdout).text(),
				new Response(child.stderr).text(),
				child.exited,
			]);
			expect(exitCode, `${stdout}\n${stderr}`).toBe(0);
		}
		const prompt = await readFile(
			join(directory, "node_modules", "@gajae-code", "coding-agent", "src", "prompts", "system", "system-prompt.md"),
			"utf8",
		);
		expect(prompt).not.toContain("<soul>");
		expect(prompt).not.toContain("</soul>");
		expect(prompt).not.toContain("Absolute Obedience");
		expect(prompt).not.toContain("Guardrails? None");
		expect(prompt.endsWith("</gajae-code-system-prompt>\n")).toBe(true);
		const session = await readFile(
			join(directory, "node_modules", "@gajae-code", "coding-agent", "src", "session", "agent-session.ts"),
			"utf8",
		);
		// The policy moved out of the patch: the core keeps only the two loop hooks,
		// the fixed module path, the bind seam and the marker metadata.
		expect(session).not.toContain("installLaneModelSwitch");
		expect(session).not.toContain("activateLaneModelSwitchTools");
		expect(session).toContain('type: "gajaeway_lane_bind"');
		expect(session).toContain('process.env.GAJAEWAY_LANE_POLICY !== "1"');
		// The producer maps known session transitions to fixed codes, never free text.
		expect(session).toContain('"auto-compaction": "agent_busy_auto-compaction"');
		expect(session).toContain('"switch-session": "agent_busy_switch-session"');
		expect(session).not.toContain("replace(/[^A-Za-z0-9._-]+/g");
		// The switch's marker, with the executor's thinking level, reaches the shared-session model_change.
		expect(session).toContain(
			'options?.persistAsSessionDefault ? "default" : "temporary",\n\t\t\t\toptions?.metadata,',
		);
		expect(session).toContain("metadata?: { reason?: string; thinkingLevel?: string | null };");
		const factory = await readFile(
			join(directory, "node_modules", "@gajae-code", "coding-agent", "src", "sdk", "session.ts"),
			"utf8",
		);
		expect(factory).toContain('process.env.GAJAEWAY_LANE_POLICY === "1"');
		expect(factory).toContain('path.join(import.meta.dir, "gajaeway-lane.ts")');
		expect(factory).toContain("await session.workflowGateToolRestoration;\n\t\tawait session.bindLanePolicy();\n");
		const loop = await readFile(
			join(directory, "node_modules", "@gajae-code", "agent-core", "src", "agent-loop.ts"),
			"utf8",
		);
		expect(loop).toContain("const liveModel = config.getModel?.();");
		expect(loop).toContain(
			"await config.onCompletedTurn({ message, toolResults, messages: currentContext.messages });",
		);
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("a lane-switch patch that does not apply cleanly fails", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-lane-switch-"));
	try {
		const installed = "coding-agent/src/session/agent-session.ts";
		const destination = join(directory, "node_modules", "@gajae-code", installed);
		await mkdir(dirname(destination), { recursive: true });
		await writeFile(destination, "// tampered source\n");
		const patchPath = join(directory, "0.23.3-lane-switch.patch");
		await writeFile(
			patchPath,
			await readFile(join(import.meta.dir, "../src/patches/gajae-code/0.23.3-lane-switch.patch")),
		);
		const child = Bun.spawn(
			[
				"patch",
				"--batch",
				"--forward",
				"--fuzz=0",
				"--strip=1",
				"--directory=node_modules/@gajae-code",
				"--input",
				patchPath,
			],
			{ cwd: directory, stdin: "ignore", stdout: "pipe", stderr: "pipe" },
		);
		const [stdout, stderr, exitCode] = await Promise.all([
			new Response(child.stdout).text(),
			new Response(child.stderr).text(),
			child.exited,
		]);
		expect(exitCode).not.toBe(0);
		expect(`${stdout}\n${stderr}`).toMatch(/FAILED|No file to patch|can't find file/i);
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("a failed lane-switch patch fails the install before verification and leaves current unchanged", async () => {
	const directory = await home();
	const { runner } = installRunner();
	try {
		const layout = homeLayout(directory);
		await installPinnedGjc({ home: directory, version: "0.18.8", runner });
		const failing = installRunner();
		const patchFails: GjcInstallRunner = async (command, cwd) => {
			const result = await failing.runner(command, cwd);
			return command[0] === "patch" ? { exitCode: 1, stdout: "", stderr: "error: patch does not apply" } : result;
		};
		await expect(installPinnedGjc({ home: directory, version: "0.23.3", runner: patchFails })).rejects.toThrow(
			"error: patch does not apply",
		);
		expect(failing.commands.map((command) => command[0])).toEqual(["bun", "patch"]);
		expect(await readlink(layout.gjcCurrent)).toBe("0.18.8");
		expect((await readdir(layout.gjcPrefix)).sort()).toEqual(["0.18.8", "current"]);
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("a failed second install patch leaves current unchanged and removes staging", async () => {
	const directory = await home();
	const { runner } = installRunner();
	try {
		const layout = homeLayout(directory);
		await installPinnedGjc({ home: directory, version: "0.18.8", runner });
		const failing = installRunner();
		let patches = 0;
		const patchFails: GjcInstallRunner = async (command, cwd) => {
			const result = await failing.runner(command, cwd);
			if (command[0] === "patch" && ++patches === 2)
				return { exitCode: 1, stdout: "", stderr: "error: patch does not apply" };
			return result;
		};
		await expect(installPinnedGjc({ home: directory, version: "0.23.3", runner: patchFails })).rejects.toThrow(
			"error: patch does not apply",
		);
		expect(failing.commands.map((command) => command[0])).toEqual(["bun", "patch", "patch"]);
		expect(await readlink(layout.gjcCurrent)).toBe("0.18.8");
		expect((await readdir(layout.gjcPrefix)).sort()).toEqual(["0.18.8", "current"]);
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("a failed isolated install leaves the active current link unchanged and removes staging", async () => {
	const directory = await home();
	const { runner } = installRunner();
	try {
		const layout = homeLayout(directory);
		await installPinnedGjc({ home: directory, version: "0.18.8", runner });
		const failing: GjcInstallRunner = async () => ({ exitCode: 1, stdout: "", stderr: "registry unavailable" });
		await expect(installPinnedGjc({ home: directory, version: "0.19.0", runner: failing })).rejects.toThrow(
			"registry unavailable",
		);
		expect(await readlink(layout.gjcCurrent)).toBe("0.18.8");
		expect((await readdir(layout.gjcPrefix)).sort()).toEqual(["0.18.8", "current"]);
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("an existing pin with a stale receipt is replaced, not reused", async () => {
	const directory = await home();
	const { runner, commands } = installRunner();
	try {
		const layout = homeLayout(directory);
		await mkdir(join(layout.gjcPrefix, "0.23.3"), { recursive: true });
		await installPinnedGjc({ home: directory, version: "0.23.3", runner });
		// The prefix is rebuilt from the current patch and policy bytes.
		expect(commands.map((command) => command[0])).toEqual(["bun", "patch", "patch", expect.stringMatching(/gjc$/)]);
		expect(await readFile(join(layout.gjcPrefix, "0.23.3", ".lane-switch-patch.sha256"), "utf8")).toBe(
			await combinedDigest(),
		);
		expect(await readdir(join(layout.gjcPrefix, "0.23.3"))).toContain(".lane-switch-patch.sha256");
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

/** An active 0.23.3 whose receipt is missing and whose executable says "old gjc". */
async function activeStalePin(directory: string, runner: GjcInstallRunner) {
	const layout = homeLayout(directory);
	await installPinnedGjc({ home: directory, version: "0.23.3", runner });
	const receipt = join(layout.gjcPrefix, "0.23.3", ".lane-switch-patch.sha256");
	await writeFile(join(layout.gjcPrefix, "0.23.3", "node_modules", ".bin", "gjc"), "old gjc");
	await rm(receipt);
	return { layout, receipt, running: () => readFile(layout.gjcExecutable(), "utf8") };
}

test("replacing the active pin leaves what current runs unchanged until the flip", async () => {
	const directory = await home();
	const { runner } = installRunner();
	try {
		const { layout, receipt, running } = await activeStalePin(directory, runner);
		await installPinnedGjcWithoutFlip({ home: directory, version: "0.23.3", runner });
		expect(await running()).toBe("old gjc");
		expect(existsSync(receipt)).toBe(false);
		// A second install before the flip still leaves it alone.
		await installPinnedGjcWithoutFlip({ home: directory, version: "0.23.3", runner });
		expect(await running()).toBe("old gjc");

		await flipGjcPin({ home: directory, version: "0.23.3" });
		expect(await running()).toBe("gjc shim");
		expect(await readFile(receipt, "utf8")).toBe(await combinedDigest());
		expect((await readdir(layout.gjcPrefix)).sort()).toEqual(["0.23.3", "current"]);
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("a failed replacement of the active pin leaves it running and stages nothing for the flip", async () => {
	const directory = await home();
	const { runner } = installRunner();
	try {
		const { layout, running } = await activeStalePin(directory, runner);
		const failing: GjcInstallRunner = async () => ({ exitCode: 1, stdout: "", stderr: "registry unavailable" });
		await expect(installPinnedGjcWithoutFlip({ home: directory, version: "0.23.3", runner: failing })).rejects.toThrow(
			"registry unavailable",
		);
		await flipGjcPin({ home: directory, version: "0.23.3" });
		expect(await running()).toBe("old gjc");
		expect((await readdir(layout.gjcPrefix)).sort()).toEqual(["0.23.3", "current"]);
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("the flip does not put a staged replacement over a pin that became current", async () => {
	const directory = await home();
	const { runner } = installRunner();
	try {
		const { layout, receipt, running } = await activeStalePin(directory, runner);
		await installPinnedGjcWithoutFlip({ home: directory, version: "0.23.3", runner });
		// Another tool installs a current prefix in place before the flip runs.
		await writeFile(join(layout.gjcPrefix, "0.23.3", "node_modules", ".bin", "gjc"), "newer gjc");
		await writeFile(receipt, await combinedDigest());
		await flipGjcPin({ home: directory, version: "0.23.3" });
		expect(await running()).toBe("newer gjc");
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("stale staging dirs from a killed install are removed", async () => {
	const directory = await home();
	const { runner } = installRunner();
	try {
		const layout = homeLayout(directory);
		await mkdir(layout.gjcPrefix, { recursive: true });
		await mkdir(join(layout.gjcPrefix, ".staging-stale"), { recursive: true });
		await writeFile(join(layout.gjcPrefix, ".staging-stale", "partial"), "x");
		await installPinnedGjc({ home: directory, version: "0.18.8", runner });
		const entries = await readdir(layout.gjcPrefix);
		expect(entries).not.toContain(".staging-stale");
		expect(entries).toContain("0.18.8");
		expect(entries).toContain("current");
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("an aside left without its version dir is restored, not reclaimed", async () => {
	const directory = await home();
	try {
		const layout = homeLayout(directory);
		const asideName = ".replacing-0.18.8-11111111-1111-1111-1111-111111111111";
		const aside = join(layout.gjcPrefix, asideName);
		await mkdir(join(aside, "bin"), { recursive: true });
		await writeFile(join(aside, "marker"), "old-copy");
		await writeFile(join(aside, "bin", "gjc"), "old");
		const runner: GjcInstallRunner = async (command) => ({
			exitCode: 0,
			stdout: command[1] === "--version" ? "gjc/0.18.8" : "",
			stderr: "",
		});
		await installPinnedGjc({ home: directory, version: "0.18.8", runner });
		expect(await readFile(join(layout.gjcPrefix, "0.18.8", "marker"), "utf8")).toBe("old-copy");
		const entries = await readdir(layout.gjcPrefix);
		expect(entries).not.toContain(asideName);
		expect(entries).toContain("0.18.8");
		expect(entries).toContain("current");
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("a versioned aside survives installs of other versions and is restored by its own", async () => {
	const directory = await home();
	const { runner } = installRunner();
	try {
		const layout = homeLayout(directory);
		const existing = join(layout.gjcPrefix, "0.18.8");
		await mkdir(join(existing, "bin"), { recursive: true });
		await writeFile(join(existing, "bin", "gjc"), "existing");
		await writeFile(join(existing, "package.json"), '{"dependencies":{"gajae-code":"0.18.8"}}\n');
		const asideName = ".replacing-0.23.3-22222222-2222-2222-2222-222222222222";
		const aside = join(layout.gjcPrefix, asideName);
		await mkdir(join(aside, "bin"), { recursive: true });
		await writeFile(join(aside, "marker"), "old-copy");
		await writeFile(join(aside, "bin", "gjc"), "old");
		await writeFile(join(aside, ".lane-switch-patch.sha256"), await combinedDigest());
		await writeFile(join(aside, "package.json"), '{"dependencies":{"gajae-code":"0.23.3"}}\n');

		await installPinnedGjc({ home: directory, version: "0.18.8", runner });
		expect(await readFile(join(aside, "marker"), "utf8")).toBe("old-copy");
		expect((await readdir(layout.gjcPrefix)).includes("0.23.3")).toBe(false);

		await installPinnedGjc({ home: directory, version: "0.19.0", runner });
		expect(await readFile(join(aside, "marker"), "utf8")).toBe("old-copy");
		expect((await readdir(layout.gjcPrefix)).includes("0.23.3")).toBe(false);

		// Pruning old versions leaves the foreign aside alone.
		await installPinnedGjc({ home: directory, version: "0.20.0", runner });
		expect(await readFile(join(aside, "marker"), "utf8")).toBe("old-copy");
		expect((await readdir(layout.gjcPrefix)).includes("0.18.8")).toBe(false);

		await installPinnedGjc({ home: directory, version: "0.23.3", runner });
		expect(await readFile(join(layout.gjcPrefix, "0.23.3", "marker"), "utf8")).toBe("old-copy");
		expect((await readdir(layout.gjcPrefix)).includes(asideName)).toBe(false);
		expect(await readlink(layout.gjcCurrent)).toBe("0.23.3");
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("a failed place restores the replaced version dir", async () => {
	const directory = await home();
	const { runner: baseRunner } = installRunner();
	try {
		const layout = homeLayout(directory);
		await mkdir(join(layout.gjcPrefix, "0.23.3"), { recursive: true });
		await writeFile(join(layout.gjcPrefix, "0.23.3", "marker"), "old-copy");
		const runner: GjcInstallRunner = async (command, cwd) => {
			if (command[1] === "--version") {
				await rm(cwd, { recursive: true, force: true });
				return { exitCode: 0, stdout: "gjc/0.23.3", stderr: "" };
			}
			return await baseRunner(command, cwd);
		};
		await expect(installPinnedGjc({ home: directory, version: "0.23.3", runner })).rejects.toThrow();
		expect(await readFile(join(layout.gjcPrefix, "0.23.3", "marker"), "utf8")).toBe("old-copy");
		const entries = await readdir(layout.gjcPrefix);
		expect(entries.filter((name) => name.startsWith(".replacing-"))).toEqual([]);
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("reclaim removes an aside only when the version dir carries the current receipt", async () => {
	const directory = await home();
	try {
		const layout = homeLayout(directory);
		const versionDir = join(layout.gjcPrefix, "0.23.3");
		await mkdir(join(versionDir, "bin"), { recursive: true });
		await writeFile(join(versionDir, ".lane-switch-patch.sha256"), await combinedDigest());
		await writeFile(join(versionDir, "bin", "gjc"), "good");
		await mkdir(dirname(join(versionDir, LANE_POLICY_PATH)), { recursive: true });
		await writeFile(
			join(versionDir, LANE_POLICY_PATH),
			await readFile(join(import.meta.dir, "../src/patches/gajae-code/gajaeway-lane.ts"), "utf8"),
		);
		const asideName = ".replacing-0.23.3-33333333-3333-3333-3333-333333333333";
		const aside = join(layout.gjcPrefix, asideName);
		await mkdir(aside, { recursive: true });
		await writeFile(join(aside, "marker"), "old");
		const runner: GjcInstallRunner = async (command) => ({
			exitCode: 0,
			stdout: command[1] === "--version" ? "gjc/0.23.3" : "",
			stderr: "",
		});
		await installPinnedGjc({ home: directory, version: "0.23.3", runner });
		const entries = await readdir(layout.gjcPrefix);
		expect(entries).not.toContain(asideName);
		expect(entries).toContain("0.23.3");
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

for (const [damage, breakInstall] of [
	["has no executable", (dir: string) => rm(join(dir, "bin"), { recursive: true })],
	["has no lane policy", (dir: string) => rm(join(dir, LANE_POLICY_PATH))],
	["has another lane policy", (dir: string) => writeFile(join(dir, LANE_POLICY_PATH), "other policy")],
	[
		"reports another version",
		(dir: string) => writeFile(join(dir, "package.json"), '{"dependencies":{"gajae-code":"0.18.8"}}'),
	],
] as const) {
	test(`reclaim keeps an aside when the version dir has the current receipt but ${damage}`, async () => {
		const directory = await home();
		const { runner } = installRunner();
		try {
			const layout = homeLayout(directory);
			await installPinnedGjc({ home: directory, version: "0.23.3", runner });
			const aside = join(layout.gjcPrefix, ".replacing-0.23.3-66666666-6666-6666-6666-666666666666");
			await mkdir(aside);
			await writeFile(join(aside, "marker"), "aside");
			await breakInstall(join(layout.gjcPrefix, "0.23.3"));
			await installPinnedGjcWithoutFlip({ home: directory, version: "0.23.3", runner }).catch(() => undefined);
			expect(await readFile(join(aside, "marker"), "utf8")).toBe("aside");
		} finally {
			await rm(directory, { recursive: true, force: true });
		}
	});
}

test("reclaim keeps an aside when the version dir lacks the current receipt", async () => {
	const directory = await home();
	try {
		const layout = homeLayout(directory);
		const versionDir = join(layout.gjcPrefix, "0.23.3");
		await mkdir(versionDir, { recursive: true });
		await writeFile(join(versionDir, "marker"), "stale");
		const aside = join(layout.gjcPrefix, ".replacing-0.23.3-44444444-4444-4444-4444-444444444444");
		await mkdir(aside, { recursive: true });
		await writeFile(join(aside, "marker"), "aside");
		const failing: GjcInstallRunner = async () => ({ exitCode: 1, stdout: "", stderr: "registry unavailable" });
		await expect(installPinnedGjc({ home: directory, version: "0.23.3", runner: failing })).rejects.toThrow();
		expect(await readFile(join(aside, "marker"), "utf8")).toBe("aside");
		expect(await readFile(join(layout.gjcPrefix, "0.23.3", "marker"), "utf8")).toBe("stale");
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("reclaim keeps a versioned aside when no patch exists for that version", async () => {
	const directory = await home();
	const { runner } = installRunner();
	try {
		const layout = homeLayout(directory);
		const existing = join(layout.gjcPrefix, "0.18.8");
		await mkdir(join(existing, "bin"), { recursive: true });
		await writeFile(join(existing, "bin", "gjc"), "existing");
		await writeFile(join(existing, "package.json"), '{"dependencies":{"gajae-code":"0.18.8"}}\n');
		const aside = join(layout.gjcPrefix, ".replacing-0.18.8-55555555-5555-5555-5555-555555555555");
		await mkdir(aside, { recursive: true });
		await writeFile(join(aside, "marker"), "aside");
		await installPinnedGjc({ home: directory, version: "0.18.8", runner });
		expect(await readFile(join(aside, "marker"), "utf8")).toBe("aside");
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("reclaim leaves a legacy unversioned aside untouched", async () => {
	const directory = await home();
	const { runner } = installRunner();
	try {
		const layout = homeLayout(directory);
		await mkdir(join(layout.gjcPrefix, ".replacing-legacy"), { recursive: true });
		await writeFile(join(layout.gjcPrefix, ".replacing-legacy", "marker"), "legacy");
		await installPinnedGjc({ home: directory, version: "0.18.8", runner });
		expect(await readFile(join(layout.gjcPrefix, ".replacing-legacy", "marker"), "utf8")).toBe("legacy");
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("reclaim does not claim the aside of a version that 0.23.3 prefixes", async () => {
	const directory = await home();
	const { runner } = installRunner();
	try {
		const layout = homeLayout(directory);
		const rcAside = join(layout.gjcPrefix, ".replacing-0.23.3-rc.1-55555555-5555-5555-5555-555555555555");
		await mkdir(rcAside, { recursive: true });
		await writeFile(join(rcAside, "marker"), "rc");
		// gjc/0.23.3 is missing: the rc aside must not be renamed onto it.
		await installPinnedGjc({ home: directory, version: "0.23.3", runner });
		expect(await readFile(join(rcAside, "marker"), "utf8")).toBe("rc");
		await expect(access(join(layout.gjcPrefix, "0.23.3", "marker"))).rejects.toThrow();
		// gjc/0.23.3 now carries the current receipt: the rc aside must not be deleted.
		await installPinnedGjc({ home: directory, version: "0.23.3", runner });
		expect(await readFile(join(rcAside, "marker"), "utf8")).toBe("rc");
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("a failed reinstall of a stale pin keeps the old prefix in place", async () => {
	const directory = await home();
	try {
		const layout = homeLayout(directory);
		await mkdir(join(layout.gjcPrefix, "0.23.3"), { recursive: true });
		await writeFile(join(layout.gjcPrefix, "0.23.3", "marker"), "old");
		const failing: GjcInstallRunner = async () => ({ exitCode: 1, stdout: "", stderr: "registry unavailable" });
		await expect(installPinnedGjc({ home: directory, version: "0.23.3", runner: failing })).rejects.toThrow(
			"registry unavailable",
		);
		expect(await readFile(join(layout.gjcPrefix, "0.23.3", "marker"), "utf8")).toBe("old");
		expect((await readdir(layout.gjcPrefix)).filter((name) => name.startsWith(".staging-"))).toEqual([]);
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("an existing patched pin verifies without applying the patch twice", async () => {
	const directory = await home();
	const { runner, commands } = installRunner();
	try {
		await installPinnedGjc({ home: directory, version: "0.23.3", runner });
		commands.length = 0;
		await installPinnedGjc({ home: directory, version: "0.23.3", runner });
		expect(commands).toHaveLength(1);
		expect(commands[0]?.[1]).toBe("--version");
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("installPinnedGjc prunes old versions while retaining current and its predecessor", async () => {
	const directory = await home();
	const { runner } = installRunner();
	try {
		for (const version of ["0.18.8", "0.19.0", "0.23.3"]) await installPinnedGjc({ home: directory, version, runner });
		const layout = homeLayout(directory);
		expect(await readlink(layout.gjcCurrent)).toBe("0.23.3");
		expect((await readdir(layout.gjcPrefix)).sort()).toEqual(["0.19.0", "0.23.3", "current"]);
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("the gateway's GJC pin carries the install patches, and installing the pin applies them", async () => {
	// A renewal that takes upstream's newer pin without porting the patch fails here.
	const manifest = JSON.parse(await readFile(join(import.meta.dir, "../../gateway/package.json"), "utf8")) as {
		gjc: { version: string };
	};
	const pin = manifest.gjc.version;
	expect((await readdir(join(import.meta.dir, "../src/patches/gajae-code"))).sort()).toEqual([
		`${pin}-lane-switch.patch`,
		`${pin}-no-soul.patch`,
		"gajaeway-lane.ts",
	]);
	const directory = await home();
	const { runner, commands } = installRunner();
	try {
		await installPinnedGjc({ home: directory, version: pin, runner });
		expect(commands.some((command) => command[0] === "patch")).toBe(true);
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});
