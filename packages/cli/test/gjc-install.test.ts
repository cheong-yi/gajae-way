import { expect, test } from "bun:test";
import { createHash } from "node:crypto";
import { existsSync } from "node:fs";
import {
	access,
	lutimes,
	mkdir,
	mkdtemp,
	readdir,
	readFile,
	readlink,
	rename,
	rm,
	stat,
	symlink,
	writeFile,
} from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { pathToFileURL } from "node:url";
import { acquireLease, homeLayout } from "@gajae-gateway/home";
import {
	describeGjcCopy,
	flipGjcPin,
	type GjcInstallRunner,
	installPinnedGjc,
	installPinnedGjcWithoutFlip,
	LANE_POLICY_PATH,
} from "../src/gjc-install";

async function combinedDigest(): Promise<string> {
	const laneSwitch = await readFile(
		join(import.meta.dir, "../src/patches/gajae-code/0.24.1-lane-switch.patch"),
		"utf8",
	);
	const noSoul = await readFile(join(import.meta.dir, "../src/patches/gajae-code/0.24.1-no-soul.patch"), "utf8");
	const maintenanceScope = await readFile(
		join(import.meta.dir, "../src/patches/gajae-code/0.24.1-maintenance-scope.patch"),
		"utf8",
	);
	const oauthToolAdmission = await readFile(
		join(import.meta.dir, "../src/patches/gajae-code/0.24.1-oauth-tool-admission.patch"),
		"utf8",
	);
	const awaitHold = await readFile(join(import.meta.dir, "../src/patches/gajae-code/0.24.1-await-hold.patch"), "utf8");
	const switchedTurnError = await readFile(
		join(import.meta.dir, "../src/patches/gajae-code/0.24.1-switched-turn-error.patch"),
		"utf8",
	);
	const policy = await readFile(join(import.meta.dir, "../src/patches/gajae-code/gajaeway-lane.ts"), "utf8");
	return createHash("sha256")
		.update(
			`${laneSwitch}\0${noSoul}\0${maintenanceScope}\0${oauthToolAdmission}\0${awaitHold}\0${switchedTurnError}\0${policy}`,
		)
		.digest("hex");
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
		// This build has no patches for that version, so it cannot confirm the copy.
		expect(describeGjcCopy(directory)).toContain("names gjc/0.18.8: unknown.");
		expect((await readdir(layout.gjcPrefix)).some((entry) => entry.startsWith(".staging-"))).toBe(false);
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("installPinnedGjc applies the 0.24.1 patches after bun install and before verification", async () => {
	const directory = await home();
	const { runner, commands, cwds } = installRunner();
	try {
		await installPinnedGjc({ home: directory, version: "0.24.1", runner });
		const installIndex = commands.findIndex((command) => command[0] === "bun");
		const patchIndexes = commands.flatMap((command, index) => (command[0] === "patch" ? [index] : []));
		const verifyIndex = commands.findIndex((command) => command[1] === "--version");
		expect(installIndex).toBe(0);
		expect(patchIndexes).toHaveLength(6);
		expect(patchIndexes[0]).toBeGreaterThan(installIndex);
		expect(patchIndexes[1]).toBeGreaterThan(patchIndexes[0]);
		expect(patchIndexes[2]).toBeGreaterThan(patchIndexes[1]);
		expect(patchIndexes[3]).toBeGreaterThan(patchIndexes[2]);
		expect(patchIndexes[4]).toBeGreaterThan(patchIndexes[3]);
		expect(patchIndexes[5]).toBeGreaterThan(patchIndexes[4]);
		expect(verifyIndex).toBeGreaterThan(patchIndexes[5]);
		for (const [position, name] of [
			"lane-switch",
			"no-soul",
			"maintenance-scope",
			"oauth-tool-admission",
			"await-hold",
			"switched-turn-error",
		].entries()) {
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
		const installedRoot = await readdir(join(layout.gjcPrefix, "0.24.1"));
		expect(installedRoot).not.toContain(".gjc-lane-switch.patch");
		expect(installedRoot).not.toContain(".gjc-no-soul.patch");
		expect(installedRoot).not.toContain(".gjc-maintenance-scope.patch");
		expect(installedRoot).not.toContain(".gjc-oauth-tool-admission.patch");
		expect(installedRoot).not.toContain(".gjc-await-hold.patch");
		expect(installedRoot).not.toContain(".gjc-switched-turn-error.patch");
		// The policy module the patched host loads sits beside the session host it was
		// installed for, and the receipt covers every patch and the module together.
		const policyPath = join(
			layout.gjcPrefix,
			"0.24.1",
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
		const receipt = await readFile(join(layout.gjcPrefix, "0.24.1", ".lane-switch-patch.sha256"), "utf8");
		expect(receipt).toBe(await combinedDigest());
		expect(describeGjcCopy(directory)).toBe(
			`gjc/current in ${directory} names the normal folder gjc/0.24.1: official version 0.24.1 with our patches lane-switch, no-soul, maintenance-scope, oauth-tool-admission, await-hold, switched-turn-error (set ${receipt.slice(0, 8)}).`,
		);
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
		await installPinnedGjc({ home: first, version: "0.24.1", runner });
		const firstLayout = homeLayout(first);
		const firstAdapters = join(
			firstLayout.gjcPrefix,
			"0.24.1",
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
			"0.24.1",
			"node_modules",
			"@gajae-code",
			"coding-agent",
			"src",
			"sdk",
			"gajaeway-lane.ts",
		);
		const hostPath = join(
			layout.gjcPrefix,
			"0.24.1",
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

test("the embedded 0.24.1 patches apply to pristine sources with GNU patch --fuzz=0", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-lane-switch-"));
	const source =
		process.env.GAJAEWAY_GJC_0_24_1_PRISTINE ??
		"/home/cheongnet/gajaeway/verify-scratch/gjc-lane-switch-0.24.1-pristine";
	try {
		const version = Bun.spawnSync(["patch", "--version"], { stdout: "pipe", stderr: "pipe" });
		expect(version.stdout.toString()).toContain("GNU patch");
		const installed = [
			"agent-core/src/agent-loop.ts",
			"agent-core/src/agent.ts",
			"agent-core/src/types.ts",
			"ai/src/providers/anthropic.ts",
			"ai/src/types.ts",
			"coding-agent/src/extensibility/extensions/types.ts",
			"coding-agent/src/session/agent-session.ts",
			"coding-agent/src/sdk/bus/index.ts",
			"coding-agent/src/sdk/session.ts",
			"coding-agent/src/prompts/system/system-prompt.md",
		];
		if (installed.some((relative) => !existsSync(join(source, relative)))) {
			throw new Error(
				`missing pristine GJC 0.24.1 sources at ${source}; create them with .gjc/skills/verify-firstmate/scripts/gjc-pristine.sh 0.24.1 ${source} or set GAJAEWAY_GJC_0_24_1_PRISTINE`,
			);
		}
		for (const relative of installed) {
			const destination = join(directory, "node_modules", "@gajae-code", relative);
			await mkdir(dirname(destination), { recursive: true });
			await writeFile(destination, await readFile(join(source, relative)));
		}
		for (const name of [
			"lane-switch",
			"no-soul",
			"maintenance-scope",
			"oauth-tool-admission",
			"await-hold",
			"switched-turn-error",
		]) {
			const patchPath = join(directory, `0.24.1-${name}.patch`);
			await writeFile(
				patchPath,
				await readFile(join(import.meta.dir, `../src/patches/gajae-code/0.24.1-${name}.patch`), "utf8"),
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
		// A chain cut to one model during a managed run ends with the provider's error, before the retry path that answers `false`.
		expect(session).toMatch(
			/chain\.entries\.length < 2\) \{\n\t{3}return this\.#managedFallbackExhaustionDecision\([^;]+;\n\t{2}\}\n\t{2}return this\.#handleRetryableError\(/,
		);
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
		const patchPath = join(directory, "0.24.1-lane-switch.patch");
		await writeFile(
			patchPath,
			await readFile(join(import.meta.dir, "../src/patches/gajae-code/0.24.1-lane-switch.patch")),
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
		await expect(installPinnedGjc({ home: directory, version: "0.24.1", runner: patchFails })).rejects.toThrow(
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
		await expect(installPinnedGjc({ home: directory, version: "0.24.1", runner: patchFails })).rejects.toThrow(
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

test("an existing pin with a stale receipt is not reused", async () => {
	const directory = await home();
	const { runner, commands } = installRunner();
	try {
		const layout = homeLayout(directory);
		await mkdir(join(layout.gjcPrefix, "0.24.1"), { recursive: true });
		await installPinnedGjc({ home: directory, version: "0.24.1", runner });
		// The prefix is rebuilt from the current patch and policy bytes.
		expect(commands.map((command) => command[0])).toEqual([
			"bun",
			"patch",
			"patch",
			"patch",
			"patch",
			"patch",
			"patch",
			expect.stringMatching(/gjc$/),
		]);
		expect(await readlink(layout.gjcCurrent)).toMatch(/^0\.24\.1\+[0-9a-f]{8}$/);
		expect(await readFile(join(layout.gjcCurrent, ".lane-switch-patch.sha256"), "utf8")).toBe(await combinedDigest());
		expect(describeGjcCopy(directory)).toContain(
			`names the repaired folder gjc/${await readlink(layout.gjcCurrent)}: official version 0.24.1 `,
		);
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

/** An active 0.24.1 whose receipt is missing and whose executable says "old gjc". */
async function activeStalePin(directory: string, runner: GjcInstallRunner) {
	const layout = homeLayout(directory);
	await installPinnedGjc({ home: directory, version: "0.24.1", runner });
	const receipt = join(layout.gjcPrefix, "0.24.1", ".lane-switch-patch.sha256");
	await writeFile(join(layout.gjcPrefix, "0.24.1", "node_modules", ".bin", "gjc"), "old gjc");
	await rm(receipt);
	return { layout, receipt, running: () => readFile(layout.gjcExecutable(), "utf8") };
}

/** The one install of 0.24.1 published beside the active one. */
async function stagedCopy(prefix: string): Promise<string> {
	const names = (await readdir(prefix)).filter((name) => name.startsWith("0.24.1+"));
	expect(names).toHaveLength(1);
	return names[0]!;
}

test("replacing the active pin moves only the current link, and keeps the old copy", async () => {
	const directory = await home();
	const { runner, commands } = installRunner();
	try {
		const { layout, receipt, running } = await activeStalePin(directory, runner);
		await installPinnedGjcWithoutFlip({ home: directory, version: "0.24.1", runner });
		expect(await running()).toBe("old gjc");
		expect(existsSync(receipt)).toBe(false);
		// A second install before the flip reuses the copy already staged.
		commands.length = 0;
		await installPinnedGjcWithoutFlip({ home: directory, version: "0.24.1", runner });
		expect(commands.map((command) => command[1])).toEqual(["--version"]);
		expect(await running()).toBe("old gjc");

		const staged = await stagedCopy(layout.gjcPrefix);
		const oldDir = await stat(join(layout.gjcPrefix, "0.24.1"));
		expect(await flipGjcPin({ home: directory, version: "0.24.1", runner })).toBe(true);
		expect(await running()).toBe("gjc shim");
		expect(await readlink(layout.gjcCurrent)).toBe(staged);
		expect((await stat(join(layout.gjcPrefix, "0.24.1"))).ino).toBe(oldDir.ino);
		expect(await readFile(layout.gjcExecutable("0.24.1"), "utf8")).toBe("old gjc");
		expect((await readdir(layout.gjcPrefix)).sort()).toEqual(["0.24.1", staged, "current"]);
		// The verified copy that current runs is kept, not reinstalled or flipped again.
		expect(await flipGjcPin({ home: directory, version: "0.24.1", runner })).toBe(false);
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

const outsideFile = async (dir: string, file: string) => {
	const outside = join(dir, "..", ".replacing-0.24.1-66666666-6666-6666-6666-666666666666");
	await mkdir(outside, { recursive: true });
	await rename(join(dir, file), join(outside, "file"));
	await symlink(join(outside, "file"), join(dir, file));
};
for (const [damage, breakInstall] of [
	["has no executable", (dir: string) => rm(join(dir, "bin", "gjc"))],
	["has no lane policy", (dir: string) => rm(join(dir, LANE_POLICY_PATH))],
	["has another lane policy", (dir: string) => writeFile(join(dir, LANE_POLICY_PATH), "other policy")],
	["has another receipt", (dir: string) => writeFile(join(dir, ".lane-switch-patch.sha256"), "other")],
	[
		"reports another version",
		(dir: string) => writeFile(join(dir, "package.json"), '{"dependencies":{"gajae-code":"0.18.8"}}'),
	],
	["runs an executable outside itself", (dir: string) => outsideFile(dir, "node_modules/.bin/gjc")],
	["reads a lane policy outside itself", (dir: string) => outsideFile(dir, LANE_POLICY_PATH)],
	["reads a receipt outside itself", (dir: string) => outsideFile(dir, ".lane-switch-patch.sha256")],
] as const) {
	test(`the flip refuses a staged copy that ${damage}, and the next install repairs it`, async () => {
		const directory = await home();
		const { runner } = installRunner();
		try {
			const { layout, running } = await activeStalePin(directory, runner);
			await installPinnedGjcWithoutFlip({ home: directory, version: "0.24.1", runner });
			const staged = await stagedCopy(layout.gjcPrefix);
			await breakInstall(join(layout.gjcPrefix, staged));
			await expect(flipGjcPin({ home: directory, version: "0.24.1", runner })).rejects.toThrow(staged);
			expect(await readlink(layout.gjcCurrent)).toBe("0.24.1");
			expect(await running()).toBe("old gjc");

			await installPinnedGjcWithoutFlip({ home: directory, version: "0.24.1", runner });
			await flipGjcPin({ home: directory, version: "0.24.1", runner });
			expect(await readlink(layout.gjcCurrent)).not.toBe(staged);
			expect(await running()).toBe("gjc shim");
		} finally {
			await rm(directory, { recursive: true, force: true });
		}
	});
}

test("an install never deletes a copy an older release set aside", async () => {
	const directory = await home();
	const { runner } = installRunner();
	try {
		const layout = homeLayout(directory);
		await installPinnedGjc({ home: directory, version: "0.24.1", runner });
		// The surviving install runs its executable out of the set-aside copy.
		await outsideFile(join(layout.gjcPrefix, "0.24.1"), "node_modules/.bin/gjc");
		await installPinnedGjcWithoutFlip({ home: directory, version: "0.24.1", runner });
		expect(await readFile(layout.gjcExecutable(), "utf8")).toBe("gjc shim");
		await flipGjcPin({ home: directory, version: "0.24.1", runner });
		expect(await readlink(layout.gjcCurrent)).toBe(await stagedCopy(layout.gjcPrefix));
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("an install repairs a home whose current names a missing directory", async () => {
	const directory = await home();
	const { runner } = installRunner();
	try {
		const layout = homeLayout(directory);
		await installPinnedGjc({ home: directory, version: "0.24.1", runner });
		// What an older release left when it was killed between its two renames.
		await rename(
			join(layout.gjcPrefix, "0.24.1"),
			join(layout.gjcPrefix, ".replacing-0.24.1-22222222-2222-2222-2222-222222222222"),
		);
		await installPinnedGjc({ home: directory, version: "0.24.1", runner });
		expect(await readFile(layout.gjcExecutable(), "utf8")).toBe("gjc shim");
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("a failed replacement of the active pin leaves it running, and the flip refuses it", async () => {
	const directory = await home();
	const { runner } = installRunner();
	try {
		const { layout, running } = await activeStalePin(directory, runner);
		const failing: GjcInstallRunner = async () => ({ exitCode: 1, stdout: "", stderr: "registry unavailable" });
		await expect(installPinnedGjcWithoutFlip({ home: directory, version: "0.24.1", runner: failing })).rejects.toThrow(
			"registry unavailable",
		);
		// The only install is the one already running, and it does not verify.
		await expect(flipGjcPin({ home: directory, version: "0.24.1", runner })).rejects.toThrow(
			"no install of gjc 0.24.1 verifies: 0.24.1",
		);
		expect(await running()).toBe("old gjc");
		expect((await readdir(layout.gjcPrefix)).sort()).toEqual(["0.24.1", "current"]);
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("the flip does not put a staged replacement over a pin that became current", async () => {
	const directory = await home();
	const { runner } = installRunner();
	try {
		const { layout, receipt, running } = await activeStalePin(directory, runner);
		await installPinnedGjcWithoutFlip({ home: directory, version: "0.24.1", runner });
		// Another tool installs a current prefix in place before the flip runs.
		await writeFile(join(layout.gjcPrefix, "0.24.1", "node_modules", ".bin", "gjc"), "newer gjc");
		await writeFile(receipt, await combinedDigest());
		await flipGjcPin({ home: directory, version: "0.24.1", runner });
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

test("a failed place restores the replaced version dir", async () => {
	const directory = await home();
	const { runner: baseRunner } = installRunner();
	try {
		const layout = homeLayout(directory);
		await mkdir(join(layout.gjcPrefix, "0.24.1"), { recursive: true });
		await writeFile(join(layout.gjcPrefix, "0.24.1", "marker"), "old-copy");
		const runner: GjcInstallRunner = async (command, cwd) => {
			if (command[1] === "--version") {
				await rm(cwd, { recursive: true, force: true });
				return { exitCode: 0, stdout: "gjc/0.24.1", stderr: "" };
			}
			return await baseRunner(command, cwd);
		};
		await expect(installPinnedGjc({ home: directory, version: "0.24.1", runner })).rejects.toThrow();
		expect(await readFile(join(layout.gjcPrefix, "0.24.1", "marker"), "utf8")).toBe("old-copy");
		const entries = await readdir(layout.gjcPrefix);
		expect(entries.filter((name) => name.startsWith(".replacing-"))).toEqual([]);
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("a failed reinstall of a stale pin keeps the old prefix in place", async () => {
	const directory = await home();
	try {
		const layout = homeLayout(directory);
		await mkdir(join(layout.gjcPrefix, "0.24.1"), { recursive: true });
		await writeFile(join(layout.gjcPrefix, "0.24.1", "marker"), "old");
		const failing: GjcInstallRunner = async () => ({ exitCode: 1, stdout: "", stderr: "registry unavailable" });
		await expect(installPinnedGjc({ home: directory, version: "0.24.1", runner: failing })).rejects.toThrow(
			"registry unavailable",
		);
		expect(await readFile(join(layout.gjcPrefix, "0.24.1", "marker"), "utf8")).toBe("old");
		expect((await readdir(layout.gjcPrefix)).filter((name) => name.startsWith(".staging-"))).toEqual([]);
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("an existing patched pin verifies without applying the patch twice", async () => {
	const directory = await home();
	const { runner, commands } = installRunner();
	try {
		await installPinnedGjc({ home: directory, version: "0.24.1", runner });
		commands.length = 0;
		await installPinnedGjc({ home: directory, version: "0.24.1", runner });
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
		for (const version of ["0.18.8", "0.19.0", "0.24.1"]) await installPinnedGjc({ home: directory, version, runner });
		const layout = homeLayout(directory);
		expect(await readlink(layout.gjcCurrent)).toBe("0.24.1");
		expect((await readdir(layout.gjcPrefix)).sort()).toEqual(["0.19.0", "0.24.1", "current"]);
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

/** A process whose command line names the installed copy, as the broker and its workers do. */
function runFrom(executable: string) {
	return Bun.spawn(["/bin/sh", "-c", "read _; exit", executable], { stdin: "pipe" });
}

test("repairs without a restart keep the copy a broker still runs, and remove it once the broker stopped", async () => {
	const directory = await home();
	const { runner } = installRunner();
	const layout = homeLayout(directory);
	const repair = async () => {
		await rm(join(layout.gjcCurrent, ".lane-switch-patch.sha256"));
		await installPinnedGjc({ home: directory, version: "0.24.1", runner });
	};
	await installPinnedGjc({ home: directory, version: "0.24.1", runner });
	const executable = join(layout.gjcPrefix, "0.24.1", "node_modules", ".bin", "gjc");
	const broker = runFrom(executable);
	try {
		const inode = (await stat(executable)).ino;
		for (let round = 0; round < 4; round++) {
			await repair();
			expect((await stat(executable)).ino).toBe(inode);
		}
		// The copies in between, which nothing runs, do not pile up.
		expect((await readdir(layout.gjcPrefix)).length).toBeLessThanOrEqual(4);
		broker.kill();
		await broker.exited;
		await repair();
		expect(existsSync(executable)).toBe(false);
	} finally {
		broker.kill();
		await broker.exited;
		await rm(directory, { recursive: true, force: true });
	}
});

for (const [when, kept] of [
	["before the last move of current", true],
	["after it", false],
] as const) {
	test(`a process started through current ${when} ${kept ? "keeps" : "does not keep"} the older installs`, async () => {
		const directory = await home();
		const { runner } = installRunner();
		const layout = homeLayout(directory);
		for (const version of ["0.18.8", "0.19.0"]) await installPinnedGjc({ home: directory, version, runner });
		// The link's own time is when current last moved.
		await lutimes(layout.gjcCurrent, new Date(), new Date(Date.now() + (kept ? 60_000 : -60_000)));
		const daemon = runFrom(layout.gjcExecutable());
		try {
			await installPinnedGjc({ home: directory, version: "0.24.1", runner });
			expect(existsSync(join(layout.gjcPrefix, "0.18.8"))).toBe(kept);
		} finally {
			daemon.kill();
			await daemon.exited;
			await rm(directory, { recursive: true, force: true });
		}
	});
}

for (const name of ["broker", "gateway"] as const) {
	test(`a ${name} that has not restarted since current moved keeps every install, one that has does not`, async () => {
		const directory = await home();
		const { runner } = installRunner();
		const { gjcPrefix, gjcCurrent } = homeLayout(directory);
		await installPinnedGjc({ home: directory, version: "0.18.8", runner });
		await Bun.sleep(5);
		const lease = await acquireLease(directory, name);
		// Filesystem mtime is coarse: let the next move of current land clearly after the lease timestamp.
		await Bun.sleep(50);
		try {
			for (const version of ["0.19.0", "0.20.0", "0.21.0"])
				await installPinnedGjc({ home: directory, version, runner });
			expect((await readdir(gjcPrefix)).sort()).toEqual(["0.18.8", "0.19.0", "0.20.0", "0.21.0", "current"]);
			// The restart that never came happens now: the holder is newer than the last move.
			await lutimes(gjcCurrent, new Date(0), new Date(0));
			await installPinnedGjc({ home: directory, version: "0.24.1", runner });
			expect((await readdir(gjcPrefix)).sort()).toEqual(["0.21.0", "0.24.1", "current"]);
		} finally {
			await lease.release();
			await rm(directory, { recursive: true, force: true });
		}
	});
}

test("a flip deletes nothing", async () => {
	const directory = await home();
	const { runner } = installRunner();
	try {
		const { gjcPrefix } = homeLayout(directory);
		for (const version of ["0.18.8", "0.19.0", "0.20.0", "0.21.0"]) {
			await mkdir(join(gjcPrefix, version), { recursive: true });
			await writeFile(join(gjcPrefix, version, "package.json"), `{"dependencies":{"gajae-code":"${version}"}}`);
			await mkdir(join(gjcPrefix, version, "bin"));
			await writeFile(join(gjcPrefix, version, "bin", "gjc"), "gjc shim");
		}
		const before = await readdir(gjcPrefix);
		for (const version of ["0.18.8", "0.21.0", "0.19.0"]) await flipGjcPin({ home: directory, version, runner });
		expect((await readdir(gjcPrefix)).filter((name) => name !== "current").sort()).toEqual(before.sort());
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

for (const name of ["4.0.0", "4.0.0+0a0b0c0d"]) {
	test(`${name} as a link to another version is never a candidate, and the next install works beside it`, async () => {
		const directory = await home();
		const { runner } = installRunner();
		try {
			const layout = homeLayout(directory);
			for (const version of ["1.0.0", "2.0.0"]) await installPinnedGjc({ home: directory, version, runner });
			// The linked copy reports the version that the link is named after.
			await writeFile(join(layout.gjcPrefix, "1.0.0", "package.json"), '{"dependencies":{"gajae-code":"4.0.0"}}');
			await symlink("1.0.0", join(layout.gjcPrefix, name));
			await expect(flipGjcPin({ home: directory, version: "4.0.0", runner })).rejects.toThrow("not installed");
			expect(await readlink(layout.gjcCurrent)).toBe("2.0.0");

			await installPinnedGjc({ home: directory, version: "4.0.0", runner });
			expect(await readFile(layout.gjcExecutable(), "utf8")).toBe("gjc shim");
			expect(await readlink(layout.gjcCurrent)).not.toBe(name);
			expect(await readlink(join(layout.gjcPrefix, name))).toBe("1.0.0");
		} finally {
			await rm(directory, { recursive: true, force: true });
		}
	});
}

test("an install keeps the directory that current reaches through a linked version name", async () => {
	const directory = await home();
	const { runner } = installRunner();
	try {
		const layout = homeLayout(directory);
		await installPinnedGjc({ home: directory, version: "1.0.0", runner });
		await symlink("1.0.0", join(layout.gjcPrefix, "9.0.0"));
		await rm(layout.gjcCurrent);
		await symlink("9.0.0", layout.gjcCurrent);
		for (const version of ["2.0.0", "3.0.0", "4.0.0"])
			await installPinnedGjcWithoutFlip({ home: directory, version, runner });
		expect(await readFile(layout.gjcExecutable(), "utf8")).toBe("gjc shim");
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

for (const listing of ["readable", "unreadable"]) {
	test(`an install with ${listing === "readable" ? "a readable process list removes the unused copy" : "an unreadable process list removes nothing"}`, async () => {
		const directory = await home();
		const { runner } = installRunner();
		try {
			const { gjcPrefix } = homeLayout(directory);
			for (const version of ["0.18.8", "0.19.0"]) await installPinnedGjc({ home: directory, version, runner });
			await mkdir(join(gjcPrefix, "0.17.0"));
			const fakes = join(directory, "fakes");
			await mkdir(fakes);
			if (listing === "unreadable") await writeFile(join(fakes, "ps"), "#!/bin/sh\nexit 1\n", { mode: 0o755 });
			const script = `import { installPinnedGjcWithoutFlip } from ${JSON.stringify(join(import.meta.dir, "../src/gjc-install.ts"))};
await installPinnedGjcWithoutFlip({ home: ${JSON.stringify(directory)}, version: "0.19.0", runner: async () => ({ exitCode: 0, stdout: "gjc/0.19.0", stderr: "" }) });`;
			const child = Bun.spawn([process.execPath, "-e", script], {
				env: { ...process.env, PATH: `${fakes}:${process.env.PATH}` },
				stderr: "pipe",
			});
			expect(await child.exited, await new Response(child.stderr).text()).toBe(0);
			expect(existsSync(join(gjcPrefix, "0.17.0"))).toBe(listing === "unreadable");
		} finally {
			await rm(directory, { recursive: true, force: true });
		}
	});
}

test("the gateway's GJC pin carries the install patches, and installing the pin applies them", async () => {
	// A renewal that takes upstream's newer pin without porting the patch fails here.
	const manifest = JSON.parse(await readFile(join(import.meta.dir, "../../gateway/package.json"), "utf8")) as {
		gjc: { version: string };
	};
	const pin = manifest.gjc.version;
	expect((await readdir(join(import.meta.dir, "../src/patches/gajae-code"))).sort()).toEqual([
		`${pin}-await-hold.patch`,
		`${pin}-lane-switch.patch`,
		`${pin}-maintenance-scope.patch`,
		`${pin}-no-soul.patch`,
		`${pin}-oauth-tool-admission.patch`,
		`${pin}-switched-turn-error.patch`,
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
