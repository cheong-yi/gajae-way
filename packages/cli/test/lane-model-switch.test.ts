import { afterAll, expect, test } from "bun:test";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { pathToFileURL } from "node:url";

const modulePath = "coding-agent/src/session/lane-model-switch.ts";
const patchPath = join(import.meta.dir, "../src/patches/gajae-code/0.22.0-lane-switch.patch");

function extractHunk(patch: string): { count: number; body: string[] } {
	const lines = patch.split("\n");
	const start = lines.findIndex((line) => line === `+++ b/${modulePath}`);
	if (start < 0) throw new Error(`patch has no hunk for ${modulePath}`);
	const header = lines[start + 1] ?? "";
	const match = /^@@ -0,0 \+1,(\d+) @@$/.exec(header);
	if (!match) throw new Error(`unexpected hunk header: ${header}`);
	const body: string[] = [];
	for (const line of lines.slice(start + 2)) {
		if (!line.startsWith("+")) break;
		body.push(line.slice(1));
	}
	return { count: Number(match[1]), body };
}

const patchText = await readFile(patchPath, "utf8");
const hunk = extractHunk(patchText);

/** The added and context lines the patch carries for one file, without the diff markers. */
function patchedLines(path: string): string[] {
	const sections = patchText.split(/^diff --git /m);
	const section = sections.find((candidate) => candidate.startsWith(`a/${path} b/${path}`));
	if (!section) throw new Error(`patch has no section for ${path}`);
	return section
		.split("\n")
		.filter((line) => (line.startsWith("+") || line.startsWith(" ")) && !line.startsWith("+++"))
		.map((line) => line.slice(1));
}
const source = hunk.body.join("\n");
const directory = await mkdtemp(join(tmpdir(), "lane-model-switch-"));
const sourcePath = join(directory, "lane-model-switch.ts");
await writeFile(sourcePath, `${source}\n`);

interface Turn {
	message: { role: string };
	toolResults: any[];
	messages: any[];
}

interface LaneOptions {
	agent: any;
	enabled: boolean;
	resolveExecutor: () => Promise<{ model: any; thinkingLevel?: string } | undefined>;
	waitForPersistence: () => Promise<void>;
	commit: (model: any, thinkingLevel: string | undefined, marker: Marker) => Promise<void>;
	currentModel: () => any;
	currentThinkingLevel: () => string | undefined;
	activeToolNames: () => readonly string[];
	renderExecutorGuidance?: () => Promise<string>;
	notify: (message: string) => void;
	warn: (message: string) => void;
	recordSkip: (reason: string, detail?: string) => Promise<void>;
}

interface Marker {
	reason: string;
	thinkingLevel: string | null;
}

interface LaneModule {
	PREWALK_PLAN: string;
	PREWALK_CONTINUE: string;
	PREWALK_CHECKLIST: string;
	LANE_STARTUP_TOOLS: readonly string[];
	LaneModelSwitchSkip: new (reason: string, message: string) => Error & { reason: string };
	installLaneModelSwitch: (options: LaneOptions) => boolean;
}

const lane = (await import(pathToFileURL(sourcePath).href)) as LaneModule;

afterAll(async () => {
	await rm(directory, { recursive: true, force: true });
});

function planMessage(): any {
	return {
		role: "custom",
		customType: "prewalk-plan",
		content: lane.PREWALK_PLAN,
		display: false,
		attribution: "agent",
		timestamp: 1,
	};
}

function continueMessage(): any {
	return {
		role: "custom",
		customType: "prewalk-continue",
		content: lane.PREWALK_CONTINUE,
		display: false,
		attribution: "agent",
		timestamp: 2,
	};
}

function result(toolName: string, options: { isError?: boolean } = {}): any {
	return {
		role: "toolResult",
		toolName,
		toolCallId: `${toolName}-1`,
		isError: options.isError ?? false,
		timestamp: 3,
	};
}

function customTypes(steers: any[]): string[] {
	return steers.filter((message) => message.role === "custom").map((message) => message.customType);
}

interface HarnessOptions {
	enabled?: boolean;
	model?: any;
	target?: any;
	thinkingLevel?: string;
	currentModel?: () => any;
	currentThinkingLevel?: () => string | undefined;
	resolveExecutor?: () => Promise<{ model: any; thinkingLevel?: string } | undefined>;
	commit?: () => Promise<void>;
	persist?: () => Promise<void>;
	activeToolNames?: readonly string[];
	renderExecutorGuidance?: () => Promise<string>;
	stateMessages?: any[];
	recordSkip?: (reason: string, detail?: string) => Promise<void>;
	steerFailFor?: string;
}

function harness(options: HarnessOptions = {}) {
	const steers: any[] = [];
	const notices: string[] = [];
	const warns: string[] = [];
	const commits: Array<{ model: any; thinkingLevel: string | undefined; marker: Marker }> = [];
	const skips: Array<{ reason: string; detail?: string }> = [];
	const events: string[] = [];
	const steeringQueue: any[] = [];
	const state = { messages: [...(options.stateMessages ?? [])] };
	const agent = {
		state,
		steeringQueue,
		steer(message: any) {
			if (options.steerFailFor !== undefined && message.customType === options.steerFailFor)
				throw new Error("steer refused by the host");
			steeringQueue.push(message);
			steers.push(message);
			events.push(`steer:${message.customType}`);
			return { admitted: true };
		},
		replaceMessages(messages: any[]) {
			state.messages = messages.slice();
			events.push("replaceMessages");
		},
		removeQueuedMessages(predicate: (message: any) => boolean, scope?: string) {
			if (scope !== "followUp") {
				const kept = steeringQueue.filter((message) => !predicate(message));
				steeringQueue.length = 0;
				steeringQueue.push(...kept);
			}
			events.push("removeQueuedMessages");
			return { steering: 0, followUp: 0, total: 0 };
		},
		onCompletedTurn: undefined as ((turn: Turn) => Promise<void>) | undefined,
	};
	const model = options.model ?? { provider: "planner", id: "strong" };
	const target = options.target ?? { provider: "executor", id: "cheap" };
	const thinkingLevel = options.thinkingLevel ?? "high";
	const resolveExecutor = options.resolveExecutor ?? (async () => ({ model: target, thinkingLevel }));
	const commit = options.commit ?? (async () => {});
	lane.installLaneModelSwitch({
		agent,
		enabled: options.enabled ?? true,
		resolveExecutor: async () => {
			events.push("resolve");
			return await resolveExecutor();
		},
		waitForPersistence: async () => {
			events.push("persist");
			await options.persist?.();
		},
		commit: async (committedModel, committedLevel, marker) => {
			events.push("commit");
			commits.push({ model: committedModel, thinkingLevel: committedLevel, marker });
			await commit();
		},
		currentModel: options.currentModel ?? (() => model),
		currentThinkingLevel: options.currentThinkingLevel ?? (() => thinkingLevel),
		activeToolNames: () => options.activeToolNames ?? ["edit", "write", "apply_patch", "ast_edit", "todo_write"],
		renderExecutorGuidance: options.renderExecutorGuidance,
		recordSkip: async (reason, detail) => {
			// The session's own durable entry is the host's; the harness records the call.
			skips.push({ reason, ...(detail === undefined ? {} : { detail }) });
			await options.recordSkip?.(reason, detail);
		},
		notify: (message) => notices.push(message),
		warn: (message) => warns.push(message),
	});
	const start = (toolResults: any[], liveMessages: any[] = []): Promise<void> => {
		if (!agent.onCompletedTurn) return Promise.reject(new Error("the lane installed no completed-turn hook"));
		return agent.onCompletedTurn({ message: { role: "assistant" }, toolResults, messages: liveMessages });
	};
	const end = async (toolResults: any[], liveMessages: any[] = []): Promise<void> => {
		await start(toolResults, liveMessages);
	};
	return { agent, steers, notices, warns, commits, skips, events, steeringQueue, state, target, model, start, end };
}

test("the lane-model-switch hunk header count matches its added lines", () => {
	expect(hunk.count).toBe(hunk.body.length);
	expect(hunk.body[0]?.startsWith("import type {")).toBe(true);
	expect(source).toContain("export const PREWALK_PLAN = ");
	expect(source).toContain("export const PREWALK_CONTINUE = ");
	expect(source).toContain("export const PREWALK_CHECKLIST = ");
});

test("installing the lane never hooks or blocks tool execution", () => {
	const laneRun = harness();
	expect((laneRun.agent as Record<string, unknown>).beforeToolCall).toBeUndefined();
	expect(source).not.toContain("beforeToolCall");
	expect(source).not.toContain("block: true");
	expect(source).not.toContain("EDIT_BLOCK_REASON");
	expect(source).not.toContain("followUp(");
	expect(source).not.toContain("planning phase is complete");
});

test("the plan nudge is steered once and hidden", async () => {
	const laneRun = harness();
	await laneRun.end([result("read")]);
	expect(laneRun.steers).toHaveLength(1);
	const [plan] = laneRun.steers;
	expect(plan.role).toBe("custom");
	expect(plan.customType).toBe("prewalk-plan");
	expect(plan.display).toBe(false);
	expect(plan.attribution).toBe("agent");
	expect(plan.content).toContain("STOP: In NEXT reply, before further exploration, write complete plan.");
	expect(plan.content).toContain("use todo tool to capture 5–9 items");
	expect(plan.content).toContain("Checkpoint, not final answer");
	expect(plan.content).not.toContain("Do not call");

	await laneRun.end([result("read")]);
	expect(customTypes(laneRun.steers)).toEqual(["prewalk-plan"]);
});

test("a continue nudge follows tool results during planning", async () => {
	const laneRun = harness();
	await laneRun.end([result("read")]);
	await laneRun.end([result("read")]);
	expect(customTypes(laneRun.steers)).toEqual(["prewalk-plan"]);

	await laneRun.end([]);
	expect(customTypes(laneRun.steers)).toEqual(["prewalk-plan", "prewalk-continue"]);
	const continued = laneRun.steers[1];
	expect(continued.content).toBe("Continue task now; do not end turn here.");
	expect(continued.display).toBe(false);
	expect(continued.role).toBe("custom");

	await laneRun.end([]);
	expect(customTypes(laneRun.steers)).toEqual(["prewalk-plan", "prewalk-continue"]);
});

test("a text-only planning reply gets the plan nudge, then a continue nudge", async () => {
	const laneRun = harness();
	await laneRun.end([]);
	expect(customTypes(laneRun.steers)).toEqual(["prewalk-plan"]);

	await laneRun.end([]);
	expect(customTypes(laneRun.steers)).toEqual(["prewalk-plan", "prewalk-continue"]);
	expect(laneRun.commits).toHaveLength(0);
});

test("an edit before todo_write never switches the model", async () => {
	const laneRun = harness();
	await laneRun.end([result("edit")]);
	expect(laneRun.commits).toHaveLength(0);
	expect(customTypes(laneRun.steers)).toEqual(["prewalk-plan"]);
	expect(laneRun.events).not.toContain("persist");
});

test("one switch after the first edit batch once todo exists, awaited before the next model call", async () => {
	let releaseCommit!: () => void;
	const commitGate = new Promise<void>((resolve) => {
		releaseCommit = resolve;
	});
	let commitStarted!: () => void;
	const started = new Promise<void>((resolve) => {
		commitStarted = resolve;
	});
	const laneRun = harness({
		commit: async () => {
			commitStarted();
			await commitGate;
		},
	});

	await laneRun.end([result("read")]);
	await laneRun.end([result("todo_write")]);
	const pending = laneRun.start([result("edit")]);
	await started;
	expect(customTypes(laneRun.steers)).not.toContain("prewalk-checklist");
	releaseCommit();
	await pending;

	expect(laneRun.commits).toEqual([
		{
			model: laneRun.target,
			thinkingLevel: "high",
			marker: { reason: "lane_model_switch executor/cheap:high", thinkingLevel: "high" },
		},
	]);
	expect(customTypes(laneRun.steers)).toContain("prewalk-checklist");
	expect(laneRun.events.indexOf("persist")).toBeLessThan(laneRun.events.indexOf("commit"));
	expect(laneRun.events.indexOf("commit")).toBeLessThan(laneRun.events.indexOf("steer:prewalk-checklist"));
	expect(laneRun.warns).toEqual([]);

	await laneRun.end([result("edit")]);
	expect(laneRun.commits).toHaveLength(1);
	expect(customTypes(laneRun.steers).filter((type) => type === "prewalk-checklist")).toHaveLength(1);
});

test("the checklist carries the upstream verification text and is steered once", async () => {
	const laneRun = harness();
	await laneRun.end([result("todo_write")]);
	await laneRun.end([result("write")]);
	const checklists = laneRun.steers.filter((message) => message.customType === "prewalk-checklist");
	expect(checklists).toHaveLength(1);
	expect(checklists[0]?.content).toContain("Before task complete, verify:");
	expect(checklists[0]?.content).toContain("Do not claim task complete until all three checks done.");
	expect(checklists[0]?.display).toBe(false);

	for (const toolName of ["write", "edit", "apply_patch", "ast_edit"]) await laneRun.end([result(toolName)]);
	expect(customTypes(laneRun.steers).filter((type) => type === "prewalk-checklist")).toHaveLength(1);
	expect(laneRun.commits).toHaveLength(1);
});

test("the switch message carries the executor plugin guidance after the checklist", async () => {
	// The renderer is gjc's own, so the test stands in for what it returns for
	// agent "executor": the installed plugin's delimited appendix blocks.
	const guidance = [
		'<gjc-plugin-agent-appendix plugin="practice-role-sets" agent="executor" name="principle-subtract-before-you-add" sha256="abc" authority="appendix-lower-than-agent">',
		"Prefer the smaller change; delete before you add.",
		"</gjc-plugin-agent-appendix>",
	].join("\n");
	const laneRun = harness({ renderExecutorGuidance: async () => guidance });
	await laneRun.end([result("todo_write")]);
	await laneRun.end([result("edit")]);

	const checklists = laneRun.steers.filter((message) => message.customType === "prewalk-checklist");
	expect(checklists).toHaveLength(1);
	const content: string = checklists[0]?.content;
	// Checklist first, then the guidance, in one hidden message.
	expect(content.startsWith(lane.PREWALK_CHECKLIST)).toBe(true);
	expect(content).toBe(`${lane.PREWALK_CHECKLIST}\n\n${guidance}`);
	expect(content.indexOf("Do not claim task complete until all three checks done.")).toBeLessThan(
		content.indexOf("Prefer the smaller change"),
	);
	expect(checklists[0]?.display).toBe(false);
	expect(laneRun.warns).toEqual([]);
	expect(laneRun.commits).toHaveLength(1);
});

test("an executor guidance render failure or empty result injects the checklist alone and still switches", async () => {
	const failing = harness({
		renderExecutorGuidance: async () => {
			throw new Error("hash drift in appendices/executor/principle-model-the-domain.md");
		},
	});
	await failing.end([result("todo_write")]);
	await failing.end([result("edit")]);
	const failed = failing.steers.filter((message) => message.customType === "prewalk-checklist");
	expect(failed).toHaveLength(1);
	expect(failed[0]?.content).toBe(lane.PREWALK_CHECKLIST);
	expect(failing.commits).toHaveLength(1);
	expect(failing.warns).toHaveLength(1);
	expect(failing.warns[0]?.startsWith("lane_model_switch executor guidance failed to render;")).toBe(true);
	// A render failure never retries the switch or reports it as failed.
	expect(failing.warns.some((message) => message.includes("keeping the current model"))).toBe(false);

	const empty = harness({ renderExecutorGuidance: async () => "   \n" });
	await empty.end([result("todo_write")]);
	await empty.end([result("edit")]);
	const blank = empty.steers.filter((message) => message.customType === "prewalk-checklist");
	expect(blank).toHaveLength(1);
	expect(blank[0]?.content).toBe(lane.PREWALK_CHECKLIST);
	expect(empty.commits).toHaveLength(1);
	expect(empty.warns).toEqual(["lane_model_switch executor guidance is empty; injecting the checklist alone"]);
});

test("the session renders executor guidance through gjc's agent-name renderer", () => {
	const session = patchedLines("coding-agent/src/session/agent-session.ts");
	// Same function task spawn calls with the agent's name, so no appendix text is
	// copied into this patch and the installed plugin stays the source.
	expect(session).toContain("\trenderAgentPromptAdditions,");
	expect(session).toContain("\t\t\trenderExecutorGuidance: async () =>");
	expect(session).toContain(
		'\t\t\t\t(await renderAgentPromptAdditions({ cwd: this.sessionManager.getCwd(), agentName: "executor" })).appendix,',
	);
	expect(lane.PREWALK_CHECKLIST).not.toContain("gjc-plugin-agent-appendix");
	for (const line of patchedLines("coding-agent/src/session/lane-model-switch.ts")) {
		expect(line).not.toContain("principle-");
	}
});

test("bash never triggers the switch", async () => {
	const laneRun = harness();
	await laneRun.end([result("todo_write")]);
	await laneRun.end([result("bash")]);
	expect(laneRun.commits).toHaveLength(0);
	expect(customTypes(laneRun.steers)).not.toContain("prewalk-checklist");
});

test("a failed edit never triggers the switch", async () => {
	const laneRun = harness();
	await laneRun.end([result("todo_write")]);
	await laneRun.end([result("edit", { isError: true })]);
	expect(laneRun.commits).toHaveLength(0);
	expect(customTypes(laneRun.steers)).not.toContain("prewalk-checklist");
});

test("the switch scrubs the plan nudge from context, state, and the steering queue", async () => {
	const stateMessages = [planMessage(), continueMessage(), { role: "user", content: "task", timestamp: 0 }];
	const laneRun = harness({ stateMessages });
	const liveMessages = [continueMessage(), planMessage()];
	laneRun.steeringQueue.push(planMessage());

	await laneRun.end([result("todo_write")]);
	await laneRun.end([result("edit")], liveMessages);

	expect(liveMessages.map((message) => message.customType)).toEqual(["prewalk-continue"]);
	expect(laneRun.state.messages.map((message) => message.customType)).toEqual(["prewalk-continue", undefined]);
	expect(laneRun.steeringQueue.filter((message) => message.customType === "prewalk-plan")).toHaveLength(0);
	expect(laneRun.steeringQueue.filter((message) => message.customType === "prewalk-checklist")).toHaveLength(1);
	expect(laneRun.commits).toHaveLength(1);
});

test("a same-model switch is skipped with a notice and never retried", async () => {
	const model = { provider: "executor", id: "cheap" };
	const laneRun = harness({
		model,
		target: { provider: "executor", id: "cheap" },
		currentModel: () => model,
	});
	await laneRun.end([result("todo_write")]);
	await laneRun.end([result("edit")]);
	expect(laneRun.commits).toHaveLength(0);
	const skips = laneRun.notices.filter((message) => message.includes("already matches the active model"));
	expect(skips).toHaveLength(1);
	expect(customTypes(laneRun.steers)).not.toContain("prewalk-checklist");

	await laneRun.end([result("edit")]);
	expect(laneRun.commits).toHaveLength(0);
	expect(laneRun.notices.filter((message) => message.includes("already matches the active model"))).toHaveLength(1);
});

test("a failing commit warns once, keeps the model, and never retries", async () => {
	const laneRun = harness({
		commit: async () => {
			throw new Error("no api key");
		},
	});
	await laneRun.end([result("todo_write")]);
	await laneRun.end([result("edit")]);
	expect(laneRun.warns).toHaveLength(1);
	expect(laneRun.warns[0]?.startsWith("lane_model_switch commit failed; keeping the current model:")).toBe(true);
	expect(customTypes(laneRun.steers)).not.toContain("prewalk-checklist");

	await laneRun.end([result("edit")]);
	expect(laneRun.commits).toHaveLength(1);
	expect(laneRun.warns).toHaveLength(1);
});

test("a missing executor warns and commits nothing", async () => {
	const laneRun = harness({ resolveExecutor: async () => undefined });
	await laneRun.end([result("todo_write")]);
	await laneRun.end([result("edit")]);
	expect(laneRun.warns).toEqual(["lane_model_switch executor assignment is missing; keeping the current model"]);
	expect(laneRun.commits).toHaveLength(0);
	expect(customTypes(laneRun.steers)).not.toContain("prewalk-checklist");
});

test("each skip reason is written to the session log once and the switch never retries", async () => {
	const noExecutor = harness({ resolveExecutor: async () => undefined });
	await noExecutor.end([result("todo_write")]);
	await noExecutor.end([result("edit")]);
	expect(noExecutor.skips).toEqual([
		{ reason: "no_executor_model", detail: "the executor role resolved no model" },
	]);
	await noExecutor.end([result("edit")]);
	expect(noExecutor.skips).toHaveLength(1);

	const model = { provider: "executor", id: "cheap" };
	const sameModel = harness({ model, target: model, currentModel: () => model });
	await sameModel.end([result("todo_write")]);
	await sameModel.end([result("edit")]);
	expect(sameModel.skips).toEqual([{ reason: "same_model_and_level", detail: "executor/cheap:high" }]);
	// The notice an operator reads is unchanged.
	expect(sameModel.notices.some((message) => message.includes("already matches the active model"))).toBe(true);
	await sameModel.end([result("edit")]);
	expect(sameModel.skips).toHaveLength(1);

	const missingKey = harness({
		resolveExecutor: async () => {
			throw new lane.LaneModelSwitchSkip("missing_api_key", "executor executor/cheap has no API key");
		},
	});
	await missingKey.end([result("todo_write")]);
	await missingKey.end([result("edit")]);
	expect(missingKey.skips).toEqual([
		{ reason: "missing_api_key", detail: "executor executor/cheap has no API key" },
	]);
	await missingKey.end([result("edit")]);
	expect(missingKey.skips).toHaveLength(1);
	// A missing key still keeps the current model and never blocks the turn.
	expect(missingKey.commits).toHaveLength(0);

	const failedCommit = harness({
		commit: async () => {
			throw new Error("model_change rejected");
		},
	});
	await failedCommit.end([result("todo_write")]);
	await failedCommit.end([result("edit")]);
	expect(failedCommit.skips).toEqual([{ reason: "commit_failed", detail: "model_change rejected" }]);
	await failedCommit.end([result("edit")]);
	expect(failedCommit.skips).toHaveLength(1);
});

test("a failed skip record is logged and never blocks or retries the switch", async () => {
	const laneRun = harness({
		resolveExecutor: async () => undefined,
		recordSkip: async () => {
			throw new Error("session log closed");
		},
	});
	await laneRun.end([result("todo_write")]);
	await expect(laneRun.end([result("edit")])).resolves.toBeUndefined();
	expect(laneRun.warns).toEqual([
		"lane_model_switch executor assignment is missing; keeping the current model",
		"lane_model_switch skip record failed: Error: session log closed",
	]);
	expect(laneRun.commits).toHaveLength(0);

	await laneRun.end([result("edit")]);
	expect(laneRun.warns).toHaveLength(2);
});

test("a preparation failure is recorded as a skip and never retried", async () => {
	const laneRun = harness({
		persist: async () => {
			throw new Error("session log is unavailable");
		},
	});
	await laneRun.end([result("todo_write")]);
	await expect(laneRun.end([result("edit")])).resolves.toBeUndefined();
	expect(laneRun.commits).toHaveLength(0);
	expect(laneRun.skips).toEqual([{ reason: "preparation_failed", detail: "session log is unavailable" }]);
	expect(laneRun.warns).toEqual([
		"lane_model_switch failed before the switch; keeping the current model: Error: session log is unavailable",
	]);
	await laneRun.end([result("edit")]);
	expect(laneRun.skips).toHaveLength(1);
	expect(laneRun.commits).toHaveLength(0);
});

test("a checklist failure after the commit keeps the switch and records no skip", async () => {
	const laneRun = harness({ steerFailFor: "prewalk-checklist" });
	await laneRun.end([result("todo_write")]);
	await expect(laneRun.end([result("edit")])).resolves.toBeUndefined();
	expect(laneRun.commits).toHaveLength(1);
	expect(laneRun.skips).toEqual([]);
	expect(laneRun.warns).toEqual([
		"lane_model_switch checklist after the switch failed; the switch stands: Error: steer refused by the host",
	]);
	// The switch is not retried, so it is neither undone nor reported as a kept model.
	await laneRun.end([result("edit")]);
	expect(laneRun.commits).toHaveLength(1);
	expect(laneRun.skips).toEqual([]);
});

test("the continue nudge is sent at most once per session", async () => {
	const laneRun = harness();
	await laneRun.end([result("read")]);
	await laneRun.end([result("read")]);
	await laneRun.end([]);
	expect(customTypes(laneRun.steers)).toEqual(["prewalk-plan", "prewalk-continue"]);

	// A second stop after more tool work must not repeat the nudge.
	await laneRun.end([result("read")]);
	await laneRun.end([]);
	await laneRun.end([result("read")]);
	await laneRun.end([]);
	expect(customTypes(laneRun.steers).filter((type) => type === "prewalk-continue")).toHaveLength(1);
});

test("a session that does not enable the lane installs nothing (GAJAEWAY_LANE_SWITCH unset)", () => {
	// The session passes enabled=false when GAJAEWAY_LANE_SWITCH is unset, for a
	// child session, or for a reopened session that already has messages.
	const laneRun = harness({ enabled: false });
	expect(laneRun.agent.onCompletedTurn).toBeUndefined();
	expect(laneRun.steers).toHaveLength(0);
	expect(laneRun.notices).toHaveLength(0);
	expect(laneRun.warns).toHaveLength(0);
});

test("an installed lane reports itself so the session activates todo_write before the first model call", () => {
	const noop = async () => {};
	const options = (enabled: boolean): LaneOptions => ({
		agent: { onCompletedTurn: undefined },
		enabled,
		resolveExecutor: async () => undefined,
		waitForPersistence: noop,
		commit: noop,
		currentModel: () => undefined,
		currentThinkingLevel: () => undefined,
		activeToolNames: () => [],
		notify: () => {},
		warn: () => {},
		recordSkip: noop,
	});
	expect(lane.installLaneModelSwitch(options(true))).toBe(true);
	expect(lane.installLaneModelSwitch(options(false))).toBe(false);
	expect(lane.LANE_STARTUP_TOOLS).toEqual(["todo_write"]);

	// The session keeps the install result and activates the startup tools through
	// gjc's discovered-tool activation, the same path task.eager uses for `task`.
	const session = patchedLines("coding-agent/src/session/agent-session.ts");
	expect(session).toContain("\t\tthis.#laneModelSwitchInstalled = installLaneModelSwitch({");
	// An explicit empty tool selection stays empty, as it does for task.eager.
	expect(session).toContain("\t\tif (!this.#laneModelSwitchInstalled || this.#explicitEmptyToolSelection) return;");
	expect(session).toContain("\t\tawait this.activateDiscoveredTools([...LANE_STARTUP_TOOLS]);");

	// The SDK factory awaits the activation before it returns the session, so no
	// prompt can reach the model with todo_write still hidden.
	const factory = patchedLines("coding-agent/src/sdk/session.ts");
	const restored = factory.indexOf("\t\tawait session.workflowGateToolRestoration;");
	expect(restored).toBeGreaterThanOrEqual(0);
	expect(factory[restored + 1]).toBe("\t\tawait session.activateLaneModelSwitchTools();");
});

test("the switch applies the executor role's configured thinking level and records it on the marker", async () => {
	// The test home's executor role is opencode-go/deepseek-v4.1-flash:high while
	// the planner runs at medium.
	const target = { provider: "opencode-go", id: "deepseek-v4.1-flash" };
	const laneRun = harness({
		model: { provider: "anthropic", id: "claude-opus-5-5" },
		target,
		currentThinkingLevel: () => "medium",
		resolveExecutor: async () => ({ model: target, thinkingLevel: "high" }),
	});
	await laneRun.end([result("todo_write")]);
	await laneRun.end([result("edit")]);
	expect(laneRun.warns).toEqual([]);
	expect(laneRun.commits).toEqual([
		{
			model: target,
			thinkingLevel: "high",
			marker: { reason: "lane_model_switch opencode-go/deepseek-v4.1-flash:high", thinkingLevel: "high" },
		},
	]);
	expect(laneRun.notices).toContain(
		"lane_model_switch opencode-go/deepseek-v4.1-flash:high: switched after the first edit result",
	);
});

test("an executor role with no thinking level records a null level and a bare selector", async () => {
	const laneRun = harness({ resolveExecutor: async () => ({ model: { provider: "executor", id: "cheap" } }) });
	await laneRun.end([result("todo_write")]);
	await laneRun.end([result("edit")]);
	expect(laneRun.commits).toHaveLength(1);
	expect(laneRun.commits[0]?.thinkingLevel).toBeUndefined();
	expect(laneRun.commits[0]?.marker).toEqual({ reason: "lane_model_switch executor/cheap", thinkingLevel: null });
});

test("the same model at a different configured thinking level still switches to that level", async () => {
	const model = { provider: "executor", id: "cheap" };
	const laneRun = harness({
		model,
		target: model,
		currentThinkingLevel: () => "low",
		resolveExecutor: async () => ({ model, thinkingLevel: "high" }),
	});
	await laneRun.end([result("todo_write")]);
	await laneRun.end([result("edit")]);
	expect(laneRun.commits.map((commit) => [commit.thinkingLevel, commit.marker.thinkingLevel])).toEqual([
		["high", "high"],
	]);
});
