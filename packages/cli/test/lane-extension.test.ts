import { describe, expect, test } from "bun:test";
import {
	createLaneExtension,
	PREWALK_CHECKLIST,
	PREWALK_CONTINUE,
	PREWALK_PLAN,
	REPEAT_STOP,
} from "../src/patches/gajae-code/gajaeway-lane";

type Handler = (event: any) => unknown;

interface ToolResult {
	toolName: string;
	isError?: boolean;
}

function result(toolName: string, isError = false): ToolResult {
	return { toolName, isError };
}

function fakePi(options: { activeTools?: string[] } = {}) {
	const handlers = new Map<string, Handler[]>();
	const sent: any[] = [];
	const pi = {
		on(event: string, handler: Handler) {
			const list = handlers.get(event) ?? [];
			list.push(handler);
			handlers.set(event, list);
		},
		sendMessage(message: any, sendOptions?: any) {
			sent.push({ message, options: sendOptions });
		},
		getActiveTools: () => options.activeTools ?? ["edit", "write", "apply_patch", "ast_edit", "todo_write"],
		async emit(event: string, payload?: any) {
			const results: any[] = [];
			for (const handler of handlers.get(event) ?? []) results.push(await handler(payload));
			return results;
		},
		has: (event: string) => (handlers.get(event)?.length ?? 0) > 0,
		sent,
	};
	return pi;
}

interface HarnessOptions {
	env?: Record<string, string | undefined>;
	model?: { provider: string; id: string };
	target?: { provider: string; id: string };
	thinkingLevel?: string;
	targetThinkingLevel?: string;
	noTarget?: boolean;
	/** The executor's configured selectors, and which of them have no API key. */
	executor?: string[];
	noKey?: string[];
	activeTools?: string[];
	stateMessages?: any[];
	explicitEmptyTools?: boolean;
	renderGuidance?: () => Promise<string>;
	flush?: () => Promise<void>;
	commit?: () => Promise<void>;
	abort?: () => Promise<void>;
}

interface Marker {
	reason: string;
	thinkingLevel: string | null;
}

function harness(options: HarnessOptions = {}) {
	const steers: any[] = [];
	const steeringQueue: any[] = [];
	const notices: string[] = [];
	const logs: string[] = [];
	const commits: Array<{ model: any; thinkingLevel?: string; options: any }> = [];
	const chains: unknown[][] = [];
	const activated: string[][] = [];
	const aborts: number[] = [];
	const state = { messages: [...(options.stateMessages ?? [])] };
	const agent = {
		state,
		onCompletedTurn: undefined as ((turn: any) => Promise<void> | void) | undefined,
		steer(message: any) {
			steeringQueue.push(message);
			steers.push(message);
			return { admitted: true };
		},
		replaceMessages(messages: any[]) {
			state.messages = messages.slice();
		},
		removeQueuedMessages(predicate: (message: any) => boolean) {
			const kept = steeringQueue.filter((message) => !predicate(message));
			steeringQueue.length = 0;
			steeringQueue.push(...kept);
		},
	};
	const model = options.model ?? { provider: "planner", id: "strong" };
	const target = options.target ?? { provider: "executor", id: "cheap" };
	const session = {
		agent,
		taskDepth: 0,
		get model() {
			return model;
		},
		get thinkingLevel() {
			return options.thinkingLevel ?? "high";
		},
		sessionManager: {
			async flush() {
				await options.flush?.();
			},
		},
		async resolveRoleModelChain(role: string) {
			expect(role).toBe("executor");
			if (options.noTarget) return { entries: [], activeIndex: 0, skips: [] };
			const thinkingLevel = "targetThinkingLevel" in options ? options.targetThinkingLevel : "high";
			const entries = options.executor ?? [`${target.provider}/${target.id}`];
			const activeIndex = entries.findIndex((entry) => !options.noKey?.includes(entry));
			const skips = (activeIndex < 0 ? entries : entries.slice(0, activeIndex)).map((selector) => ({
				selector,
				reason: "unauthenticated",
			}));
			if (activeIndex < 0) return { entries, activeIndex: entries.length, skips };
			const [provider = "", id = ""] = (entries[activeIndex] ?? "").replace(/:.*$/, "").split("/");
			return { entries, model: { provider, id }, thinkingLevel, activeIndex, skips };
		},
		setConfiguredModelChain(...args: unknown[]) {
			chains.push(["configure", ...args]);
		},
		seedDefaultFallbackResolution(...args: unknown[]) {
			chains.push(["seed", ...args]);
		},
		async activateDiscoveredTools(names: string[]) {
			activated.push(names);
			return names;
		},
		isExplicitEmptyToolSelection: () => options.explicitEmptyTools ?? false,
		async setModelTemporary(committed: any, thinkingLevel?: string, commitOptions?: any) {
			commits.push({ model: committed, thinkingLevel, options: commitOptions });
			await options.commit?.();
			chains.push(["model", committed.id]);
		},
		async abort() {
			aborts.push(Date.now());
			await options.abort?.();
		},
	};
	const pi = fakePi({ activeTools: options.activeTools });
	const extension = createLaneExtension({
		env: {
			GAJAEWAY_LANE_POLICY: "1",
			...(options.env ?? {}),
		},
		renderGuidance: options.renderGuidance,
		log: (line) => {
			logs.push(line);
			if (line.includes("skip ")) notices.push(line);
		},
	});
	extension.register(pi);
	let bound = false;
	const bind = async () => {
		if (!bound) {
			await pi.emit("gajaeway_lane_bind", {
				session,
				bound: () => {
					bound = true;
				},
			});
		}
		return bound;
	};
	const turn = (toolResults: ToolResult[], liveMessages: any[] = []) => ({
		message: { role: "assistant" },
		toolResults,
		messages: liveMessages,
	});
	const end = async (toolResults: ToolResult[], liveMessages: any[] = []) => {
		if (!agent.onCompletedTurn) throw new Error("the lane installed no completed-turn hook");
		await agent.onCompletedTurn(turn(toolResults, liveMessages));
	};
	const customTypes = () => steers.map((message) => message.customType);
	const toolStart = async (toolCallId: string, toolName: string, args: unknown) =>
		pi.emit("tool_execution_start", { toolCallId, toolName, args });
	const toolEnd = async (toolCallId: string, toolName: string, resultValue: unknown, isError = false) =>
		pi.emit("tool_execution_end", { toolCallId, toolName, result: resultValue, isError });
	const context = async (messages: any[]) => {
		let current = messages;
		for (const outcome of await pi.emit("context", { messages: current })) {
			if (outcome?.messages) current = outcome.messages;
		}
		return current;
	};
	return {
		pi,
		session,
		agent,
		state,
		model,
		target,
		steers,
		steeringQueue,
		logs,
		commits,
		chains,
		activated,
		aborts,
		bind,
		end,
		context,
		toolStart,
		toolEnd,
		customTypes,
	};
}

async function plannedLane(options: HarnessOptions = {}) {
	const lane = harness(options);
	await lane.bind();
	await lane.end([result("todo_write")]);
	return lane;
}

describe("lane policy binding", () => {
	test("a host without a lane env registers nothing", async () => {
		const lane = harness({ env: { GAJAEWAY_LANE_POLICY: undefined } });
		expect(lane.pi.has("tool_execution_end")).toBe(false);
		expect(await lane.bind()).toBe(false);
		expect(lane.agent.onCompletedTurn).toBeUndefined();
	});

	test("a lane with prewalk off arms the repeat stop but never the switch", async () => {
		const lane = harness({ env: { GAJAEWAY_LANE_SWITCH: undefined } });
		await lane.bind();
		expect(lane.pi.has("tool_execution_end")).toBe(true);
		expect(lane.agent.onCompletedTurn).toBeUndefined();
		expect(lane.activated).toEqual([]);
		for (let index = 0; index < REPEAT_STOP; index++) {
			await lane.toolStart(`c${index}`, "read", { path: "a" });
			await lane.toolEnd(`c${index}`, "read", "same");
		}
		expect(lane.steers.map((message) => message.content)).toEqual([`no_progress read repeated ${REPEAT_STOP} times`]);
	});

	test("prewalk activates todo_write before the first model call", async () => {
		const lane = harness({ env: { GAJAEWAY_LANE_SWITCH: "1" } });
		await lane.bind();
		expect(lane.activated).toEqual([["todo_write"]]);
		expect(lane.agent.onCompletedTurn).toBeDefined();
	});

	test("an explicit empty tool selection is not widened", async () => {
		const lane = harness({ env: { GAJAEWAY_LANE_SWITCH: "1" }, explicitEmptyTools: true });
		await lane.bind();
		expect(lane.activated).toEqual([]);
		expect(lane.agent.onCompletedTurn).toBeDefined();
	});

	test("a child or resumed session does not re-arm the plan", async () => {
		const resumed = harness({
			env: { GAJAEWAY_LANE_SWITCH: "1" },
			stateMessages: [{ role: "user", content: "prior turn" }],
		});
		await resumed.bind();
		expect(resumed.agent.onCompletedTurn).toBeUndefined();
		expect(resumed.activated).toEqual([]);

		const child = harness({ env: { GAJAEWAY_LANE_SWITCH: "1" } });
		child.session.taskDepth = 2;
		await child.bind();
		expect(child.agent.onCompletedTurn).toBeUndefined();
	});
});

describe("prewalk planning", () => {
	test("the plan nudge is steered once and hidden", async () => {
		const lane = harness({ env: { GAJAEWAY_LANE_SWITCH: "1" } });
		await lane.bind();
		await lane.end([result("read")]);
		expect(lane.steers).toHaveLength(1);
		const [plan] = lane.steers;
		expect(plan.customType).toBe("prewalk-plan");
		expect(plan.content).toBe(PREWALK_PLAN);
		expect(plan.display).toBe(false);
		expect(plan.attribution).toBe("agent");
		await lane.end([result("read")]);
		expect(lane.customTypes()).toEqual(["prewalk-plan"]);
	});

	test("the continue nudge is sent at most once, on a reply with no tool calls", async () => {
		const lane = harness({ env: { GAJAEWAY_LANE_SWITCH: "1" } });
		await lane.bind();
		await lane.end([]);
		await lane.end([]);
		expect(lane.customTypes()).toEqual(["prewalk-plan", "prewalk-continue"]);
		expect(lane.steers[1]?.content).toBe(PREWALK_CONTINUE);
		await lane.end([]);
		expect(lane.customTypes()).toEqual(["prewalk-plan", "prewalk-continue"]);
	});

	test("an edit before a successful todo_write never switches", async () => {
		const lane = harness({ env: { GAJAEWAY_LANE_SWITCH: "1" } });
		await lane.bind();
		await lane.end([result("edit")]);
		await lane.end([result("edit", true)]);
		expect(lane.commits).toHaveLength(0);
	});

	test("an inactive todo tool opens the gate on the first action tool", async () => {
		const lane = harness({
			env: { GAJAEWAY_LANE_SWITCH: "1" },
			activeTools: ["edit", "write", "apply_patch", "ast_edit"],
		});
		await lane.bind();
		await lane.end([result("write")]);
		expect(lane.commits).toHaveLength(1);
	});

	test("bash never triggers the switch", async () => {
		const lane = await plannedLane({ env: { GAJAEWAY_LANE_SWITCH: "1" } });
		await lane.end([result("bash")]);
		expect(lane.commits).toHaveLength(0);
	});
});

describe("the switch", () => {
	test("one switch after the first action result, with the marker and thinking level", async () => {
		const lane = await plannedLane({ env: { GAJAEWAY_LANE_SWITCH: "1" } });
		await lane.end([result("edit")]);
		expect(lane.commits).toHaveLength(1);
		expect(lane.commits[0]?.model).toEqual(lane.target);
		expect(lane.commits[0]?.thinkingLevel).toBe("high");
		expect(lane.commits[0]?.options).toEqual({
			persistAsSessionDefault: true,
			cause: "user-selection",
			metadata: { reason: "lane_model_switch executor/cheap:high", thinkingLevel: "high" },
		});
		expect(lane.customTypes()).toContain("prewalk-checklist");
		await lane.end([result("edit")]);
		expect(lane.commits).toHaveLength(1);
	});

	test("the executor role's own level is applied and recorded", async () => {
		const lane = await plannedLane({
			env: { GAJAEWAY_LANE_SWITCH: "1" },
			model: { provider: "anthropic", id: "claude-opus-5-5" },
			target: { provider: "opencode-go", id: "deepseek-v4.1-flash" },
			thinkingLevel: "medium",
			targetThinkingLevel: "high",
		});
		await lane.end([result("edit")]);
		expect(lane.commits[0]?.options.metadata).toEqual({
			reason: "lane_model_switch opencode-go/deepseek-v4.1-flash:high",
			thinkingLevel: "high",
		});
	});

	test("no configured level records a null level and a bare selector", async () => {
		const lane = await plannedLane({
			env: { GAJAEWAY_LANE_SWITCH: "1" },
			targetThinkingLevel: undefined,
		});
		await lane.end([result("edit")]);
		expect(lane.commits).toHaveLength(1);
		expect(lane.commits[0]?.thinkingLevel).toBeUndefined();
		expect(lane.commits[0]?.options.metadata).toEqual({
			reason: "lane_model_switch executor/cheap",
			thinkingLevel: null,
		});
	});

	test("the checklist carries the executor guidance after it", async () => {
		const guidance =
			'<gjc-plugin-agent-appendix agent="executor">Prefer the smaller change.</gjc-plugin-agent-appendix>';
		const lane = await plannedLane({
			env: { GAJAEWAY_LANE_SWITCH: "1" },
			renderGuidance: async () => guidance,
		});
		await lane.end([result("edit")]);
		const checklist = lane.steers.find((message) => message.customType === "prewalk-checklist");
		expect(checklist?.content).toBe(`${PREWALK_CHECKLIST}\n\n${guidance}`);
	});

	test("a failed or empty guidance render still switches with the checklist alone", async () => {
		const failing = await plannedLane({
			env: { GAJAEWAY_LANE_SWITCH: "1" },
			renderGuidance: async () => {
				throw new Error("hash drift");
			},
		});
		await failing.end([result("edit")]);
		expect(failing.commits).toHaveLength(1);
		expect(failing.steers.find((message) => message.customType === "prewalk-checklist")?.content).toBe(
			PREWALK_CHECKLIST,
		);
		expect(failing.logs.some((line) => line.startsWith("lane_model_switch executor guidance failed to render;"))).toBe(
			true,
		);

		const empty = await plannedLane({ env: { GAJAEWAY_LANE_SWITCH: "1" }, renderGuidance: async () => "  " });
		await empty.end([result("edit")]);
		expect(empty.steers.find((message) => message.customType === "prewalk-checklist")?.content).toBe(PREWALK_CHECKLIST);
	});

	test("the plan nudge is scrubbed from live context, state and the steering queue", async () => {
		const plan = { role: "custom", customType: "prewalk-plan", content: PREWALK_PLAN };
		const lane = await plannedLane({ env: { GAJAEWAY_LANE_SWITCH: "1" } });
		// The nudge landed during planning; it is still live when the switch runs.
		lane.state.messages = [plan, { role: "user", content: "task" }];
		lane.steeringQueue.push(plan);
		const live = [plan, { role: "custom", customType: "prewalk-continue", content: PREWALK_CONTINUE }];
		await lane.end([result("edit")], live);
		expect(live.map((message) => message.customType)).toEqual(["prewalk-continue"]);
		expect(lane.state.messages.map((message: any) => message.customType)).toEqual([undefined]);
		expect(lane.steeringQueue.filter((message) => message.customType === "prewalk-plan")).toHaveLength(0);
	});
});

describe("skips", () => {
	const skipOf = (lane: ReturnType<typeof harness>) =>
		lane.steers.find((message) => message.customType === "prewalk-notice")?.content;

	test("a same-model switch is skipped and never retried", async () => {
		const same = { provider: "executor", id: "cheap" };
		const lane = await plannedLane({
			env: { GAJAEWAY_LANE_SWITCH: "1" },
			model: same,
			target: same,
			thinkingLevel: "high",
			targetThinkingLevel: "high",
		});
		await lane.end([result("edit")]);
		expect(lane.commits).toHaveLength(0);
		expect(skipOf(lane)).toBe("lane_model_switch skip same_model_and_level: executor/cheap:high");
		await lane.end([result("edit")]);
		expect(lane.steers.filter((message) => message.customType === "prewalk-notice")).toHaveLength(1);
	});

	test("the same model at a higher configured level still switches to that level", async () => {
		const same = { provider: "executor", id: "cheap" };
		const lane = await plannedLane({
			env: { GAJAEWAY_LANE_SWITCH: "1" },
			model: same,
			target: same,
			thinkingLevel: "low",
			targetThinkingLevel: "high",
		});
		await lane.end([result("edit")]);
		expect(lane.commits).toHaveLength(1);
		expect(lane.commits[0]?.thinkingLevel).toBe("high");
	});

	test("a missing executor model is a skip", async () => {
		const lane = await plannedLane({ env: { GAJAEWAY_LANE_SWITCH: "1" }, noTarget: true });
		await lane.end([result("edit")]);
		expect(lane.commits).toHaveLength(0);
		expect(skipOf(lane)).toBe("lane_model_switch skip no_executor_model: the executor role resolved no model");
	});

	test("a missing API key is a skip, never a silent model change", async () => {
		const lane = await plannedLane({ env: { GAJAEWAY_LANE_SWITCH: "1" }, noKey: ["executor/cheap"] });
		await lane.end([result("edit")]);
		expect(lane.commits).toHaveLength(0);
		expect(skipOf(lane)).toBe("lane_model_switch skip missing_api_key: executor/cheap has no API key");
		expect(lane.chains).toEqual([]);
	});

	test("the switch hands gjc the executor's whole list, levels included, after its own one-model list", async () => {
		const executor = ["executor/cheap:high", "other/second:low", "third/last"];
		const lane = await plannedLane({ env: { GAJAEWAY_LANE_SWITCH: "1" }, executor });
		await lane.end([result("edit")]);
		expect(lane.chains).toEqual([
			["model", "cheap"],
			["configure", "default", executor, "model_selection"],
			["seed", 0, []],
		]);
	});

	test("a lane already on the list's first model and level gets the executor's list without a model change", async () => {
		const executor = ["executor/cheap:high", "other/second:low"];
		const same = { provider: "executor", id: "cheap" };
		const lane = await plannedLane({ env: { GAJAEWAY_LANE_SWITCH: "1" }, model: same, target: same, executor });
		await lane.end([result("edit")]);
		expect(lane.commits).toHaveLength(0);
		expect(lane.chains).toEqual([
			["configure", "default", executor, "model_selection"],
			["seed", 0, []],
		]);
	});

	test("a first model without an API key is passed over for the next one", async () => {
		const executor = ["executor/cheap:high", "other/second:low"];
		const lane = await plannedLane({
			env: { GAJAEWAY_LANE_SWITCH: "1" },
			executor,
			noKey: ["executor/cheap:high"],
			targetThinkingLevel: "low",
		});
		await lane.end([result("edit")]);
		expect(lane.commits).toMatchObject([{ model: { provider: "other", id: "second" }, thinkingLevel: "low" }]);
		expect(lane.chains.slice(1)).toEqual([
			["configure", "default", executor, "model_selection"],
			["seed", 1, [{ selector: "executor/cheap:high", reason: "unauthenticated" }]],
		]);
	});

	test("a persistence failure before the commit is a preparation skip", async () => {
		const lane = await plannedLane({
			env: { GAJAEWAY_LANE_SWITCH: "1" },
			flush: async () => {
				throw new Error("session log is unavailable");
			},
		});
		await lane.end([result("edit")]);
		expect(lane.commits).toHaveLength(0);
		expect(skipOf(lane)).toBe("lane_model_switch skip preparation_failed: session log is unavailable");
	});

	test("a commit failure is a commit skip", async () => {
		const lane = await plannedLane({
			env: { GAJAEWAY_LANE_SWITCH: "1" },
			commit: async () => {
				throw new Error("model registry refused");
			},
		});
		await lane.end([result("edit")]);
		expect(skipOf(lane)).toBe("lane_model_switch skip commit_failed: model registry refused");
	});
});

describe("no_progress", () => {
	async function repeat(lane: ReturnType<typeof harness>, times: number, resultValue: unknown = "same") {
		for (let index = 0; index < times; index++) {
			await lane.toolStart(`call-${index}`, "read", { path: "a.ts" });
			await lane.toolEnd(`call-${index}`, "read", resultValue);
		}
	}

	test("eight equal executions stop the run at the next context", async () => {
		const lane = harness({ env: { GAJAEWAY_LANE_SWITCH: undefined } });
		await lane.bind();
		await repeat(lane, REPEAT_STOP - 1);
		expect(lane.steers).toHaveLength(0);
		await repeat(lane, 1);
		expect(lane.steers.map((message) => message.content)).toEqual([`no_progress read repeated ${REPEAT_STOP} times`]);
		expect(lane.aborts).toHaveLength(0);
		await lane.context([{ role: "user", content: "task" }]);
		expect(lane.aborts).toHaveLength(1);
		// One abort, not one per provider call.
		await lane.context([{ role: "user", content: "task" }]);
		expect(lane.aborts).toHaveLength(1);
	});

	test("a different result, arguments, or tool breaks the streak", async () => {
		const lane = harness({ env: { GAJAEWAY_LANE_SWITCH: undefined } });
		await lane.bind();
		await repeat(lane, REPEAT_STOP - 1);
		await lane.toolStart("x", "read", { path: "b.ts" });
		await lane.toolEnd("x", "read", "same");
		expect(lane.steers).toHaveLength(0);

		await repeat(lane, REPEAT_STOP - 1);
		await lane.toolStart("y", "read", { path: "a.ts" });
		await lane.toolEnd("y", "read", "different");
		expect(lane.steers).toHaveLength(0);
	});

	test("identical text with different details is different work", async () => {
		// The old gateway hashed the whole result, not the text it printed.
		const lane = harness({ env: { GAJAEWAY_LANE_SWITCH: undefined } });
		await lane.bind();
		for (let index = 0; index < REPEAT_STOP; index++) {
			await lane.toolStart(`call-${index}`, "read", { path: "a.ts" });
			await lane.toolEnd(`call-${index}`, "read", { content: "same", details: { mtime: index } });
		}
		expect(lane.steers).toHaveLength(0);
	});

	test("an end whose start was not seen never counts", async () => {
		const lane = harness({ env: { GAJAEWAY_LANE_SWITCH: undefined } });
		await lane.bind();
		for (let index = 0; index < REPEAT_STOP; index++) await lane.toolEnd(`call-${index}`, "read", "same");
		expect(lane.steers).toHaveLength(0);
	});

	test("a latched stop is not cleared by a later different result", async () => {
		const lane = harness({ env: { GAJAEWAY_LANE_SWITCH: undefined } });
		await lane.bind();
		await repeat(lane, REPEAT_STOP);
		await lane.toolStart("z", "read", { path: "a.ts" });
		await lane.toolEnd("z", "read", "different");
		expect(lane.steers).toHaveLength(1);
	});

	test("a new prompt on the same host starts with no streak and no latched stop", async () => {
		const lane = harness({ env: { GAJAEWAY_LANE_SWITCH: undefined } });
		await lane.bind();
		await lane.pi.emit("agent_start", {});
		await repeat(lane, REPEAT_STOP - 1);
		await lane.pi.emit("agent_start", {});
		await repeat(lane, REPEAT_STOP - 1);
		expect(lane.steers).toHaveLength(0);
		await repeat(lane, 1);
		expect(lane.steers).toHaveLength(1);
		await lane.pi.emit("agent_start", {});
		await repeat(lane, REPEAT_STOP);
		expect(lane.steers).toHaveLength(2);
	});

	test("notices never reach the model and other messages are kept", async () => {
		const lane = harness({ env: { GAJAEWAY_LANE_SWITCH: "1" } });
		await lane.bind();
		await repeat(lane, REPEAT_STOP);
		const kept = await lane.context([
			{ role: "custom", customType: "prewalk-plan", content: "plan" },
			{ role: "custom", customType: "prewalk-notice", content: "no_progress" },
			{ role: "user", content: "task" },
		]);
		expect(kept.map((message: any) => message.customType ?? message.role)).toEqual(["prewalk-plan", "user"]);
	});
});

describe("compaction", () => {
	test("the checklist is re-added when it did not survive", async () => {
		const lane = await plannedLane({ env: { GAJAEWAY_LANE_SWITCH: "1" } });
		await lane.end([result("edit")]);
		const before = lane.steers.filter((message) => message.customType === "prewalk-checklist").length;
		// The live state after a compaction that dropped the handoff text.
		lane.state.messages = [{ role: "user", content: "summary" }];
		await lane.pi.emit("session_compact", {});
		expect(lane.steers.filter((message) => message.customType === "prewalk-checklist")).toHaveLength(before + 1);
	});

	test("a surviving checklist is not duplicated", async () => {
		const lane = await plannedLane({ env: { GAJAEWAY_LANE_SWITCH: "1" } });
		await lane.end([result("edit")]);
		lane.state.messages = [{ role: "custom", customType: "prewalk-checklist", content: PREWALK_CHECKLIST }];
		const before = lane.steers.length;
		await lane.pi.emit("session_compact", {});
		expect(lane.steers).toHaveLength(before);
	});

	test("a lane that never switched is not given the checklist", async () => {
		const lane = harness({ env: { GAJAEWAY_LANE_SWITCH: "1" } });
		await lane.bind();
		await lane.end([result("todo_write")]);
		await lane.pi.emit("session_compact", {});
		expect(lane.customTypes()).not.toContain("prewalk-checklist");
	});
});
