/**
 * Gajaeway lane policy, loaded by gjc as an extension inside the pinned package.
 *
 * Two behaviours, both only for a lane host:
 * - /prewalk (`GAJAEWAY_LANE_SWITCH=1`): a hidden plan nudge, a short todo list, then
 *   one switch to the executor role's model list after the first edit that follows a
 *   successful `todo_write`. gjc then falls back along that list as it does for a helper. The checklist and the executor's plugin appendices are
 *   steered with the switch and re-added after a compaction.
 * - no_progress (every lane): eight back-to-back tool calls with the same name,
 *   arguments and result stop the run, and the gateway records the terminal.
 *
 * The gateway learns both outcomes from hidden custom messages in the turn stream.
 * Nothing here closes a session; the host stops the run and the gateway records it.
 *
 * Structural types only: this file is copied into the gjc package and executed by
 * gjc, and is also imported directly by `packages/cli/test/lane-extension.test.ts`.
 */
export const PREWALK_PLAN = `STOP: In NEXT reply, before further exploration, write complete plan. Enough known; do not defer.

Plan first; explicit, comprehensive; reference for remainder:
- Remaining execution-order steps: exact files, symbols, commands, checks.
- Risks, edge cases; verify each landed: specific commands, expected outputs. NEVER modify tests or verification assets to pass checks.
- Already done, brief; prevent repetition.

Thorough, concrete. Tools may verify details only after plan.

Then, same reply and only after complete plan, use todo tool to capture 5–9 items: one per MEANINGFUL step; each concrete target + verification. Only code-changing or code-verifying steps; exclude reporting, bookkeeping, cleanup-ceremony, release-note items. Todo serves task, not reverse: reality/item conflict → fix actual problem, not checklist.

Checkpoint, not final answer: after todo list, continue task; do not stop on plan alone.`;

export const PREWALK_CONTINUE = "Continue task now; do not end turn here.";

export const PREWALK_CHECKLIST = `Before task complete, verify:

- Consistency: If a pattern, signature, or check changed in one place, grep every other call site or duplicate copy needing identical change. A fix at only some matching sites fails.
- Scope: If diff exceeds the minimal issue-resolving change, confirm behavior unchanged outside the reported issue. Prefer the smallest correct diff over a broader rewrite.
- Verification: Run the issue's full test module or file, not only the expected-to-flip test. A sibling-test-breaking change fails.

Do not claim task complete until all three checks done.`;

const PLAN_TYPE = "prewalk-plan";
const CONTINUE_TYPE = "prewalk-continue";
const CHECKLIST_TYPE = "prewalk-checklist";
const NOTICE_TYPE = "prewalk-notice";
const TODO_TOOL = "todo_write";
const IMPLEMENTATION_TOOLS: ReadonlySet<string> = new Set(["edit", "write", "apply_patch", "ast_edit"]);
/** Eight equal calls in a row in one run is a loop: the eighth byte-identical result stops it. */
export const REPEAT_STOP = 8;
/** Bound on remembered tool starts, as the gateway's old pairing had. */
const PENDING_ARGS_MAX = 64;

export type LaneSkipReason =
	| "no_executor_model"
	| "same_model_and_level"
	| "missing_api_key"
	| "preparation_failed"
	| "commit_failed";

export interface LaneModel {
	readonly provider: string;
	readonly id: string;
}

export interface LaneMessage {
	readonly role: string;
	readonly customType?: string;
	readonly content?: unknown;
	readonly display?: boolean;
	readonly attribution?: string;
	readonly timestamp?: number;
}

export interface LaneToolResult {
	readonly toolName: string;
	readonly isError?: boolean;
}

export interface LaneTurn {
	readonly message: LaneMessage;
	readonly toolResults: readonly LaneToolResult[];
	readonly messages: LaneMessage[];
}

export interface LaneAgent {
	readonly state: { readonly messages: readonly LaneMessage[] };
	onCompletedTurn?: (turn: LaneTurn) => Promise<void> | void;
	steer(message: LaneMessage): { admitted: boolean };
	replaceMessages(messages: LaneMessage[], options?: unknown): void;
	removeQueuedMessages(predicate: (message: LaneMessage) => boolean, scope?: string): unknown;
}

export interface LaneSession {
	readonly agent: LaneAgent;
	readonly taskDepth: number;
	readonly model?: LaneModel;
	readonly thinkingLevel?: string;
	readonly sessionManager: { flush(): Promise<void>; getCwd?(): string };
	/** The role's configured selectors in order, and the first entry a helper of that role would use. */
	resolveRoleModelChain(role: string): Promise<{
		readonly entries: readonly string[];
		readonly model?: LaneModel;
		readonly thinkingLevel?: string;
		readonly activeIndex: number;
		readonly skips: Array<{ selector: string; reason: string }>;
	}>;
	activateDiscoveredTools(toolNames: string[]): Promise<string[]>;
	isExplicitEmptyToolSelection(): boolean;
	setModelTemporary(
		model: LaneModel,
		thinkingLevel?: string,
		options?: { persistAsSessionDefault?: boolean; cause?: string; metadata?: Record<string, unknown> },
	): Promise<unknown>;
	setConfiguredModelChain(role: string, entries: readonly string[], origin: string): void;
	seedDefaultFallbackResolution(activeIndex: number, skips: Array<{ selector: string; reason: string }>): void;
	abort(options?: { cause?: string; silent?: boolean }): Promise<void>;
}

export interface LanePi {
	on(event: string, handler: (event: any) => unknown): void;
	sendMessage(
		message: Pick<LaneMessage, "customType" | "content" | "display" | "attribution">,
		options?: { deliverAs?: "steer" | "followUp" | "nextTurn"; triggerTurn?: boolean },
	): void;
	getActiveTools(): string[];
}

export interface LaneDeps {
	readonly env: Record<string, string | undefined>;
	/** The executor role's plugin appendices for the lane's workspace; unset means the checklist alone. */
	readonly renderGuidance?: (cwd: string) => Promise<string>;
	/** Receives the host's runtime adapters URL when the lane binds. */
	readonly onRuntimeAdapters?: (url: string) => void;
	readonly log?: (line: string) => void;
}

export interface LaneExtension {
	register(pi: LanePi): void;
	bind(session: LaneSession): void;
}

/**
 * Builds the lane policy. `register` wires the process-level handlers and `bind`
 * attaches to the live session. A host that does not bind (not a lane, or a load
 * failure) refuses when the env asked for a lane policy; the session surfaces it.
 */
export function createLaneExtension(deps: LaneDeps): LaneExtension {
	const policy = deps.env.GAJAEWAY_LANE_POLICY === "1";
	const prewalk = policy && deps.env.GAJAEWAY_LANE_SWITCH === "1";
	const log = deps.log ?? (() => {});
	let session: LaneSession | undefined;
	let activeTools: () => string[] = () => [];
	// One run, one switch.
	let armed = false;
	let planInjected = false;
	let continueSent = false;
	let todoSeen = false;
	let switched = false;
	// Repeat stop. Latched until the run ends so a ninth, different result cannot clear it.
	const pendingArgs = new Map<string, string>();
	let streakSignature: string | undefined;
	let streakCount = 0;
	let stopping = false;
	let abortPending = false;

	const notice = (content: string): void => {
		steer(NOTICE_TYPE, content);
	};

	const steer = (customType: string, content: string): boolean => {
		if (!session) return false;
		const admitted = session.agent.steer({
			role: "custom",
			customType,
			content,
			display: false,
			attribution: "agent",
			timestamp: Date.now(),
		}).admitted;
		if (!admitted) log(`lane_policy notice_not_admitted type=${customType}`);
		return admitted;
	};

	const skip = (reason: LaneSkipReason, detail?: string): void => {
		notice(`lane_model_switch skip ${reason}${detail === undefined ? "" : `: ${detail}`}`);
		log(`lane_model_switch skip ${reason}${detail === undefined ? "" : ` (${detail})`}`);
	};

	/** Retract the plan nudge everywhere a later model call could still read it. */
	const scrubPlanNudge = (turn: LaneTurn): void => {
		if (!session) return;
		for (let index = turn.messages.length - 1; index >= 0; index--) {
			if (isPlanNudge(turn.messages[index])) turn.messages.splice(index, 1);
		}
		const stateMessages = session.agent.state.messages;
		const filtered = stateMessages.filter((message) => !isPlanNudge(message));
		if (filtered.length !== stateMessages.length) {
			session.agent.replaceMessages([...filtered], {
				historyRewrite: { reason: "lane_model_switch plan nudge scrub" },
			});
		}
		session.agent.removeQueuedMessages(isPlanNudge, "steering");
	};

	/** Checklist plus guidance; a failed or empty render never blocks or undoes the switch. */
	const handoffText = async (): Promise<string> => {
		if (!deps.renderGuidance) return PREWALK_CHECKLIST;
		try {
			const cwd = session?.sessionManager.getCwd?.() ?? process.cwd();
			const rendered = (await deps.renderGuidance(cwd)).trim();
			if (rendered) return `${PREWALK_CHECKLIST}\n\n${rendered}`;
			log("lane_model_switch executor guidance is empty; injecting the checklist alone");
		} catch (error) {
			log(`lane_model_switch executor guidance failed to render; injecting the checklist alone: ${String(error)}`);
		}
		return PREWALK_CHECKLIST;
	};

	const switchOnce = async (actionTool: string, turn: LaneTurn): Promise<void> => {
		if (!session) return;
		// One-way: the arm is consumed before the attempt, so a same-model skip, a
		// failure, or a landed switch all end the planning phase.
		armed = false;
		let stage: "prepare" | "commit" | "committed" = "prepare";
		try {
			await session.sessionManager.flush();
			scrubPlanNudge(turn);
			const target = await session.resolveRoleModelChain("executor");
			if (!target.model) {
				const noKey = target.skips.filter((entry) => entry.reason === "unauthenticated").map((entry) => entry.selector);
				if (noKey.length > 0) {
					log("lane_model_switch skipped; keeping the current model: executor has no API key");
					skip("missing_api_key", `${noKey.join(", ")} has no API key`);
					return;
				}
				log("lane_model_switch executor assignment is missing; keeping the current model");
				skip("no_executor_model", "the executor role resolved no model");
				return;
			}
			const current = session.model;
			const sameModel = current?.provider === target.model.provider && current.id === target.model.id;
			const sameThinking = target.thinkingLevel === undefined || target.thinkingLevel === session.thinkingLevel;
			const selector = `${target.model.provider}/${target.model.id}${target.thinkingLevel === undefined ? "" : `:${target.thinkingLevel}`}`;
			// The executor's own list, so a provider that refuses is followed by its next model instead of
			// ending the lane or moving to a planner model.
			const installExecutorList = (): void => {
				if (!session) return;
				session.setConfiguredModelChain("default", target.entries, "model_selection");
				session.seedDefaultFallbackResolution(target.activeIndex, target.skips);
			};
			if (sameModel && sameThinking) {
				installExecutorList();
				skip("same_model_and_level", selector);
				return;
			}
			const marker = {
				reason: `lane_model_switch ${selector}`,
				thinkingLevel: target.thinkingLevel ?? null,
			};
			stage = "commit";
			await session.setModelTemporary(target.model, target.thinkingLevel, {
				persistAsSessionDefault: true,
				cause: "user-selection",
				metadata: marker,
			});
			stage = "committed";
			switched = true;
			// setModelTemporary records a one-model list, so the executor's list goes in after it.
			installExecutorList();
			steer(CHECKLIST_TYPE, await handoffText());
			log(`${marker.reason}: switched after the first ${actionTool} result`);
		} catch (error) {
			const detail = String(error instanceof Error ? error.message : error).slice(0, 300);
			if (stage === "commit") {
				log(`lane_model_switch commit failed; keeping the current model: ${String(error)}`);
				skip("commit_failed", detail);
			} else if (stage === "prepare") {
				log(`lane_model_switch failed before the switch; keeping the current model: ${String(error)}`);
				skip("preparation_failed", detail);
			} else log(`lane_model_switch a step after the switch failed; the switch stands: ${String(error)}`);
		}
	};

	const onCompletedTurn = async (turn: LaneTurn): Promise<void> => {
		if (!session || !armed || turn.message.role !== "assistant") return;
		if (turn.toolResults.some((result) => result.toolName === TODO_TOOL && !result.isError)) todoSeen = true;
		// One nudge per session, and only on a turn with no tool results: repeating it
		// would only re-steer a lane that already chose to stop.
		if (planInjected && turn.toolResults.length === 0 && !continueSent) {
			continueSent = true;
			steer(CONTINUE_TYPE, PREWALK_CONTINUE);
		}
		// The gate opens on a successful todo_write, or when the todo tool is inactive.
		const todoActive = activeTools().includes(TODO_TOOL);
		const actionTool =
			todoSeen || !todoActive
				? turn.toolResults.find((result) => !result.isError && IMPLEMENTATION_TOOLS.has(result.toolName))?.toolName
				: undefined;
		if (!actionTool) {
			if (!planInjected) {
				planInjected = true;
				steer(PLAN_TYPE, PREWALK_PLAN);
				log("lane_model_switch injected the plan nudge");
			}
			return;
		}
		await switchOnce(actionTool, turn);
	};

	/** After a compaction that dropped the handoff text, put it back once. */
	const reAddChecklist = async (pi: LanePi): Promise<void> => {
		if (!session || !switched) return;
		if (
			session.agent.state.messages.some((message) => message.role === "custom" && message.customType === CHECKLIST_TYPE)
		)
			return;
		const content = await handoffText();
		if (steer(CHECKLIST_TYPE, content)) {
			log("lane_model_switch re-added the checklist after compaction");
			return;
		}
		try {
			pi.sendMessage(
				{ customType: CHECKLIST_TYPE, content, display: false, attribution: "agent" },
				{ deliverAs: "nextTurn" },
			);
			log("lane_model_switch re-added the checklist after compaction");
		} catch (error) {
			log(`lane_model_switch checklist re-add failed: ${String(error)}`);
		}
	};

	const noteStart = (event: { toolCallId?: unknown; args?: unknown }): void => {
		if (stopping) return;
		const toolCallId = typeof event.toolCallId === "string" ? event.toolCallId : undefined;
		if (!toolCallId || event.args === undefined) {
			streakSignature = undefined;
			streakCount = 0;
			return;
		}
		if (pendingArgs.size >= PENDING_ARGS_MAX) pendingArgs.clear();
		pendingArgs.set(toolCallId, JSON.stringify(event.args));
	};

	const noteEnd = (event: { toolCallId?: unknown; toolName?: unknown; result?: unknown; isError?: unknown }): void => {
		if (stopping) return;
		const toolCallId = typeof event.toolCallId === "string" ? event.toolCallId : undefined;
		const args = toolCallId === undefined ? undefined : pendingArgs.get(toolCallId);
		if (toolCallId !== undefined) pendingArgs.delete(toolCallId);
		const toolName = typeof event.toolName === "string" ? event.toolName : "";
		if (
			args === undefined ||
			toolName.length === 0 ||
			event.result === undefined ||
			event.result === null ||
			toolCallId === undefined
		) {
			// A call that cannot be compared breaks the streak: it may have been different work.
			streakSignature = undefined;
			streakCount = 0;
			return;
		}
		const signature = `${toolName}\u0000${args}\u0000${digest(event.result, event.isError === true)}`;
		if (streakSignature === signature) streakCount += 1;
		else {
			streakSignature = signature;
			streakCount = 1;
		}
		if (streakCount < REPEAT_STOP) return;
		stopping = true;
		abortPending = true;
		notice(`no_progress ${toolName} repeated ${REPEAT_STOP} times`);
		log(`lane_no_progress tool=${toolName} repeats=${REPEAT_STOP}`);
	};

	const onContext = (event: { messages: LaneMessage[] }): { messages: LaneMessage[] } | undefined => {
		const kept = event.messages.filter((message) => !(message.role === "custom" && message.customType === NOTICE_TYPE));
		if (abortPending && session) {
			abortPending = false;
			// Awaited nowhere: this hook runs inside the loop, and the loop must see the
			// abort signal before it invokes the provider. A rejection is logged, never thrown.
			void Promise.resolve(session.abort({ cause: "tool_abort" })).catch((error: unknown) => {
				log(`lane_no_progress abort failed: ${String(error)}`);
			});
		}
		return kept.length === event.messages.length ? undefined : { messages: kept };
	};

	return {
		register(pi: LanePi): void {
			if (!policy) return;
			activeTools = () => pi.getActiveTools();
			pi.on("gajaeway_lane_bind", (event: { session?: LaneSession; runtimeAdapters?: string; bound?: () => void }) => {
				if (typeof event?.runtimeAdapters === "string") deps.onRuntimeAdapters?.(event.runtimeAdapters);
				if (event?.session) this.bind(event.session);
				if (typeof event?.bound === "function") event.bound();
			});
			// Each prompt is its own run: a follow-up on a live host starts with no streak
			// and no latched stop.
			pi.on("agent_start", () => {
				pendingArgs.clear();
				streakSignature = undefined;
				streakCount = 0;
				stopping = false;
				abortPending = false;
			});
			pi.on("tool_execution_start", noteStart);
			pi.on("tool_execution_end", noteEnd);
			// The context hook filters notices and stops a latched run; the second job
			// applies to every lane, the first only when prewalk steered a notice.
			pi.on("context", onContext);
			if (!prewalk) return;
			pi.on("session_compact", () => reAddChecklist(pi));
		},
		bind(host: LaneSession): void {
			if (!policy) return;
			session = host;
			if (!prewalk) return;
			// A child keeps its assigned model. A session with messages is a resume; the
			// repeat stop still applies, the plan nudge and switch do not re-arm.
			if (host.taskDepth > 0 || host.agent.state.messages.length > 0) {
				log("lane_model_switch not armed: child or resumed session");
				return;
			}
			armed = true;
			if (!host.isExplicitEmptyToolSelection()) {
				void host.activateDiscoveredTools([TODO_TOOL]).then(
					(activated) => {
						if (!activated.includes(TODO_TOOL))
							log(`lane_model_switch could not activate ${TODO_TOOL}; the gate opens on edits`);
					},
					(error: unknown) => log(`lane_model_switch tool activation failed: ${String(error)}`),
				);
			}
			host.agent.onCompletedTurn = onCompletedTurn;
		},
	};
}

function isPlanNudge(message: LaneMessage): boolean {
	return message.role === "custom" && message.customType === PLAN_TYPE;
}

function digest(result: unknown, isError: boolean): string {
	const text = JSON.stringify({ isError, result });
	let hash = 5381;
	for (let index = 0; index < text.length; index++) hash = ((hash << 5) + hash + text.charCodeAt(index)) | 0;
	return (hash >>> 0).toString(16);
}

/** gjc extension entry point. `pi` is the extension API; the factory registers here. */
export default async function lanePolicyExtension(pi: LanePi): Promise<void> {
	let runtimeAdapters: string | undefined;
	const extension = createLaneExtension({
		env: process.env,
		onRuntimeAdapters: (url) => {
			runtimeAdapters = url;
		},
		renderGuidance: async (cwd: string) => {
			// The host copies extensions into a temp directory and reports the adapters
			// module relative to its own package, so an installed prefix stays relocatable.
			if (runtimeAdapters === undefined) throw new Error("the lane host did not provide the runtime adapters URL");
			const module = (await import(runtimeAdapters)) as {
				renderAgentPromptAdditions(input: { cwd: string; agentName: string }): Promise<{ appendix: string }>;
			};
			return (await module.renderAgentPromptAdditions({ cwd, agentName: "executor" })).appendix;
		},
		log: (line) => console.error(line),
	});
	extension.register(pi);
}
