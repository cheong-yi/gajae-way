import { afterEach, expect, test } from "bun:test";
import { mkdir, mkdtemp, readdir, readFile, realpath, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { originKey } from "@gajae-gateway/protocol";
import { GlobalGjcClient, waitForBroker } from "../src/orchestrator/broker";
import { readLanePane, saveChildPane } from "../src/orchestrator/firstmate-pane";
import { gjcSupportsConditionalTerminalAbort } from "../src/orchestrator/gjc-contract";
import { LaneGovernor } from "../src/orchestrator/lane-governor";
import { BrokerSessionPort } from "../src/orchestrator/session-port";
import { TailRunner } from "../src/orchestrator/tail-runner";
import { WorkLaneManager } from "../src/orchestrator/work-lane";
import { type FirstmateAssignment, Store } from "../src/store";

/**
 * Lanes that launch a helper with `await: true`, and lanes that switch models, on a real gjc broker and session host with a
 * scripted model on 127.0.0.1. Point GAJAEWAY_E2E_GJC at the gjc executable to test, as an absolute
 * path: the other live tests read `1` and `ci-local.sh` sets `0` to skip them. TMPDIR must be
 * a folder of yours with mode 0700, or every session create times out. `docs/deployment.md` has the
 * command.
 */
const executable = process.env.GAJAEWAY_E2E_GJC;
const liveTest = executable?.startsWith("/") ? test : test.skip;
const FINAL = "FINAL_AFTER_HELPER";
const cleanups: Array<() => Promise<unknown> | unknown> = [];
afterEach(async () => {
	for (const cleanup of cleanups.splice(0).reverse()) await cleanup();
});

/** `shell` runs one shell command after its release, then finishes. */
type Helper = "ok" | "fail" | "never" | "shell";
/** Where gjc compacts and then continues the same turn: before the launch, or on the first request after it. */
type Compact = "mid-run" | "overflow" | "after launch";
const SUMMARY = "SUMMARY_OF_EARLIER_WORK";

/** The executor's list, and which of its models refuse. `planner` is the list the lane plans on. */
interface Switch {
	readonly planner?: readonly string[];
	readonly executor: readonly string[];
	readonly refuse: readonly string[];
}
const ONE_REFUSING: Switch = { executor: ["fake/fake"], refuse: ["fake"] };

/** With `failure`, the lane plans on one model, switches, and the refusing models answer with that status. */
function scriptedModel(helper: Helper, compact?: Compact, failure?: number, models = ONE_REFUSING) {
	const calls: string[] = [];
	let release: () => void = () => {};
	const released = new Promise<void>((resolve) => (release = resolve));
	let pause: () => void = () => {};
	const pausing = new Promise<void>((resolve) => (pause = resolve));
	const chunk = (delta: object, finish: string | null, promptTokens = 3000) =>
		`data: ${JSON.stringify({
			id: `c${calls.length}`,
			object: "chat.completion.chunk",
			created: 1,
			model: "fake",
			choices: [{ index: 0, delta, finish_reason: finish }],
			...(finish
				? { usage: { prompt_tokens: promptTokens, completion_tokens: 20, total_tokens: promptTokens + 20 } }
				: {}),
		})}\n\n`;
	const reply = (content: string, tool?: { name: string; args: unknown }, promptTokens?: number) =>
		new Response(
			chunk(
				tool
					? {
							role: "assistant",
							tool_calls: [
								{
									index: 0,
									id: `call_${calls.length}`,
									type: "function",
									function: { name: tool.name, arguments: JSON.stringify(tool.args) },
								},
							],
						}
					: { role: "assistant", content },
				null,
			) +
				chunk({}, tool ? "tool_calls" : "stop", promptTokens) +
				"data: [DONE]\n\n",
			{ headers: { "content-type": "text/event-stream" } },
		);
	const server = Bun.serve({
		hostname: "127.0.0.1",
		port: 0,
		idleTimeout: 0,
		async fetch(request) {
			const body = (await request.json()) as {
				model: string;
				messages: Array<{ role: string; content: unknown }>;
				tools?: Array<{ function: { name: string } }>;
			};
			const text = JSON.stringify(body.messages);
			const tools = body.tools?.map((tool) => tool.function.name) ?? [];
			if (text.includes("PAUSABLE_HELPER") && !text.includes("PARENT_TASK")) {
				calls.push("pausable-helper");
				await pausing;
				// A helper pauses after its tool call.
				return reply("", { name: "read", args: { path: "." } });
			}
			if (text.includes("HELPER_ASSIGNMENT") && !text.includes("PARENT_TASK")) {
				calls.push("helper");
				await released;
				if (helper === "fail")
					return Response.json(
						{ error: { message: "scripted refusal", type: "invalid_request_error" } },
						{ status: 400 },
					);
				if (helper === "shell") {
					if (!calls.includes("helper-shell")) {
						calls.push("helper-shell");
						return reply("", { name: "bash", args: { command: "echo SHELL_$((40+2))" } });
					}
					calls.push(text.includes("SHELL_42") ? "helper-shell-ran" : "helper-shell-refused");
				}
				if (tools.includes("yield")) return reply("", { name: "yield", args: { result: { data: "HELPER_RESULT" } } });
				return reply("HELPER_RESULT");
			}
			if (!text.includes("PARENT_TASK")) {
				calls.push("other");
				return reply("ready");
			}
			if (failure !== undefined) {
				// A lane that plans on a refusing model gets its plan and first edit from it.
				const planning = models.planner?.includes(`fake/${body.model}`) && !calls.includes("first-edit");
				if (models.refuse.includes(body.model) && !planning) {
					calls.push("worker-error", `refused:${body.model}`);
					return Response.json({ error: { message: "scripted outage", type: "server_error" } }, { status: failure });
				}
				if (body.model.startsWith("worker-")) {
					calls.push(`answered:${body.model}`);
					return reply(FINAL);
				}
				if (!calls.includes("plan")) {
					calls.push("plan");
					const list = [{ phase: "Work", items: ["Write a.txt"] }];
					return reply("", { name: "todo_write", args: { ops: [{ op: "init", list }] } });
				}
				calls.push("first-edit");
				return reply("", { name: "write", args: { path: "a.txt", content: "a" } });
			}
			if (compact && tools.length === 0) {
				calls.push("summary");
				return reply(`PARENT_TASK ${SUMMARY}`);
			}
			if (!tools.includes("task") && calls.length < 3) {
				calls.push("parent-activate");
				return reply(
					"",
					{ name: "search_tool_bm25", args: { query: "task launch subagents", limit: 5 } },
					compact === "mid-run" ? 95_000 : undefined,
				);
			}
			if (compact === "overflow" && !calls.includes("summary")) {
				calls.push("parent-overflow");
				return Response.json(
					{ error: { message: "maximum context length is 100000 tokens", code: "context_length_exceeded" } },
					{ status: 400 },
				);
			}
			if (text.includes("PAUSE_THE_HELPER")) {
				if (calls.includes("parent-pause")) pause();
				else {
					calls.push("parent-pause");
					const id = text.match(/\d+-Pausable/)?.[0] ?? "Pausable";
					return reply("", { name: "subagent", args: { action: "pause", ids: [id] } });
				}
			}
			const pausable = text.includes("LAUNCH_PAUSABLE");
			const launch = pausable ? "parent-launch-pausable" : "parent-launch";
			if (calls.includes(launch)) {
				calls.push(text.includes(SUMMARY) ? "parent-final-after-summary" : "parent-final");
				return reply(FINAL);
			}
			if (compact && compact !== "after launch") expect(text).toContain(SUMMARY);
			calls.push(launch);
			const task = pausable
				? { id: "Pausable", assignment: "PAUSABLE_HELPER: read, then reply." }
				: { id: "Helper", assignment: "HELPER_ASSIGNMENT: reply." };
			return reply(
				"",
				{ name: "task", args: { agent: "executor", tasks: [{ ...task, description: "helper", await: true }] } },
				compact === "after launch" ? 95_000 : undefined,
			);
		},
	});
	cleanups.push(() => {
		release();
		pause();
		return server.stop(true);
	});
	return { calls, release, port: server.port };
}

async function liveLane(helper: Helper, compact?: Compact, failure?: number, models = ONE_REFUSING) {
	const root = await realpath(await mkdtemp(join(tmpdir(), "aw-")));
	cleanups.push(() => rm(root, { recursive: true, force: true }));
	const agentDir = join(root, "agent");
	const home = join(root, "home");
	const service = join(root, "service");
	const repo = join(root, "repo");
	for (const path of [agentDir, home, service, repo]) await mkdir(path, { mode: 0o700 });
	const git = (...args: string[]) => {
		const result = Bun.spawnSync(["git", "-C", repo, "-c", "user.name=t", "-c", "user.email=t@example.test", ...args]);
		if (result.exitCode !== 0) throw new Error(result.stderr.toString());
		return result.stdout.toString().trim();
	};
	git("init", "-q", "-b", "main");
	git("commit", "-q", "--allow-empty", "-m", "start");
	git("init", "-q", "--bare", join(root, "origin.git"));
	git("remote", "add", "origin", join(root, "origin.git"));
	git("push", "-q", "-u", "origin", "main");
	const model = scriptedModel(helper, compact, failure, models);
	const provider = (name: string, keyEnv: string, ids: readonly string[]) =>
		`  ${name}:\n    baseUrl: http://127.0.0.1:${model.port}/v1\n    apiKeyEnv: ${keyEnv}\n    api: openai-completions\n    auth: apiKey\n    models:\n${ids.map((id) => `      - id: ${id}\n        input: [text]\n        contextWindow: 100000\n        maxTokens: 4096\n`).join("")}`;
	await writeFile(
		join(agentDir, "models.yml"),
		`providers:\n${provider("fake", "FAKE_KEY", ["fake", "planner-a", "planner-b", "worker-b", "worker-c"])}${provider("keyless", "UNSET_KEY", ["worker-a"])}`,
		{ mode: 0o600 },
	);
	await writeFile(
		join(agentDir, "config.yml"),
		// The shortest limits gjc accepts. The hard cap must outlast the idle limit to be told apart from it.
		`modelRoles:\n  default: ${failure === undefined ? "fake/fake" : `[${(models.planner ?? ["fake/planner-a", "fake/planner-b"]).join(", ")}]\ntask:\n  agentModelOverrides:\n    executor: [${models.executor.join(", ")}]`}\nsdk:\n  promptDeadlineMs: 60000\n  promptMaxRuntimeMs: 100000\ncompaction:\n  keepRecentTokens: 1\n`,
	);
	// Nothing else is inherited: a lane's shell carries the GJC_* paths of the live broker.
	const env = {
		PATH: process.env.PATH,
		HOME: home,
		TMPDIR: tmpdir(),
		LANG: "C.UTF-8",
		FAKE_KEY: "x",
		GJC_CODING_AGENT_DIR: agentDir,
	};
	const daemon = Bun.spawn([executable!, "sdk", "broker", "run", "--agent-dir", agentDir], {
		cwd: repo,
		env,
		stdout: "ignore",
		stderr: Bun.file(join(root, "broker.err")),
	});
	cleanups.push(async () => {
		if (daemon.exitCode !== null) console.error(await Bun.file(join(root, "broker.err")).text());
		daemon.kill("SIGTERM");
		await daemon.exited;
		// Session hosts outlive their broker. The scratch agent folder in their environment marks this test's own.
		for (let round = 0; ; round++) {
			let left = 0;
			for (const pid of (await readdir("/proc")).filter((name) => /^\d+$/.test(name))) {
				const environ = await readFile(`/proc/${pid}/environ`, "utf8").catch(() => "");
				if (Number(pid) === process.pid || !environ.split("\0").includes(`GJC_CODING_AGENT_DIR=${agentDir}`)) continue;
				left++;
				try {
					process.kill(Number(pid), "SIGKILL");
				} catch {} // It exited after the read.
			}
			if (left === 0) return;
			if (round === 100) throw new Error(`${left} gjc processes of ${agentDir} survived SIGKILL`);
			await Bun.sleep(50);
		}
	});
	const broker = new GlobalGjcClient({ executable: executable!, agentDir, cwd: repo, log: () => {} });
	await waitForBroker("preflight", () => broker.preflight(), { initialMs: 200, deadlineMs: 30_000, log: () => {} });
	await broker.start();
	cleanups.push(() => broker.stop());
	const authority = { canonicalAgentDir: agentDir, identity: `gjc:${agentDir}` };
	const open = async () => {
		const db = await Store.open(join(root, "gateway.db"));
		db.transaction((tx) => db.bindings.initializeAuthority(tx, authority, db.inspectBrokerAuthority().populated));
		const port = new BrokerSessionPort({
			gatewayHome: home,
			brokerGeneration: () => broker.generation,
			gjcVersion: () => broker.gjcVersion,
			// As boot.ts wires it. Without it the port withholds the hold these tests are about.
			conditionalAbortSupported: () => gjcSupportsConditionalTerminalAbort(broker.gjcVersion),
			database: db,
			cli: (args, cliOptions) => broker.cli(args, cliOptions),
			authority,
			tailRunner: new TailRunner({ stream: (id) => broker.openStream(id), repo }),
		});
		const manager = new WorkLaneManager({
			database: db,
			port,
			lanes: new LaneGovernor({ database: db, sessionPort: port, laneRoot: home, maxLanes: 2 }),
			gajaewayHome: home,
			serviceDirectory: service,
			brokerGeneration: () => broker.generation,
			waitTimeoutMs: 60_000,
		});
		return { db, port, manager };
	};
	let current = await open();
	cleanups.push(async () => {
		await current.manager.stop();
		for (const row of current.db.bindings.workLaneRows())
			await current.port.close({ sessionId: row.gjc_session_id, repo }).catch(() => {});
		current.db.close();
	});
	return {
		root,
		repo,
		authority,
		git,
		model,
		get db() {
			return current.db;
		},
		get manager() {
			return current.manager;
		},
		get port() {
			return current.port;
		},
		restart: async () => {
			await current.manager.stop();
			current.db.close();
			current = await open();
			await current.manager.recover();
		},
	};
}

type Live = Awaited<ReturnType<typeof liveLane>>;

async function start(live: Live, firstmate: boolean, prewalk?: boolean): Promise<string> {
	const text = "PARENT_TASK: launch the helper, then reply.";
	if (!firstmate) {
		const started = await live.manager.start({ name: "a", text, cwd: live.repo });
		if (!started.started) throw new Error(`lane held: ${JSON.stringify(started)}`);
		return started.opRef;
	}
	const path = join(live.root, "assigned");
	live.git("worktree", "add", "-q", "-b", "firstmate/a", path);
	live.git("-C", path, "push", "-q", "origin", "firstmate/a");
	const assignment: FirstmateAssignment = {
		taskId: "task-a",
		name: "a",
		ownerId: "owner",
		messageId: "assignment-message",
		thread: { platform: "discord", kind: "thread", conversationId: "task-thread", parentId: "cockpit" },
		mandate: { id: "mandate-a", text, commit: false, push: false },
		worktree: {
			path,
			commonDir: live.git("-C", path, "rev-parse", "--path-format=absolute", "--git-common-dir"),
			gitDir: live.git("-C", path, "rev-parse", "--absolute-git-dir"),
			branch: "firstmate/a",
		},
	};
	await live.manager.startFirstmate(assignment);
	const child = {
		platform: "discord",
		kind: "thread",
		conversationId: "pane-a",
		parentId: "cockpit",
		threadVisibility: "public",
	} as const;
	if (!readLanePane(live.db, "a"))
		saveChildPane(live.db, {
			parentOrigin: assignment.thread,
			childOrigin: child,
			taskId: "task-a",
			laneName: "a",
			personaOriginKey: originKey(assignment.thread),
			createdByGateway: live.db.instanceId,
		});
	const callerSessionId = live.db.bindings.getSessionRecord(originKey(child))?.sessionId || crypto.randomUUID();
	live.db.transaction((tx) =>
		live.db.bindings.recordOwnedBinding(tx, {
			authority: live.authority,
			sessionId: callerSessionId,
			originKey: originKey(child),
			epoch: 0,
			repo: live.repo,
		}),
	);
	const started = await live.manager.start({ name: "a", text, cwd: path, resume: false, callerSessionId, prewalk });
	if (!started.started) throw new Error(`lane held: ${JSON.stringify(started)}`);
	expect(live.db.work.firstmate.attempt(started.opRef)).toBeDefined();
	return started.opRef;
}

async function until(done: () => boolean, what: () => string, timeoutMs = 60_000): Promise<void> {
	const deadline = Date.now() + timeoutMs;
	while (!done()) {
		if (Date.now() > deadline) throw new Error(`timed out: ${what()}`);
		await Bun.sleep(100);
	}
}

const describeAttempt = (live: Live, opRef: string) => {
	const runtime = live.db.work.workAttemptGet(opRef);
	return JSON.stringify({
		settledAt: runtime?.settledAt,
		terminal: runtime?.terminal,
		output: runtime?.output,
		calls: live.model.calls,
	});
};

for (const firstmate of [false, true]) {
	const kind = firstmate ? "FirstMate round" : "ordinary lane";
	for (const [name, helper, during, compact] of [
		["a helper that finishes", "ok", undefined, undefined],
		["a helper that fails", "fail", undefined, undefined],
		["a gateway restart while waiting", "ok", "restart", undefined],
		["a helper launched after a mid-run compaction", "ok", undefined, "mid-run"],
		["a helper launched after a context overflow", "ok", undefined, "overflow"],
		["a compaction once the helper is done", "ok", undefined, "after launch"],
		["a steer that compacts while waiting", "ok", "steer", "after launch"],
	] as const)
		liveTest(
			`${kind}: ${name}`,
			async () => {
				const live = await liveLane(helper, compact);
				const opRef = await start(live, firstmate);
				await until(
					() => live.model.calls.includes("helper"),
					() => describeAttempt(live, opRef),
				);
				if (during === "steer") {
					const { sessionId, cwd } = live.db.work.workAttemptGet(opRef)!;
					await live.port.steer({ sessionId, repo: cwd, text: "PARENT_TASK: status?", clientRef: "steer-1" });
					await until(
						() => live.model.calls.includes("parent-final-after-summary"),
						() => describeAttempt(live, opRef),
					);
				}
				// Longer than the observer's fallback poll: the attempt must still be open and clean.
				await Bun.sleep(7_000);
				expect(live.db.work.workAttemptGet(opRef)).toMatchObject({ settledAt: null, terminal: null });
				if (during === "restart") await live.restart();
				live.model.release();
				await until(
					() => live.db.work.workAttemptGet(opRef)?.settledAt !== null,
					() => describeAttempt(live, opRef),
				);
				const runtime = live.db.work.workAttemptGet(opRef)!;
				expect(runtime.terminal?.reasonCode).toBe("end_turn");
				expect(runtime.output).toMatchObject({ disposition: "available", excerpt: FINAL });
				if (compact) expect(live.model.calls).toContain("summary");
			},
			180_000,
		);
	liveTest(
		`${kind}: a helper that never ends is stopped at the hard cap, not the idle limit, also after a restart`,
		async () => {
			const live = await liveLane("never");
			const opRef = await start(live, firstmate);
			await until(
				() => live.model.calls.includes("helper"),
				() => describeAttempt(live, opRef),
			);
			await live.restart();
			await until(
				() => live.db.work.workAttemptGet(opRef)?.settledAt !== null,
				() => describeAttempt(live, opRef),
				130_000,
			);
			const runtime = live.db.work.workAttemptGet(opRef)!;
			expect(runtime.terminal).toMatchObject({ reasonCode: "prompt_deadline_exceeded" });
			expect(Date.parse(runtime.settledAt!) - Date.parse(runtime.startedAt)).toBeGreaterThan(90_000);
			expect(live.model.calls).not.toContain("parent-final");
			expect(await live.port.runningJobs({ sessionId: runtime.sessionId, repo: runtime.cwd })).toEqual([]);
			await until(
				() => JSON.parse(live.db.work.laneJobJson(runtime.jobId)!).state !== "running",
				() => describeAttempt(live, opRef),
			);
			if (firstmate) return;
			// The stopped turn's helper must not hold the next attempt.
			const next = await live.manager.start({ name: "a", text: "PARENT_TASK: go on.", cwd: live.repo, resume: true });
			if (!next.started) throw new Error(`lane held: ${JSON.stringify(next)}`);
			await until(
				() => live.db.work.workAttemptGet(next.opRef)?.settledAt !== null,
				() => describeAttempt(live, next.opRef),
			);
			expect(live.db.work.workAttemptGet(next.opRef)!.terminal?.reasonCode).toBe("end_turn");
		},
		240_000,
	);
}

for (const failure of [429, 500, 503])
	liveTest(
		`ordinary lane: a provider error after the model switch (${failure}) fails the attempt with that error`,
		async () => {
			const live = await liveLane("ok", undefined, failure);
			const started = await live.manager.start({ name: "a", text: "PARENT_TASK", cwd: live.repo, prewalk: true });
			if (!started.started) throw new Error(`lane held: ${JSON.stringify(started)}`);
			await until(
				() => live.db.work.workAttemptGet(started.opRef)?.settledAt !== null,
				() => describeAttempt(live, started.opRef),
			);
			expect(live.model.calls).toContain("first-edit");
			expect(live.model.calls).toContain("worker-error");
			const runtime = live.db.work.workAttemptGet(started.opRef)!;
			expect(runtime.terminal?.status?.status).toBe("failed");
			expect(runtime.output.providerError).toContain("scripted outage");
			expect(JSON.parse(live.db.work.laneJobJson(runtime.jobId)!)).toMatchObject({ state: "awaiting_operator" });
			const sessions = join(live.root, "agent", "sessions");
			const file = (await readdir(sessions, { recursive: true })).find((name) =>
				name.endsWith(`_${runtime.sessionId}.jsonl`),
			);
			expect(await readFile(join(sessions, file!), "utf8")).toContain("scripted outage");
		},
		180_000,
	);

for (const [name, models, expected] of [
	[
		"the first model refuses, the second finishes",
		{ executor: ["fake/fake", "fake/worker-b"], refuse: ["fake"] },
		{ refused: ["fake"], answered: "worker-b" },
	],
	[
		"the lane planned on one model, the first refuses, the second finishes",
		{ planner: ["fake/planner-a"], executor: ["fake/fake", "fake/worker-b"], refuse: ["fake"] },
		{ refused: ["fake"], answered: "worker-b" },
	],
	[
		"the lane planned on the list's first model, which refuses, the second finishes",
		{ planner: ["fake/fake", "fake/planner-b"], executor: ["fake/fake", "fake/worker-b"], refuse: ["fake"] },
		{ refused: ["fake"], answered: "worker-b" },
	],
	[
		"the first two refuse, the third finishes",
		{ executor: ["fake/fake", "fake/worker-b", "fake/worker-c"], refuse: ["fake", "worker-b"] },
		{ refused: ["fake", "worker-b"], answered: "worker-c" },
	],
	[
		"every model refuses",
		{ executor: ["fake/fake", "fake/worker-b"], refuse: ["fake", "worker-b"] },
		{ refused: ["fake", "worker-b"], answered: undefined },
	],
	[
		"the first model has no API key, the next is used",
		{ executor: ["keyless/worker-a", "fake/worker-c"], refuse: [] },
		{ refused: [], answered: "worker-c" },
	],
] as const)
	liveTest(
		`ordinary lane: provider error after the model switch, executor list: ${name}`,
		async () => {
			const live = await liveLane("ok", undefined, 429, models);
			const started = await live.manager.start({ name: "a", text: "PARENT_TASK", cwd: live.repo, prewalk: true });
			if (!started.started) throw new Error(`lane held: ${JSON.stringify(started)}`);
			await until(
				() => live.db.work.workAttemptGet(started.opRef)?.settledAt !== null,
				() => describeAttempt(live, started.opRef),
			);
			const calls = live.model.calls.filter((call) => /^(refused|answered):/.test(call));
			expect([...new Set(calls)]).toEqual([
				...expected.refused.map((id) => `refused:${id}`),
				...(expected.answered ? [`answered:${expected.answered}`] : []),
			]);
			const runtime = live.db.work.workAttemptGet(started.opRef)!;
			if (expected.answered) {
				expect(runtime.terminal?.reasonCode).toBe("end_turn");
				expect(runtime.output).toMatchObject({ disposition: "available", excerpt: FINAL });
				return;
			}
			expect(runtime.terminal?.status?.status).toBe("failed");
			expect(runtime.output.providerError).toContain("scripted outage");
			expect(JSON.parse(live.db.work.laneJobJson(runtime.jobId)!)).toMatchObject({ state: "awaiting_operator" });
			const sessions = join(live.root, "agent", "sessions");
			const file = (await readdir(sessions, { recursive: true })).find((entry) =>
				entry.endsWith(`_${runtime.sessionId}.jsonl`),
			);
			expect(await readFile(join(sessions, file!), "utf8")).toContain("scripted outage");
		},
		180_000,
	);

for (const failure of [400, 429, 500, 503])
	liveTest(
		`FirstMate round: a provider error (${failure}) is reported without the ten-minute receipt hold`,
		async () => {
			const live = await liveLane("ok", undefined, failure);
			const opRef = await start(live, true, true);
			await until(
				() => live.db.work.workAttemptGet(opRef)?.settledAt !== null,
				() => describeAttempt(live, opRef),
			);
			const runtime = live.db.work.workAttemptGet(opRef)!;
			expect(runtime.terminal?.status?.status).toBe("failed");
			expect(runtime.output.providerError).toContain("scripted outage");
			expect(runtime.output).toMatchObject({ disposition: "unavailable", reads: 3 });
			expect(JSON.parse(live.db.work.laneJobJson(runtime.jobId)!)).toMatchObject({ state: "awaiting_operator" });
		},
		180_000,
	);

liveTest(
	"a helper runs a shell command after its parent's client reconnected",
	async () => {
		const live = await liveLane("shell");
		const opRef = await start(live, false);
		await until(
			() => live.model.calls.includes("helper"),
			() => describeAttempt(live, opRef),
		);
		await live.restart();
		// The old client's permission lease lasts 15 seconds.
		await Bun.sleep(20_000);
		live.model.release();
		await until(
			() => live.db.work.workAttemptGet(opRef)?.settledAt !== null,
			() => describeAttempt(live, opRef),
		);
		expect(live.model.calls).toContain("helper-shell-ran");
		expect(live.db.work.workAttemptGet(opRef)!.terminal?.reasonCode).toBe("end_turn");
	},
	180_000,
);

liveTest(
	"a turn stopped at its deadline stops its own paused helper, not a helper of an earlier turn",
	async () => {
		const live = await liveLane("ok");
		const settled = (opRef: string, timeoutMs?: number) =>
			until(
				() => live.db.work.workAttemptGet(opRef)?.settledAt !== null,
				() => describeAttempt(live, opRef),
				timeoutMs,
			);
		const attempt = async (text: string) => {
			const started = await live.manager.start({ name: "a", text, cwd: live.repo, resume: true });
			if (!started.started) throw new Error(`lane held: ${JSON.stringify(started)}`);
			return started.opRef;
		};
		const first = await attempt("Say ready.");
		await settled(first);
		const { sessionId } = live.db.work.workAttemptGet(first)!;
		const session = { sessionId, repo: live.repo };
		// A prompt without the hold ends at its launch, and its helper keeps running.
		await live.port.send({ ...session, text: "PARENT_TASK: launch.", opRef: `${first}-earlier` });
		await until(
			() => live.model.calls.includes("helper"),
			() => JSON.stringify(live.model.calls),
		);
		const earlier = await live.port.runningJobs(session);
		expect(earlier).toHaveLength(1);

		const second = await attempt("PARENT_TASK: LAUNCH_PAUSABLE.");
		await until(
			() => live.model.calls.includes("pausable-helper"),
			() => describeAttempt(live, second),
		);
		await live.port.steer({ ...session, text: "PARENT_TASK: PAUSE_THE_HELPER.", clientRef: "steer-1" });
		await settled(second, 130_000);
		expect(live.db.work.workAttemptGet(second)!.terminal?.reasonCode).toBe("prompt_deadline_exceeded");
		expect(live.model.calls).toContain("parent-pause");
		expect((await live.port.runningJobs(session)).map((job) => job.id)).toEqual(earlier.map((job) => job.id));

		// With the earlier helper done, nothing is left that could hold the next attempt.
		live.model.release();
		const third = await attempt("PARENT_TASK: go on.");
		await settled(third);
		expect(live.db.work.workAttemptGet(third)!.terminal?.reasonCode).toBe("end_turn");
	},
	240_000,
);
