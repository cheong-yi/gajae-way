import { expect, spyOn, test } from "bun:test";
import { mkdir, mkdtemp, realpath, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import {
	type OriginRef,
	originKey,
	type WorkApproveResult,
	type WorkFirstmateAssignmentParams,
	type WorkFirstmateRetireResult,
} from "@gajae-gateway/protocol";
import { GajaewayClient } from "../../sdk/src/client";
import type { GatewayConfig } from "../src/config";
import { MonitorRegistry } from "../src/monitors/registry";
import { paneClosed, readChildPane, readLanePane } from "../src/orchestrator/firstmate-pane";
import * as ghChecks from "../src/orchestrator/gh-checks";
import { type GatewayServer, startUnixServer } from "../src/server/server";
import { Store } from "../src/store";
import { attachTestBrokerOwnership, ScriptedSessionPort } from "./session-port.fake";

async function until(predicate: () => boolean) {
	for (let index = 0; index < 2000 && !predicate(); index++) await Bun.sleep(5);
	expect(predicate()).toBe(true);
}

type Send = (where: OriginRef, messageId: string, text: string, authorId: string) => Promise<{ engaged: boolean }>;

/**
 * A closed pane refuses the line before the inbox, binds nothing, and starts no turn.
 * The barrier is one completed turn in a fresh unrelated thread. Other sessions in the
 * same test may still send, so that turn is not required to be the only send.
 */
function noPersona(db: Store, port: ScriptedSessionPort, client: () => GajaewayClient, child: OriginRef) {
	const childKey = originKey(child);
	const childBinds = () => port.binds.filter((bind) => bind.originKey === childKey).length;
	const send: Send = (where, messageId, text, authorId) =>
		client().request<{ engaged: boolean }>("chat.send", {
			origin: where,
			messageId,
			text,
			engagement: { mentioned: where !== child, group: true, authorId },
		});
	return async (messageId: string, text: string) => {
		const attemptsBefore = port.sendAttempts.length;
		const bindsBefore = childBinds();
		expect((await send(child, messageId, text, "human")).engaged).toBe(false);
		const barrier: OriginRef = { ...child, conversationId: `barrier-${messageId}` };
		const barrierId = `${messageId}-barrier`;
		expect((await send(barrier, barrierId, "Status?", "observer")).engaged).toBe(true);
		await until(() => db.inbox.messageDisposition(originKey(barrier), barrierId)?.message.turn_state === "done");
		const barrierSession = db.bindings.getSessionRecord(originKey(barrier))?.sessionId;
		expect(barrierSession).toBeTruthy();
		expect(port.sendAttempts.slice(attemptsBefore).some((input) => input.sessionId === barrierSession)).toBe(true);
		expect(db.inbox.messageDisposition(childKey, messageId)).toBeUndefined();
		expect(childBinds()).toBe(bindsBefore);
		expect(db.bindings.getSessionRecord(childKey)?.sessionId).toBeFalsy();
	};
}

/** Every Discord-bound frame the gateway pushes to the in-process adapter connection. */
function recordAdapterEvents(adapter: GajaewayClient) {
	const events: { event: string; origin?: string; text?: string }[] = [];
	for (const event of ["chat.message", "chat.progress", "monitor.event", "discord.thread.open"])
		adapter.on(event, (value) => {
			const payload = value as { origin?: OriginRef; text?: string };
			events.push({
				event,
				...(payload.origin ? { origin: originKey(payload.origin) } : {}),
				...(payload.text ? { text: payload.text } : {}),
			});
		});
	return events;
}

/**
 * Discord is reached only through frames to the in-process adapter: the pane opens it answered,
 * and ordinary chat frames. No other frame kind went out (nothing was fetched: see noNetwork).
 */
function expectAdapterOnly(events: readonly { event: string }[], paneOpens: number) {
	expect(events.filter((frame) => frame.event === "discord.thread.open")).toHaveLength(paneOpens);
	expect(events.every((frame) => ["discord.thread.open", "chat.message", "chat.progress"].includes(frame.event))).toBe(
		true,
	);
}

const SENTINEL = "owner-work.txt";
const SENTINEL_BODY = "uncommitted owner work\n";

/** A spawned command that could discard checkout work: git reset/merge/rm and kin, or a plain rm. */
function destructive(command: readonly string[]): boolean {
	const [executable = "", ...rest] = command;
	const base = executable.split("/").at(-1);
	if (base === "rm") return true;
	if (base !== "git") return false;
	if (rest.includes("worktree") && rest.includes("remove")) return true;
	return rest.some((arg) => ["reset", "merge", "rm", "clean", "restore", "stash", "checkout", "switch"].includes(arg));
}

/**
 * Watches one task checkout and the process's outside reach: every spawned argv and every fetch.
 * The gateway's only Discord surface in these fixtures is the in-process adapter connection.
 */
function watchCheckout(path: string, head: () => string) {
	const spawn = spyOn(Bun, "spawn");
	const spawnSync = spyOn(Bun, "spawnSync");
	const fetch = spyOn(globalThis, "fetch");
	const argv = (call: unknown[]): string[] => {
		const first = call[0] as string[] | { cmd: string[] };
		return [...(Array.isArray(first) ? first : first.cmd)].map(String);
	};
	const spawned = () => [...spawn.mock.calls, ...spawnSync.mock.calls].map((call) => argv(call as unknown[]));
	return {
		/** Positive control: the recorder sees the gateway's own dirty-checkout probe of this path. */
		sawDirtyProbe: () =>
			expect(
				spawn.mock.calls.some((call) => {
					const command = argv(call as unknown[]);
					return command.includes(path) && command.includes("--untracked-files=all");
				}),
			).toBe(true),
		write: () => Bun.write(join(path, SENTINEL), SENTINEL_BODY),
		/** The sentinel is still there with its bytes, HEAD is where it was, and nothing destructive ran. */
		intact: async (expectedHead: string) => {
			expect(await Bun.file(join(path, SENTINEL)).exists()).toBe(true);
			expect(await Bun.file(join(path, SENTINEL)).text()).toBe(SENTINEL_BODY);
			expect(head()).toBe(expectedHead);
			expect(spawned().filter(destructive)).toEqual([]);
		},
		noNetwork: () => expect(fetch).not.toHaveBeenCalled(),
		restore: () => {
			spawn.mockRestore();
			spawnSync.mockRestore();
			fetch.mockRestore();
		},
	};
}

test("pane wire records gateway creation, kicks off the child persona once, and waits for a running child turn before close", async () => {
	const directory = await realpath(await mkdtemp(join(tmpdir(), "gajaeway-pane-wire-")));
	const repo = join(directory, "repo");
	await mkdir(repo);
	const git = (...args: string[]) => {
		const result = Bun.spawnSync(["git", "-C", repo, ...args], {
			env: {
				...process.env,
				GIT_AUTHOR_NAME: "fixture",
				GIT_AUTHOR_EMAIL: "fixture@example.test",
				GIT_COMMITTER_NAME: "fixture",
				GIT_COMMITTER_EMAIL: "fixture@example.test",
			},
			stdout: "pipe",
			stderr: "pipe",
		});
		if (result.exitCode) throw new Error(result.stderr.toString());
		return result.stdout.toString().trim();
	};
	git("init", "-q");
	git("remote", "add", "origin", "https://example.test/org/gajae-way.git");
	git("commit", "--allow-empty", "-qm", "fixture");
	const path = join(directory, "assigned");
	git("worktree", "add", "-qb", "firstmate/pane", path);
	const assignment: WorkFirstmateAssignmentParams = {
		taskId: "pane-task",
		name: "pane",
		ownerId: "owner",
		messageId: "assignment",
		thread: { platform: "discord", kind: "thread", conversationId: "parent-thread", parentId: "cockpit" },
		mandate: { id: "mandate", text: "Fix the scoped parser", commit: false, push: false },
		worktree: {
			path,
			commonDir: await realpath(git("-C", path, "rev-parse", "--path-format=absolute", "--git-common-dir")),
			gitDir: await realpath(git("-C", path, "rev-parse", "--absolute-git-dir")),
			branch: "firstmate/pane",
		},
	};
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		channels: {
			"discord:cockpit": { engagement: "open", audience: "all" },
			"discord:repo-channel": { engagement: "open", audience: "all" },
		},
	};
	const db = await Store.open(config.dbPath);
	const child: OriginRef = {
		platform: "discord",
		kind: "thread",
		conversationId: "child-pane",
		parentId: "repo-channel",
		threadVisibility: "public",
	};
	let childBinds = 0;
	let holdChildTurn = false;
	let heldChildOpRef: string | undefined;
	const directive = `[POST:${originKey(child)}] Owner pane note\n[WAKE:lane:pane] Information only\n[WATCH:${originKey(child)}] 30m wait for human child input`;
	const port = new ScriptedSessionPort({
		onSend: (input, scripted) => {
			if (input.sessionId === db.bindings.getSessionRecord("work/task/pane")?.sessionId) return;
			if (holdChildTurn && input.sessionId === db.bindings.getSessionRecord(originKey(child))?.sessionId) {
				holdChildTurn = false;
				heldChildOpRef = input.opRef;
				return;
			}
			if (input.text.includes("Do not change the public API")) {
				scripted.complete(input.opRef, "Noted.\n[WAKE:firstmate] the owner narrowed the ask");
				return;
			}
			scripted.complete(input.opRef, input.text.includes("Run pane directives") ? directive : "[SILENT]");
		},
		onBind: (input) => {
			if (input.originKey === originKey(child)) {
				expect(readChildPane(db, child)).toBeDefined();
				childBinds++;
			}
			return db.bindings.getSessionRecord(input.originKey)?.sessionId || crypto.randomUUID();
		},
	});
	attachTestBrokerOwnership(db, port, join(directory, "agent"));
	const checks = spyOn(ghChecks, "ghCheckStatusClient").mockReturnValue({ getCheckStatus: async () => null });
	let server: GatewayServer | undefined;
	let adapter: GajaewayClient | undefined;
	let client: GajaewayClient | undefined;
	try {
		server = await startUnixServer({ config, database: db, sessionPort: port });
		adapter = await GajaewayClient.connectSocket(config.socketPath, { clientName: "adapter-discord" });
		let opens = 0;
		adapter.on("discord.thread.open", (value) => {
			const request = value as { requestId: string; parent: OriginRef; repoSlug?: string };
			opens++;
			expect(request.parent).toEqual(assignment.thread);
			expect(request.repoSlug).toBe("gajae-way");
			void adapter!.request("discord.thread.opened", {
				requestId: request.requestId,
				threadId: child.conversationId,
				parentChannelId: "repo-channel",
			});
		});
		client = await GajaewayClient.connectSocket(config.socketPath);
		const opened = await client.workStart({ firstmate: assignment });
		// The persona opens; the lane and its session do not exist yet.
		expect(opened).toEqual({
			started: false,
			personaOpened: true,
			taskId: "pane-task",
			name: "pane",
			worktree: path,
			paneOriginKey: originKey(child),
		});
		expect(db.bindings.getSessionRecord("work/task/pane")).toBeUndefined();
		expect(opens).toBe(1);
		expect(readLanePane(db, "pane")).toMatchObject({
			taskId: "pane-task",
			childOrigin: child,
			createdByGateway: db.instanceId,
		});
		expect(readLanePane(db, "pane")?.childOrigin.parentId).toBe("repo-channel");
		expect(assignment.thread.parentId).toBe("cockpit");
		const childSends = () => {
			const sessionId = db.bindings.getSessionRecord(originKey(child))?.sessionId;
			return sessionId ? port.sendAttempts.filter((input) => input.sessionId === sessionId) : [];
		};
		// The recorded pane starts without a chat.send from the assignment author.
		// The visible sentence is one bot notice. The internal kickoff carries no author.
		await until(() => childBinds === 1);
		expect(childBinds).toBe(1);
		await until(() => childSends().length === 1);
		const kickoffText =
			"The task thread for FirstMate lane `pane` is open. Work has not started; its notice gives the ordinary start command.";
		const kickoff = db.inbox.messageDisposition(originKey(child), "firstmate-pane-kickoff:pane")?.message;
		expect(kickoff?.source).toBe("lane_report");
		expect(kickoff?.engagement_json).toBeNull();
		expect(
			db.outbox
				.rows()
				.filter((row) => row.origin_key === originKey(child) && JSON.parse(row.payload_json).text === kickoffText),
		).toHaveLength(1);
		const personaDirective = (where: OriginRef, messageId: string) =>
			client!.request("chat.send", {
				origin: where,
				messageId,
				text: "Run pane directives",
				engagement: { mentioned: true, group: true, authorId: "owner" },
			});
		await personaDirective(assignment.thread, "owner-directives");
		await until(() => db.inbox.watchRows().length === 1);
		// Owner decision 2026-12-03: only the FirstMate persona reports to the captain this way.
		const sendFor = (where: OriginRef) => {
			const sessionId = db.bindings.getSessionRecord(originKey(where))?.sessionId;
			return sessionId ? port.sendAttempts.find((input) => input.sessionId === sessionId) : undefined;
		};
		const firstmatePreamble = sendFor(assignment.thread)?.systemPreamble ?? "";
		expect(firstmatePreamble).toContain("You are FirstMate for this thread; the owner is the captain.");
		expect(firstmatePreamble).toContain("Below deck: progress, retries, timings, commands, mechanics. Never news.");
		expect(firstmatePreamble).toContain('Say "nothing needs you" only when the work is done and checked.');
		// Owner attention scan 2026-12-11: a status question gets the state first, matching SOUL.md's State-only rule.
		expect(firstmatePreamble).toContain(
			"When the captain asks for status, the first line is the overall state instead, and it names what remains unchecked.",
		);
		expect(firstmatePreamble).toContain("names the decision, risk, or finding itself");
		expect(firstmatePreamble).not.toContain("not a status");
		expect(firstmatePreamble).toContain('"If you say nothing:" what happens and when');
		expect(firstmatePreamble).not.toContain("Soft budget");
		await until(() =>
			db.outbox
				.rows()
				.some((row) => row.origin_key === originKey(child) && JSON.parse(row.payload_json).text === "Owner pane note"),
		);
		expect(
			db.outbox
				.rows()
				.filter((row) => row.origin_key === originKey(child))
				.every((row) => JSON.parse(row.payload_json).noChildFallback === true),
		).toBe(true);
		await until(() => db.inbox.pendingOldest(originKey(child)) === undefined);
		// The owner's WAKE follows the gateway's kickoff turn on the same ordinary persona.
		await until(() => childSends().length === 2);
		expect(childBinds).toBe(1);
		const ordinaryThread = { ...child, conversationId: "ordinary-thread" };
		await personaDirective(ordinaryThread, "unowned-directives");
		await until(
			() => db.inbox.messageDisposition(originKey(ordinaryThread), "unowned-directives")?.message.turn_state === "done",
		);
		const ordinaryPreamble = sendFor(ordinaryThread)?.systemPreamble ?? "";
		expect(ordinaryPreamble).toContain("## Staying responsive while you work");
		expect(ordinaryPreamble).not.toContain("Below deck:");
		expect(db.inbox.watchRows()).toHaveLength(1);
		expect(
			db.outbox
				.rows()
				.some(
					(row) =>
						row.origin_key === originKey(ordinaryThread) && JSON.parse(row.payload_json).text.includes("not_a_channel"),
				),
		).toBe(true);
		// A lane-name wake resolves only for the persona that owns the lane.
		expect(
			db.outbox
				.rows()
				.some(
					(row) =>
						row.origin_key === originKey(ordinaryThread) &&
						JSON.parse(row.payload_json).text === "Wake for lane:pane failed: not_your_lane. Nothing was sent there.",
				),
		).toBe(true);
		const send = (messageId: string, text = "Do not change the public API") =>
			client!.request<{ engaged: boolean }>("chat.send", {
				origin: child,
				messageId,
				text,
				engagement: { mentioned: false, group: true, authorId: "human" },
			});
		// An unmentioned human line in the pane reaches its own persona through ordinary admission.
		expect((await send("human")).engaged).toBe(true);
		await until(() => childSends().length === 3);
		expect(childBinds).toBe(1);
		const preamble = childSends()[2]!.systemPreamble ?? "";
		expect(preamble).not.toContain("Below deck:");
		expect(preamble).toContain("FirstMate secondmate pane");
		expect(preamble).toContain("task pane-task, lane `pane`");
		expect(preamble).toContain("[WAKE:firstmate]");
		expect(preamble).not.toContain(`[WAKE:${originKey(assignment.thread)}]`);
		// The pane's `firstmate` wake reaches the owning persona's thread without the pane copying its id.
		await until(() => {
			const sessionId = db.bindings.getSessionRecord(originKey(assignment.thread))?.sessionId;
			return port.sendAttempts.some(
				(input) => input.sessionId === sessionId && input.text.includes("the owner narrowed the ask"),
			);
		});
		// Owner decision 2026-11-28: the secondmate sends the same-task correction; approval stays with FirstMate.
		expect(preamble).toContain("never run `work start --firstmate`, `work approve` or `work retire --firstmate`");
		expect(preamble).toContain("never approve or ask for approval here");
		expect(preamble).not.toContain("`work start --firstmate-correction`, `work approve`");
		expect(preamble).toContain("Correcting this task is your standing job.");
		expect(preamble).toContain(`You are not FirstMate: FirstMate is ${originKey(assignment.thread)}`);
		// A wake back into the chain that started this turn is refused, so a refusal is reported in the pane.
		expect(preamble).toContain("A refused or held correction is a result. Report it here with its reason");
		expect(preamble).toContain("Then run `gajaeway work start --firstmate-correction <file>`.");
		expect(preamble).toContain("When the latest attempt has settled completed, write this JSON to a file");
		expect(preamble).toContain(
			`the gateway admits your correction only for a wake it recorded from ${originKey(assignment.thread)} into this thread`,
		);
		expect(preamble).toContain(
			"A red-checks report here also admits one correction: use the messageId and priorOpRef that report names.",
		);
		expect(preamble).toContain("While an attempt is open, you may steer it with `gajaeway work steer pane");
		// The correction identity admission compares against the assignment, ready to fill in.
		expect(preamble).toContain(
			JSON.stringify({
				name: "pane",
				taskId: assignment.taskId,
				ownerId: assignment.ownerId,
				messageId: "<wake source message id>",
				thread: assignment.thread,
				mandateId: assignment.mandate.id,
				priorOpRef: "<latest completed opRef>",
				text: "<correction>",
			}),
		);
		// The pane notice hands over one ordinary start, nothing about the lane exists yet.
		expect(preamble).toContain("The lane does not exist yet");
		expect(preamble).toContain(`gajaeway work start pane --cwd '${path}' '${assignment.mandate.text}'`);
		// The gateway no longer turns the line into a work steer; the persona drives the lane.
		expect(port.steers).toHaveLength(0);
		expect(db.inbox.watchRows()[0]).toMatchObject({ state: "fired", triggered_message_id: "human" });
		await until(() => db.inbox.pendingOldest(originKey(child)) === undefined);
		const binding = db.bindings.getSessionRecord(originKey(child));
		expect(binding?.sessionId).toBeTruthy();
		// The pane's own ordinary start is the FirstMate worker attempt: the pane is its parent.
		const start = await client.workStart({
			name: "pane",
			text: assignment.mandate.text,
			cwd: path,
			callerSessionId: binding!.sessionId,
		});
		if (!start.started) throw new Error("unexpected hold");
		expect(start.sessionKey).toBe("work/task/pane");
		expect(db.work.firstmate.initial(assignment.taskId)).toMatchObject({ opRef: start.opRef, ordinal: 0 });
		expect(db.work.workAttemptGet(start.opRef)?.parent).toEqual({
			kind: "persona",
			originKey: originKey(child),
			origin: child,
		});
		await client.close();
		await adapter.close();
		await server.stop();
		server = await startUnixServer({ config, database: db, sessionPort: port });
		client = await GajaewayClient.connectSocket(config.socketPath);
		expect(await client.workStart({ firstmate: assignment })).toEqual(opened);
		expect(opens).toBe(1);
		// Repeat open never posts the notice again.
		expect(
			db.outbox
				.rows()
				.filter((row) => row.origin_key === originKey(child) && JSON.parse(row.payload_json).text === kickoffText),
		).toHaveLength(1);
		expect((await send("after-restart", "Status?")).engaged).toBe(true);
		await until(() => childSends().length === 4);
		expect(db.bindings.getSessionRecord(originKey(child))).toEqual(binding);
		await until(() => db.inbox.pendingOldest(originKey(child)) === undefined);
		const childSessionId = db.bindings.getSessionRecord(originKey(child))?.sessionId;
		expect(childSessionId).toBeTruthy();
		const childTurns = () => port.sendAttempts.filter((input) => input.sessionId === childSessionId).length;
		// Settle the lane attempt: release requires a settled outcome.
		port.complete(start.opRef, "final local result");
		await until(() => Boolean(db.work.workAttemptGet(start.opRef)?.settledAt));
		await port.runExclusive(start.sessionKey, async () => {});
		const attempt = db.work.workAttemptGet(start.opRef)!;
		// The settled outcome is one native persona report to the pane that started the lane, not a second post.
		expect(attempt.decision).toBe("reported");
		expect(db.outbox.get(attempt.deliveryId)).toBeUndefined();
		expect(db.inbox.messageDisposition(originKey(child), attempt.reportId)?.message).toMatchObject({
			source: "lane_report",
			body: expect.stringContaining(`inspect: work inspect pane --task pane-task --op ${start.opRef}`),
		});
		await until(() => db.inbox.reportConsumed(originKey(child), attempt.reportId));
		// The secondmate's correction: the notice's template, filled in, is admitted into the same lane.
		const template = JSON.parse(/write this JSON to a file: (\{.*\})\. Set messageId/.exec(preamble)![1]!);
		const bindsBeforeCorrection = port.binds.length;
		const laneBinding = db.bindings.getSessionRecord(start.sessionKey);
		const correction = await client.workStart({
			firstmateCorrection: {
				...template,
				messageId: "finding-wake-source",
				priorOpRef: start.opRef,
				text: "Also handle empty input.",
			},
		});
		if (!correction.started) throw new Error("held" in correction ? correction.reason : "unexpected persona open");
		// Same session resumed in place: native bind reuses the lane's session at the same epoch, one
		// appended attempt, and the pane is its parent.
		expect(correction.sessionId).toBe(start.sessionId);
		expect(correction.opRef).not.toBe(start.opRef);
		expect(db.bindings.getSessionRecord(start.sessionKey)).toEqual(laneBinding);
		for (const bind of port.binds.slice(bindsBeforeCorrection))
			expect(bind).toMatchObject({ originKey: start.sessionKey, epoch: laneBinding!.epoch });
		expect(db.work.firstmate.attemptsForTask(assignment.taskId)).toHaveLength(2);
		expect(db.work.workAttemptGet(correction.opRef)?.parent).toEqual({
			kind: "persona",
			originKey: originKey(child),
			origin: child,
		});
		port.complete(correction.opRef, "final local result");
		await until(() => Boolean(db.work.workAttemptGet(correction.opRef)?.settledAt));
		await port.runExclusive(start.sessionKey, async () => {});
		const corrected = db.work.workAttemptGet(correction.opRef)!;
		// The correction's result is reported to the pane.
		expect(db.inbox.messageDisposition(originKey(child), corrected.reportId)?.message).toMatchObject({
			source: "lane_report",
			body: expect.stringContaining(`inspect: work inspect pane --task pane-task --op ${correction.opRef}`),
		});
		await until(() => db.inbox.reportConsumed(originKey(child), corrected.reportId));
		const observed = await client.workInspect({
			name: assignment.name,
			taskId: assignment.taskId,
			opRef: correction.opRef,
		});
		expect(observed.evidence.completeness).toBe("complete");
		const evidence = observed.evidence;
		if (
			evidence.completeness !== "complete" ||
			evidence.text === undefined ||
			evidence.source === undefined ||
			evidence.provenance === undefined
		)
			throw new Error("expected complete attributed lane evidence");
		if (!observed.identity) throw new Error("expected lane identity");
		const { sessionKey: _sessionKey, ...identity } = observed.identity;
		const decisionBinding = {
			name: assignment.name,
			identity,
			ownerId: assignment.ownerId,
			messageId: "approval-message",
			thread: assignment.thread,
			mandateId: assignment.mandate.id,
			scope: "Accept only the scoped local result",
		};
		const approved = await client.request<WorkApproveResult>("work.approve", {
			...decisionBinding,
			decision: "accept_outcome",
			evidence: {
				completeness: evidence.completeness,
				text: evidence.text,
				source: evidence.source,
				provenance: evidence.provenance,
				reasons: observed.reasons,
			},
		});
		expect(approved.recorded).toBe(true);
		if (!approved.recorded) throw new Error(approved.reason);
		// Active-turn safety: retiring waits for the child's running turn instead of killing it.
		const monitorRegistry = new MonitorRegistry(db);
		const watched = monitorRegistry.add({
			name: "pane-watch",
			trigger: { kind: "cron", schedule: "*/5 * * * *" },
			eventTypes: ["pr.review"],
			reportTo: child,
		});
		const unrelated = monitorRegistry.add({
			name: "other-watch",
			trigger: { kind: "cron", schedule: "*/5 * * * *" },
			eventTypes: ["pr.review"],
			reportTo: assignment.thread,
		});
		holdChildTurn = true;
		expect((await send("hold-the-turn-open")).engaged).toBe(true);
		await until(() => heldChildOpRef !== undefined);
		let retireReturned = false;
		const retiring = client
			.request<WorkFirstmateRetireResult>("work.retire", {
				firstmate: {
					...decisionBinding,
					messageId: "release-message",
					approvalId: approved.approval.approvalId,
					action: "release_session_preserve_work",
				},
			})
			.then((result) => {
				retireReturned = true;
				return result;
			});
		await Bun.sleep(100);
		expect(retireReturned).toBe(false);
		expect(port.closes.filter((close) => close.sessionId === childSessionId)).toHaveLength(0);
		port.complete(heldChildOpRef!, "[SILENT]");
		expect(await retiring).toMatchObject({ retired: true });
		expect(port.closes.filter((close) => close.sessionId === childSessionId)).toHaveLength(1);
		expect(paneClosed(db, child)).toBe(true);
		// Closing the pane disables the monitors reporting to it and leaves others enabled.
		const reopened = new MonitorRegistry(db);
		expect(reopened.get(watched.monitorId)?.enabled).toBe(false);
		expect(reopened.get(unrelated.monitorId)?.enabled).toBe(true);
		expect((await send("after-retire")).engaged).toBe(false);
		expect(db.bindings.getSessionRecord(originKey(child))?.sessionId).toBeFalsy();
		// One more pane turn than before: the correction's report.
		expect(childTurns()).toBe(7);
		expect(port.steers).toHaveLength(0);
	} finally {
		await client?.close();
		await adapter?.close();
		await server?.stop();
		checks.mockRestore();
		db.close();
		await rm(directory, { recursive: true, force: true });
	}
}, 30_000);

test("a closed room still opens the pane, and the notice is not stamped as the assignment author", async () => {
	const directory = await realpath(await mkdtemp(join(tmpdir(), "gajaeway-pane-refused-")));
	const repo = join(directory, "repo");
	await mkdir(repo);
	const git = (...args: string[]) => {
		const result = Bun.spawnSync(["git", "-C", repo, ...args], {
			env: {
				...process.env,
				GIT_AUTHOR_NAME: "fixture",
				GIT_AUTHOR_EMAIL: "fixture@example.test",
				GIT_COMMITTER_NAME: "fixture",
				GIT_COMMITTER_EMAIL: "fixture@example.test",
			},
			stdout: "pipe",
			stderr: "pipe",
		});
		if (result.exitCode) throw new Error(result.stderr.toString());
		return result.stdout.toString().trim();
	};
	git("init", "-q");
	git("commit", "--allow-empty", "-qm", "fixture");
	const path = join(directory, "assigned");
	git("worktree", "add", "-qb", "firstmate/refused", path);
	const assignment: WorkFirstmateAssignmentParams = {
		taskId: "refused-task",
		name: "refused",
		ownerId: "stranger",
		messageId: "assignment",
		thread: { platform: "discord", kind: "thread", conversationId: "parent-thread", parentId: "cockpit" },
		mandate: { id: "mandate", text: "Fix the scoped parser", commit: false, push: false },
		worktree: {
			path,
			commonDir: await realpath(git("-C", path, "rev-parse", "--path-format=absolute", "--git-common-dir")),
			gitDir: await realpath(git("-C", path, "rev-parse", "--absolute-git-dir")),
			branch: "firstmate/refused",
		},
	};
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		ownerTarget: { origin: { platform: "discord", kind: "dm", conversationId: "owner", peerId: "owner" } },
		channels: {
			"discord:cockpit": { engagement: "closed" },
			"discord:repo-channel": { engagement: "closed" },
		},
	};
	const db = await Store.open(config.dbPath);
	const child: OriginRef = {
		platform: "discord",
		kind: "thread",
		conversationId: "child-pane",
		parentId: "repo-channel",
		threadVisibility: "public",
	};
	const port = new ScriptedSessionPort({
		onBind: (input) => db.bindings.getSessionRecord(input.originKey)?.sessionId || crypto.randomUUID(),
		onSend: (input, scripted) => {
			scripted.complete(input.opRef, "[SILENT]");
		},
	});
	attachTestBrokerOwnership(db, port, join(directory, "agent"));
	let server: GatewayServer | undefined;
	let adapter: GajaewayClient | undefined;
	let client: GajaewayClient | undefined;
	try {
		server = await startUnixServer({ config, database: db, sessionPort: port });
		adapter = await GajaewayClient.connectSocket(config.socketPath, { clientName: "adapter-discord" });
		let opens = 0;
		adapter.on("discord.thread.open", (value) => {
			const request = value as { requestId: string };
			opens++;
			void adapter!.request("discord.thread.opened", {
				requestId: request.requestId,
				threadId: child.conversationId,
				parentChannelId: "repo-channel",
			});
		});
		client = await GajaewayClient.connectSocket(config.socketPath);
		const opened = await client.workStart({ firstmate: assignment });
		expect(opened).toMatchObject({ started: false, personaOpened: true, name: "refused", taskId: "refused-task" });
		expect(db.work.firstmate.assignment("refused")?.taskId).toBe("refused-task");
		expect(readLanePane(db, "refused")?.childOrigin).toEqual(child);
		const kickoff = db.inbox.messageDisposition(originKey(child), "firstmate-pane-kickoff:refused")?.message;
		expect(kickoff?.source).toBe("lane_report");
		expect(kickoff?.engagement_json).toBeNull();
		expect(kickoff?.body).not.toContain("stranger");
		const notices = db.outbox.rows().map((row) => JSON.parse(row.payload_json) as { role?: string; text?: string });
		expect(notices).toEqual([
			expect.objectContaining({
				role: "assistant",
				text: "The task thread for FirstMate lane `refused` is open. Work has not started; its notice gives the ordinary start command.",
			}),
		]);
		expect(JSON.stringify(notices)).not.toContain("stranger");
		await until(() => port.binds.some((bind) => bind.originKey === originKey(child)));
		const stranger = await client.request<{ engaged: boolean }>("chat.send", {
			origin: child,
			messageId: "stranger-follow-up",
			text: "start it",
			engagement: { mentioned: false, group: true, authorId: "stranger" },
		});
		expect(stranger.engaged).toBe(false);
		const again = await client.workStart({ firstmate: assignment });
		expect(again).toMatchObject({ started: false, personaOpened: true, name: "refused" });
		expect(opens).toBe(1);
		expect(db.outbox.rows()).toHaveLength(1);
	} finally {
		await client?.close();
		await adapter?.close();
		await server?.stop();
		db.close();
		await rm(directory, { recursive: true, force: true });
	}
});

test("concurrent and replayed FirstMate submissions claim the pane before the create request and open one Discord thread", async () => {
	const directory = await realpath(await mkdtemp(join(tmpdir(), "gajaeway-pane-claim-")));
	const repo = join(directory, "repo");
	await mkdir(repo);
	const git = (...args: string[]) => {
		const result = Bun.spawnSync(["git", "-C", repo, ...args], {
			env: {
				...process.env,
				GIT_AUTHOR_NAME: "fixture",
				GIT_AUTHOR_EMAIL: "fixture@example.test",
				GIT_COMMITTER_NAME: "fixture",
				GIT_COMMITTER_EMAIL: "fixture@example.test",
			},
			stdout: "pipe",
			stderr: "pipe",
		});
		if (result.exitCode) throw new Error(result.stderr.toString());
		return result.stdout.toString().trim();
	};
	git("init", "-q");
	git("commit", "--allow-empty", "-qm", "fixture");
	const path = join(directory, "assigned");
	git("worktree", "add", "-qb", "firstmate/claim", path);
	const assignment: WorkFirstmateAssignmentParams = {
		taskId: "claim-task",
		name: "claim",
		ownerId: "owner",
		messageId: "assignment",
		thread: { platform: "discord", kind: "thread", conversationId: "parent-thread", parentId: "cockpit" },
		mandate: { id: "mandate", text: "Fix the scoped parser", commit: false, push: false },
		worktree: {
			path,
			commonDir: await realpath(git("-C", path, "rev-parse", "--path-format=absolute", "--git-common-dir")),
			gitDir: await realpath(git("-C", path, "rev-parse", "--absolute-git-dir")),
			branch: "firstmate/claim",
		},
	};
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		ownerTarget: { origin: { platform: "discord", kind: "dm", conversationId: "owner", peerId: "owner" } },
		channels: {},
	};
	const db = await Store.open(config.dbPath);
	const child: OriginRef = {
		platform: "discord",
		kind: "thread",
		conversationId: "claim-pane",
		parentId: "repo-channel",
		threadVisibility: "public",
	};
	const port = new ScriptedSessionPort({
		onBind: (input) => db.bindings.getSessionRecord(input.originKey)?.sessionId || crypto.randomUUID(),
		onSend: (input, scripted) => {
			scripted.complete(input.opRef, "[SILENT]");
		},
	});
	attachTestBrokerOwnership(db, port, join(directory, "agent"));
	let server: GatewayServer | undefined;
	let adapter: GajaewayClient | undefined;
	let client: GajaewayClient | undefined;
	try {
		server = await startUnixServer({ config, database: db, sessionPort: port });
		adapter = await GajaewayClient.connectSocket(config.socketPath, { clientName: "adapter-discord" });
		const opens: string[] = [];
		adapter.on("discord.thread.open", (value) => {
			opens.push((value as { requestId: string }).requestId);
		});
		client = await GajaewayClient.connectSocket(config.socketPath);
		// Both submissions arrive before Discord answers the first create request.
		const first = client.workStart({ firstmate: assignment });
		const second = client.workStart({ firstmate: assignment });
		await until(() => opens.length > 0);
		const held = await second;
		expect(held).toMatchObject({ started: false, held: true, state: "pane_unavailable" });
		expect((held as { reason: string }).reason).toContain("pane_open_requested_not_retried");
		expect(opens).toHaveLength(1);
		await adapter.request("discord.thread.opened", {
			requestId: opens[0],
			threadId: child.conversationId,
			parentChannelId: "repo-channel",
		});
		expect(await first).toMatchObject({ started: false, personaOpened: true, paneOriginKey: originKey(child) });
		// A replay after the confirmed open reuses the pane and sends no create request.
		const replay = await client.workStart({ firstmate: assignment });
		expect(replay).toMatchObject({ started: false, personaOpened: true, paneOriginKey: originKey(child) });
		expect(opens).toHaveLength(1);
		expect(readLanePane(db, "claim")?.childOrigin).toEqual(child);
	} finally {
		await client?.close();
		await adapter?.close();
		await server?.stop();
		db.close();
		await rm(directory, { recursive: true, force: true });
	}
}, 30_000);
