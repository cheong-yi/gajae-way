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
import { GjcCliError } from "@gajae-gateway/subsession";
import { GajaewayClient } from "../../sdk/src/client";
import type { GatewayConfig } from "../src/config";
import { MonitorRegistry } from "../src/monitors/registry";
import { paneClosed, readChildPane, readLanePane } from "../src/orchestrator/firstmate-pane";
import * as ghChecks from "../src/orchestrator/gh-checks";
import type { SessionSendInput } from "../src/orchestrator/session-port";
import { sessionPrincipalToken } from "../src/orchestrator/session-principal";
import { type GatewayServer, startUnixServer } from "../src/server/server";
import { Store } from "../src/store";
import { attachTestBrokerOwnership, ScriptedSessionPort } from "./session-port.fake";

async function until(predicate: () => boolean) {
	for (let index = 0; index < 2000 && !predicate(); index++) await Bun.sleep(5);
	expect(predicate()).toBe(true);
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
	/** No turn is open or waiting there, so the next message starts a turn instead of steering one. */
	const settled = (where: OriginRef) =>
		db.inbox.pendingOldest(originKey(where)) === undefined && db.inbox.nonterminalTurns(originKey(where)).length === 0;
	const port = new ScriptedSessionPort({
		onSend: async (input, scripted) => {
			if (input.sessionId === db.bindings.getSessionRecord("work/task/pane")?.sessionId) return;
			if (holdChildTurn && input.sessionId === db.bindings.getSessionRecord(originKey(child))?.sessionId) {
				holdChildTurn = false;
				heldChildOpRef = input.opRef;
				return;
			}
			if (input.text.includes("Do not change the public API")) {
				// The same human line fired FirstMate's watch. The pane's wake must not join that turn as a steer.
				await until(() => settled(assignment.thread));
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
		await until(() => settled(child));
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
		await until(() => settled(child));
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
		// Closing the pane removes the monitors reporting to it and leaves others enabled.
		const reopened = new MonitorRegistry(db);
		expect(reopened.get(watched.monitorId)).toBeUndefined();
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
const paneChild: OriginRef = {
	platform: "discord",
	kind: "thread",
	conversationId: "close-pane",
	parentId: "repo-channel",
	threadVisibility: "public",
};

/** A served gateway whose Discord adapter answers each create request through `onOpen`. */
async function paneGateway(
	onOpen: (reply: () => Promise<unknown>, abandon: () => Promise<unknown>) => Promise<unknown>,
	/** Scripts one persona turn; returns false to answer [SILENT] at once. */
	onPersona: (input: SessionSendInput, port: ScriptedSessionPort) => boolean = () => false,
) {
	const directory = await realpath(await mkdtemp(join(tmpdir(), "gajaeway-pane-close-")));
	const repo = join(directory, "repo");
	await mkdir(repo);
	const git = (...args: string[]) => {
		const result = Bun.spawnSync(
			["git", "-C", repo, "-c", "user.name=fixture", "-c", "user.email=fixture@example.test", ...args],
			{ stdout: "pipe", stderr: "pipe" },
		);
		if (result.exitCode) throw new Error(result.stderr.toString());
		return result.stdout.toString().trim();
	};
	git("init", "-q");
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
	const childKey = originKey(paneChild);
	const port = new ScriptedSessionPort({
		onBind: (input) => db.bindings.getSessionRecord(input.originKey)?.sessionId || crypto.randomUUID(),
		onSend: (input, scripted) => {
			if (input.sessionId === db.bindings.getSessionRecord("work/task/pane")?.sessionId) return;
			if (!onPersona(input, scripted)) scripted.complete(input.opRef, "[SILENT]");
		},
	});
	attachTestBrokerOwnership(db, port, join(directory, "agent"));
	const checks = spyOn(ghChecks, "ghCheckStatusClient").mockReturnValue({ getCheckStatus: async () => null });
	let server: GatewayServer | undefined;
	let adapter: GajaewayClient | undefined;
	let client: GajaewayClient | undefined;
	const stop = async () => {
		await client?.close();
		await adapter?.close();
		await server?.stop();
		client = adapter = undefined;
		server = undefined;
	};
	const abandon = () => client!.request("work.retire", { abandon: "pane" });
	const start = async () => {
		server = await startUnixServer({ config, database: db, sessionPort: port });
		const opened = await GajaewayClient.connectSocket(config.socketPath, { clientName: "adapter-discord" });
		adapter = opened;
		opened.on("discord.thread.open", (value) => {
			const { requestId } = value as { requestId: string };
			void onOpen(
				() =>
					opened.request("discord.thread.opened", {
						requestId,
						threadId: paneChild.conversationId,
						parentChannelId: "repo-channel",
					}),
				abandon,
			);
		});
		client = await GajaewayClient.connectSocket(config.socketPath);
	};
	await start();
	return {
		db,
		port,
		assignment,
		childKey,
		start,
		stop,
		abandon,
		request: <T = unknown>(verb: string, params: unknown) => client!.request<T>(verb, params),
		/** One call on a connection carrying the session token of `key`, as that session's own shell does. */
		as: async <T = unknown>(key: string, verb: string, params: unknown, connected = () => {}): Promise<T> => {
			const token = sessionPrincipalToken(db, key, db.bindings.getSessionRecord(key)!.epoch);
			const connection = await GajaewayClient.connectSocket(config.socketPath, { sessionToken: token });
			try {
				connected();
				return await connection.request<T>(verb, params);
			} finally {
				await connection.close();
			}
		},
		open: () => client!.workStart({ firstmate: assignment }),
		chat: (messageId: string) =>
			client!.request<{ engaged: boolean }>("chat.send", {
				origin: paneChild,
				messageId,
				text: "Status?",
				engagement: { mentioned: false, group: true, authorId: "owner" },
			}),
		/** A turn in FirstMate's own thread, or in another one, which binds its session. */
		firstmateSession: async (messageId: string, text = "Status?", origin = assignment.thread): Promise<string> => {
			const key = originKey(origin);
			await client!.request("chat.send", {
				origin,
				messageId,
				text,
				engagement: { mentioned: true, group: true, authorId: "owner" },
			});
			await until(() => db.inbox.messageDisposition(key, messageId)?.message.turn_state === "done");
			return db.bindings.getSessionRecord(key)!.sessionId;
		},
		edit: (messageId: string) =>
			client!.request<{ engaged: boolean }>("chat.edit", {
				origin: paneChild,
				messageId,
				text: "Status now?",
				engagement: { mentioned: false, group: true, authorId: "owner" },
			}),
		answered: (messageId: string) => db.inbox.messageDisposition(childKey, messageId)?.message.turn_state === "done",
		paneSession: () => db.bindings.getSessionRecord(childKey)?.sessionId,
		watch: () =>
			new MonitorRegistry(db).add({
				name: "pane-watch",
				trigger: { kind: "cron", schedule: "0 0 1 1 *" },
				eventTypes: ["pr.review"],
				reportTo: paneChild,
			}).monitorId,
		watched: (monitorId: string) => new MonitorRegistry(db).get(monitorId) !== undefined,
		/** The pane starts its worker, the worker settles, and the pane and FirstMate consume its report. */
		settledWorker: async () => {
			const kickoff = "firstmate-pane-kickoff:pane";
			await until(() => db.inbox.messageDisposition(childKey, kickoff)?.message.turn_state === "done");
			const started = await client!.workStart({
				name: "pane",
				text: assignment.mandate.text,
				cwd: path,
				callerSessionId: db.bindings.getSessionRecord(childKey)!.sessionId,
			});
			if (!started.started) throw new Error("unexpected hold");
			port.complete(started.opRef, "local result");
			await until(() => Boolean(db.work.workAttemptGet(started.opRef)?.settledAt));
			const { reportId } = db.work.workAttemptGet(started.opRef)!;
			await until(() => db.inbox.reportConsumed(childKey, reportId));
			// FirstMate's own copy must not absorb the next message to its thread as a steer.
			await until(() => db.inbox.reportConsumed(originKey(assignment.thread), `${reportId}:firstmate`));
			return started;
		},
		/** Texts delivered to a conversation, in order. */
		texts: (key: string): string[] =>
			db.outbox
				.rows()
				.filter((row) => row.origin_key === key)
				.map((row) => JSON.parse(row.payload_json).text),
		preflight: () =>
			client!.request<{ engaged: boolean }>("chat.preflight", {
				origin: paneChild,
				engagement: { mentioned: true, group: true, authorId: "owner" },
			}),
		/** The exact approval of a settled attempt, and the release that names its receipt. */
		closeout: async (opRef: string) => {
			const observed = await client!.workInspect({ name: "pane", taskId: assignment.taskId, opRef });
			if (!observed.identity || observed.evidence.completeness === "unavailable") throw new Error("no lane evidence");
			const { sessionKey: _sessionKey, ...identity } = observed.identity;
			const binding = {
				name: "pane",
				identity,
				ownerId: assignment.ownerId,
				thread: assignment.thread,
				mandateId: assignment.mandate.id,
				scope: "Accept only the scoped local result",
			};
			return {
				approval: {
					...binding,
					messageId: "approval-message",
					decision: "accept_outcome",
					evidence: { ...observed.evidence, reasons: observed.reasons },
				},
				release: (approvalId: string) => ({
					firstmate: {
						...binding,
						messageId: "release-message",
						approvalId,
						action: "release_session_preserve_work",
					},
				}),
			};
		},
		cleanup: async () => {
			await stop();
			checks.mockRestore();
			db.close();
			await rm(directory, { recursive: true, force: true });
		},
	};
}

const busyClose = () => new GjcCliError("refused", 0, "", { code: "busy", refused: true });

test("a worker that refuses to close leaves the pane answering in its own session with its monitors", async () => {
	const g = await paneGateway((reply) => reply());
	try {
		await g.open();
		const worker = await g.settledWorker();
		const session = g.paneSession();
		const monitor = g.watch();
		g.port.closeOutcomes.set(worker.sessionId, [busyClose()]);
		await expect(g.abandon()).rejects.toThrow("session_busy");
		expect(g.db.work.firstmate.abandoned("pane")).toBe(false);
		expect(paneClosed(g.db, paneChild)).toBe(false);
		expect(g.watched(monitor)).toBe(true);
		expect((await g.chat("after-refusal")).engaged).toBe(true);
		await until(() => g.answered("after-refusal"));
		expect(g.paneSession()).toBe(session!);
		// The retry closes both, removes the monitors and refuses later chat and edits.
		expect(await g.abandon()).toEqual({ abandoned: true, name: "pane" });
		expect(paneClosed(g.db, paneChild)).toBe(true);
		expect(g.paneSession()).toBe("");
		expect(g.watched(monitor)).toBe(false);
		expect((await g.chat("after-close")).engaged).toBe(false);
		expect((await g.edit("after-refusal")).engaged).toBe(false);
		expect(g.db.inbox.pendingOldest(g.childKey)).toBeUndefined();
	} finally {
		await g.cleanup();
	}
}, 30_000);

test("a message that arrives while the pane closes is answered and holds the abandonment", async () => {
	const g = await paneGateway((reply) => reply());
	try {
		await g.open();
		const worker = await g.settledWorker();
		const session = g.paneSession()!;
		// First while the pane session closes, then while the worker closes.
		for (const [message, closing] of [
			["during-pane-close", session],
			["during-worker-close", worker.sessionId],
		] as const) {
			let release!: () => void;
			g.port.closeGate = new Promise<void>((resolve) => {
				release = resolve;
			});
			const before = g.port.closes.length;
			const abandoning = g.abandon().then(
				() => "abandoned",
				(error: Error) => error.message,
			);
			await until(() => g.port.closes.length > before);
			if (closing !== session) {
				const paneRelease = release;
				g.port.closeGate = new Promise<void>((resolve) => {
					release = resolve;
				});
				paneRelease();
				await until(() => g.port.closes.at(-1)?.sessionId === closing);
			}
			expect((await g.chat(message)).engaged).toBe(true);
			g.port.closeGate = undefined;
			release();
			expect(await abandoning).toContain("pane_session_busy");
			await until(() => g.answered(message));
			expect(g.db.work.firstmate.abandoned("pane")).toBe(false);
			expect(g.paneSession()).toBe(session);
		}
		expect(await g.abandon()).toEqual({ abandoned: true, name: "pane" });
	} finally {
		await g.cleanup();
	}
}, 30_000);

test("a pane created after its task was abandoned is recorded closed, with no notice or kickoff", async () => {
	const g = await paneGateway(async (reply, abandon) => {
		await abandon();
		await reply();
	});
	try {
		const opened = await g.open();
		expect(opened).toMatchObject({ started: false, held: true, state: "pane_unavailable" });
		expect((opened as { reason: string }).reason).toContain("task_ended");
		expect(readLanePane(g.db, "pane")?.childOrigin).toEqual(paneChild);
		expect(paneClosed(g.db, paneChild)).toBe(true);
		expect(g.db.outbox.rows()).toHaveLength(0);
		expect(g.db.inbox.messageDisposition(g.childKey, "firstmate-pane-kickoff:pane")).toBeUndefined();
		expect((await g.chat("late")).engaged).toBe(false);
		expect(g.port.binds).toHaveLength(0);
	} finally {
		await g.cleanup();
	}
}, 30_000);

test("a task abandoned before its pane is requested opens no Discord thread", async () => {
	let opens = 0;
	const g = await paneGateway(async (reply) => {
		opens++;
		return await reply();
	});
	const write = g.db.core.metaSet.bind(g.db.core);
	const claim = spyOn(g.db.core, "metaSet").mockImplementation((key, value) => {
		write(key, value);
		// The claim is committed when this runs, and the gateway is still reading the repository name.
		if (key.includes("pane") && value.includes('"state":"requested"'))
			queueMicrotask(() =>
				g.db.transaction((tx) =>
					g.db.work.firstmate.recordAbandonment(tx, "pane", "no_outcome", new Date().toISOString()),
				),
			);
	});
	try {
		expect(await g.open()).toMatchObject({
			started: false,
			reason: expect.stringMatching(/^pane_task_ended;/),
		});
		expect(g.db.work.firstmate.abandoned("pane")).toBe(true);
		expect(opens).toBe(0);
	} finally {
		claim.mockRestore();
		await g.cleanup();
	}
}, 30_000);

test("a crash before the close commits restarts with an answering pane; after it, with a closed one", async () => {
	const g = await paneGateway((reply) => reply());
	try {
		await g.open();
		await g.settledWorker();
		const session = g.paneSession()!;
		const monitor = g.watch();
		// Both sessions are closed, then the gateway dies inside the committing transaction.
		const record = spyOn(g.db.work.firstmate, "recordAbandonment").mockImplementation(() => {
			throw new Error("crash");
		});
		await expect(g.abandon()).rejects.toThrow("crash");
		record.mockRestore();
		await g.stop();
		await g.start();
		expect(paneClosed(g.db, paneChild)).toBe(false);
		expect(g.watched(monitor)).toBe(true);
		expect((await g.chat("after-crash")).engaged).toBe(true);
		await until(() => g.answered("after-crash"));
		expect(g.paneSession()).toBe(session);
		// The task end committed, and the gateway died before the monitor removal.
		await g.stop();
		g.db.transaction((tx) => g.db.work.firstmate.recordAbandonment(tx, "pane", "no_outcome", new Date().toISOString()));
		await g.start();
		expect(paneClosed(g.db, paneChild)).toBe(true);
		expect(g.watched(monitor)).toBe(false);
		expect((await g.chat("after-commit")).engaged).toBe(false);
	} finally {
		await g.cleanup();
	}
}, 30_000);

test("work.retire refuses an abandonment mixed with another request, and a name beside allDead", async () => {
	const g = await paneGateway((reply) => reply());
	try {
		await g.open();
		const monitor = g.watch();
		for (const extra of [{ name: "pane" }, { force: true }, { allDead: true }, { firstmate: {} }, { other: 1 }])
			await expect(g.request("work.retire", { abandon: "pane", ...extra })).rejects.toMatchObject({
				code: "invalid_params",
			});
		expect(g.db.work.firstmate.abandoned("pane")).toBe(false);
		expect(paneClosed(g.db, paneChild)).toBe(false);
		expect(g.watched(monitor)).toBe(true);
		await expect(g.request("work.retire", { allDead: true, name: "pane" })).rejects.toMatchObject({
			code: "invalid_params",
		});
		expect(await g.request("work.retire", { allDead: true })).toMatchObject({ retired: false, count: 0 });
		expect(await g.request<unknown>("work.retire", { abandon: "pane", callerSessionId: "unbound" })).toEqual({
			abandoned: true,
			name: "pane",
		});
	} finally {
		await g.cleanup();
	}
}, 30_000);

test("FirstMate verbs act for the authenticated session, whatever caller the request claims", async () => {
	const g = await paneGateway((reply) => reply());
	try {
		await g.open();
		const worker = await g.settledWorker();
		const firstmate = originKey(g.assignment.thread);
		const session = await g.firstmateSession("bind-firstmate");
		const firstmateCorrection = {
			name: "pane",
			taskId: g.assignment.taskId,
			ownerId: g.assignment.ownerId,
			messageId: "unrecorded-wake",
			thread: g.assignment.thread,
			mandateId: g.assignment.mandate.id,
			priorOpRef: worker.opRef,
			text: "Correct the result",
		};
		const attempts = () => g.db.work.firstmate.attemptsForTask(g.assignment.taskId).length;
		const { approval, release } = await g.closeout(worker.opRef);
		// The pane's shell drops its session id, claims an unbound one, or claims FirstMate's.
		for (const claim of [{}, { callerSessionId: "unbound" }, { callerSessionId: session }]) {
			await expect(g.as(g.childKey, "work.start", { firstmateCorrection, ...claim })).rejects.toMatchObject({
				detail: { reason: "correction_wake_unrecorded" },
			});
			await expect(g.as(g.childKey, "work.retire", { abandon: "pane", ...claim })).rejects.toThrow(
				"lane_less_caller_not_firstmate",
			);
		}
		expect(await g.as<unknown>(g.childKey, "work.approve", approval)).toEqual({
			recorded: false,
			held: true,
			reason: "approval_caller_not_firstmate",
		});
		expect(attempts()).toBe(1);
		expect(g.db.work.firstmate.abandoned("pane")).toBe(false);
		// FirstMate's own shell approves; the pane still cannot release what FirstMate approved.
		const approved = await g.as<WorkApproveResult>(firstmate, "work.approve", approval);
		if (!approved.recorded) throw new Error(approved.reason);
		expect(await g.as<unknown>(g.childKey, "work.retire", release(approved.approval.approvalId))).toEqual({
			retired: false,
			held: true,
			reason: "release_caller_not_firstmate",
		});
		expect(g.paneSession()).toBeTruthy();
		// A session whose binding moved after it connected acts for nobody.
		await expect(
			g.as(firstmate, "work.retire", { abandon: "pane" }, () =>
				g.db.transaction((tx) => g.db.bindings.rotateEpoch(tx, firstmate)),
			),
		).rejects.toThrow("no longer bound");
		expect(g.db.work.firstmate.abandoned("pane")).toBe(false);
		await g.firstmateSession("rebind-firstmate");
		const released = await g.as<unknown>(firstmate, "work.retire", release(approved.approval.approvalId));
		expect(released).toMatchObject({ retired: true });
		// The completed release replays for its owner and for a local caller, and for no other session.
		const other = { ...g.assignment.thread, conversationId: "other-thread" };
		await g.firstmateSession("bind-other", "Status?", other);
		expect(await g.as<unknown>(originKey(other), "work.retire", release(approved.approval.approvalId))).toEqual({
			retired: false,
			held: true,
			reason: "release_caller_not_firstmate",
		});
		expect(await g.as<unknown>(firstmate, "work.retire", release(approved.approval.approvalId))).toEqual(released);
		expect(await g.request<unknown>("work.retire", release(approved.approval.approvalId))).toEqual(released);
	} finally {
		await g.cleanup();
	}
}, 30_000);

test("a local caller without a session token keeps its own authority over FirstMate verbs", async () => {
	const g = await paneGateway((reply) => reply());
	try {
		await g.open();
		const worker = await g.settledWorker();
		// The session id a caller claims still narrows it to that session.
		await expect(g.request("work.retire", { abandon: "pane", callerSessionId: g.paneSession()! })).rejects.toThrow(
			"lane_less_caller_not_firstmate",
		);
		const { approval, release } = await g.closeout(worker.opRef);
		const approved = await g.request<WorkApproveResult>("work.approve", approval);
		if (!approved.recorded) throw new Error(approved.reason);
		expect(await g.request<unknown>("work.retire", release(approved.approval.approvalId))).toMatchObject({
			retired: true,
		});
	} finally {
		await g.cleanup();
	}
}, 30_000);

/** Answers a FirstMate turn whose prompt holds `SAY <key>` with the scripted reply. */
const scriptedReplies =
	(replies: Record<string, string>) =>
	(input: SessionSendInput, port: ScriptedSessionPort): boolean => {
		const reply = Object.entries(replies).find(([key]) => input.text.includes(`SAY ${key}`))?.[1];
		if (reply === undefined) return false;
		port.complete(input.opRef, reply);
		return true;
	};

test("a released pane takes no post, edit, preflight or replayed start", async () => {
	const paneKey = originKey(paneChild);
	let opens = 0;
	const g = await paneGateway(
		(reply) => {
			opens++;
			return reply();
		},
		scriptedReplies({
			"open post": `[POST:${paneKey}] posted while open`,
			"open reply": `[REPLY:${paneKey}] replied while open`,
			"closed post": `[POST:${paneKey}] posted after close`,
			"closed reply": `[REPLY:${paneKey}] replied after close`,
		}),
	);
	try {
		await g.open();
		const worker = await g.settledWorker();
		const firstmate = originKey(g.assignment.thread);
		await g.firstmateSession("open-1", "SAY open post");
		await g.firstmateSession("open-2", "SAY open reply");
		expect(g.texts(paneKey)).toContain("posted while open");
		expect(g.texts(paneKey)).toContain("replied while open");
		expect(g.texts(firstmate)).not.toContain("replied while open");
		expect((await g.chat("before-close")).engaged).toBe(true);
		await until(() => g.answered("before-close"));
		expect((await g.preflight()).engaged).toBe(true);
		const { approval, release } = await g.closeout(worker.opRef);
		const approved = await g.request<WorkApproveResult>("work.approve", approval);
		if (!approved.recorded) throw new Error(approved.reason);
		expect(await g.request<unknown>("work.retire", release(approved.approval.approvalId))).toMatchObject({
			retired: true,
		});
		const delivered = g.texts(paneKey);
		// The words stay with the persona that wrote them, as for every other refused target.
		await g.firstmateSession("closed-1", "SAY closed post");
		await g.firstmateSession("closed-2", "SAY closed reply");
		expect(g.texts(paneKey)).toEqual(delivered);
		expect(g.texts(firstmate)).toContain("posted after close");
		expect(g.texts(firstmate)).toContain("replied after close");
		expect((await g.preflight()).engaged).toBe(false);
		expect((await g.edit("before-close")).engaged).toBe(false);
		expect(g.db.inbox.pendingOldest(paneKey)).toBeUndefined();
		// The same assignment again names the ended task, not an open pane or a missing lane.
		const replay = await g.open();
		expect(replay).toMatchObject({ started: false, held: true, state: "pane_unavailable" });
		expect((replay as { reason: string }).reason).toBe("pane_closed; the task already ended");
		expect(opens).toBe(1);
	} finally {
		await g.cleanup();
	}
}, 30_000);

test("a post held mid-turn stays with FirstMate when its pane closes before the turn ends", async () => {
	const paneKey = originKey(paneChild);
	let turn: SessionSendInput | undefined;
	const g = await paneGateway(
		(reply) => reply(),
		(input, port) => {
			if (!input.text.includes("SAY held")) return false;
			turn = input;
			port.emitTool(input.sessionId);
			port.emitAssistant(input.sessionId, `[POST:${paneKey}] held for the pane`, "held-mid", input.opRef);
			return true;
		},
	);
	try {
		await g.open();
		await g.settledWorker();
		const answered = g.firstmateSession("held", "SAY held");
		await until(() => turn !== undefined && g.db.core.metaGet(`held-posts:${turn.opRef}`) !== undefined);
		expect(await g.abandon()).toEqual({ abandoned: true, name: "pane" });
		g.port.complete(turn!.opRef, "Done.");
		await answered;
		expect(g.texts(paneKey)).not.toContain("held for the pane");
		expect(g.texts(originKey(g.assignment.thread))).toEqual(["Done.", "held for the pane"]);
	} finally {
		await g.cleanup();
	}
}, 30_000);

test("a pane's wake joins the turn FirstMate is already running, once", async () => {
	let held: SessionSendInput | undefined;
	const g = await paneGateway(
		(reply) => reply(),
		(input, port) => {
			if (input.text.includes("SAY busy")) {
				held = input;
				return true;
			}
			if (!input.text.includes("Status?")) return false;
			port.complete(input.opRef, "Noted.\n[WAKE:firstmate] the owner narrowed the ask");
			return true;
		},
	);
	try {
		await g.open();
		await g.settledWorker();
		const answered = g.firstmateSession("busy", "SAY busy");
		await until(() => held !== undefined);
		await g.chat("narrowed");
		await until(() => g.port.steers.length === 1);
		expect(g.port.steers[0]).toMatchObject({
			sessionId: held!.sessionId,
			text: expect.stringContaining("the owner narrowed the ask"),
		});
		g.port.complete(held!.opRef, "Done.");
		await answered;
		expect(g.db.inbox.pendingOldest(originKey(g.assignment.thread))).toBeUndefined();
		expect(g.port.steers).toHaveLength(1);
		expect(g.port.sendAttempts.some((input) => input.text.includes("the owner narrowed the ask"))).toBe(false);
	} finally {
		await g.cleanup();
	}
}, 30_000);

test("a post to the pane survives the language rewrite of the reply that carried it", async () => {
	const paneKey = originKey(paneChild);
	let rejected = 0;
	const g = await paneGateway(
		(reply) => reply(),
		(input, port) => {
			if (!input.text.includes("SAY rewrite")) return false;
			if (rejected++ > 0) port.complete(input.opRef, "Done.");
			else {
				// Only the terminal answer carries the post: no mid-turn frame held a copy of it.
				const answer = `修正内容と判定結果の独立確認も始めました。\n[POST:${paneKey}] Check the parser`;
				port.seedOperation(input.opRef, input.sessionId, "terminal_ok", answer);
				port.emitTurnEnd(input.sessionId, input.opRef, "agent_end");
			}
			return true;
		},
	);
	try {
		await g.open();
		await g.settledWorker();
		await g.firstmateSession("rewrite", "SAY rewrite please, in English");
		expect(rejected).toBe(2);
		expect(g.texts(originKey(g.assignment.thread))).toEqual(["Done."]);
		expect(g.texts(paneKey).filter((text) => text === "Check the parser")).toHaveLength(1);
	} finally {
		await g.cleanup();
	}
}, 30_000);

test("a pane whose provenance is damaged takes no edit or preflight, like chat.send", async () => {
	const g = await paneGateway((reply) => reply());
	try {
		await g.open();
		expect((await g.chat("before-damage")).engaged).toBe(true);
		await until(() => g.answered("before-damage"));
		g.db.core.metaSet(`firstmate-pane/child/${g.childKey}`, "{}");
		expect((await g.chat("after-damage")).engaged).toBe(false);
		expect((await g.edit("before-damage")).engaged).toBe(false);
		expect((await g.preflight()).engaged).toBe(false);
		expect(g.db.inbox.pendingOldest(g.childKey)).toBeUndefined();
	} finally {
		await g.cleanup();
	}
}, 30_000);

test("no enabled monitor can be pointed at a closed pane", async () => {
	const g = await paneGateway((reply) => reply());
	try {
		await g.open();
		const spec = {
			name: "late-watch",
			trigger: { kind: "cron", schedule: "0 0 1 1 *" },
			eventTypes: ["pr.review"],
		};
		const disabled = await g.request<{ monitorId: string }>("monitor.add", {
			...spec,
			reportTo: paneChild,
			enabled: false,
		});
		const elsewhere = await g.request<{ monitorId: string }>("monitor.add", { ...spec, reportTo: g.assignment.thread });
		expect(await g.abandon()).toEqual({ abandoned: true, name: "pane" });
		const refused = { code: "invalid_params", message: expect.stringContaining("closed FirstMate pane") };
		for (const [verb, params] of [
			["monitor.add", { ...spec, reportTo: paneChild }],
			// With no reportTo the report follows the channel target.
			["monitor.add", { ...spec, channelTarget: { origin: paneChild } }],
			["monitor.update", { monitorId: disabled.monitorId, enabled: true }],
			["monitor.update", { monitorId: elsewhere.monitorId, reportTo: paneChild }],
		] as const)
			await expect(g.request(verb, params)).rejects.toMatchObject(refused);
		const registry = new MonitorRegistry(g.db);
		expect(registry.reportingTo(g.childKey)).toEqual([]);
		expect(registry.get(elsewhere.monitorId)?.reportTo).toEqual(g.assignment.thread);
		// A disabled monitor reports nowhere, so it can still be edited.
		await g.request("monitor.update", { monitorId: disabled.monitorId, name: "renamed" });
		expect(registry.get(disabled.monitorId)?.name).toBe("renamed");
	} finally {
		await g.cleanup();
	}
}, 30_000);
