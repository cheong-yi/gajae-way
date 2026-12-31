import { expect, spyOn, test } from "bun:test";
import { copyFileSync, existsSync, mkdirSync, readFileSync, symlinkSync, writeFileSync } from "node:fs";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { type OriginRef, originKey } from "@gajae-gateway/protocol";
import type { GatewayConfig } from "../src/config";
import { DeliveryService } from "../src/delivery/delivery";
import { FunctionalReadiness } from "../src/functional-readiness";
import { MONITOR_AUTHORING_HEADER, MonitorPropagator } from "../src/monitors/propagate";
import { MonitorRegistry, validateSpec } from "../src/monitors/registry";
import { MonitorRuntime } from "../src/monitors/runtime";
import { type GatewayServer, startUnixServer } from "../src/server/server";
import { Store } from "../src/store";
import { attachTestBrokerOwnership, sessionPortFromResponder, sessionPortFromScript } from "./session-port.fake";

const target: OriginRef = { platform: "discord", kind: "channel", conversationId: "report-room" };

function eventsFromPrompt(text: string): Array<{ eventId: string; eventType: string; payload?: unknown }> {
	const match = text.match(/\[.*\]$/s);
	if (!match) throw new Error("prompt has no event array");
	return JSON.parse(match[0]) as Array<{ eventId: string; eventType: string; payload?: unknown }>;
}

async function openTestStore() {
	const home = await mkdtemp(join(tmpdir(), "gajaeway-monitor-report-to-"));
	const database = await Store.open(join(home, "gateway.db"));
	return { home, database };
}

test("reportTo survives a store reopen on the current schema", async () => {
	const home = await mkdtemp(join(tmpdir(), "gajaeway-monitor-report-reopen-"));
	const path = join(home, "gateway.db");
	let database: Store | undefined = await Store.open(path);
	try {
		const monitor = new MonitorRegistry(database).add({
			name: "reopen-watch",
			trigger: { kind: "cron", schedule: "*/5 * * * *" },
			eventTypes: ["reopen.changed"],
			reportTo: target,
		});
		const silent = new MonitorRegistry(database).add({
			name: "silent-watch",
			trigger: monitor.trigger,
			eventTypes: ["silent.changed"],
			channelTarget: { origin: target },
			reportTo: null,
		});
		const schemaVersion = database.schemaVersion;
		database.close();
		database = await Store.open(path);
		expect(database.schemaVersion).toBe(schemaVersion);
		const reopened = new MonitorRegistry(database);
		expect(reopened.get(silent.monitorId)?.reportTo).toBeNull();
		expect(reopened.update({ monitorId: silent.monitorId, channelTarget: null })?.reportTo).toBeNull();
		expect(new MonitorRegistry(database).get(monitor.monitorId)).toMatchObject({
			name: "reopen-watch",
			reportTo: target,
		});
	} finally {
		database?.close();
		await rm(home, { recursive: true, force: true });
	}
});

test("reportTo persists and updates, and rejects monitor execution origins", async () => {
	const { home, database } = await openTestStore();
	try {
		const registry = new MonitorRegistry(database);
		const monitor = registry.add({
			name: "reporting",
			trigger: { kind: "cron", schedule: "*/5 * * * *" },
			eventTypes: ["report.changed"],
			reportTo: target,
		});

		expect(registry.get(monitor.monitorId)?.reportTo).toEqual(target);
		expect(registry.update({ monitorId: monitor.monitorId, reportTo: null })?.reportTo).toBeNull();
		expect(registry.get(monitor.monitorId)?.reportTo).toBeNull();
		expect(registry.update({ monitorId: monitor.monitorId, reportTo: target })?.reportTo).toEqual(target);
		expect(registry.get(monitor.monitorId)?.reportTo).toEqual(target);
		expect(() =>
			registry.update({
				monitorId: monitor.monitorId,
				reportTo: { platform: "monitor", kind: "eventtype", conversationId: "report.changed" },
			}),
		).toThrow("monitor reportTo must target a chat or loopback conversation origin");
	} finally {
		database.close();
		await rm(home, { recursive: true, force: true });
	}
});

test("an authored monitor result is atomically queued and wakes its reportTo conversation", async () => {
	const { home, database } = await openTestStore();
	let propagator: MonitorPropagator | undefined;
	try {
		const registry = new MonitorRegistry(database);
		const monitor = registry.add({
			name: "deploy-watch",
			trigger: { kind: "cron", schedule: "*/5 * * * *" },
			eventTypes: ["deploy.completed"],
			burstPolicy: "serialize",
			reportTo: target,
		});
		const notifications: string[] = [];
		const sessionPort = sessionPortFromScript({
			bind: async () => ({ sessionId: "monitor-session" }),
			respond: async (_sessionId, text) =>
				JSON.stringify(
					eventsFromPrompt(text).map(({ eventId }) => ({ eventId, note: "Release r-42 merged.", deliver: true })),
				),
		});
		propagator = new MonitorPropagator({
			database,
			registry,
			sessionPort,
			memory: { enqueue: () => crypto.randomUUID(), enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(database),
			emit: () => {},
			notifyInbound: async (key) => {
				notifications.push(key);
			},
		});

		const eventId = await propagator.submitAwaitable(monitor.monitorId, "deploy.completed", { pullRequest: 42 });
		const report = database.inbox.pendingOldest(originKey(target));
		expect(database.monitors.eventGet(eventId)?.stage).toBe("authored_no_delivery");
		if (!report) throw new Error("monitor result was not queued for its reportTo origin");
		expect(report).toMatchObject({
			message_id: `monitor-report:${eventId}`,
			source: "lane_report",
			origin_key: originKey(target),
			origin_ref_json: JSON.stringify(target),
			state: "pending",
		});
		expect(report.body.startsWith(`Monitor "deploy-watch" result for deploy.completed (${eventId}):`)).toBe(true);
		expect(report.body.endsWith("Release r-42 merged.")).toBe(true);
		expect(notifications).toEqual([originKey(target)]);
	} finally {
		await propagator?.drain();
		database.close();
		await rm(home, { recursive: true, force: true });
	}
});

test("reportTo injects into the conversation even when the monitor also delivers its note", async () => {
	const { home, database } = await openTestStore();
	let propagator: MonitorPropagator | undefined;
	try {
		const registry = new MonitorRegistry(database);
		const monitor = registry.add({
			name: "delivering-watch",
			trigger: { kind: "cron", schedule: "*/5 * * * *" },
			eventTypes: ["deploy.delivered"],
			burstPolicy: "serialize",
			channelTarget: { origin: target },
			reportTo: target,
		});
		const notifications: string[] = [];
		const delivered: unknown[] = [];
		const sessionPort = sessionPortFromScript({
			bind: async () => ({ sessionId: "monitor-session" }),
			respond: async (_sessionId, text) =>
				JSON.stringify(
					eventsFromPrompt(text).map(({ eventId }) => ({ eventId, note: "Merged and announced.", deliver: true })),
				),
		});
		propagator = new MonitorPropagator({
			database,
			registry,
			sessionPort,
			memory: { enqueue: () => crypto.randomUUID(), enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(database),
			emit: () => {},
			deliver: (payload) => delivered.push(payload),
			notifyInbound: async (key) => {
				notifications.push(key);
			},
		});

		const eventId = await propagator.submitAwaitable(monitor.monitorId, "deploy.delivered", {});
		expect(database.monitors.eventGet(eventId)?.stage).toBe("authored");
		expect(database.outbox.rows()).toHaveLength(1);
		expect(delivered).toHaveLength(1);
		expect(database.inbox.pendingOldest(originKey(target))?.message_id).toBe(`monitor-report:${eventId}`);
		expect(notifications).toEqual([originKey(target)]);
	} finally {
		await propagator?.drain();
		database.close();
		await rm(home, { recursive: true, force: true });
	}
});

test("reportTo omits silent and contract-only notes rejected by the delivery path", async () => {
	const { home, database } = await openTestStore();
	let propagator: MonitorPropagator | undefined;
	try {
		const registry = new MonitorRegistry(database);
		const instruction = "Inspect deploys and report only verified changes.";
		const monitor = registry.add({
			name: "filtered-watch",
			trigger: { kind: "cron", schedule: "*/5 * * * *" },
			eventTypes: ["deploy.silent", "deploy.echo"],
			burstPolicy: "serialize",
			instruction,
			channelTarget: { origin: target },
			reportTo: target,
		});
		const notifications: string[] = [];
		const readiness = new FunctionalReadiness();
		const sessionPort = sessionPortFromScript({
			bind: async () => ({ sessionId: "monitor-session" }),
			respond: async (_sessionId, text) =>
				JSON.stringify(
					eventsFromPrompt(text).map(({ eventId, eventType }) => ({
						eventId,
						note: eventType === "deploy.silent" ? "Checked; nothing to deliver." : instruction,
						deliver: eventType !== "deploy.silent",
					})),
				),
		});
		propagator = new MonitorPropagator({
			database,
			registry,
			sessionPort,
			memory: { enqueue: () => crypto.randomUUID(), enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(database),
			emit: () => {},
			notifyInbound: async (key) => {
				notifications.push(key);
			},
			onReadinessFailure: ({ code, detail, originKey, at }) =>
				readiness.recordFailure({ category: "monitor_delivery", code, detail, origin: originKey, at }),
		});

		const silentEventId = await propagator.submitAwaitable(monitor.monitorId, "deploy.silent", {});
		expect(database.monitors.eventGet(silentEventId)?.stage).toBe("authored_no_delivery");
		expect(database.inbox.pendingByOrigin()).toEqual([]);
		for (let index = 0; index < 3; index++) {
			const echoEventId = await propagator.submitAwaitable(monitor.monitorId, "deploy.echo", { index });
			expect(database.monitors.eventGet(echoEventId)?.stage).toBe("contract_unmet");
			expect(database.monitors.failure(echoEventId)?.code).toBe("authored_echo_suspected");
		}
		expect(readiness.snapshot().ready).toBe(false);
		expect(readiness.snapshot().failure).toMatchObject({
			category: "monitor_delivery",
			code: "authored_echo_suspected",
			consecutiveFailures: 3,
		});
		expect(database.inbox.pendingByOrigin()).toEqual([]);

		const recoveryEventId = crypto.randomUUID();
		database.transaction((tx) => {
			database.monitors.eventCreate(tx, {
				eventId: recoveryEventId,
				monitorId: monitor.monitorId,
				eventType: "deploy.silent",
				payloadJson: "{}",
				firedAt: new Date().toISOString(),
			});
			database.monitors.eventUpdate(tx, recoveryEventId, "authored");
			database.monitors.authoredOutputCreate(tx, recoveryEventId, "[SILENT]", false);
		});
		await propagator.reconcile();
		expect(database.monitors.eventGet(recoveryEventId)?.stage).toBe("authored_no_delivery");
		expect(database.inbox.pendingByOrigin()).toEqual([]);
		expect(notifications).toEqual([]);
	} finally {
		await propagator?.drain();
		database.close();
		await rm(home, { recursive: true, force: true });
	}
});

test("mixed silent and contract-echo batches preserve monitor readiness failure streaks", async () => {
	const { home, database } = await openTestStore();
	let propagator: MonitorPropagator | undefined;
	try {
		const registry = new MonitorRegistry(database);
		const instruction = "Inspect deploys and report only verified changes.";
		const monitor = registry.add({
			name: "mixed-outcomes",
			trigger: { kind: "cron", schedule: "*/5 * * * *" },
			eventTypes: ["deploy.changed"],
			burstPolicy: "coalesce",
			instruction,
			channelTarget: { origin: target },
		});
		const readiness = new FunctionalReadiness();
		const sessionPort = sessionPortFromScript({
			bind: async () => ({ sessionId: "monitor-session" }),
			respond: async (_sessionId, text) =>
				JSON.stringify(
					eventsFromPrompt(text).map(({ eventId, payload }) => ({
						eventId,
						note:
							(payload as { readonly kind?: string } | undefined)?.kind === "silent"
								? "Checked; nothing to deliver."
								: instruction,
						deliver: (payload as { readonly kind?: string } | undefined)?.kind !== "silent",
					})),
				),
		});
		propagator = new MonitorPropagator({
			database,
			registry,
			sessionPort,
			memory: { enqueue: () => crypto.randomUUID(), enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(database),
			emit: () => {},
			notifyInbound: async () => {},
			onReadinessFailure: ({ code, detail, originKey, at }) =>
				readiness.recordFailure({ category: "monitor_delivery", code, detail, origin: originKey, at }),
			onReadinessSuccess: () => readiness.recordSuccess("monitor_delivery"),
		});

		for (let index = 0; index < 3; index++) {
			const silentEventId = propagator.submit(monitor.monitorId, "deploy.changed", { kind: "silent", index });
			const echoEventId = propagator.submit(monitor.monitorId, "deploy.changed", { kind: "echo", index });
			for (let attempt = 0; attempt < 400; attempt++) {
				if (
					database.monitors.eventGet(silentEventId)?.stage === "authored_no_delivery" &&
					database.monitors.eventGet(echoEventId)?.stage === "contract_unmet"
				) {
					break;
				}
				await Bun.sleep(5);
			}
			expect(database.monitors.eventGet(silentEventId)?.stage).toBe("authored_no_delivery");
			expect(database.monitors.eventGet(echoEventId)?.stage).toBe("contract_unmet");
		}

		expect(readiness.snapshot().ready).toBe(false);
		expect(readiness.snapshot().failure).toMatchObject({
			category: "monitor_delivery",
			code: "authored_echo_suspected",
			consecutiveFailures: 3,
		});
	} finally {
		await propagator?.drain();
		database.close();
		await rm(home, { recursive: true, force: true });
	}
});

test("the runtime routes a monitor report into the target conversation's persona session", async () => {
	const home = await mkdtemp(join(tmpdir(), "gajaeway-monitor-report-session-"));
	const agentDir = join(home, "agent");
	const config: GatewayConfig = {
		schemaVersion: 1,
		home,
		gjc: { agentDir },
		configPath: join(home, "config.json"),
		socketPath: join(home, "gateway.sock"),
		dbPath: join(home, "gateway.db"),
		logVerbosity: "info",
		dmPolicy: "open",
	};
	const database = await Store.open(config.dbPath);
	let server: GatewayServer | undefined;
	let socket: Awaited<ReturnType<typeof Bun.connect>> | undefined;
	const personaPrompts: string[] = [];
	const preambles: string[] = [];
	try {
		const sessionPort = sessionPortFromResponder({
			bind: (key, epoch) => `${key}-session-${epoch}`,
			respond: async (_sessionId, text, preamble) => {
				if (text.startsWith(MONITOR_AUTHORING_HEADER))
					return JSON.stringify(
						eventsFromPrompt(text).map(({ eventId }) => ({ eventId, note: "Completed by monitor.", deliver: true })),
					);
				personaPrompts.push(text);
				preambles.push(preamble ?? "");
				return "[SILENT]";
			},
		});
		attachTestBrokerOwnership(database, sessionPort, agentDir);
		const monitor = new MonitorRegistry(database).add({
			name: "runtime-watch",
			trigger: { kind: "cron", schedule: "*/5 * * * *" },
			eventTypes: ["runtime.completed"],
			burstPolicy: "serialize",
			channelTarget: { origin: target },
		});
		server = await startUnixServer({ config, database, sessionPort, onStop: () => database.close() });

		const frames: Array<Record<string, unknown>> = [];
		let buffered = "";
		const connectedSocket = await Bun.connect({
			unix: config.socketPath,
			socket: {
				data(_socket, data) {
					buffered += Buffer.from(data).toString("utf8");
					const lines = buffered.split("\n");
					buffered = lines.pop() ?? "";
					for (const line of lines) if (line) frames.push(JSON.parse(line));
				},
			},
		});
		socket = connectedSocket;
		const waitForFrame = async (predicate: (frame: Record<string, unknown>) => boolean, label: string) => {
			for (let attempt = 0; attempt < 400; attempt++) {
				const frame = frames.find(predicate);
				if (frame) return frame;
				await Bun.sleep(5);
			}
			throw new Error(`no ${label} frame`);
		};
		connectedSocket.write(`${JSON.stringify({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } })}\n`);
		await waitForFrame((frame) => frame.type === "negotiated", "negotiation");
		connectedSocket.write(
			`${JSON.stringify({ v: "0.1", type: "request", id: "monitor-test", verb: "monitor.test", params: { monitorId: monitor.monitorId } })}\n`,
		);
		const response = await waitForFrame((frame) => frame.id === "monitor-test", "monitor.test");
		expect(response).toMatchObject({ type: "response", result: { eventId: expect.any(String) } });
		for (
			let attempt = 0;
			attempt < 400 && !personaPrompts.some((text) => text.includes("Completed by monitor."));
			attempt++
		)
			await Bun.sleep(5);
		const targetPrompt = personaPrompts.find((text) => text.includes("Completed by monitor."));
		if (!targetPrompt) throw new Error("monitor report never reached the target persona session");
		expect(targetPrompt).toContain("[Internal report from another Gajae session");
		expect(targetPrompt).toContain('Monitor "runtime-watch" result for runtime.completed');
		expect(preambles[0]).toContain("monitors add");
		expect(preambles[0]).toContain('set `"reportTo": null` unless the assistant should act on each note');
		expect(preambles[0]).toContain("set `reportTo` explicitly to the conversation that should act");
		expect(database.bindings.getSessionRecord(originKey(target))?.sessionId).toBe(`${originKey(target)}-session-0`);
	} finally {
		socket?.end();
		if (server) await server.stop();
		else database.close();
		await rm(home, { recursive: true, force: true });
	}
});

test("monitors with reportTo null deliver without enqueuing or waking an internal report", async () => {
	const { home, database } = await openTestStore();
	let propagator: MonitorPropagator | undefined;
	try {
		const registry = new MonitorRegistry(database);
		const monitor = registry.add({
			name: "plain-watch",
			trigger: { kind: "cron", schedule: "*/5 * * * *" },
			eventTypes: ["plain.changed"],
			burstPolicy: "serialize",
			channelTarget: { origin: target },
			reportTo: null,
		});
		expect(monitor.reportTo).toBeNull();
		const notifications: string[] = [];
		const delivered: unknown[] = [];
		const sessionPort = sessionPortFromScript({
			bind: async () => ({ sessionId: "monitor-session" }),
			respond: async (_sessionId, text) =>
				JSON.stringify(eventsFromPrompt(text).map(({ eventId }) => ({ eventId, note: "changed", deliver: true }))),
		});
		propagator = new MonitorPropagator({
			database,
			registry,
			sessionPort,
			memory: { enqueue: () => crypto.randomUUID(), enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(database),
			emit: () => {},
			deliver: (payload) => delivered.push(payload),
			notifyInbound: async (key) => {
				notifications.push(key);
			},
		});

		await propagator.submitAwaitable(monitor.monitorId, "plain.changed", {});
		expect(delivered).toHaveLength(1);
		expect(database.outbox.rows()).toHaveLength(1);
		expect(database.inbox.pendingByOrigin()).toEqual([]);
		expect(notifications).toEqual([]);
	} finally {
		await propagator?.drain();
		database.close();
		await rm(home, { recursive: true, force: true });
	}
});

test("reportTo defaults to channelTarget.origin and follows channelTarget updates", async () => {
	const { home, database } = await openTestStore();
	try {
		const registry = new MonitorRegistry(database);
		const channelTarget = { origin: target, mentionUserIds: ["123"] };
		const monitor = registry.add({
			name: "defaulted-report",
			trigger: { kind: "cron", schedule: "*/5 * * * *" },
			eventTypes: ["default.test"],
			channelTarget,
		});
		expect(monitor.reportTo).toEqual(target);
		expect(registry.get(monitor.monitorId)?.reportTo).toEqual(target);
		expect(database.core.metaGet(`monitor_report_to:${monitor.monitorId}`)).toBe(JSON.stringify(target));

		const movedTarget: OriginRef = { platform: "discord", kind: "channel", conversationId: "moved-room" };
		const updated = registry.update({ monitorId: monitor.monitorId, channelTarget: { origin: movedTarget } });
		expect(updated?.reportTo).toEqual(movedTarget);
		expect(registry.get(monitor.monitorId)?.reportTo).toEqual(movedTarget);
	} finally {
		database.close();
		await rm(home, { recursive: true, force: true });
	}
});

test("registry.add returns the same createdAt that is persisted", async () => {
	const { home, database } = await openTestStore();
	try {
		const registry = new MonitorRegistry(database);
		const monitor = registry.add({
			name: "consistent-created-at",
			trigger: { kind: "cron", schedule: "*/5 * * * *" },
			eventTypes: ["created.at.test"],
		});
		expect(registry.get(monitor.monitorId)?.createdAt).toBe(monitor.createdAt);
	} finally {
		database.close();
		await rm(home, { recursive: true, force: true });
	}
});

test("reportTo remains unset for a non-conversation channelTarget", async () => {
	const { home, database } = await openTestStore();
	try {
		const registry = new MonitorRegistry(database);
		const monitor = registry.add({
			name: "non-chat",
			trigger: { kind: "cron", schedule: "*/5 * * * *" },
			eventTypes: ["nonchat.test"],
			channelTarget: { origin: { platform: "monitor", kind: "eventtype", conversationId: "other" } },
		});
		expect(registry.get(monitor.monitorId)).toMatchObject(monitor);
		expect(monitor.reportTo).toBeUndefined();
	} finally {
		database.close();
		await rm(home, { recursive: true, force: true });
	}
});

test("reportTo is undefined when channelTarget is not provided", async () => {
	const { home, database } = await openTestStore();
	try {
		const registry = new MonitorRegistry(database);
		const monitor = registry.add({
			name: "no-channel",
			trigger: { kind: "cron", schedule: "*/5 * * * *" },
			eventTypes: ["nochannel.test"],
		});
		expect(monitor.reportTo).toBeUndefined();
	} finally {
		database.close();
		await rm(home, { recursive: true, force: true });
	}
});

test("explicit reportTo null stays an opt-out across channelTarget updates", async () => {
	const { home, database } = await openTestStore();
	try {
		const registry = new MonitorRegistry(database);
		const channelTarget = { origin: target };
		const monitor = registry.add({
			name: "explicit-null",
			trigger: { kind: "cron", schedule: "*/5 * * * *" },
			eventTypes: ["explicit.null"],
			channelTarget,
			reportTo: null,
		});
		expect(monitor.reportTo).toBeNull();
		const monitorId = monitor.monitorId;
		expect(registry.update({ monitorId, channelTarget })?.reportTo).toBeNull();
		registry.update({ monitorId, reportTo: target });
		registry.update({ monitorId, reportTo: null });
		registry.update({ monitorId, channelTarget: null });
		expect(registry.update({ monitorId, channelTarget })?.reportTo).toBeNull();
	} finally {
		database.close();
		await rm(home, { recursive: true, force: true });
	}
});

test("reportTo update defaults when channelTarget is updated without explicit reportTo", async () => {
	const { home, database } = await openTestStore();
	try {
		const registry = new MonitorRegistry(database);
		const monitor = registry.add({
			name: "update-channel",
			trigger: { kind: "cron", schedule: "*/5 * * * *" },
			eventTypes: ["update.channel"],
		});
		expect(monitor.reportTo).toBeUndefined();

		const newTarget: OriginRef = { platform: "discord", kind: "channel", conversationId: "new-room" };
		const updated = registry.update({
			monitorId: monitor.monitorId,
			channelTarget: { origin: newTarget },
		});
		expect(updated?.reportTo).toEqual(newTarget);
		expect(registry.update({ monitorId: monitor.monitorId, channelTarget: { origin: target } })?.reportTo).toEqual(
			target,
		);
	} finally {
		database.close();
		await rm(home, { recursive: true, force: true });
	}
});

test("explicit reportTo is preserved on channelTarget update", async () => {
	const { home, database } = await openTestStore();
	try {
		const registry = new MonitorRegistry(database);
		const differentTarget: OriginRef = { platform: "discord", kind: "channel", conversationId: "other-room" };
		const monitor = registry.add({
			name: "explicit-report",
			trigger: { kind: "cron", schedule: "*/5 * * * *" },
			eventTypes: ["explicit.report"],
			channelTarget: { origin: differentTarget },
			reportTo: differentTarget,
		});
		expect(monitor.reportTo).toEqual(differentTarget);

		const newChannelTarget: OriginRef = { platform: "discord", kind: "channel", conversationId: "new-room" };
		const updated = registry.update({
			monitorId: monitor.monitorId,
			channelTarget: { origin: newChannelTarget },
		});
		// Should keep the explicitly set reportTo, not default to the new channel
		expect(updated?.reportTo).toEqual(differentTarget);
		registry.update({ monitorId: monitor.monitorId, reportTo: newChannelTarget });
		expect(registry.update({ monitorId: monitor.monitorId, channelTarget: null })?.reportTo).toEqual(newChannelTarget);
	} finally {
		database.close();
		await rm(home, { recursive: true, force: true });
	}
});

test("reportTo is cleared when channelTarget is removed", async () => {
	const { home, database } = await openTestStore();
	try {
		const registry = new MonitorRegistry(database);
		const channelTarget = { origin: target };
		const monitor = registry.add({
			name: "remove-channel",
			trigger: { kind: "cron", schedule: "*/5 * * * *" },
			eventTypes: ["remove.channel"],
			channelTarget,
		});
		expect(monitor.reportTo).toEqual(target);

		const updated = registry.update({
			monitorId: monitor.monitorId,
			channelTarget: null,
		});
		expect(updated?.reportTo).toBeUndefined();
		expect(registry.get(monitor.monitorId)?.reportTo).toBeUndefined();
		expect(database.core.metaGet(`monitor_report_to:${monitor.monitorId}`)).toBeUndefined();
	} finally {
		database.close();
		await rm(home, { recursive: true, force: true });
	}
});

test("persisted reportTo bindings remain readable by the base gateway on rollback", async () => {
	const { home, database } = await openTestStore();
	try {
		const registry = new MonitorRegistry(database);
		const base = {
			trigger: { kind: "cron" as const, schedule: "*/5 * * * *" },
			eventTypes: ["rollback.test"],
			channelTarget: { origin: target },
		};
		const omitted = registry.add({ ...base, name: "rollback-omitted" });
		const optedOut = registry.add({ ...base, name: "rollback-null", reportTo: null });
		const explicit = registry.add({ ...base, name: "rollback-explicit", reportTo: target });
		const legacy = registry.add({
			trigger: base.trigger,
			eventTypes: base.eventTypes,
			name: "rollback-no-channel",
		});

		for (const [monitor, expectedRaw, expectedBase] of [
			[omitted, JSON.stringify(target), target],
			[optedOut, "null", null],
			[explicit, JSON.stringify(target), target],
			[legacy, undefined, undefined],
		] as const) {
			const raw = database.core.metaGet(`monitor_report_to:${monitor.monitorId}`);
			expect(raw).toBe(expectedRaw);
			// Pre-reportTo-default gateway rowToRecord: reportToJson ? JSON.parse(reportToJson) : undefined.
			const baseReportTo = raw ? JSON.parse(raw) : undefined;
			expect(baseReportTo).toEqual(expectedBase);
			// Base validateSpec drops the monitor if the persisted representation is not an OriginRef/null.
			expect(() => validateSpec({ ...monitor, reportTo: baseReportTo })).not.toThrow();
		}
		expect(
			new MonitorRegistry(database)
				.list()
				.map(({ monitorId }) => monitorId)
				.sort(),
		).toEqual([omitted.monitorId, optedOut.monitorId, explicit.monitorId, legacy.monitorId].sort());
	} finally {
		database.close();
		await rm(home, { recursive: true, force: true });
	}
});

test("explicit reportTo null provenance survives a base update that deletes the binding", async () => {
	const { home, database } = await openTestStore();
	try {
		const registry = new MonitorRegistry(database);
		const monitor = registry.add({
			name: "null-provenance",
			trigger: { kind: "cron", schedule: "*/5 * * * *" },
			eventTypes: ["provenance.null"],
			channelTarget: { origin: target },
			reportTo: null,
		});
		expect(monitor.reportTo).toBeNull();
		expect(database.core.metaGet(`monitor_report_to:${monitor.monitorId}`)).toBe("null");
		expect(database.core.metaGet(`monitor_report_to_provenance:${monitor.monitorId}`)).toBe("null");

		// A base-gateway update deletes monitor_report_to for a null reportTo and leaves head-only meta intact.
		database.core.metaDelete(`monitor_report_to:${monitor.monitorId}`);
		const reopened = new MonitorRegistry(database);
		expect(reopened.get(monitor.monitorId)?.reportTo).toBeNull();
		expect(database.core.metaGet(`monitor_report_to:${monitor.monitorId}`)).toBe("null");
		expect(reopened.list().find(({ monitorId }) => monitorId === monitor.monitorId)?.reportTo).toBeNull();
		expect(reopened.update({ monitorId: monitor.monitorId, channelTarget: null })?.reportTo).toBeNull();
		expect(reopened.update({ monitorId: monitor.monitorId, channelTarget: { origin: target } })?.reportTo).toBeNull();
	} finally {
		database.close();
		await rm(home, { recursive: true, force: true });
	}
});

test("publication:none prohibits external delivery even with configured owner target", async () => {
	const { home, database } = await openTestStore();
	let propagator: MonitorPropagator | undefined;
	try {
		const registry = new MonitorRegistry(database);
		const monitor = registry.add({
			name: "internal-only-watch",
			trigger: { kind: "cron", schedule: "*/5 * * * *" },
			eventTypes: ["internal.only"],
			burstPolicy: "serialize",
			reportTo: target,
			publication: { kind: "none" },
		});
		const notifications: string[] = [];
		const delivered: unknown[] = [];
		const sessionPort = sessionPortFromScript({
			bind: async () => ({ sessionId: "monitor-session" }),
			respond: async (_sessionId, text) =>
				JSON.stringify(
					eventsFromPrompt(text).map(({ eventId }) => ({
						eventId,
						note: "Internal coordinator report: verified complete; keep private.",
						deliver: true,
					})),
				),
		});
		const ownerTarget = {
			origin: { platform: "discord" as const, kind: "channel" as const, conversationId: "owner-channel" },
		};
		propagator = new MonitorPropagator({
			database,
			registry,
			sessionPort,
			memory: { enqueue: () => crypto.randomUUID(), enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(database),
			emit: () => {},
			deliver: (payload) => delivered.push(payload),
			notifyInbound: async (key) => {
				notifications.push(key);
			},
			ownerTarget,
		});

		const eventId = await propagator.submitAwaitable(monitor.monitorId, "internal.only", {});
		// publication:none + configured owner -> no external delivery
		expect(database.outbox.rows()).toHaveLength(0);
		expect(delivered).toHaveLength(0);
		// But internal report should still be created
		const report = database.inbox.pendingOldest(originKey(target));
		if (!report) throw new Error("internal report was not queued despite reportTo being set");
		expect(report).toMatchObject({
			message_id: `monitor-report:${eventId}`,
			source: "lane_report",
			state: "pending",
		});
		expect(notifications).toEqual([originKey(target)]);
		// Event should be terminal
		expect(database.monitors.eventGet(eventId)?.stage).toBe("authored_no_delivery");
	} finally {
		await propagator?.drain();
		database.close();
		await rm(home, { recursive: true, force: true });
	}
});

test("a script monitor with publication none and explicit reportTo delivers stdout without an authoring session", async () => {
	const { home, database } = await openTestStore();
	let propagator: MonitorPropagator | undefined;
	try {
		const registry = new MonitorRegistry(database);
		const monitor = registry.add({
			name: "script-watch",
			trigger: { kind: "script", command: ["script.py"], intervalMs: 60_000 },
			eventTypes: ["pr.changed"],
			burstPolicy: "serialize",
			reportTo: target,
			publication: { kind: "none" },
		});
		let responses = 0;
		const notifications: string[] = [];
		const sessionPort = sessionPortFromScript({
			bind: async () => ({ sessionId: "unexpected-session" }),
			respond: async () => {
				responses += 1;
				return JSON.stringify([]);
			},
		});
		propagator = new MonitorPropagator({
			database,
			registry,
			sessionPort,
			memory: { enqueue: () => crypto.randomUUID(), enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(database),
			emit: () => {},
			notifyInbound: async (key) => {
				notifications.push(key);
			},
		});
		const line = "PR https://github.com/o/r/pull/7 changed. Head abc. Failed checks: ci.";
		const eventId = await propagator.submitAwaitable(monitor.monitorId, "pr.changed", { stdout: line });
		expect(sessionPort.binds).toHaveLength(0);
		expect(sessionPort.sends).toHaveLength(0);
		expect(responses).toBe(0);
		const report = database.inbox.pendingOldest(originKey(target));
		if (!report) throw new Error("script line was not queued for its reportTo origin");
		expect(report.message_id).toBe(`monitor-report:${eventId}`);
		expect(report.source).toBe("lane_report");
		expect(report.body.endsWith(line)).toBe(true);
		expect(database.monitors.eventGet(eventId)?.stage).toBe("authored_no_delivery");
		expect(notifications).toEqual([originKey(target)]);
		// Same message id, source and event relation #monitorReportDelivered checks for one correction.
		const disposition = database.inbox.messageDisposition(originKey(target), `monitor-report:${eventId}`);
		expect(disposition?.message.source).toBe("lane_report");
		const event = database.monitors.eventGet(eventId);
		expect(event).toBeDefined();
		expect(registry.get(event!.monitor_id)?.reportTo).toEqual(target);
	} finally {
		await propagator?.drain();
		database.close();
		await rm(home, { recursive: true, force: true });
	}
});

test("a script monitor with an instruction authors its report even with publication none and an explicit reportTo", async () => {
	const { home, database } = await openTestStore();
	let propagator: MonitorPropagator | undefined;
	try {
		const registry = new MonitorRegistry(database);
		const monitor = registry.add({
			name: "instructed-watch",
			trigger: { kind: "script", command: ["script.py"], intervalMs: 60_000 },
			eventTypes: ["pr.changed"],
			burstPolicy: "serialize",
			reportTo: target,
			publication: { kind: "none" },
			instruction: "Read the failed job log and name the failing test.",
		});
		const prompts: string[] = [];
		const note = "Job 91 failed in parser.test.ts: empty input returned null.";
		propagator = new MonitorPropagator({
			database,
			registry,
			sessionPort: sessionPortFromScript({
				bind: async () => ({ sessionId: "author-session" }),
				respond: async (_sessionId, text) => {
					prompts.push(text);
					return JSON.stringify(eventsFromPrompt(text).map(({ eventId }) => ({ eventId, note, deliver: true })));
				},
			}),
			memory: { enqueue: () => crypto.randomUUID(), enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(database),
			emit: () => {},
		});
		const line = "PR https://github.com/o/r/pull/7 changed. Head abc. Failed checks: ci.";
		const eventId = await propagator.submitAwaitable(monitor.monitorId, "pr.changed", { stdout: line });
		expect(prompts).toHaveLength(1);
		expect(prompts[0]).toContain("Read the failed job log and name the failing test.");
		const report = database.inbox.pendingOldest(originKey(target));
		expect(report?.message_id).toBe(`monitor-report:${eventId}`);
		expect(report?.body.endsWith(note)).toBe(true);
		expect(database.outbox.rows()).toHaveLength(0);
	} finally {
		await propagator?.drain();
		database.close();
		await rm(home, { recursive: true, force: true });
	}
});

test("a failed script reaches its explicit reportTo as a failure without its partial output", async () => {
	const { home, database } = await openTestStore();
	let propagator: MonitorPropagator | undefined;
	let runtime: MonitorRuntime | undefined;
	try {
		for (const [name, body] of [
			["silent", "exit 1"],
			["partial", "echo half; exit 1"],
		] as const)
			writeFileSync(join(home, name), `#!/bin/sh\n${body}\n`, { mode: 0o755 });
		const registry = new MonitorRegistry(database);
		propagator = new MonitorPropagator({
			database,
			registry,
			sessionPort: sessionPortFromScript({ respond: async () => "[]" }),
			memory: { enqueue: () => crypto.randomUUID(), enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(database),
			emit: () => {},
		});
		runtime = new MonitorRuntime({ scriptRoot: home } as never, registry, propagator);
		const origins = ["silent", "partial"].map((name) => {
			const reportTo = { ...target, conversationId: name };
			registry.add({
				name,
				trigger: { kind: "script", command: [join(home, name)], intervalMs: 60_000 },
				eventTypes: ["pr.changed"],
				burstPolicy: "serialize",
				reportTo,
				publication: { kind: "none" },
			});
			return originKey(reportTo);
		});
		await runtime.start();
		for (const origin of origins) {
			for (let i = 0; i < 100 && !database.inbox.pendingOldest(origin); i++) await Bun.sleep(20);
			const report = database.inbox.pendingOldest(origin);
			expect(report?.body).toContain("The monitor script failed: exit code 1.");
			expect(report?.body).not.toContain("half");
		}
	} finally {
		await runtime?.stop();
		await propagator?.drain();
		database.close();
		await rm(home, { recursive: true, force: true });
	}
});

test("a merged PR ends its watch without an answer from the conversation it reports to", async () => {
	const { home, database } = await openTestStore();
	const path = process.env.PATH;
	let propagator: MonitorPropagator | undefined;
	let runtime: MonitorRuntime | undefined;
	try {
		const view = { state: "MERGED", headRefOid: "abc", url: "https://github.com/o/r/pull/7" };
		writeFileSync(join(home, "gh"), `#!/bin/sh\n[ "$1" = pr ] && echo '${JSON.stringify(view)}'\nexit 0\n`, {
			mode: 0o755,
		});
		process.env.PATH = `${home}:${path}`;
		const registry = new MonitorRegistry(database);
		propagator = new MonitorPropagator({
			database,
			registry,
			sessionPort: sessionPortFromScript({ respond: async () => "[]" }),
			memory: { enqueue: () => crypto.randomUUID(), enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(database),
			emit: () => {},
		});
		const scriptRoot = join(import.meta.dir, "../../../scripts");
		runtime = new MonitorRuntime({ scriptRoot } as never, registry, propagator);
		const state = join(home, "pr-watch", "7.json");
		const { monitorId } = registry.add({
			name: "pr-7",
			trigger: {
				kind: "script",
				command: [join(scriptRoot, "pr-watch.py"), "--repo", "o/r", "--pr", "7", "--state", state],
				intervalMs: 200,
			},
			eventTypes: ["pr.changed"],
			reportTo: target,
			publication: { kind: "none" },
		});
		expect(registry.reportingTo(originKey(target))).toHaveLength(1);
		await runtime.start();
		// The watch ends before its report is written, and it reserves the conversation until then.
		for (let i = 0; i < 1_000 && registry.get(monitorId)?.enabled; i++) await Bun.sleep(5);
		expect(database.inbox.pendingOldest(originKey(target))).toBeUndefined();
		expect(registry.reportingTo(originKey(target))).toHaveLength(1);
		for (let i = 0; i < 250 && !database.inbox.pendingOldest(originKey(target)); i++) await Bun.sleep(20);
		expect(database.inbox.pendingOldest(originKey(target))?.body).toContain("pull/7 is merged.");
		// Nobody answered the report, and the conversation is no longer reserved by the watch.
		expect(registry.get(monitorId)?.enabled).toBe(false);
		expect(registry.reportingTo(originKey(target))).toEqual([]);
		await Bun.sleep(600);
		expect(database.monitors.eventRows(monitorId)).toHaveLength(1);
	} finally {
		process.env.PATH = path;
		await runtime?.stop();
		await propagator?.drain();
		database.close();
		await rm(home, { recursive: true, force: true });
	}
});

async function scriptWatch(
	body: string,
	options: { overlap?: "queue" | "skip"; intervalMs?: number; checkpoint?: string } = {},
) {
	const { home, database } = await openTestStore();
	const registry = new MonitorRegistry(database);
	const script = join(home, "watch.sh");
	writeFileSync(script, `#!/bin/sh\n${body.replaceAll("HOME_DIR", home)}\n`, { mode: 0o755 });
	const trigger = { kind: "script" as const, command: [script], intervalMs: options.intervalMs ?? 50 };
	const { checkpoint } = options;
	const { monitorId } = registry.add({
		name: "watch",
		trigger: checkpoint
			? {
					...trigger,
					coverageCheckpoints: [
						{ source: checkpoint, from: "2026-01-01T00:00:00.000Z", to: "2026-01-02T00:00:00.000Z" },
					],
				}
			: trigger,
		...(checkpoint ? { continuousCoverage: true } : {}),
		eventTypes: ["changed"],
		overlap: options.overlap ?? "queue",
		reportTo: target,
		publication: { kind: "none" },
	});
	const open = () => {
		const propagator = new MonitorPropagator({
			database,
			registry,
			sessionPort: sessionPortFromScript({ respond: async () => "[]" }),
			memory: { enqueue: () => crypto.randomUUID(), enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(database),
			emit: () => {},
		});
		return { propagator, runtime: new MonitorRuntime({ scriptRoot: home } as never, registry, propagator) };
	};
	let gateway = open();
	const stop = async () => {
		await gateway.runtime.stop();
		await gateway.propagator.drain();
	};
	return {
		home,
		database,
		registry,
		trigger,
		monitorId,
		get runtime() {
			return gateway.runtime;
		},
		get propagator() {
			return gateway.propagator;
		},
		restart: async () => {
			await stop();
			gateway = open();
			await gateway.runtime.start();
		},
		/** The lines the gateway holds, oldest first. */
		held: () =>
			database.monitors
				.eventRows(monitorId, "oldest")
				.filter((row) => row.stage !== "skipped")
				.map((row) => (JSON.parse(row.payload_json) as { stdout: string }).stdout.trim()),
		/** An event still in flight, and the call that ends it. */
		block: () => {
			const eventId = crypto.randomUUID();
			database.transaction((tx) =>
				database.monitors.eventCreate(tx, {
					eventId,
					monitorId,
					eventType: "changed",
					payloadJson: JSON.stringify({ stdout: "earlier" }),
					firedAt: new Date().toISOString(),
				}),
			);
			return () =>
				database.transaction((tx) => database.monitors.eventTerminalFail(tx, eventId, "monitor_removed", "ended"));
		},
		until: async (done: () => boolean) => {
			for (let i = 0; i < 250 && !done(); i++) await Bun.sleep(20);
			expect(done()).toBe(true);
		},
		cleanup: async () => {
			await stop();
			database.close();
			await rm(home, { recursive: true, force: true });
		},
	};
}

test("a final line is stored once and ends its watch, even when only the interval changed during the poll", async () => {
	const w = await scriptWatch(
		"echo x >>HOME_DIR/starts\nwhile [ ! -e HOME_DIR/gate ]; do sleep 0.02; done\necho final; exit 79",
	);
	try {
		await w.runtime.start();
		await w.until(() => existsSync(join(w.home, "starts")));
		w.registry.update({ monitorId: w.monitorId, trigger: { ...w.trigger, intervalMs: 60 } });
		const refreshed = w.runtime.refresh();
		writeFileSync(join(w.home, "gate"), "");
		await refreshed;
		await Bun.sleep(300);
		expect(w.held()).toEqual(["final"]);
		expect(w.registry.get(w.monitorId)?.enabled).toBe(false);
		// The owner turns the same watch on again: the same words are a new end.
		w.registry.update({ monitorId: w.monitorId, enabled: true });
		await w.runtime.refresh();
		await w.until(() => w.registry.get(w.monitorId)?.enabled === false);
		expect(w.held()).toEqual(["final", "final"]);
	} finally {
		await w.cleanup();
	}
});

for (const code of [78, 79, 1]) {
	for (const output of ["final", "undeclared", ""]) {
		test(`a continuous-coverage script that exits with ${code} and prints "${output}" failed and stays enabled`, async () => {
			const w = await scriptWatch(`echo x >>HOME_DIR/starts\necho '${output}'; exit ${code}`, { checkpoint: "final" });
			try {
				await w.runtime.start();
				await w.until(
					() => existsSync(join(w.home, "starts")) && readFileSync(join(w.home, "starts"), "utf8").length > 6,
				);
				expect(w.database.monitors.eventRows(w.monitorId)).toEqual([]);
				expect(w.registry.get(w.monitorId)?.enabled).toBe(true);
			} finally {
				await w.cleanup();
			}
		});
	}
}

test("a gateway that dies right after it stored a final line does not store it again", async () => {
	const w = await scriptWatch("echo final; exit 79");
	const errors = spyOn(console, "error").mockImplementation(() => {});
	// The process ends after the admission commits: nothing the runtime does next happens.
	const died = spyOn(w.runtime, "refresh").mockImplementation(() => {
		throw new Error("died");
	});
	try {
		await w.runtime.start();
		await w.until(() => w.held().length > 0);
		await w.runtime.stop();
		died.mockRestore();
		await w.restart();
		await Bun.sleep(300);
		expect(w.held()).toEqual(["final"]);
		expect(w.registry.get(w.monitorId)?.enabled).toBe(false);
	} finally {
		died.mockRestore();
		errors.mockRestore();
		await w.cleanup();
	}
});

test("a final line or a failure skipped behind an earlier event is submitted again", async () => {
	for (const [body, line] of [
		["echo final; exit 79", "final"],
		["exit 1", "The monitor script failed: exit code 1."],
	] as const) {
		const w = await scriptWatch(body, { overlap: "skip" });
		const errors = spyOn(console, "error").mockImplementation(() => {});
		try {
			const end = w.block();
			await w.runtime.start();
			await w.until(() => w.database.monitors.eventRows(w.monitorId).some((row) => row.stage === "skipped"));
			expect(w.registry.get(w.monitorId)?.enabled).toBe(true);
			end();
			await w.until(() => w.held().length === 2);
			expect(w.held()[1]).toContain(line);
			await Bun.sleep(300);
			expect(w.held()).toHaveLength(2);
			expect(w.registry.get(w.monitorId)?.enabled).toBe(body === "exit 1");
		} finally {
			errors.mockRestore();
			await w.cleanup();
		}
	}
});

test("a changed line the script saved but the gateway never stored arrives on a later poll, once", async () => {
	const w = await scriptWatch("true", { overlap: "skip", intervalMs: 200 });
	const errors = spyOn(console, "error").mockImplementation(() => {});
	const path = process.env.PATH;
	try {
		const view = (failed: boolean) =>
			writeFileSync(
				join(w.home, "view.json"),
				JSON.stringify({
					state: "OPEN",
					headRefOid: "abc",
					url: "https://github.com/o/r/pull/7",
					statusCheckRollup: failed ? [{ __typename: "StatusContext", context: "ci", state: "FAILURE" }] : [],
				}),
			);
		writeFileSync(join(w.home, "gh"), `#!/bin/sh\n[ "$1" = pr ] && cat ${w.home}/view.json\nexit 0\n`, { mode: 0o755 });
		process.env.PATH = `${w.home}:${path}`;
		const command = [
			join(w.home, "pr-watch.py"),
			...["--repo", "o/r", "--pr", "7", "--state", join(w.home, "pr-watch", "7.json")],
		];
		copyFileSync(join(import.meta.dir, "../../../scripts/pr-watch.py"), command[0] as string);
		w.registry.update({ monitorId: w.monitorId, trigger: { ...w.trigger, command } });
		view(false);
		await w.runtime.start();
		await w.until(() => w.database.inbox.pendingOldest(originKey(target)) !== undefined);
		expect(w.held()).toHaveLength(1);
		await w.runtime.stop();
		// The script saves the change, and the gateway dies before it stores the line.
		view(true);
		Bun.spawnSync(command, { env: { PATH: process.env.PATH, HOME: w.home } });
		const end = w.block();
		await w.restart();
		await w.until(() => w.database.monitors.eventRows(w.monitorId).some((row) => row.stage === "skipped"));
		end();
		await w.until(() => w.held().length === 3);
		expect(w.held()[2]).toContain("Failed checks: 1 (ci).");
		await Bun.sleep(600);
		await w.restart();
		await Bun.sleep(600);
		expect(w.held()).toHaveLength(3);
	} finally {
		process.env.PATH = path;
		errors.mockRestore();
		await w.cleanup();
	}
}, 15_000);

test("a channelTarget script monitor still runs an authoring session", async () => {
	const { home, database } = await openTestStore();
	let propagator: MonitorPropagator | undefined;
	try {
		const registry = new MonitorRegistry(database);
		const monitor = registry.add({
			name: "channel-script",
			trigger: { kind: "script", command: ["script.py"], intervalMs: 60_000 },
			eventTypes: ["pr.changed"],
			burstPolicy: "serialize",
			channelTarget: { origin: target },
		});
		const sessionPort = sessionPortFromScript({
			bind: async () => ({ sessionId: "script-session" }),
			respond: async (_sessionId, text) =>
				JSON.stringify(
					eventsFromPrompt(text).map(({ eventId }) => ({ eventId, note: "Authored note.", deliver: true })),
				),
		});
		propagator = new MonitorPropagator({
			database,
			registry,
			sessionPort,
			memory: { enqueue: () => crypto.randomUUID(), enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(database),
			emit: () => {},
		});
		await propagator.submitAwaitable(monitor.monitorId, "pr.changed", { stdout: "watcher line" });
		expect(sessionPort.binds.length).toBeGreaterThan(0);
		expect(sessionPort.sends).toHaveLength(1);
		const report = database.inbox.pendingOldest(originKey(target));
		expect(report?.body.endsWith("Authored note.")).toBe(true);
	} finally {
		await propagator?.drain();
		database.close();
		await rm(home, { recursive: true, force: true });
	}
});

test("a reportTo monitor with publication owner still runs an authoring session", async () => {
	const { home, database } = await openTestStore();
	let propagator: MonitorPropagator | undefined;
	try {
		const registry = new MonitorRegistry(database);
		const monitor = registry.add({
			name: "owner-script",
			trigger: { kind: "script", command: ["script.py"], intervalMs: 60_000 },
			eventTypes: ["pr.changed"],
			burstPolicy: "serialize",
			reportTo: target,
			publication: { kind: "owner" },
		});
		const sessionPort = sessionPortFromScript({
			bind: async () => ({ sessionId: "owner-script-session" }),
			respond: async (_sessionId, text) =>
				JSON.stringify(eventsFromPrompt(text).map(({ eventId }) => ({ eventId, note: "Owner note.", deliver: true }))),
		});
		propagator = new MonitorPropagator({
			database,
			registry,
			sessionPort,
			memory: { enqueue: () => crypto.randomUUID(), enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(database),
			emit: () => {},
			ownerTarget: { origin: { platform: "discord", kind: "channel", conversationId: "owner-room" } },
		});
		await propagator.submitAwaitable(monitor.monitorId, "pr.changed", { stdout: "watcher line" });
		expect(sessionPort.binds.length).toBeGreaterThan(0);
		expect(sessionPort.sends).toHaveLength(1);
	} finally {
		await propagator?.drain();
		database.close();
		await rm(home, { recursive: true, force: true });
	}
});

test("removing a script monitor deletes its pr-watch state file safely", async () => {
	const { home, database } = await openTestStore();
	try {
		const registry = new MonitorRegistry(database);
		const watchDir = join(home, "pr-watch");
		mkdirSync(watchDir, { recursive: true });
		const state = join(watchDir, "repo-7.json");
		writeFileSync(state, JSON.stringify({ repo: "o/r", pr: 7 }));
		const monitor = registry.add({
			name: "state-watch",
			trigger: {
				kind: "script",
				command: ["/opt/scripts/pr-watch.py", "--repo", "o/r", "--pr", "7", "--state", state],
				intervalMs: 60_000,
			},
			eventTypes: ["pr.changed"],
			reportTo: target,
			publication: { kind: "none" },
		});
		expect(registry.remove(monitor.monitorId)).toBe(true);
		expect(existsSync(state)).toBe(false);
		const outside = join(home, "not-watch.json");
		writeFileSync(outside, "{}");
		const other = registry.add({
			name: "outside-watch",
			trigger: { kind: "script", command: ["/opt/scripts/pr-watch.py", "--state", outside], intervalMs: 60_000 },
			eventTypes: ["pr.changed"],
			reportTo: target,
			publication: { kind: "none" },
		});
		expect(registry.remove(other.monitorId)).toBe(true);
		expect(existsSync(outside)).toBe(true);
		const escaped = join(home, "escaped.json");
		writeFileSync(escaped, "{}");
		const link = join(watchDir, "link.json");
		symlinkSync(escaped, link);
		const linked = registry.add({
			name: "linked-watch",
			trigger: { kind: "script", command: ["/opt/scripts/pr-watch.py", "--state", link], intervalMs: 60_000 },
			eventTypes: ["pr.changed"],
			reportTo: target,
			publication: { kind: "none" },
		});
		expect(registry.remove(linked.monitorId)).toBe(true);
		expect(existsSync(escaped)).toBe(true);
		const foreign = join(watchDir, "other-script.json");
		writeFileSync(foreign, "{}");
		const otherScript = registry.add({
			name: "other-script",
			trigger: { kind: "script", command: ["/opt/scripts/other-script.py", "--state", foreign], intervalMs: 60_000 },
			eventTypes: ["pr.changed"],
			reportTo: target,
			publication: { kind: "none" },
		});
		expect(registry.remove(otherScript.monitorId)).toBe(true);
		expect(existsSync(foreign)).toBe(true);
	} finally {
		database.close();
		await rm(home, { recursive: true, force: true });
	}
});

test("removing a pr-watch monitor keeps a state file it does not own", async () => {
	const { home, database } = await openTestStore();
	try {
		const registry = new MonitorRegistry(database);
		const watchDir = join(home, "pr-watch");
		mkdirSync(watchDir, { recursive: true });
		const state = join(watchDir, "watch.json");
		const own = JSON.stringify({ repo: "o/r", pr: 7 });
		const watch = (args: string[]) =>
			registry.add({
				name: "watch",
				trigger: { kind: "script", command: ["/opt/scripts/pr-watch.py", ...args], intervalMs: 60_000 },
				eventTypes: ["pr.changed"],
				reportTo: target,
				publication: { kind: "none" },
			}).monitorId;
		const args = ["--repo", "o/r", "--pr", "7", "--state", state];
		for (const [content, command] of [
			[JSON.stringify({ repo: "o/other", pr: 7 }), args],
			[JSON.stringify({ repo: "o/r", pr: 8 }), args],
			["{}", args],
			["null", args],
			['{"repo": "o/r", "pr"', args],
			[own, ["--state", state]],
			[own, [...args, "--pr", "8"]],
		] as const) {
			writeFileSync(state, content);
			expect(registry.remove(watch([...command]))).toBe(true);
			expect(readFileSync(state, "utf8")).toBe(content);
		}
		// A file another monitor still names stays until the last one goes, however the path is spelled.
		writeFileSync(state, own);
		const first = watch(args);
		const second = watch(["--repo=o/r", "--pr=7", `--state=${watchDir}/./watch.json`]);
		expect(registry.remove(first)).toBe(true);
		expect(existsSync(state)).toBe(true);
		expect(registry.remove(second)).toBe(true);
		expect(existsSync(state)).toBe(false);
		// A symlink to the file, or to its directory, names it too, but is never followed to delete it.
		symlinkSync(state, join(home, "alias.json"));
		symlinkSync(watchDir, join(home, "alias-dir"));
		for (const alias of [join(home, "alias.json"), join(home, "alias-dir", "watch.json")]) {
			writeFileSync(state, own);
			const direct = watch(args);
			const linked = watch(["--repo", "o/r", "--pr", "7", `--state=${alias}`]);
			expect(registry.remove(direct)).toBe(true);
			expect(readFileSync(alias, "utf8")).toBe(own);
			expect(registry.remove(linked)).toBe(true);
			expect(existsSync(state)).toBe(alias.endsWith("alias.json"));
		}
	} finally {
		database.close();
		await rm(home, { recursive: true, force: true });
	}
});

test("reportingTo lists enabled monitors by reportTo and removeReportingTo removes only them", async () => {
	const { home, database } = await openTestStore();
	try {
		const registry = new MonitorRegistry(database);
		const add = (name: string, reportTo: OriginRef | null) =>
			registry.add({
				name,
				trigger: { kind: "cron", schedule: "*/5 * * * *" },
				eventTypes: ["changed"],
				reportTo,
			});
		const watched = add("watched", target);
		const other = add("other", { platform: "discord", kind: "channel", conversationId: "other-room" });
		const silent = add("silent", null);
		const disabled = add("disabled", target);
		registry.update({ monitorId: disabled.monitorId, enabled: false });
		expect(registry.reportingTo(originKey(target)).map((monitor) => monitor.monitorId)).toEqual([watched.monitorId]);
		expect(registry.removeReportingTo(originKey(target))).toEqual([watched.monitorId]);
		expect(registry.get(watched.monitorId)).toBeUndefined();
		expect(registry.get(disabled.monitorId)).toBeDefined();
		expect(registry.get(other.monitorId)?.enabled).toBe(true);
		expect(registry.get(silent.monitorId)?.enabled).toBe(true);
		expect(registry.reportingTo(originKey(target))).toEqual([]);
		expect(registry.removeReportingTo(originKey(target))).toEqual([]);
	} finally {
		database.close();
		await rm(home, { recursive: true, force: true });
	}
});
