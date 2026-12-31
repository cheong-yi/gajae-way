import { expect, test } from "bun:test";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { type ChatMessagePayload, type MonitorPublication, type OriginRef, originKey } from "@gajae-gateway/protocol";
import { DeliveryService } from "../src/delivery/delivery";
import { MonitorPropagator } from "../src/monitors/propagate";
import { MonitorRegistry } from "../src/monitors/registry";
import { Store } from "../src/store";
import { sessionPortFromScript } from "./session-port.fake";

const owner: OriginRef = { platform: "discord", kind: "channel", conversationId: "publication-owner" };
const external: OriginRef = { platform: "discord", kind: "channel", conversationId: "publication-target" };
const internal: OriginRef = { platform: "discord", kind: "channel", conversationId: "publication-report" };
const note = "Release r-42 passed verification and merged.";
const publications: readonly MonitorPublication[] = [
	{ kind: "none" },
	{ kind: "owner" },
	{ kind: "target", target: { origin: external, mentionUserIds: ["123456789012345678", "234567890123456789"] } },
];

function eventsFromPrompt(text: string): Array<{ eventId: string }> {
	const match = text.match(/\[.*\]$/s);
	if (!match) throw new Error("prompt has no event array");
	return JSON.parse(match[0]) as Array<{ eventId: string }>;
}

async function exercisePublication(options: {
	publication: MonitorPublication;
	hasOwner: boolean;
	hasReportTo: boolean;
	silent: boolean;
	reopen?: boolean;
	legacyRecord?: boolean;
	replaceLegacyTarget?: boolean;
}) {
	const { publication, hasOwner, hasReportTo, silent, reopen } = options;
	// A record without publication falls back to channelTarget; this add form omits
	// reportTo, so the channel-following default reports internally to that channel.
	const legacyChannelTarget = options.legacyRecord && publication.kind === "target" ? publication.target : undefined;
	const expectedReportTo = hasReportTo ? internal : legacyChannelTarget?.origin;
	const home = await mkdtemp(join(tmpdir(), "gajaeway-monitor-publication-"));
	const path = join(home, "gateway.db");
	let database = await Store.open(path);
	let propagator: MonitorPropagator | undefined;
	try {
		let registry = new MonitorRegistry(database);
		const monitor = registry.add({
			name: "publication-watch",
			trigger: { kind: "cron", schedule: "*/5 * * * *" },
			eventTypes: ["publication.completed"],
			burstPolicy: "serialize",
			...(options.replaceLegacyTarget
				? { channelTarget: { origin: owner, mentionUserIds: ["345678901234567890"] } }
				: legacyChannelTarget
					? { channelTarget: legacyChannelTarget }
					: { publication }),
			...(hasReportTo ? { reportTo: internal } : {}),
		});
		if (options.replaceLegacyTarget) registry.update({ monitorId: monitor.monitorId, publication });
		if (reopen) {
			const schemaVersion = database.schemaVersion;
			database.close();
			database = await Store.open(path);
			expect(database.schemaVersion).toBe(schemaVersion);
			registry = new MonitorRegistry(database);
		}

		if (options.legacyRecord) {
			const get = registry.get.bind(registry);
			registry.get = (id) => {
				const record = get(id);
				return record && { ...record, publication: undefined };
			};
		}
		const delivered: ChatMessagePayload[] = [];
		const notifications: string[] = [];
		const sessionPort = sessionPortFromScript({
			bind: async () => ({ sessionId: "publication-session" }),
			respond: async (_sessionId, text) =>
				JSON.stringify(
					eventsFromPrompt(text).map(({ eventId }) => ({
						eventId,
						note: silent ? "Checked; nothing to deliver." : note,
						deliver: !silent,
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
			deliver: (payload) => delivered.push(payload),
			notifyInbound: async (key) => {
				notifications.push(key);
			},
			...(hasOwner ? { ownerTarget: { origin: owner } } : {}),
		});

		const eventId = await propagator.submitAwaitable(monitor.monitorId, "publication.completed", { release: "r-42" });
		const destination = silent
			? undefined
			: publication.kind === "target"
				? external
				: publication.kind === "owner" && hasOwner
					? owner
					: undefined;
		expect(database.monitors.eventGet(eventId)?.stage).toBe(destination ? "authored" : "authored_no_delivery");
		const ledger = database.outbox.rows();
		expect(ledger).toHaveLength(destination ? 1 : 0);
		expect(delivered).toHaveLength(destination ? 1 : 0);
		if (destination) {
			const text = publication.kind === "target" ? `<@123456789012345678> <@234567890123456789> ${note}` : note;
			expect(delivered[0]).toMatchObject({ origin: destination, text, role: "assistant", final: true });
			expect(ledger[0]).toMatchObject({
				origin_key: originKey(destination),
				delivery_id: delivered[0]?.deliveryId,
				state: "inflight",
			});
			if (!ledger[0]) throw new Error("missing delivery");
			expect(JSON.parse(ledger[0].payload_json)).toEqual(delivered[0]);
		}

		const reportTarget = silent ? undefined : expectedReportTo;
		if (reportTarget) {
			const report = database.inbox.pendingOldest(originKey(reportTarget));
			expect(report).toMatchObject({
				message_id: `monitor-report:${eventId}`,
				source: "lane_report",
				origin_key: originKey(reportTarget),
				origin_ref_json: JSON.stringify(reportTarget),
				state: "pending",
			});
			expect(report?.body).toBe(
				`Monitor "publication-watch" result for publication.completed (${eventId}):\n\n${note}`,
			);
			expect(notifications).toEqual([originKey(reportTarget)]);
		} else {
			expect(database.inbox.pendingByOrigin()).toEqual([]);
			expect(notifications).toEqual([]);
		}
		for (const origin of [owner, external, internal]) {
			if (reportTarget && originKey(origin) === originKey(reportTarget)) continue;
			expect(database.inbox.pendingOldest(originKey(origin))).toBeUndefined();
		}
		expect(registry.get(monitor.monitorId)?.publication).toEqual(options.legacyRecord ? undefined : publication);
		expect(registry.get(monitor.monitorId)?.reportTo).toEqual(expectedReportTo);
	} finally {
		await propagator?.drain();
		database.close();
		await rm(home, { recursive: true, force: true });
	}
}

for (const publication of publications) {
	for (const hasOwner of [false, true]) {
		for (const hasReportTo of [false, true]) {
			for (const silent of [false, true]) {
				test(`publication:${publication.kind}, owner:${hasOwner}, reportTo:${hasReportTo}, silent:${silent}`, async () => {
					await exercisePublication({ publication, hasOwner, hasReportTo, silent });
				});
			}
		}
	}
}

test("replacing a legacy target delivers only the new publication's mentions after reopen", async () => {
	await exercisePublication({
		publication: {
			kind: "target",
			target: { origin: external, mentionUserIds: ["123456789012345678", "234567890123456789"] },
		},
		hasOwner: true,
		hasReportTo: true,
		silent: false,
		replaceLegacyTarget: true,
		reopen: true,
	});
});

test("records without publication use the channel and mentions instead of the owner", async () => {
	await exercisePublication({
		publication: {
			kind: "target",
			target: { origin: external, mentionUserIds: ["123456789012345678", "234567890123456789"] },
		},
		hasOwner: true,
		hasReportTo: false,
		silent: false,
		legacyRecord: true,
	});
});

test("publication:none survives reopen and remains internal-only with an owner configured", async () => {
	await exercisePublication({
		publication: { kind: "none" },
		hasOwner: true,
		hasReportTo: true,
		silent: false,
		reopen: true,
	});
});

const firstId = "123456789012345678";
const secondId = "234567890123456789";
const both = `<@${firstId}> <@${secondId}>`;
const leadingTagCases = [
	["no tag", note, `${both} ${note}`],
	["every tag", `${both} ${note}`, `${both} ${note}`],
	["only the second tag", `<@${secondId}> ${note}`, `${both} ${note}`],
	["the <@!id> form", `<@!${firstId}> ${note}`, `${both} ${note}`],
	["a repeated tag", `<@${firstId}><@${firstId}> ${note}`, `${both} ${note}`],
	["another user's tag first", `<@999> <@${firstId}> ${note}`, `${both} <@999> ${note}`],
	["a tag later in the text", `<@${firstId}> ${note} cc <@${secondId}>`, `${both} ${note} cc <@${secondId}>`],
	["a line break after the tag", `<@${firstId}>\n${note}`, `${both}\n${note}`],
	["a role tag first", `<@&5> ${both} ${note}`, `<@&5> ${both} ${note}`],
	["a role tag before one tag", `<@&5> <@${firstId}> ${note}`, `<@${secondId}> <@&5> <@${firstId}> ${note}`],
	["a role tag alone", `<@&5> ${note}`, `${both} <@&5> ${note}`],
	["a bold tag", `**<@${firstId}>** ${note}`, `<@${secondId}> **<@${firstId}>** ${note}`],
	[
		"bold text that starts with the tags",
		`**<@!${firstId}> <@${secondId}> ${note}**`,
		`**<@!${firstId}> <@${secondId}> ${note}**`,
	],
	[
		"a plain tag and then a bold one",
		`<@${firstId}> **<@${firstId}>** ${note}`,
		`<@${secondId}> **<@${firstId}>** ${note}`,
	],
	[
		"an emoji and a quote mark first",
		`> \u26a0\ufe0f <:warn:12> ${both}: ${note}`,
		`> \u26a0\ufe0f <:warn:12> ${both}: ${note}`,
	],
	["a role tag and the same tag twice", `<@&5> ${both} **<@${firstId}>** ${note}`, `<@&5> ${both} ${note}`],
	["an escaped mark first", `\\* ${both} ${note}`, `\\* ${both} ${note}`],
	[
		"a link first, whose text is a word",
		`<https://example.com|Incident> ${both} ${note}`,
		`${both} <https://example.com|Incident> ${both} ${note}`,
	],
	["a tag in code, which tags nobody", `\`<@${firstId}>\` ${note}`, `${both} \`<@${firstId}>\` ${note}`],
	["an escaped tag, which tags nobody", `\\<@${firstId}> ${note}`, `${both} \\<@${firstId}> ${note}`],
] as const;

for (const path of ["fresh", "recovered"] as const) {
	test.each(
		leadingTagCases,
	)(`${path} note with %s opens with each configured tag once`, async (_label, authored, text) => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-monitor-leading-tag-"));
		const database = await Store.open(join(home, "gateway.db"));
		const delivered: ChatMessagePayload[] = [];
		const registry = new MonitorRegistry(database);
		const { monitorId } = registry.add({
			name: "leading-tag-watch",
			trigger: { kind: "cron", schedule: "*/5 * * * *" },
			eventTypes: ["publication.completed"],
			burstPolicy: "serialize",
			channelTarget: { origin: external, mentionUserIds: [firstId, secondId] },
			reportTo: null,
		});
		const propagator = new MonitorPropagator({
			database,
			registry,
			sessionPort: sessionPortFromScript({
				bind: async () => ({ sessionId: "leading-tag-session" }),
				respond: async (_sessionId, prompt) =>
					JSON.stringify(eventsFromPrompt(prompt).map(({ eventId }) => ({ eventId, note: authored, deliver: true }))),
			}),
			memory: { enqueue: () => crypto.randomUUID(), enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(database),
			emit: () => {},
			deliver: (payload) => delivered.push(payload),
		});
		try {
			let eventId: string = crypto.randomUUID();
			if (path === "fresh") {
				eventId = await propagator.submitAwaitable(monitorId, "publication.completed", { release: "r-42" });
			} else {
				database.transaction((tx) => {
					database.monitors.eventCreate(tx, {
						eventId,
						monitorId,
						eventType: "publication.completed",
						payloadJson: JSON.stringify({ release: "r-42" }),
						firedAt: new Date().toISOString(),
					});
					database.monitors.eventUpdate(tx, eventId, "authored");
					database.monitors.authoredOutputCreate(tx, eventId, authored, true);
				});
				await propagator.reconcile();
			}
			expect(delivered.map((payload) => payload.text)).toEqual([text]);
			expect(database.outbox.rows().map((row) => JSON.parse(row.payload_json).text)).toEqual([text]);
			expect(database.monitors.authoredOutput(eventId)).toBe(authored);
		} finally {
			propagator.dispose();
			await propagator.drain();
			database.close();
			await rm(home, { recursive: true, force: true });
		}
	});
}

test("a Slack note is not taken as tagged by the Discord-only <@!id> form", async () => {
	const home = await mkdtemp(join(tmpdir(), "gajaeway-monitor-slack-tag-"));
	const database = await Store.open(join(home, "gateway.db"));
	const delivered: ChatMessagePayload[] = [];
	const registry = new MonitorRegistry(database);
	const { monitorId } = registry.add({
		name: "slack-tag-watch",
		trigger: { kind: "cron", schedule: "*/5 * * * *" },
		eventTypes: ["publication.completed"],
		burstPolicy: "serialize",
		channelTarget: {
			origin: { platform: "slack", kind: "channel", conversationId: "C1" },
			mentionUserIds: ["U123456789"],
		},
		reportTo: null,
	});
	const propagator = new MonitorPropagator({
		database,
		registry,
		sessionPort: sessionPortFromScript({
			bind: async () => ({ sessionId: "slack-tag-session" }),
			respond: async (_sessionId, prompt) =>
				JSON.stringify(
					eventsFromPrompt(prompt).map(({ eventId }) => ({
						eventId,
						note: `**<@!U123456789>** ${note}`,
						deliver: true,
					})),
				),
		}),
		memory: { enqueue: () => crypto.randomUUID(), enqueueExistingId: () => {} } as never,
		delivery: new DeliveryService(database),
		emit: () => {},
		deliver: (payload) => delivered.push(payload),
	});
	try {
		await propagator.submitAwaitable(monitorId, "publication.completed", { release: "r-42" });
		expect(delivered.map((payload) => payload.text)).toEqual([`<@U123456789> **<@!U123456789>** ${note}`]);
	} finally {
		propagator.dispose();
		await propagator.drain();
		database.close();
		await rm(home, { recursive: true, force: true });
	}
});
