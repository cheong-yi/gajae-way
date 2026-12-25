import { afterEach, expect, test } from "bun:test";
import { mkdir, mkdtemp, rm, symlink, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describeGjcCopy, GJC_INSTALL_RECORD } from "@gajae-gateway/home";
import type { GatewayStatusResult, OriginRef } from "@gajae-gateway/protocol";
import { bootGateway } from "../src/boot";
import type { GatewayConfig } from "../src/config";
import { readPinnedGjcVersion } from "../src/orchestrator/broker";
import { type GatewayServer, startUnixServer } from "../src/server/server";
import { Store } from "../src/store";
import { attachTestBrokerOwnership, sessionPortFromResponder } from "./session-port.fake";

const OWNER: OriginRef = { platform: "discord", kind: "dm", conversationId: "dm-owner", peerId: "owner" };
const DIGEST = "3c5e324ecace734434ac1e7874f38aab3e6a9249667fec79decf6c60d8a06ccc";
const PATCHES = ["await-hold", "lane-switch", "no-soul"];

let home = "";
let server: GatewayServer | undefined;

afterEach(async () => {
	await server?.stop();
	server = undefined;
	if (home) await rm(home, { recursive: true, force: true });
	home = "";
});

/** Points gjc/current at `folder`, whose install record is `record`, or absent. */
async function copy(folder: string, record?: unknown): Promise<void> {
	const dir = join(home, "gjc", folder);
	await mkdir(dir, { recursive: true });
	if (record === undefined) await rm(join(dir, GJC_INSTALL_RECORD), { force: true });
	else await writeFile(join(dir, GJC_INSTALL_RECORD), typeof record === "string" ? record : JSON.stringify(record));
	await rm(join(home, "gjc", "current"), { force: true });
	await symlink(folder, join(home, "gjc", "current"));
}

const record = (folder: string, repaired = false) => ({
	folder,
	version: "0.23.3",
	patches: PATCHES,
	digest: DIGEST,
	repaired,
});

/** Starts a gateway, reads its status line, stops it, and returns every notice ever persisted. */
async function boot(owned = true) {
	const config: GatewayConfig = {
		schemaVersion: 1,
		home,
		gjc: { agentDir: join(home, "agent") },
		configPath: join(home, "config.json"),
		socketPath: join(home, "gateway.sock"),
		dbPath: join(home, "gateway.db"),
		logVerbosity: "info",
		dmPolicy: "open",
		...(owned ? { ownerTarget: { origin: OWNER } } : {}),
	};
	const database = await Store.open(config.dbPath);
	const sessionPort = sessionPortFromResponder({ bind: (key) => `session-${key}`, respond: async () => "ok" });
	attachTestBrokerOwnership(database, sessionPort, join(home, "agent"));
	server = await startUnixServer({
		config,
		database,
		sessionPort,
		gjcCopy: () => describeGjcCopy(home),
		onStop: () => database.close(),
	});
	const notices = database.outbox
		.rows()
		.map((row) => JSON.parse(row.payload_json) as { text: string; origin: OriginRef })
		.filter((payload) => payload.text.startsWith("[operator notice] gjc copy"));
	const status = await statusOf(config.socketPath);
	await server.stop();
	server = undefined;
	for (const notice of notices) expect(notice.origin).toEqual(OWNER);
	return { status, notices: notices.map((notice) => notice.text) };
}

async function statusOf(socketPath: string): Promise<GatewayStatusResult> {
	const { promise, resolve } = Promise.withResolvers<GatewayStatusResult>();
	let buffered = "";
	const socket = await Bun.connect({
		unix: socketPath,
		socket: {
			data(_socket, data) {
				buffered += Buffer.from(data).toString("utf8");
				const lines = buffered.split("\n");
				buffered = lines.pop() ?? "";
				for (const line of lines) {
					const frame = JSON.parse(line);
					if (frame.id === "status") resolve(frame.result);
				}
			},
		},
	});
	socket.write(`${JSON.stringify({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } })}\n`);
	socket.write(`${JSON.stringify({ v: "0.1", type: "request", id: "status", verb: "gateway.status" })}\n`);
	const result = await promise;
	socket.end();
	return result;
}

test("the owner hears once about each change of the gjc copy, and status carries the same line", async () => {
	home = await mkdtemp(join(tmpdir(), "gajaeway-gjc-copy-"));
	await copy("0.23.3", record("0.23.3"));
	const normal = `gjc copy in use for ${home}: official version 0.23.3 with our patches await-hold, lane-switch, no-soul (set 3c5e324e), in the normal folder gjc/0.23.3.`;
	const first = await boot();
	expect(first.status.gjcCopy).toBe(normal);
	expect(first.notices).toEqual([`[operator notice] ${normal}`]);
	// A restart with the same copy says nothing.
	expect((await boot()).notices).toHaveLength(1);

	await copy("0.23.3+0a0b0c0d", record("0.23.3+0a0b0c0d", true));
	const repaired = await boot();
	expect(repaired.status.gjcCopy).toContain("in the repaired folder gjc/0.23.3+0a0b0c0d.");
	expect(repaired.notices.slice(1)).toEqual([`[operator notice] ${repaired.status.gjcCopy}`]);
	expect((await boot()).notices).toHaveLength(2);

	// Same folder and patch names, other patch contents.
	await copy("0.23.3", { ...record("0.23.3"), digest: "f".repeat(64) });
	expect((await boot()).notices).toHaveLength(3);
});

test("a copy without its own valid install record is unknown, never official", async () => {
	home = await mkdtemp(join(tmpdir(), "gajaeway-gjc-copy-"));
	for (const facts of [
		undefined,
		"{",
		"null",
		record("0.23.3+0a0b0c0d", true),
		{ ...record("0.23.3"), patches: undefined },
		{ ...record("0.23.3"), digest: null },
		{ ...record("0.23.3"), repaired: undefined },
	]) {
		await copy("0.23.3", facts);
		const line = describeGjcCopy(home);
		expect(line).toContain("unknown. gjc/0.23.3 has no valid install record");
		expect(line).not.toContain("official");
	}
	expect((await boot()).notices).toHaveLength(1);
	await rm(join(home, "gjc", "current"));
	expect(describeGjcCopy(home)).toContain("unknown. gjc/current does not name a folder.");
});

test("without an owner nothing is sent, and the notice goes out once an owner is configured", async () => {
	home = await mkdtemp(join(tmpdir(), "gajaeway-gjc-copy-"));
	await copy("0.23.3", record("0.23.3"));
	const silent = await boot(false);
	expect(silent.status.gjcCopy).toContain("normal folder");
	expect(silent.notices).toEqual([]);
	expect((await boot()).notices).toHaveLength(1);
});

test("a booted gateway describes the copy that gjc/current names", async () => {
	home = await mkdtemp(join(tmpdir(), "gajaeway-gjc-copy-"));
	await copy("0.23.3+0a0b0c0d", record("0.23.3+0a0b0c0d", true));
	await mkdir(join(home, "gjc", "current", "bin"));
	await writeFile(join(home, "gjc", "current", "bin", "gjc"), "");
	await writeFile(join(home, "config.json"), JSON.stringify({ schemaVersion: 1 }));
	const booted = await bootGateway({
		home,
		broker: {
			command: async (args) =>
				args[0] === "--version"
					? { exitCode: 0, stdout: `gjc/${readPinnedGjcVersion()}\n`, stderr: "" }
					: args[2] === "list"
						? { exitCode: 0, stdout: JSON.stringify({ ok: true, result: { sessions: [] } }), stderr: "" }
						: { exitCode: 1, stdout: "", stderr: "probe session does not exist" },
			healthProbe: async () => true,
			discovery: async () => ({ pid: 1, url: "ws://127.0.0.1:1", token: "test-only", heartbeatAt: Date.now() }),
			healthIntervalMs: 60_000,
			log: () => {},
		},
	});
	try {
		expect((await statusOf(join(home, "gateway.sock"))).gjcCopy).toBe(describeGjcCopy(home));
	} finally {
		await booted.stop("test shutdown");
	}
});
