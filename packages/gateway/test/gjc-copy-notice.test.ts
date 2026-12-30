import { afterEach, expect, test } from "bun:test";
import { createHash } from "node:crypto";
import { mkdir, mkdtemp, readFile, rename, rm, symlink, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { GatewayStatusResult, OriginRef } from "@gajae-gateway/protocol";
import { describeGjcCopy } from "../../cli/src/gjc-install";
import { bootGateway } from "../src/boot";
import type { GatewayConfig } from "../src/config";
import { readPinnedGjcVersion } from "../src/orchestrator/broker";
import { type GatewayServer, startUnixServer } from "../src/server/server";
import { Store } from "../src/store";
import { attachTestBrokerOwnership, sessionPortFromResponder } from "./session-port.fake";

const OWNER: OriginRef = { platform: "discord", kind: "dm", conversationId: "dm-owner", peerId: "owner" };
const PATCH_DIR = join(import.meta.dir, "../../cli/src/patches/gajae-code");
const DIGEST = createHash("sha256")
	.update(`${await readFile(join(PATCH_DIR, "0.24.1-lane-switch.patch"), "utf8")}\0`)
	.update(`${await readFile(join(PATCH_DIR, "0.24.1-no-soul.patch"), "utf8")}\0`)
	.update(`${await readFile(join(PATCH_DIR, "0.24.1-maintenance-scope.patch"), "utf8")}\0`)
	.update(`${await readFile(join(PATCH_DIR, "0.24.1-oauth-tool-admission.patch"), "utf8")}\0`)
	.update(`${await readFile(join(PATCH_DIR, "0.24.1-await-hold.patch"), "utf8")}\0`)
	.update(`${await readFile(join(PATCH_DIR, "0.24.1-switched-turn-error.patch"), "utf8")}\0`)
	.update(await readFile(join(PATCH_DIR, "gajaeway-lane.ts"), "utf8"))
	.digest("hex");

let home = "";
let server: GatewayServer | undefined;

afterEach(async () => {
	await server?.stop();
	server = undefined;
	if (home) await rm(home, { recursive: true, force: true });
	home = "";
});

/** Points gjc/current at `folder`, whose patch receipt is `receipt`, or absent. */
async function copy(folder: string, receipt?: string): Promise<void> {
	const dir = join(home, "gjc", folder);
	await rm(dir, { recursive: true, force: true });
	await mkdir(dir, { recursive: true });
	if (receipt !== undefined) await writeFile(join(dir, ".lane-switch-patch.sha256"), receipt);
	await rm(join(home, "gjc", "current"), { force: true });
	await symlink(folder, join(home, "gjc", "current"));
}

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
		.filter((payload) => payload.text.startsWith("[operator notice] gjc/current"));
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
	await copy("0.24.1", DIGEST);
	const normal = `gjc/current in ${home} names the normal folder gjc/0.24.1: official version 0.24.1 with our patches lane-switch, no-soul, maintenance-scope, oauth-tool-admission, await-hold, switched-turn-error (set ${DIGEST.slice(0, 8)}).`;
	const first = await boot();
	expect(first.status.gjcCopy).toBe(normal);
	expect(first.notices).toEqual([`[operator notice] ${normal}`]);
	// A restart with the same copy says nothing.
	expect((await boot()).notices).toHaveLength(1);

	await copy("0.24.1+0a0b0c0d", DIGEST);
	const repaired = await boot();
	expect(repaired.status.gjcCopy).toContain(
		"names the repaired folder gjc/0.24.1+0a0b0c0d: official version 0.24.1 with",
	);
	expect(repaired.notices.slice(1)).toEqual([`[operator notice] ${repaired.status.gjcCopy}`]);
	expect((await boot()).notices).toHaveLength(2);

	// The same folder name with other patch contents.
	await copy("0.24.1", "f".repeat(64));
	expect((await boot()).notices).toHaveLength(3);
});

test("a folder whose name or patch receipt this build cannot confirm is unknown, never official", async () => {
	home = await mkdtemp(join(tmpdir(), "gajaeway-gjc-copy-"));
	for (const [folder, receipt] of [
		["0.24.1", undefined],
		["0.24.1", ""],
		["0.24.1", DIGEST.slice(0, 8)],
		["0.24.1", "f".repeat(64)],
		["0.24.1+copy", DIGEST],
		["0.18.8", DIGEST],
		["other", DIGEST],
	] as const) {
		await copy(folder, receipt);
		const line = describeGjcCopy(home);
		expect(line).toContain(`names gjc/${folder}: unknown.`);
		expect(line).not.toContain("official");
	}
	expect((await boot()).notices).toHaveLength(1);
	// A folder outside gjc/ is not an install, whatever its name and receipt say.
	await copy("0.24.1", DIGEST);
	await rename(join(home, "gjc", "0.24.1"), join(home, "0.24.1"));
	await symlink("../0.24.1", join(home, "gjc", "0.24.1"));
	expect(describeGjcCopy(home)).toContain("unknown.");
	await rm(join(home, "gjc", "current"));
	expect(describeGjcCopy(home)).toContain("names no folder: unknown.");
});

test("without an owner nothing is sent, and the notice goes out once an owner is configured", async () => {
	home = await mkdtemp(join(tmpdir(), "gajaeway-gjc-copy-"));
	await copy("0.24.1", DIGEST);
	const silent = await boot(false);
	expect(silent.status.gjcCopy).toContain("normal folder");
	expect(silent.notices).toEqual([]);
	expect((await boot()).notices).toHaveLength(1);
});

test("a booted gateway describes the copy that gjc/current names", async () => {
	home = await mkdtemp(join(tmpdir(), "gajaeway-gjc-copy-"));
	await copy("0.24.1+0a0b0c0d", DIGEST);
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
