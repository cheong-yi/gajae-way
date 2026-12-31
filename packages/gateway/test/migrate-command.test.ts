import { Database } from "bun:sqlite";
import { afterEach, expect, test } from "bun:test";
import { mkdir, mkdtemp, readdir, readFile, realpath, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { acquireLease, homeLayout } from "@gajae-gateway/home";
import { loadConfig } from "../src/config";
import { MonitorRegistry } from "../src/monitors/registry";
import { runCensus } from "../src/ops/census";
import { runCutover } from "../src/ops/cutover";
import { runMigrate } from "../src/ops/migrate";
import { LATEST_SCHEMA_VERSION, Store } from "../src/store";
import { FIRST_MATE_TABLES, FORK_LATEST_SCHEMA_VERSION } from "../src/store/fork-migrations";

const homes: string[] = [];

afterEach(async () => {
	await Promise.all(homes.splice(0).map((home) => rm(home, { recursive: true, force: true })));
});

const TO_SCHEMA_64 =
	"DROP TABLE monitor_first_attempt_bind_observations; DELETE FROM schema_migrations WHERE version >= 65 AND version < 1000;";

/** A stopped home at the current schema with `sql` applied to age or damage its history. */
async function agedFixture(sql: string) {
	const root = await mkdtemp(join(tmpdir(), "gajaeway-migrate-"));
	homes.push(root);
	const home = join(root, "home");
	const oldAgent = join(root, "old-agent");
	const targetAgent = join(root, "target-agent");
	await Promise.all([mkdir(home), mkdir(oldAgent), mkdir(targetAgent)]);
	const canonicalTarget = await realpath(targetAgent);
	await writeFile(join(home, "config.json"), JSON.stringify({ schemaVersion: 1, gjc: { agentDir: canonicalTarget } }));
	const layout = homeLayout(home);
	const database = await Store.open(layout.db, { canonicalAgentDir: await realpath(oldAgent) });
	const monitor = new MonitorRegistry(database).add({
		name: "migrate-fixture",
		trigger: { kind: "cron", schedule: "0 * * * *", timezone: "UTC" },
		eventTypes: ["migrate.tick"],
	});
	const eventId = `evt-${crypto.randomUUID()}`;
	database.transaction((tx) =>
		database.monitors.eventCreate(tx, {
			eventId,
			monitorId: monitor.monitorId,
			eventType: "migrate.tick",
			payloadJson: "{}",
			firedAt: "2026-01-01T00:00:00.000Z",
		}),
	);
	database.close();
	const raw = new Database(layout.db);
	try {
		raw.exec(sql);
	} finally {
		raw.close();
	}
	return {
		home,
		oldAgent,
		targetAgent,
		canonicalTarget,
		layout,
		eventId,
		config: await loadConfig({ home }),
	};
}

async function schema64Fixture() {
	const f = await agedFixture(TO_SCHEMA_64);
	const raw = new Database(f.layout.db, { readonly: true });
	try {
		expect(raw.query("SELECT MAX(version) AS version FROM schema_migrations WHERE version < 1000").get()).toEqual({
			version: 64,
		});
	} finally {
		raw.close();
	}
	return f;
}

test("migrate backs up and upgrades schema 64 while preserving recorded authority", async () => {
	const f = await schema64Fixture();
	const code = await runMigrate(f.config);
	expect(code).toBe(0);
	const backups = await readdir(f.layout.backupsDir);
	const backupName = backups.find((name) =>
		new RegExp(`^pre-migrate-schema-64-to-${LATEST_SCHEMA_VERSION}-.*\\.db$`).test(name),
	);
	expect(backupName).toBeDefined();
	const backup = await Store.openReadonly(join(f.layout.backupsDir, backupName as string));
	try {
		expect(backup.schemaVersion).toBe(64);
		expect(backup.core.quickCheckDetail()).toBe("ok");
		expect(backup.bindings.authority?.canonicalAgentDir).toBe(await realpath(f.oldAgent));
	} finally {
		backup.close();
	}
	const live = await Store.openReadonly(f.layout.db);
	try {
		expect(live.schemaVersion).toBe(LATEST_SCHEMA_VERSION);
		expect(live.bindings.authority?.canonicalAgentDir).toBe(await realpath(f.oldAgent));
		expect(live.monitors.eventGet(f.eventId)).toBeDefined();
	} finally {
		live.close();
	}
	const raw = new Database(f.layout.db, { readonly: true });
	try {
		expect(
			raw
				.query("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'monitor_first_attempt_bind_observations'")
				.get(),
		).toBeTruthy();
		expect(
			raw
				.query("SELECT version FROM schema_migrations WHERE version >= 64 AND version < 1000 ORDER BY version")
				.values(),
		).toEqual([[64], [65], [66], [67], [68], [69], [70], [71], [72], [73], [74], [75]]);
	} finally {
		raw.close();
	}
	expect(await runMigrate(f.config)).toBe(0);
	expect((await readdir(f.layout.backupsDir)).filter((name) => name.startsWith("pre-migrate-"))).toHaveLength(1);
});

test("documented stopped-gateway schema-64 cutover sequence migrates before census and cutover", async () => {
	const f = await schema64Fixture();
	expect(await runMigrate(f.config)).toBe(0);
	const census = await runCensus(f.config);
	expect(census.schemaVersion).toBe(LATEST_SCHEMA_VERSION);
	expect(await runCutover({ config: f.config, agentDir: f.targetAgent })).toBe(0);
	const live = await Store.openReadonly(f.layout.db);
	try {
		expect(live.schemaVersion).toBe(LATEST_SCHEMA_VERSION);
		expect(live.bindings.authority).toEqual({
			canonicalAgentDir: f.canonicalTarget,
			identity: `gjc:${f.canonicalTarget}`,
		});
	} finally {
		live.close();
	}
});

test("migrate refuses a held gateway lease before writing a backup or migrating", async () => {
	const f = await schema64Fixture();
	const before = await readFile(f.layout.db);
	const lease = await acquireLease(f.home, "gateway");
	try {
		expect(await runMigrate(f.config)).toBe(1);
	} finally {
		await lease.release();
	}
	expect(await readFile(f.layout.db)).toEqual(before);
	await expect(readdir(f.layout.backupsDir)).rejects.toThrow();
});

function migrationState(path: string) {
	const raw = new Database(path, { readonly: true });
	try {
		return {
			versions: raw
				.query("SELECT version FROM schema_migrations ORDER BY version")
				.values()
				.map(([version]) => version as number),
			objects: raw
				.query("SELECT name FROM sqlite_master WHERE name NOT LIKE 'sqlite_%' ORDER BY name")
				.values()
				.map(([name]) => name as string),
		};
	} finally {
		raw.close();
	}
}

async function preMigrateBackups(directory: string): Promise<string[]> {
	return (await readdir(directory).catch(() => [])).filter((name) => name.startsWith("pre-migrate-"));
}

for (const [shape, sql, fork] of [
	[
		"an older fork schema",
		"DROP INDEX monitor_fact_delivery; DELETE FROM schema_migrations WHERE version = 1006;",
		1005,
	],
	["a recorded fork step whose object is missing", "DROP INDEX monitor_fact_delivery;", 1006],
	[
		"no fork history",
		`${[...FIRST_MATE_TABLES]
			.reverse()
			.map((table) => `DROP TABLE ${table};`)
			.join(" ")} DELETE FROM schema_migrations WHERE version >= 1000;`,
		0,
	],
] as const) {
	test(`migrate at the current upstream schema with ${shape} backs up, then runs the fork steps`, async () => {
		const f = await agedFixture(sql);
		const before = migrationState(f.layout.db);
		expect(before.versions).toContain(LATEST_SCHEMA_VERSION);
		expect(await runMigrate(f.config)).toBe(0);
		const backups = await preMigrateBackups(f.layout.backupsDir);
		expect(backups).toHaveLength(1);
		expect(backups[0]).toContain(`-fork-${fork}-to-${FORK_LATEST_SCHEMA_VERSION}-`);
		expect(migrationState(join(f.layout.backupsDir, backups[0] as string))).toEqual(before);
		const after = migrationState(f.layout.db);
		expect(after.versions.at(-1)).toBe(FORK_LATEST_SCHEMA_VERSION);
		expect(after.objects).toEqual(expect.arrayContaining(["monitor_fact_delivery", ...FIRST_MATE_TABLES]));
		// Nothing is pending now, so the next run is a no-op and writes no second backup.
		expect(await runMigrate(f.config)).toBe(0);
		expect(await preMigrateBackups(f.layout.backupsDir)).toHaveLength(1);
		const live = await Store.openReadonly(f.layout.db);
		try {
			expect(live.bindings.authority?.canonicalAgentDir).toBe(await realpath(f.oldAgent));
			expect(live.monitors.eventGet(f.eventId)).toBeDefined();
		} finally {
			live.close();
		}
	});
}

for (const [track, version] of [
	["fork", FORK_LATEST_SCHEMA_VERSION + 1],
	["upstream", LATEST_SCHEMA_VERSION + 1],
] as const) {
	test(`migrate refuses a newer ${track} schema without a backup or a change`, async () => {
		const f = await agedFixture(`INSERT INTO schema_migrations(version, applied_at) VALUES (${version}, 'future');`);
		const before = await readFile(f.layout.db);
		expect(await runMigrate(f.config)).toBe(1);
		expect(await readFile(f.layout.db)).toEqual(before);
		expect(await preMigrateBackups(f.layout.backupsDir)).toEqual([]);
	});
}
